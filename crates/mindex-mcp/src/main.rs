//! `mindex` MCP v2.x server binary, CLI tools, and multi-process UDS broker.

use anyhow::Result;
use clap::{Parser, Subcommand};
use mindex_core::{Namespace, ScopeRuleAction};
use mindex_mcp::DEFAULT_HTTP_ADDR;
use mindex_mcp::broker::{
    call_tool_over_uds, call_tools_over_uds, run_http_leader, run_stdio_auto_broker,
    try_acquire_leader_lock,
};
use mindex_query::{DetailLevel, MemoryQuery, QueryEngine, StatusFilter};
use mindex_store::{MemoryStore, StoreConfig};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "mindex",
    version,
    about = "Local Associative Memory Index MCP server"
)]
struct Cli {
    /// Directory storing SurrealKV & Tantivy files (defaults to .mindex or XDG local data dir / mindex).
    #[arg(long, env = "MINDEX_DATA_DIR", global = true)]
    data_dir: Option<PathBuf>,

    /// Use ./.mindex in the current working directory.
    #[arg(long, global = true)]
    local: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run MCP v2.x server over stdio with transparent UDS auto-broker (default).
    Stdio {
        /// Optional grace period (seconds) to keep serving UDS peers after stdio EOF.
        #[arg(long, default_value_t = 0)]
        linger_secs: u64,
    },
    /// Run Streamable HTTP MCP v2.x daemon (also exposes mindex.sock for local stdio processes).
    Serve {
        #[arg(long, default_value = DEFAULT_HTTP_ADDR)]
        http: SocketAddr,
    },
    /// Inspect store statistics, namespaces, and recent active memories.
    Inspect {
        #[arg(long)]
        prefix: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    /// Export immutable memories, edges, and scope rules to JSONL (optionally scoped to a namespace prefix).
    Export {
        path: PathBuf,
        #[arg(long)]
        namespace: Option<String>,
    },
    /// Import memories, edges, and scope rules from a JSONL snapshot.
    Import { path: PathBuf },
    /// Rebuild the Tantivy full-text index from persisted SurrealKV records.
    RebuildFts,
    /// Manage append-only persisted namespace scope-inheritance rules.
    Scope {
        #[command(subcommand)]
        action: ScopeCommands,
    },
}

#[derive(Debug, Subcommand)]
enum ScopeCommands {
    /// Persist an immutable inheritance rule (`child` inherits `parent`).
    Inherit {
        child: String,
        parent: String,
        #[arg(long)]
        rationale: Option<String>,
    },
    /// Persist an immutable uninheritance rule suppressing `child -> parent`.
    Uninherit {
        child: String,
        parent: String,
        #[arg(long)]
        rationale: Option<String>,
    },
    /// List active persisted scope-inheritance rules (and optional append-only history).
    List {
        #[arg(long)]
        prefix: Option<String>,
        #[arg(long)]
        history: bool,
    },
}

fn resolve_data_dir(explicit: Option<PathBuf>, local: bool) -> PathBuf {
    if let Some(dir) = explicit {
        return dir;
    }
    let cwd_local = PathBuf::from(".mindex");
    if local || cwd_local.is_dir() {
        return cwd_local;
    }
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("mindex")
}

fn check_tool_result(tool_name: &str, res: Value) -> Result<Value> {
    if res.get("isError").and_then(Value::as_bool) == Some(true) {
        let msg = res["structuredContent"]["message"]
            .as_str()
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| res.to_string());
        return Err(anyhow::anyhow!("MCP tool {tool_name} failed: {msg}"));
    }
    Ok(res)
}

async fn call_uds_checked(data_dir: &Path, tool_name: &str, arguments: Value) -> Result<Value> {
    let res = call_tool_over_uds(data_dir, tool_name, arguments).await?;
    check_tool_result(tool_name, res)
}

async fn run_inspect(
    data_dir: &Path,
    prefix: Option<&str>,
    limit: usize,
    as_json: bool,
) -> Result<()> {
    if !data_dir.exists() {
        let payload = json!({
            "exists": false,
            "stats": {
                "data_dir": data_dir.display().to_string(),
                "total_memories": 0,
                "total_edges": 0,
                "namespaces": 0,
                "pending_fts_docs": 0
            },
            "namespaces": [],
            "recent": [],
        });
        if as_json {
            println!("{}", serde_json::to_string_pretty(&payload)?);
        } else {
            println!("mindex data_dir: {} (not initialized)", data_dir.display());
            println!("memories: 0 | namespaces: 0 | pending_fts: 0");
        }
        return Ok(());
    }

    let mut last_err: Option<anyhow::Error> = None;
    let payload: Value = 'resolve: {
        for _ in 0..3 {
            if let Some((lease, _)) = try_acquire_leader_lock(data_dir)? {
                let store = std::sync::Arc::new(
                    MemoryStore::open(StoreConfig::new(data_dir.to_path_buf())).await?,
                );
                let query = QueryEngine::new(std::sync::Arc::clone(&store));
                let parsed_ns = prefix.map(Namespace::parse).transpose()?;
                let stats = store.stats();
                let namespaces = store.namespace_stats(parsed_ns.as_ref());
                let recent = query.query(MemoryQuery {
                    namespace: parsed_ns,
                    include_sub_namespaces: true,
                    status_filter: StatusFilter::ActiveOnly,
                    associate_depth: 0,
                    detail: DetailLevel::Cards,
                    limit: limit.clamp(1, 50),
                    max_tokens: None,
                    ..Default::default()
                })?;
                store.close().await?;
                drop(lease);
                break 'resolve json!({
                    "exists": true,
                    "stats": stats,
                    "namespaces": namespaces,
                    "recent": recent.hits,
                });
            }

            let calls = [
                ("memory_maintain", json!({ "action": "stats" })),
                ("memory_namespaces", json!({ "prefix": prefix })),
                (
                    "memory_query",
                    json!({
                        "namespace": prefix,
                        "associate_depth": 0,
                        "limit": limit.clamp(1, 50),
                        "max_tokens": 200_000,
                    }),
                ),
            ];
            match call_tools_over_uds(data_dir, &calls).await {
                Ok(mut responses) if responses.len() == 3 => {
                    let recent = check_tool_result("memory_query", responses.remove(2))?;
                    let namespaces = check_tool_result("memory_namespaces", responses.remove(1))?;
                    let stats = check_tool_result("memory_maintain", responses.remove(0))?;
                    break 'resolve json!({
                        "exists": true,
                        "stats": stats["structuredContent"],
                        "namespaces": namespaces["structuredContent"]["namespaces"],
                        "recent": recent["structuredContent"]["hits"],
                    });
                }
                Ok(_) => {
                    last_err = Some(anyhow::anyhow!("unexpected UDS response count for inspect"));
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }
        return Err(last_err
            .unwrap_or_else(|| anyhow::anyhow!("failed to inspect store via leader or UDS")));
    };

    if as_json {
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        println!(
            "mindex data_dir: {}",
            payload["stats"]["data_dir"].as_str().unwrap_or("")
        );
        println!(
            "memories: {} | namespaces: {} | pending_fts: {}",
            payload["stats"]["total_memories"],
            payload["stats"]["namespaces"],
            payload["stats"]["pending_fts_docs"]
        );
        if let Some(hits) = payload["recent"].as_array() {
            for hit in hits {
                let card = &hit["card"];
                println!(
                    "- [{}] ({}) {}: {}",
                    card["id"].as_str().unwrap_or(""),
                    card["namespace"].as_str().unwrap_or(""),
                    card["kind"].as_str().unwrap_or(""),
                    card["summary"].as_str().unwrap_or(""),
                );
            }
        }
    }
    Ok(())
}

async fn run_leader_or_uds<F, Fut>(
    data_dir: &Path,
    direct: F,
    uds_tool: &str,
    uds_args: Value,
) -> Result<Value>
where
    F: FnOnce(std::sync::Arc<MemoryStore>) -> Fut,
    Fut: std::future::Future<Output = Result<Value>>,
{
    let mut direct_opt = Some(direct);
    let mut last_err: Option<anyhow::Error> = None;
    for _ in 0..3 {
        if let Some((lease, _)) = try_acquire_leader_lock(data_dir)? {
            let Some(direct_fn) = direct_opt.take() else {
                return Err(anyhow::anyhow!("internal CLI dispatch error"));
            };
            let store = std::sync::Arc::new(
                MemoryStore::open(StoreConfig::new(data_dir.to_path_buf())).await?,
            );
            let res = direct_fn(std::sync::Arc::clone(&store)).await;
            let close_res = store.close().await;
            drop(lease);
            close_res?;
            return res;
        }
        match call_uds_checked(data_dir, uds_tool, uds_args.clone()).await {
            Ok(res) => return Ok(res["structuredContent"].clone()),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to run {uds_tool} via leader or UDS")))
}

async fn run_export(data_dir: &Path, path: &Path, namespace: Option<&str>) -> Result<()> {
    let path_owned = path.to_path_buf();
    let parsed_ns = namespace.map(Namespace::parse).transpose()?;
    let ns_arg = parsed_ns.as_ref().map(|n| n.as_str().to_owned());
    let out = run_leader_or_uds(
        data_dir,
        move |store| async move {
            let p = path_owned.clone();
            let ns_for_tx = parsed_ns.clone();
            let count = tokio::task::spawn_blocking(move || {
                store.export_jsonl_scoped(&p, ns_for_tx.as_ref())
            })
            .await??;
            Ok(json!({
                "records_exported": count,
                "path": path_owned.display().to_string(),
                "namespace": parsed_ns.as_ref().map(Namespace::as_str),
            }))
        },
        "memory_maintain",
        json!({
            "action": "export_jsonl",
            "path": path.display().to_string(),
            "namespace": ns_arg,
        }),
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

async fn run_scope(data_dir: &Path, action: ScopeCommands) -> Result<()> {
    let out = match action {
        ScopeCommands::Inherit {
            child,
            parent,
            rationale,
        } => {
            let child_ns = Namespace::parse(&child)?;
            let parent_ns = Namespace::parse(&parent)?;
            let child_str = child_ns.as_str().to_owned();
            let parent_str = parent_ns.as_str().to_owned();
            let rat_uds = rationale.clone();
            run_leader_or_uds(
                data_dir,
                move |store| async move {
                    let rule = store
                        .set_scope_rule(
                            child_ns.clone(),
                            parent_ns,
                            ScopeRuleAction::Inherit,
                            None,
                            rationale,
                        )
                        .await?;
                    let effective = store.resolve_inherited_scopes(&child_ns, None);
                    Ok(json!({
                        "action": "scope_inherit",
                        "rule": rule,
                        "effective_inherited": effective
                            .into_iter()
                            .map(|(ns, hop)| json!({ "namespace": ns, "hop": hop }))
                            .collect::<Vec<_>>(),
                    }))
                },
                "memory_maintain",
                json!({
                    "action": "scope_inherit",
                    "child_namespace": child_str,
                    "parent_namespace": parent_str,
                    "rationale": rat_uds,
                }),
            )
            .await?
        }
        ScopeCommands::Uninherit {
            child,
            parent,
            rationale,
        } => {
            let child_ns = Namespace::parse(&child)?;
            let parent_ns = Namespace::parse(&parent)?;
            let child_str = child_ns.as_str().to_owned();
            let parent_str = parent_ns.as_str().to_owned();
            let rat_uds = rationale.clone();
            run_leader_or_uds(
                data_dir,
                move |store| async move {
                    let rule = store
                        .set_scope_rule(
                            child_ns.clone(),
                            parent_ns,
                            ScopeRuleAction::Uninherit,
                            None,
                            rationale,
                        )
                        .await?;
                    let effective = store.resolve_inherited_scopes(&child_ns, None);
                    Ok(json!({
                        "action": "scope_uninherit",
                        "rule": rule,
                        "effective_inherited": effective
                            .into_iter()
                            .map(|(ns, hop)| json!({ "namespace": ns, "hop": hop }))
                            .collect::<Vec<_>>(),
                    }))
                },
                "memory_maintain",
                json!({
                    "action": "scope_uninherit",
                    "child_namespace": child_str,
                    "parent_namespace": parent_str,
                    "rationale": rat_uds,
                }),
            )
            .await?
        }
        ScopeCommands::List { prefix, history } => {
            let parsed = prefix.as_deref().map(Namespace::parse).transpose()?;
            let prefix_str = parsed.as_ref().map(|n| n.as_str().to_owned());
            run_leader_or_uds(
                data_dir,
                move |store| async move {
                    let active = store.active_scope_links(parsed.as_ref(), None);
                    let mut payload = json!({
                        "action": "scope_rules",
                        "namespace": parsed.as_ref().map(Namespace::as_str),
                        "active_rules": active,
                        "count": active.len(),
                    });
                    if history {
                        let hist = store.scope_rules_history(parsed.as_ref());
                        if let Some(map) = payload.as_object_mut() {
                            map.insert("history".to_owned(), json!(hist));
                        }
                    }
                    Ok(payload)
                },
                "memory_maintain",
                json!({
                    "action": "scope_rules",
                    "namespace": prefix_str,
                    "include_history": history,
                }),
            )
            .await?
        }
    };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

async fn run_import(data_dir: &Path, path: &Path) -> Result<()> {
    let path_owned = path.to_path_buf();
    let out = run_leader_or_uds(
        data_dir,
        move |store| async move {
            let (memories, edges) = store.import_jsonl(&path_owned).await?;
            Ok(json!({
                "memories_imported": memories,
                "edges_imported": edges,
                "path": path_owned.display().to_string(),
            }))
        },
        "memory_maintain",
        json!({ "action": "import_jsonl", "path": path.display().to_string() }),
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

async fn run_rebuild_fts(data_dir: &Path) -> Result<()> {
    let out = run_leader_or_uds(
        data_dir,
        |store| async move {
            let indexed = store.rebuild_fts().await?;
            Ok(json!({ "indexed_items": indexed }))
        },
        "memory_maintain",
        json!({ "action": "rebuild_fts" }),
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

async fn wait_for_shutdown_signal() {
    std::cfg_select! {
        unix => {
            use tokio::signal::unix::{SignalKind, signal};
            match signal(SignalKind::terminate()) {
                Ok(mut term) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {}
                        _ = term.recv() => {}
                    }
                }
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                }
            }
        }
        _ => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();

    let cli = Cli::parse();
    let data_dir = resolve_data_dir(cli.data_dir, cli.local);

    let ct = CancellationToken::new();
    let ct_sig = ct.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        ct_sig.cancel();
    });

    match cli.command.unwrap_or(Commands::Stdio { linger_secs: 0 }) {
        Commands::Stdio { linger_secs } => {
            run_stdio_auto_broker(data_dir, linger_secs, ct).await?;
        }
        Commands::Serve { http } => {
            run_http_leader(data_dir, http, ct).await?;
        }
        Commands::Inspect {
            prefix,
            limit,
            json,
        } => {
            run_inspect(&data_dir, prefix.as_deref(), limit, json).await?;
        }
        Commands::Export { path, namespace } => {
            run_export(&data_dir, &path, namespace.as_deref()).await?;
        }
        Commands::Import { path } => {
            run_import(&data_dir, &path).await?;
        }
        Commands::RebuildFts => {
            run_rebuild_fts(&data_dir).await?;
        }
        Commands::Scope { action } => {
            run_scope(&data_dir, action).await?;
        }
    }

    Ok(())
}
