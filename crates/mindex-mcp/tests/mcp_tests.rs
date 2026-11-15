use anyhow::{Context, Result, anyhow};
use mindex_mcp::{MindexServer, build_http_router};
use mindex_query::QueryEngine;
use mindex_store::{MemoryStore, StoreConfig};
use rmcp::serve_server;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn meta_2026(with_tasks: bool) -> Value {
    let caps = if with_tasks {
        json!({
            "extensions": {
                "io.modelcontextprotocol/tasks": {}
            }
        })
    } else {
        json!({})
    };
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": caps,
        "io.modelcontextprotocol/clientInfo": {
            "name": "mindex-test-client",
            "version": "0.1.0"
        }
    })
}

async fn send_jsonrpc_line<W: AsyncWriteExt + Unpin>(writer: &mut W, msg: &Value) -> Result<()> {
    let line = serde_json::to_string(msg)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

async fn read_jsonrpc_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Result<Value> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(anyhow!("unexpected EOF from server duplex"));
    }
    Ok(serde_json::from_str(&line)?)
}

async fn post_mcp_http(
    addr: SocketAddr,
    method_hdr: &str,
    name_hdr: Option<&str>,
    body: &Value,
) -> Result<(u16, Value)> {
    let payload = serde_json::to_vec(body)?;
    let mut req = format!(
        "POST /mcp HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Accept: application/json, text/event-stream\r\n\
         Content-Type: application/json\r\n\
         MCP-Protocol-Version: 2026-07-28\r\n\
         Mcp-Method: {method_hdr}\r\n"
    );
    if let Some(name) = name_hdr {
        req.push_str(&format!("Mcp-Name: {name}\r\n"));
    }
    req.push_str(&format!(
        "Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        payload.len()
    ));

    let mut stream = TcpStream::connect(addr).await?;
    stream.write_all(req.as_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw)?;
    let (head, body_raw) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| anyhow!("malformed HTTP response: {text}"))?;

    let status_line = head.lines().next().unwrap_or_default();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| anyhow!("invalid HTTP status line: {status_line}"))?;

    let is_chunked = head.lines().any(|l| {
        l.to_ascii_lowercase().starts_with("transfer-encoding:")
            && l.to_ascii_lowercase().contains("chunked")
    });
    let decoded_body = if is_chunked {
        decode_http_chunked(body_raw)?
    } else {
        body_raw.to_owned()
    };

    let json_body: Value = serde_json::from_str(decoded_body.trim())
        .with_context(|| format!("HTTP {status} non-JSON body: {decoded_body}"))?;
    Ok((status, json_body))
}

fn decode_http_chunked(mut raw: &str) -> Result<String> {
    let mut out = String::new();
    loop {
        let Some((len_line, rest)) = raw.split_once("\r\n") else {
            break;
        };
        let len_hex = len_line.split(';').next().unwrap_or("").trim();
        let len = usize::from_str_radix(len_hex, 16)
            .with_context(|| format!("invalid chunk length: {len_hex}"))?;
        if len == 0 {
            break;
        }
        if rest.len() < len {
            return Err(anyhow!("truncated HTTP chunk"));
        }
        out.push_str(&rest[..len]);
        raw = rest[len..].strip_prefix("\r\n").unwrap_or(&rest[len..]);
    }
    Ok(out)
}

#[tokio::test]
async fn legacy_initialize_and_full_mcp_tool_resource_prompt_flow() -> Result<()> {
    let dir = tempdir()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), Arc::clone(&query));

    let (client_io, server_io) = tokio::io::duplex(65_536);
    let server_handle = tokio::spawn(async move {
        let running = serve_server(server, tokio::io::split(server_io)).await?;
        running.waiting().await?;
        anyhow::Ok(())
    });

    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut reader = BufReader::new(read_half);

    // 1. Legacy 2025-11-25 initialize handshake (backward compatibility check).
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": { "name": "legacy-agent", "version": "1.0" }
            }
        }),
    )
    .await?;
    let init_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "mindex");

    send_jsonrpc_line(
        &mut write_half,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;

    // 2. tools/list — verify all 7 tools with JSON Schema objects.
    send_jsonrpc_line(
        &mut write_half,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await?;
    let tools_resp = read_jsonrpc_line(&mut reader).await?;
    let tools = tools_resp["result"]["tools"]
        .as_array()
        .ok_or_else(|| anyhow!("missing tools array"))?;
    assert_eq!(tools.len(), 7);
    for tool in tools {
        assert_eq!(tool["inputSchema"]["type"], "object");
    }

    // 3. Reject secret in memory_remember with recoverable tool error (isError: true).
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": {
                        "summary": "leaked token check",
                        "body": "secret value ghp_1234567890abcdefghij123456 should fail"
                    }
                }
            }
        }),
    )
    .await?;
    let sec_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(sec_resp["result"]["isError"], true);

    // 4. Persist batch memories with session auto-enrichment and GitObject reference.
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "capture_mode": "auto",
                    "session_id": "sess-alpha-1",
                    "agent": "claude-code",
                    "items": [
                        {
                            "namespace": "repo/mindex/storage",
                            "kind": "decision",
                            "summary": "SurrealKV keys end with ULID to keep parallel writes disjoint",
                            "body": "Appending the monotonic MemoryId suffix guarantees concurrent writers never touch shared keys.",
                            "tags": ["surrealkv", "concurrency"],
                            "references": [
                                {
                                    "type": "git_object",
                                    "kind": "commit",
                                    "oid": "deadbeef01"
                                },
                                {
                                    "type": "file_span",
                                    "path": "crates/mindex-store/src/keys.rs",
                                    "line_start": 10,
                                    "line_end": 80
                                }
                            ]
                        },
                        {
                            "namespace": "repo/mindex/storage",
                            "kind": "pitfall",
                            "summary": "Serde internally tagged enums break postcard non-self-describing decoding",
                            "tags": ["postcard", "serde"]
                        }
                    ]
                }
            }
        }),
    )
    .await?;
    let rem_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(rem_resp["result"]["isError"], false);
    let stored = rem_resp["result"]["structuredContent"]["stored"]
        .as_array()
        .ok_or_else(|| anyhow!("missing stored array"))?;
    assert_eq!(stored.len(), 2);
    let id1 = stored[0]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing stored id1"))?
        .to_owned();
    let id2 = stored[1]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing stored id2"))?
        .to_owned();

    // 5. Duplicate auto-capture suppresses duplicate & returns warning.
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "capture_mode": "auto",
                    "items": {
                        "namespace": "repo/mindex/storage",
                        "kind": "pitfall",
                        "summary": "Serde internally tagged enums break postcard non-self-describing decoding"
                    }
                }
            }
        }),
    )
    .await?;
    let dup_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(
        dup_resp["result"]["structuredContent"]["stored"][0]["deduplicated_of"],
        id2
    );

    // 6. Link corroboration + verify memory_get, memory_query, memory_context, memory_namespaces.
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "memory_link",
                "arguments": {
                    "from_id": id2,
                    "to_id": id1,
                    "kind": "corroborates",
                    "rationale": "Confirmed during codec integration tests"
                }
            }
        }),
    )
    .await?;
    let link_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(
        link_resp["result"]["structuredContent"]["target_new_state"]["status"],
        "verified"
    );

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "memory_query",
                "arguments": {
                    "query": "SurrealKV ULID",
                    "namespace": "repo/mindex",
                    "associate_depth": 1,
                    "detail": "cards"
                }
            }
        }),
    )
    .await?;
    let query_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(
        query_resp["result"]["structuredContent"]["hits"][0]["card"]["id"],
        id1
    );

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "memory_context",
                "arguments": {
                    "namespace": "repo/mindex",
                    "session_id": "sess-alpha-1",
                    "active_files": ["crates/mindex-store/src/keys.rs"],
                    "task_hint": "storage concurrency",
                    "max_tokens": 1200
                }
            }
        }),
    )
    .await?;
    let ctx_resp = read_jsonrpc_line(&mut reader).await?;
    assert!(
        ctx_resp["result"]["structuredContent"]["hits"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {
                "name": "memory_namespaces",
                "arguments": { "prefix": "repo/mindex" }
            }
        }),
    )
    .await?;
    let ns_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(ns_resp["result"]["structuredContent"]["count"], 1);

    // 7. Resources across all 5 templates + Prompts.
    for (req_id, uri) in [
        (10, format!("mindex://memory/{id1}")),
        (11, format!("mindex://memory/{id1}/graph")),
        (12, "mindex://namespace/repo/mindex/recent".to_owned()),
        (13, "mindex://session/sess-alpha-1".to_owned()),
        (14, "mindex://git/deadbeef01".to_owned()),
    ] {
        send_jsonrpc_line(
            &mut write_half,
            &json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "resources/read",
                "params": { "uri": uri }
            }),
        )
        .await?;
        let res_resp = read_jsonrpc_line(&mut reader).await?;
        assert!(
            res_resp["result"]["contents"][0]["text"]
                .as_str()
                .is_some_and(|s| s.contains(&id1))
        );
    }

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "prompts/get",
            "params": {
                "name": "mindex_session_wrapup",
                "arguments": { "session_id": "sess-alpha-1", "git_oid": "deadbeef01" }
            }
        }),
    )
    .await?;
    let prompt_resp = read_jsonrpc_line(&mut reader).await?;
    assert!(
        prompt_resp["result"]["messages"][0]["content"]["text"]
            .as_str()
            .is_some_and(|s| s.contains("sess-alpha-1"))
    );

    drop(write_half);
    drop(reader);
    server_handle.await??;
    store.close().await?;
    Ok(())
}

#[tokio::test]
async fn mcp_v2_2026_streamable_http_discover_tasks_and_mrtr() -> Result<()> {
    let dir = tempdir()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), Arc::clone(&query));

    let ct = CancellationToken::new();
    let router = build_http_router(server, ct.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let ct_srv = ct.clone();
    let http_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(ct_srv.cancelled_owned())
            .await
    });

    // 1. server/discover (MCP 2026-07-28 stateless discovery).
    let (status, disc) = post_mcp_http(
        addr,
        "server/discover",
        None,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "server/discover",
            "params": { "_meta": meta_2026(true) }
        }),
    )
    .await?;
    assert_eq!(status, 200);
    assert_eq!(disc["result"]["ttlMs"], 300_000);
    assert_eq!(disc["result"]["cacheScope"], "private");
    assert_eq!(
        disc["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "mindex"
    );

    // 2. Stateless tools/call without initialize! Create two memories.
    let (status, rem) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_remember"),
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(true),
                "name": "memory_remember",
                "arguments": {
                    "capture_mode": "explicit",
                    "items": [
                        {
                            "namespace": "repo/mindex/mcp",
                            "kind": "fact",
                            "summary": "Immutable HTTP item for SEP-2549 cache TTL verification"
                        },
                        {
                            "namespace": "repo/mindex/mcp",
                            "kind": "observation",
                            "summary": "Corroborating observation for MRTR test"
                        }
                    ]
                }
            }
        }),
    )
    .await?;
    assert_eq!(status, 200);
    let stored = rem["result"]["structuredContent"]["stored"]
        .as_array()
        .ok_or_else(|| anyhow!("missing stored array: {rem}"))?;
    let id1 = stored[0]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing id1"))?;
    let id2 = stored[1]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing id2"))?;

    // 3. SEP-2549 resource caching headers: immutable vs graph read.
    let uri_item = format!("mindex://memory/{id1}");
    let (status_item, res_item) = post_mcp_http(
        addr,
        "resources/read",
        Some(&uri_item),
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "resources/read",
            "params": {
                "_meta": meta_2026(true),
                "uri": uri_item
            }
        }),
    )
    .await?;
    assert_eq!(status_item, 200, "unexpected item read status: {res_item}");
    assert_eq!(
        res_item["result"]["ttlMs"], 86_400_000,
        "res_item: {res_item}"
    );
    assert_eq!(res_item["result"]["cacheScope"], "private");

    let uri_graph = format!("mindex://memory/{id1}/graph");
    let (status_graph, res_graph) = post_mcp_http(
        addr,
        "resources/read",
        Some(&uri_graph),
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "resources/read",
            "params": {
                "_meta": meta_2026(true),
                "uri": uri_graph
            }
        }),
    )
    .await?;
    assert_eq!(
        status_graph, 200,
        "unexpected graph read status: {res_graph}"
    );
    assert_eq!(res_graph["result"]["ttlMs"], 0);

    // 4. SEP-2322 MRTR confirmation round-trip on memory_link.
    let (_, mrtr1) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_link"),
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(true),
                "name": "memory_link",
                "arguments": {
                    "from_id": id2,
                    "to_id": id1,
                    "kind": "supersedes",
                    "require_confirmation": true,
                    "rationale": "Testing MRTR elicitation"
                }
            }
        }),
    )
    .await?;
    assert_eq!(mrtr1["result"]["resultType"], "input_required");
    assert!(mrtr1["result"]["inputRequests"]["confirm_link"].is_object());

    let (_, mrtr2) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_link"),
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(true),
                "name": "memory_link",
                "arguments": {
                    "from_id": id2,
                    "to_id": id1,
                    "kind": "supersedes",
                    "require_confirmation": true,
                    "rationale": "Testing MRTR elicitation"
                },
                "inputResponses": {
                    "confirm_link": {
                        "action": "accept",
                        "content": { "confirm": true }
                    }
                }
            }
        }),
    )
    .await?;
    assert_eq!(mrtr2["result"]["resultType"], "complete");
    assert_eq!(
        mrtr2["result"]["structuredContent"]["target_new_state"]["status"],
        "superseded"
    );

    // 5. SEP-2663 Tasks on memory_maintain(rebuild_fts, async_task=true) + tasks/get.
    let (_, task_created) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_maintain"),
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(true),
                "name": "memory_maintain",
                "arguments": {
                    "action": "rebuild_fts",
                    "async_task": true
                }
            }
        }),
    )
    .await?;
    assert_eq!(task_created["result"]["resultType"], "task");
    let task_id = task_created["result"]["taskId"]
        .as_str()
        .ok_or_else(|| anyhow!("missing taskId: {task_created}"))?;

    let mut completed = false;
    for _ in 0..50 {
        let (t_status, task_state) = post_mcp_http(
            addr,
            "tasks/get",
            Some(task_id),
            &json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tasks/get",
                "params": {
                    "_meta": meta_2026(true),
                    "taskId": task_id
                }
            }),
        )
        .await?;
        assert_eq!(t_status, 200, "unexpected tasks/get response: {task_state}");
        if task_state["result"]["status"] == "completed" {
            assert_eq!(
                task_state["result"]["result"]["structuredContent"]["indexed_items"],
                2
            );
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        completed,
        "SEP-2663 maintenance task did not finish in time"
    );

    ct.cancel();
    http_task.await??;
    store.close().await?;
    Ok(())
}

#[tokio::test]
async fn mcp_v2_path_containment_cursor_scrub_and_link_validation() -> Result<()> {
    let dir = tempdir()?;
    let data_dir = dir.path().join("store");
    std::fs::create_dir_all(&data_dir)?;
    let outside_dir = dir.path().join("outside");
    std::fs::create_dir_all(&outside_dir)?;

    let store = Arc::new(MemoryStore::open(StoreConfig::new(data_dir.clone())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), Arc::clone(&query));
    assert!(!server.allow_external_paths());

    let ct = CancellationToken::new();
    let router = build_http_router(server, ct.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let ct_srv = ct.clone();
    let http_task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(ct_srv.cancelled_owned())
            .await
    });

    // 1. Store 5 distinct explicit memories.
    let items: Vec<Value> = (0..5)
        .map(|i| {
            json!({
                "namespace": "http/sec",
                "kind": "fact",
                "summary": format!("HTTP test memory entry number {i}"),
                "body": format!("Detailed body payload {i}")
            })
        })
        .collect();
    let (_, rem) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_remember"),
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_remember",
                "arguments": {
                    "capture_mode": "explicit",
                    "items": items
                }
            }
        }),
    )
    .await?;
    assert_eq!(rem["result"]["isError"], false);
    let stored = rem["result"]["structuredContent"]["stored"]
        .as_array()
        .ok_or_else(|| anyhow!("missing stored"))?;
    assert_eq!(stored.len(), 5);
    let id0 = stored[0]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing id0"))?;

    // 2. Validate handle_link rejects invalid inputs BEFORE triggering MRTR elicitation!
    let (_, self_link) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_link"),
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_link",
                "arguments": {
                    "from_id": id0,
                    "to_id": id0,
                    "kind": "relates_to",
                    "require_confirmation": true
                }
            }
        }),
    )
    .await?;
    assert_ne!(self_link["result"]["resultType"], "input_required");
    assert_eq!(self_link["result"]["isError"], true);
    assert_eq!(
        self_link["result"]["structuredContent"]["error"],
        "self_link"
    );

    let (_, missing_src) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_link"),
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_link",
                "arguments": {
                    "to_id": id0,
                    "kind": "corroborates",
                    "require_confirmation": true
                }
            }
        }),
    )
    .await?;
    assert_eq!(missing_src["result"]["isError"], true);
    assert_eq!(
        missing_src["result"]["structuredContent"]["error"],
        "missing_source"
    );

    // 3. Cursor pagination across all 5 memories via memory_query (2 + 2 + 1).
    let mut seen_ids = std::collections::HashSet::new();
    let mut cursor: Option<String> = None;
    for page in 0..3 {
        let mut args = json!({
            "namespace": "http/sec",
            "limit": 2,
            "associate_depth": 0,
            "detail": "cards"
        });
        if let Some(ref c) = cursor {
            args["cursor"] = json!(c);
        }
        let (_, q_res) = post_mcp_http(
            addr,
            "tools/call",
            Some("memory_query"),
            &json!({
                "jsonrpc": "2.0",
                "id": 10 + page,
                "method": "tools/call",
                "params": {
                    "_meta": meta_2026(false),
                    "name": "memory_query",
                    "arguments": args
                }
            }),
        )
        .await?;
        let sc = &q_res["result"]["structuredContent"];
        let hits = sc["hits"]
            .as_array()
            .ok_or_else(|| anyhow!("missing hits"))?;
        for h in hits {
            if let Some(id) = h["card"]["id"].as_str() {
                seen_ids.insert(id.to_owned());
            }
        }
        cursor = sc["next_cursor"].as_str().map(ToOwned::to_owned);
        if page < 2 {
            assert!(cursor.is_some(), "expected next_cursor on page {page}");
        } else {
            assert!(cursor.is_none(), "expected no next_cursor on last page");
        }
    }
    assert_eq!(seen_ids.len(), 5);

    // Invalid cursor yields JSON-RPC error (-32602).
    let (_, bad_cursor) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_query"),
        &json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_query",
                "arguments": { "cursor": "invalid" }
            }
        }),
    )
    .await?;
    assert!(bad_cursor["error"].is_object());

    // 4. Scrub audit returns clean report.
    let (_, scrub_res) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_maintain"),
        &json!({
            "jsonrpc": "2.0",
            "id": 16,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_maintain",
                "arguments": { "action": "scrub" }
            }
        }),
    )
    .await?;
    assert_eq!(scrub_res["result"]["isError"], false);
    assert_eq!(scrub_res["result"]["structuredContent"]["action"], "scrub");
    assert_eq!(scrub_res["result"]["structuredContent"]["clean"], true);
    assert!(
        scrub_res["result"]["structuredContent"]["scanned_items"]
            .as_u64()
            .is_some_and(|n| n >= 5)
    );

    // 5. HTTP path containment rejects paths escaping data_dir and permits contained paths.
    let outside_abs = outside_dir.join("escape.jsonl");
    for bad_path in [
        outside_abs.display().to_string(),
        "../escape.jsonl".to_owned(),
    ] {
        let (_, denied) = post_mcp_http(
            addr,
            "tools/call",
            Some("memory_maintain"),
            &json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": {
                    "_meta": meta_2026(false),
                    "name": "memory_maintain",
                    "arguments": { "action": "export_jsonl", "path": bad_path }
                }
            }),
        )
        .await?;
        assert_eq!(denied["result"]["isError"], true);
        assert_eq!(
            denied["result"]["structuredContent"]["error"],
            "path_outside_data_dir"
        );
    }

    let (_, allowed_export) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_maintain"),
        &json!({
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_maintain",
                "arguments": { "action": "export_jsonl", "path": "snapshot.jsonl" }
            }
        }),
    )
    .await?;
    assert_eq!(allowed_export["result"]["isError"], false);
    assert!(data_dir.join("snapshot.jsonl").is_file());

    let (_, allowed_import) = post_mcp_http(
        addr,
        "tools/call",
        Some("memory_maintain"),
        &json!({
            "jsonrpc": "2.0",
            "id": 22,
            "method": "tools/call",
            "params": {
                "_meta": meta_2026(false),
                "name": "memory_maintain",
                "arguments": { "action": "import_jsonl", "path": "snapshot.jsonl" }
            }
        }),
    )
    .await?;
    assert_eq!(allowed_import["result"]["isError"], false);

    ct.cancel();
    http_task.await??;
    store.close().await?;
    Ok(())
}

#[tokio::test]
async fn memory_remember_soft_body_warning_and_link_rejects_from_with_refs() -> Result<()> {
    let dir = tempdir()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let query = Arc::new(QueryEngine::new(Arc::clone(&store)));
    let server = MindexServer::new(Arc::clone(&store), Arc::clone(&query));

    let (client_io, server_io) = tokio::io::duplex(65_536);
    let server_handle = tokio::spawn(async move {
        let running = serve_server(server, tokio::io::split(server_io)).await?;
        running.waiting().await?;
        anyhow::Ok(())
    });

    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut reader = BufReader::new(read_half);

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "test-client", "version": "0.1.0" }
            }
        }),
    )
    .await?;
    let _ = read_jsonrpc_line(&mut reader).await?;
    send_jsonrpc_line(
        &mut write_half,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;

    let long_body = "a".repeat(2500);
    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": [
                        {
                            "summary": "Large valid body triggers soft warning",
                            "body": long_body,
                            "namespace": "test/mcp",
                            "kind": "fact"
                        },
                        {
                            "summary": "Compact target memory",
                            "body": "Short detail",
                            "namespace": "test/mcp",
                            "kind": "fact"
                        }
                    ],
                    "capture_mode": "explicit"
                }
            }
        }),
    )
    .await?;
    let rem_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(rem_resp["result"]["isError"], false);
    let warnings = rem_resp["result"]["structuredContent"]["warnings"]
        .as_array()
        .ok_or_else(|| anyhow!("missing warnings array"))?;
    assert!(
        warnings
            .iter()
            .filter_map(|v| v.as_str())
            .any(|w| w.contains("soft target <= 2048 bytes")),
        "expected soft body warning, got: {warnings:?}"
    );

    let stored = rem_resp["result"]["structuredContent"]["stored"]
        .as_array()
        .ok_or_else(|| anyhow!("missing stored array"))?;
    let id_a = stored[0]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing first stored id"))?;
    let id_b = stored[1]["id"]
        .as_str()
        .ok_or_else(|| anyhow!("missing second stored id"))?;

    send_jsonrpc_line(
        &mut write_half,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "memory_link",
                "arguments": {
                    "from_id": id_a,
                    "to_id": id_b,
                    "kind": "relates_to",
                    "references": [
                        { "type": "file_span", "path": "src/main.rs" }
                    ]
                }
            }
        }),
    )
    .await?;
    let link_resp = read_jsonrpc_line(&mut reader).await?;
    assert_eq!(link_resp["result"]["isError"], true);
    assert_eq!(
        link_resp["result"]["structuredContent"]["error"],
        "invalid_link_args"
    );

    drop(write_half);
    drop(reader);
    server_handle.await??;
    store.close().await?;
    Ok(())
}
