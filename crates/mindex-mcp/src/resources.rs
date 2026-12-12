use mindex_core::{MemoryId, Namespace, RefTarget};
use mindex_query::{DetailLevel, MemoryQuery, QueryEngine, RefMatchMode, RefQuery, StatusFilter};
use mindex_store::MemoryStore;
use rmcp::{
    ErrorData as McpError,
    model::{CacheScope, ReadResourceResult, Resource, ResourceContents, ResourceTemplate},
};
use serde_json::json;
use std::str::FromStr;

/// Returns the 5 URI templates advertised on `resources/templates/list`.
pub fn resource_templates() -> Vec<ResourceTemplate> {
    vec![
        ResourceTemplate::new("mindex://memory/{id}", "memory_item")
            .with_title("Readonly Memory Item")
            .with_description(
                "Immutable memory record, metadata, and references (use /graph or memory_get for live effective_state).",
            )
            .with_mime_type("application/json"),
        ResourceTemplate::new("mindex://memory/{id}/graph", "memory_graph")
            .with_title("Memory Lineage & Graph Neighborhood")
            .with_description("1-2 hop epistemic and associative neighborhood around a memory ID.")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mindex://namespace/{domain}/recent", "namespace_recent")
            .with_title("Recent Domain Memories")
            .with_description("Most recent active memories inside a domain namespace prefix.")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mindex://session/{session_id}", "session_memories")
            .with_title("Agent Session Memories")
            .with_description("Memories anchored to a specific agent session identifier.")
            .with_mime_type("application/json"),
        ResourceTemplate::new("mindex://git/{oid}", "git_memories")
            .with_title("Git Object Memories")
            .with_description("Memories anchored to a git commit, branch, diff, or object OID.")
            .with_mime_type("application/json"),
    ]
}

/// Lists static store stats and concrete namespace resources discovered in the active store.
pub fn list_static_resources(store: &MemoryStore) -> Result<Vec<Resource>, McpError> {
    let stats = store.stats();
    let namespaces = store.namespace_stats(None);
    let mut out = Vec::with_capacity(namespaces.len().min(32) + 1);
    out.push(
        Resource::new("mindex://stats", "store_stats")
            .with_title("Store Statistics")
            .with_description(format!(
                "{} memories, {} edges, {} namespaces",
                stats.total_memories, stats.total_edges, stats.namespaces
            ))
            .with_mime_type("application/json"),
    );
    for ns in namespaces.into_iter().take(32) {
        let live = ns.active + ns.verified + ns.contested;
        out.push(
            Resource::new(
                format!("mindex://namespace/{}/recent", ns.namespace),
                format!("ns:{}", ns.namespace),
            )
            .with_description(format!("{live} live / {} total memories", ns.total_items))
            .with_mime_type("application/json"),
        );
    }
    Ok(out)
}

/// Resolves any `mindex://...` resource URI and attaches appropriate SEP-2549 cache hints.
pub fn read_resource_uri(
    store: &MemoryStore,
    query: &QueryEngine,
    uri: &str,
) -> Result<ReadResourceResult, McpError> {
    if uri == "mindex://stats" {
        let body = serde_json::to_string_pretty(&store.stats())
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(0)
        .with_cache_scope(CacheScope::Private));
    }
    if let Some(rest) = uri.strip_prefix("mindex://memory/") {
        if let Some(id_str) = rest.strip_suffix("/graph") {
            let id = parse_id(id_str)?;
            let details = query
                .get_memories(&[id], true, true, false, None, 2)
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            let Some(detail) = details.into_iter().next() else {
                return Err(McpError::resource_not_found(
                    format!("memory {id} not found"),
                    None,
                ));
            };
            let body = serde_json::to_string_pretty(&detail)
                .map_err(|e| McpError::internal_error(e.to_string(), None))?;
            return Ok(ReadResourceResult::new(vec![
                ResourceContents::text(body, uri).with_mime_type("application/json"),
            ])
            .with_ttl_ms(0)
            .with_cache_scope(CacheScope::Private));
        }

        let id = parse_id(rest)?;
        let Some((item, _)) = store
            .get(id)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?
        else {
            return Err(McpError::resource_not_found(
                format!("memory {id} not found"),
                None,
            ));
        };
        // Strictly immutable payload so the 24-hour SEP-2549 cache TTL never serves stale state.
        let payload = json!({
            "item": item,
        });
        let body = serde_json::to_string_pretty(&payload)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(86_400_000)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(rest) = uri.strip_prefix("mindex://namespace/")
        && let Some(domain) = rest.strip_suffix("/recent")
    {
        let ns =
            Namespace::parse(domain).map_err(|e| McpError::invalid_params(e.to_string(), None))?;
        let res = query
            .query(MemoryQuery {
                namespace: Some(ns),
                include_sub_namespaces: true,
                status_filter: StatusFilter::ActiveOnly,
                associate_depth: 0,
                detail: DetailLevel::Hybrid,
                limit: 20,
                max_tokens: Some(3000),
                ..Default::default()
            })
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        let body = serde_json::to_string_pretty(&res)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(0)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(session_id) = uri.strip_prefix("mindex://session/") {
        if session_id.trim().is_empty() {
            return Err(McpError::invalid_params(
                "session_id must be non-empty",
                None,
            ));
        }
        let res = query
            .query(MemoryQuery {
                reference: Some(RefQuery {
                    kind: Some(RefTarget::KIND_SESSION),
                    value: session_id.trim().to_owned(),
                    match_mode: RefMatchMode::Exact,
                }),
                status_filter: StatusFilter::IncludeInactive,
                associate_depth: 1,
                detail: DetailLevel::Hybrid,
                limit: 30,
                max_tokens: Some(4000),
                ..Default::default()
            })
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        let body = serde_json::to_string_pretty(&res)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(0)
        .with_cache_scope(CacheScope::Private));
    }

    if let Some(oid_raw) = uri.strip_prefix("mindex://git/") {
        let oid = oid_raw.trim().to_ascii_lowercase();
        if oid.is_empty() {
            return Err(McpError::invalid_params("git oid must be non-empty", None));
        }
        let mut matched_ids = Vec::new();
        if oid.contains(':') {
            matched_ids.extend(
                store
                    .scan_by_reference_with_mode(
                        Some(RefTarget::KIND_GIT_OBJECT),
                        &oid,
                        RefMatchMode::Prefix,
                        30,
                    )
                    .map_err(|e| McpError::internal_error(e.to_string(), None))?,
            );
        } else {
            for kind_prefix in ["commit", "branch", "tag", "diff", "tree", "blob"] {
                let ids = store
                    .scan_by_reference_with_mode(
                        Some(RefTarget::KIND_GIT_OBJECT),
                        &format!("{kind_prefix}:{oid}"),
                        RefMatchMode::Prefix,
                        30,
                    )
                    .map_err(|e| McpError::internal_error(e.to_string(), None))?;
                for id in ids {
                    if !matched_ids.contains(&id) {
                        matched_ids.push(id);
                    }
                }
            }
        }
        matched_ids.sort_by_key(|id| std::cmp::Reverse(*id));
        matched_ids.truncate(30);
        let memories = query
            .get_memories(&matched_ids, true, false, false, None, 1)
            .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        let body = serde_json::to_string_pretty(&json!({
            "oid": oid,
            "count": memories.len(),
            "memories": memories,
        }))
        .map_err(|e| McpError::internal_error(e.to_string(), None))?;
        return Ok(ReadResourceResult::new(vec![
            ResourceContents::text(body, uri).with_mime_type("application/json"),
        ])
        .with_ttl_ms(0)
        .with_cache_scope(CacheScope::Private));
    }

    Err(McpError::resource_not_found(
        format!("unsupported mindex resource URI: {uri}"),
        None,
    ))
}

fn parse_id(raw: &str) -> Result<MemoryId, McpError> {
    MemoryId::from_str(raw.trim())
        .map_err(|_| McpError::invalid_params(format!("invalid memory id in URI: {raw}"), None))
}
