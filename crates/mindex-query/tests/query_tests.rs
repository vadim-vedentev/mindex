use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, EffectiveState, GitObjKind, MemoryDraft, MemoryKind,
    Namespace, RefTarget, RelationDraft,
};
use mindex_query::{
    ContextRequest, DetailLevel, MemoryQuery, QueryEngine, QueryError, RefMatchMode, RefQuery,
    StatusFilter, parse_date_bound,
};
use mindex_store::{MemoryStore, StoreConfig};
use std::error::Error;
use std::sync::Arc;
use tempfile::TempDir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spreading_activation_and_shared_reference_bridges() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));

    // C: underlying crate pitfall
    let c = store
        .remember(MemoryDraft {
            summary: Some("Btree split locks stall under burst writes".to_owned()),
            body: Some("Use lock-free commit ring instead".to_owned()),
            namespace: "engine/wal".to_owned(),
            kind: MemoryKind::Pitfall,
            tags: vec!["concurrency".to_owned()],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        })
        .await?;

    // B: architectural decision caused by C
    let b = store
        .remember(MemoryDraft {
            summary: Some("Adopt SurrealKV commit ring".to_owned()),
            body: Some("Avoids global mutex contention".to_owned()),
            namespace: "engine/kv".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["kv".to_owned()],
            references: vec![RefTarget::GitObject {
                repo: None,
                kind: GitObjKind::Commit,
                oid: "c0ffee1234".to_owned(),
                path: None,
            }],
            source: CaptureSource::default(),
            relations: vec![RelationDraft {
                target_id: c.item.id,
                kind: EdgeKind::CausedBy,
                rationale: None,
            }],
        })
        .await?;

    // A: symptom / observation pointing to B
    let a = store
        .remember(MemoryDraft {
            summary: Some("Benchmark throughput scales cleanly on 8 cores".to_owned()),
            body: Some("Measured zero lock stalls".to_owned()),
            namespace: "bench".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![RelationDraft {
                target_id: b.item.id,
                kind: EdgeKind::DependsOn,
                rationale: None,
            }],
        })
        .await?;

    // D: unrelated keyword text, shares commit c0ffee1234 with B
    let d = store
        .remember(MemoryDraft {
            summary: Some("Pinned Cargo dependency versions for release".to_owned()),
            body: None,
            namespace: "release".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![RefTarget::GitObject {
                repo: None,
                kind: GitObjKind::Commit,
                oid: "c0ffee1234".to_owned(),
                path: None,
            }],
            source: CaptureSource::default(),
            relations: vec![],
        })
        .await?;

    store.flush().await?;

    // ID-seeded 2-hop query from A should activate B (1-hop), C (2-hop), and D (2-hop via shared git commit on B).
    let res = engine.query(MemoryQuery {
        seed_id: Some(a.item.id),
        associate_depth: 2,
        limit: 10,
        ..MemoryQuery::default()
    })?;

    let hit_ids: Vec<_> = res.hits.iter().map(|h| h.card.id).collect();
    assert!(hit_ids.contains(&a.item.id));
    assert!(hit_ids.contains(&b.item.id));
    assert!(hit_ids.contains(&c.item.id));
    assert!(hit_ids.contains(&d.item.id));

    let d_hit = res.hits.iter().find(|h| h.card.id == d.item.id);
    assert!(
        d_hit.is_some_and(|h| h
            .association_reasons
            .iter()
            .any(|r| r.contains("shared ref"))),
        "expected shared ref reason on D"
    );

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn supersession_resolution_time_travel_and_token_budget() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));

    let old_cfg = store
        .remember(MemoryDraft {
            summary: Some("HTTP server listens on port 3000 by default".to_owned()),
            body: Some("Legacy local port config for mindex daemon".to_owned()),
            namespace: "config/http".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["http".to_owned()],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        })
        .await?;

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let between_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let new_cfg = store
        .remember(MemoryDraft {
            summary: Some("Bind Streamable HTTP server on loopback 8742".to_owned()),
            body: Some("Updated canonical port and host allowlist policy".to_owned()),
            namespace: "config/http".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["http".to_owned()],
            references: vec![],
            source: CaptureSource {
                agent: Some("agent".to_owned()),
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![RelationDraft {
                target_id: old_cfg.item.id,
                kind: EdgeKind::Supersedes,
                rationale: Some("port standardized".to_owned()),
            }],
        })
        .await?;

    store.flush().await?;

    // Querying old keyword "3000" with follow_supersedes=true should return new_cfg instead of stale old_cfg!
    let live_res = engine.query(MemoryQuery {
        query: Some("port 3000".to_owned()),
        follow_supersedes: true,
        ..MemoryQuery::default()
    })?;
    assert_eq!(live_res.hits.len(), 1);
    assert_eq!(live_res.hits[0].card.id, new_cfg.item.id);
    assert_eq!(live_res.hits[0].supersedes_matched, vec![old_cfg.item.id]);

    // Time-travel before new_cfg was created returns old_cfg as Active.
    let historical = engine.query(MemoryQuery {
        query: Some("port 3000".to_owned()),
        as_of_ms: Some(between_ms),
        ..MemoryQuery::default()
    })?;
    assert_eq!(historical.hits.len(), 1);
    assert_eq!(historical.hits[0].card.id, old_cfg.item.id);
    assert_eq!(
        historical.hits[0].card.effective_state,
        EffectiveState::Active
    );

    // Token-budget packing test
    for idx in 0..8 {
        store
            .remember(MemoryDraft {
                summary: Some(format!(
                    "Packing test card number {idx} with extra summary words"
                )),
                body: Some(
                    "Detailed body content that should only load when detail=Full".to_owned(),
                ),
                namespace: "pack".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec!["pack".to_owned()],
                references: vec![],
                source: CaptureSource {
                    agent: None,
                    session_id: None,
                    mode: CaptureMode::Explicit,
                },
                relations: vec![],
            })
            .await?;
    }
    store.flush().await?;

    let budgeted = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("pack")?),
        detail: DetailLevel::Full,
        limit: 10,
        max_tokens: Some(180),
        ..MemoryQuery::default()
    })?;
    assert!(budgeted.truncated);
    assert!(budgeted.hits.len() < 8);
    assert!(budgeted.estimated_tokens <= 180 || budgeted.hits.len() == 1);

    // Relative date parser check
    assert!(parse_date_bound("-7d", false)? < chrono::Utc::now().timestamp_millis() as u64);
    assert!(parse_date_bound("2026-11-14", false)? < parse_date_bound("2026-11-14", true)?);

    // Pure reference filter + context bundle check
    let ref_only = engine.query(MemoryQuery {
        reference: Some(RefQuery {
            kind: None,
            value: "c0ffee".to_owned(),
            match_mode: RefMatchMode::Contains,
        }),
        status_filter: StatusFilter::IncludeInactive,
        ..MemoryQuery::default()
    })?;
    assert!(ref_only.hits.is_empty()); // None in this store had c0ffee

    let ctx = engine.context_bundle(ContextRequest {
        namespace: Some(Namespace::parse("config")?),
        task_hint: Some("HTTP loopback".to_owned()),
        max_tokens: 800,
        ..ContextRequest::default()
    })?;
    assert!(!ctx.hits.is_empty());

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lexical_reference_conjunction_tag_pushdown_and_seed_filter_enforcement()
-> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));

    let explicit = || CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Match: postgres + src/db.rs + tag "sql"
    let match_item = store
        .remember(MemoryDraft {
            summary: Some("Postgres connection pool sizing".to_owned()),
            body: Some("Tune max_connections in pg pool".to_owned()),
            namespace: "app/db".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["sql".to_owned()],
            references: vec![RefTarget::FileSpan {
                path: "src/db.rs".to_owned(),
                line_start: Some(1),
                line_end: Some(20),
            }],
            source: explicit(),
            relations: vec![],
        })
        .await?;

    // Non-matching lexical text sharing src/db.rs
    let ref_only_item = store
        .remember(MemoryDraft {
            summary: Some("Refactor module formatting".to_owned()),
            body: Some("Run rustfmt on db helpers".to_owned()),
            namespace: "app/db".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec!["fmt".to_owned()],
            references: vec![RefTarget::FileSpan {
                path: "src/db.rs".to_owned(),
                line_start: Some(50),
                line_end: Some(60),
            }],
            source: explicit(),
            relations: vec![],
        })
        .await?;

    // Sibling item in different namespace linked to match_item, must be excluded when namespace/tag filtered
    let foreign_neighbor = store
        .remember(MemoryDraft {
            summary: Some("Other subsystem styling notes".to_owned()),
            body: Some("Unrelated CSS theme constants".to_owned()),
            namespace: "other/ui".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec!["ui".to_owned()],
            references: vec![],
            source: explicit(),
            relations: vec![RelationDraft {
                target_id: match_item.item.id,
                kind: EdgeKind::RelatesTo,
                rationale: None,
            }],
        })
        .await?;

    // Same namespace neighbor matching filters
    let local_neighbor = store
        .remember(MemoryDraft {
            summary: Some("Prepared statement cache invariant".to_owned()),
            body: Some("Reuse parameterized statements".to_owned()),
            namespace: "app/db".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["sql".to_owned()],
            references: vec![],
            source: explicit(),
            relations: vec![RelationDraft {
                target_id: match_item.item.id,
                kind: EdgeKind::DependsOn,
                rationale: None,
            }],
        })
        .await?;

    // Noise items with "postgres" keyword but WITHOUT "sql" tag to exercise lexical tag pushdown.
    for i in 0..80 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Postgres noisy metric sample {i}")),
                body: Some("postgres postgres postgres".to_owned()),
                namespace: "app/noise".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec!["noise".to_owned()],
                references: vec![],
                source: explicit(),
                relations: vec![],
            })
            .await?;
    }

    store.flush().await?;

    // query + reference must NOT include ref_only_item.
    let conj = engine.query(MemoryQuery {
        query: Some("postgres".to_owned()),
        reference: Some(RefQuery {
            kind: Some(RefTarget::KIND_FILE_SPAN),
            value: "src/db.rs".to_owned(),
            match_mode: RefMatchMode::Contains,
        }),
        associate_depth: 0,
        limit: 10,
        ..MemoryQuery::default()
    })?;
    let conj_ids: Vec<_> = conj.hits.iter().map(|h| h.card.id).collect();
    assert_eq!(conj_ids, vec![match_item.item.id]);
    assert!(!conj_ids.contains(&ref_only_item.item.id));

    // Lexical search with tag pushdown still finds match_item even behind 80 higher-TF noisy items.
    let tag_lex = engine.query(MemoryQuery {
        query: Some("postgres".to_owned()),
        tags: vec!["sql".to_owned()],
        associate_depth: 0,
        limit: 10,
        ..MemoryQuery::default()
    })?;
    assert!(tag_lex.hits.iter().any(|h| h.card.id == match_item.item.id));

    // seed_id query with explicit namespace & tags enforces filters on neighbors.
    let seeded = engine.query(MemoryQuery {
        seed_id: Some(match_item.item.id),
        namespace: Some(Namespace::parse("app/db")?),
        tags: vec!["sql".to_owned()],
        associate_depth: 1,
        limit: 10,
        ..MemoryQuery::default()
    })?;
    let seeded_ids: Vec<_> = seeded.hits.iter().map(|h| h.card.id).collect();
    assert!(seeded_ids.contains(&match_item.item.id));
    assert!(seeded_ids.contains(&local_neighbor.item.id));
    assert!(!seeded_ids.contains(&foreign_neighbor.item.id));

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_pagination_full_edges_dag_history_and_context_bundle() -> Result<(), Box<dyn Error>>
{
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));

    let explicit = || CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Create 7 items for pagination + edges on first item.
    let mut created = Vec::new();
    for i in 0..7 {
        let out = store
            .remember(MemoryDraft {
                summary: Some(format!("Paginated memory entry #{i}")),
                body: Some(format!("Full detail body #{i}")),
                namespace: "paginate".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec!["page".to_owned()],
                references: vec![RefTarget::FileSpan {
                    path: "shared/file.rs".to_owned(),
                    line_start: None,
                    line_end: None,
                }],
                source: explicit(),
                relations: vec![],
            })
            .await?;
        created.push(out.item.id);
    }

    // Link last item to both created[0] and created[1] via Merges & Supersedes (multi-edge DAG history)
    let _ = store
        .link(created[6], created[0], EdgeKind::Supersedes, None, None)
        .await?;
    let _ = store
        .link(created[6], created[1], EdgeKind::Merges, None, None)
        .await?;

    // Check max_tokens = Some(0)
    let zero_budget = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("paginate")?),
        max_tokens: Some(0),
        ..MemoryQuery::default()
    })?;
    assert!(zero_budget.hits.is_empty());
    assert!(zero_budget.truncated);
    assert!(zero_budget.next_cursor.is_none());

    // Full detail populates card.edges on linked nodes across IncludeInactive pages (7 items: 3 + 3 + 1).
    let i1 = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("paginate")?),
        status_filter: StatusFilter::IncludeInactive,
        detail: DetailLevel::Full,
        limit: 3,
        max_tokens: None,
        ..MemoryQuery::default()
    })?;
    assert_eq!(i1.hits.len(), 3);
    assert!(i1.truncated);
    assert!(i1.next_cursor.is_some());

    let i2 = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("paginate")?),
        status_filter: StatusFilter::IncludeInactive,
        detail: DetailLevel::Cards,
        limit: 3,
        max_tokens: None,
        cursor: i1.next_cursor.clone(),
        ..MemoryQuery::default()
    })?;
    assert_eq!(i2.hits.len(), 3);
    assert!(i2.truncated);
    assert!(i2.next_cursor.is_some());
    assert!(
        i2.hits
            .iter()
            .all(|h| h.card.body.is_none() && h.card.edges.is_empty())
    );

    let i3 = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("paginate")?),
        status_filter: StatusFilter::IncludeInactive,
        detail: DetailLevel::Full,
        limit: 3,
        max_tokens: None,
        cursor: i2.next_cursor.clone(),
        ..MemoryQuery::default()
    })?;
    assert_eq!(i3.hits.len(), 1);
    assert!(!i3.truncated);
    assert!(i3.next_cursor.is_none());

    let mut uniq = std::collections::HashSet::new();
    let mut found_hit6_edges = false;
    for h in i1.hits.iter().chain(&i2.hits).chain(&i3.hits) {
        assert!(uniq.insert(h.card.id));
        if h.card.id == created[6] && !h.card.edges.is_empty() {
            assert_eq!(h.card.edges.len(), 2);
            found_hit6_edges = true;
        }
    }
    assert_eq!(uniq.len(), 7);
    assert!(found_hit6_edges);

    // Invalid cursor returns structured error.
    let bad_cur = engine.query(MemoryQuery {
        cursor: Some("not-a-valid-cursor".to_owned()),
        ..MemoryQuery::default()
    });
    assert!(matches!(bad_cur, Err(QueryError::InvalidCursor(_))));

    // DAG supersession history captures both Supersedes and Merges ancestors.
    let details = engine.get_memories(&[created[6]], true, true, false, None, 0)?;
    assert_eq!(details.len(), 1);
    assert!(details[0].history_chain.contains(&created[6]));
    assert!(details[0].history_chain.contains(&created[0]));
    assert!(details[0].history_chain.contains(&created[1]));

    // Context bundle scopes active_files to requested namespace!
    let scoped = store
        .remember(MemoryDraft {
            summary: Some("Scoped open task in ns_ctx".to_owned()),
            body: None,
            namespace: "ns_ctx".to_owned(),
            kind: MemoryKind::Task,
            tags: vec![],
            references: vec![RefTarget::FileSpan {
                path: "shared/file.rs".to_owned(),
                line_start: None,
                line_end: None,
            }],
            source: explicit(),
            relations: vec![],
        })
        .await?;
    let ctx = engine.context_bundle(ContextRequest {
        namespace: Some(Namespace::parse("ns_ctx")?),
        active_files: vec!["shared/file.rs".to_owned()],
        max_tokens: 1800,
        ..ContextRequest::default()
    })?;
    assert!(ctx.hits.iter().any(|h| h.card.id == scoped.item.id));
    assert!(
        ctx.hits
            .iter()
            .all(|h| h.card.namespace.as_str() == "ns_ctx")
    );

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_with_reference_overflow_scores_tags_and_refs_via_boosts()
-> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));
    let explicit = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Anchor target items on `src/canary_overflow.rs`: one matches `camel` only via tokenized tag
    // (`BOOST_TAGS = 2.0`), one matches `camel` only via tokenized extra reference (`BOOST_REFS = 1.5`).
    let ref_match = store
        .remember(MemoryDraft {
            summary: Some("Unrelated baseline summary alpha".to_owned()),
            body: Some("Unrelated baseline body".to_owned()),
            namespace: "overflow".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![
                RefTarget::FileSpan {
                    path: "src/canary_overflow.rs".to_owned(),
                    line_start: None,
                    line_end: None,
                },
                RefTarget::Uri {
                    scheme: "crate".to_owned(),
                    value: "camel_helper".to_owned(),
                },
            ],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let tag_match = store
        .remember(MemoryDraft {
            summary: Some("Unrelated baseline summary beta".to_owned()),
            body: Some("Unrelated baseline body".to_owned()),
            namespace: "overflow".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec!["camel_bridge".to_owned()],
            references: vec![RefTarget::FileSpan {
                path: "src/canary_overflow.rs".to_owned(),
                line_start: None,
                line_end: None,
            }],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    // Saturate Tantivy top-1000 lexical hits across all fields with noise NOT anchored to `src/canary_overflow.rs`.
    for chunk_start in (0..1050).step_by(210) {
        let drafts = (chunk_start..chunk_start + 210)
            .map(|i| MemoryDraft {
                summary: Some(format!("camel overload summary {i}")),
                body: Some("camel camel camel camel high frequency noise".to_owned()),
                namespace: "overflow".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec!["camel_noise".to_owned()],
                references: vec![RefTarget::Uri {
                    scheme: "crate".to_owned(),
                    value: "camel_noise".to_owned(),
                }],
                source: explicit.clone(),
                relations: vec![],
            })
            .collect();
        store.remember_batch(drafts).await?;
    }
    store.flush().await?;

    let res = engine.query(MemoryQuery {
        query: Some("camel".to_owned()),
        reference: Some(RefQuery {
            kind: Some(RefTarget::KIND_FILE_SPAN),
            value: "src/canary_overflow.rs".to_owned(),
            match_mode: RefMatchMode::Contains,
        }),
        namespace: Some(Namespace::parse("overflow")?),
        associate_depth: 0,
        limit: 10,
        ..MemoryQuery::default()
    })?;

    assert_eq!(res.hits.len(), 2);
    assert_eq!(res.hits[0].card.id, tag_match.item.id);
    assert_eq!(res.hits[1].card.id, ref_match.item.id);
    assert!(res.hits[0].score > res.hits[1].score);

    store.close().await?;
    Ok(())
}

#[test]
fn parse_date_bound_handles_utf8_and_malformed_relative_offsets_without_panicking() {
    for bad in [
        "",
        "   ",
        "-",
        "-d",
        "-7€",
        "-€",
        "-7д",
        "--7d",
        "-+7d",
        "-7x",
        "-999999999999999999999d",
    ] {
        std::assert_matches!(
            parse_date_bound(bad, false),
            Err(QueryError::InvalidDate(_)),
            "expected InvalidDate for {bad:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn as_of_pushdown_prevents_newer_starvation_and_normalizes_file_ref_filters()
-> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));
    let explicit = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Seed one historical item anchored to src/db.rs.
    let old = store
        .remember(MemoryDraft {
            summary: Some("Historical canary_asof_term db pool rule".to_owned()),
            body: Some("Original connection pool sizing before refactor".to_owned()),
            namespace: "asof/test".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["sql".to_owned()],
            references: vec![RefTarget::FileSpan {
                path: "src/db.rs".to_owned(),
                line_start: Some(1),
                line_end: Some(10),
            }],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let cutoff_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    // Flood with 120 newer high-TF items matching the same query term so a non-pushed top-60 lexical
    // scan would completely starve `old`.
    for chunk_start in (0..120).step_by(30) {
        let drafts = (chunk_start..chunk_start + 30)
            .map(|i| MemoryDraft {
                summary: Some(format!(
                    "Newer canary_asof_term canary_asof_term sample {i}"
                )),
                body: Some("canary_asof_term canary_asof_term flood".to_owned()),
                namespace: "asof/test".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec!["sql".to_owned()],
                references: vec![RefTarget::FileSpan {
                    path: "src/db.rs".to_owned(),
                    line_start: Some(20),
                    line_end: Some(30),
                }],
                source: explicit.clone(),
                relations: vec![],
            })
            .collect();
        store.remember_batch(drafts).await?;
    }
    let future_neighbor = store
        .remember(MemoryDraft {
            summary: Some("Future unreferenced neighbor".to_owned()),
            body: Some("Linked to old without src/db.rs reference".to_owned()),
            namespace: "asof/test".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec!["sql".to_owned()],
            references: vec![],
            source: explicit.clone(),
            relations: vec![RelationDraft {
                target_id: old.item.id,
                kind: EdgeKind::RelatesTo,
                rationale: None,
            }],
        })
        .await?;
    store.flush().await?;

    // Historical as_of query must still recover `old` despite 120 newer higher-TF matches.
    let hist = engine.query(MemoryQuery {
        query: Some("canary_asof_term".to_owned()),
        namespace: Some(Namespace::parse("asof/test")?),
        as_of_ms: Some(cutoff_ms),
        associate_depth: 0,
        limit: 5,
        ..MemoryQuery::default()
    })?;
    assert_eq!(hist.hits.len(), 1);
    assert_eq!(hist.hits[0].card.id, old.item.id);

    // Future seed_id queried at cutoff_ms must NOT leak past shared-ref peers.
    let future_seed = engine.query(MemoryQuery {
        seed_id: Some(future_neighbor.item.id),
        as_of_ms: Some(cutoff_ms),
        associate_depth: 2,
        limit: 10,
        ..MemoryQuery::default()
    })?;
    assert!(future_seed.hits.is_empty());

    // Unnormalized FileSpan query + blank tag + associate_depth=1 still finds `old` as top hit,
    // may activate peers sharing `src/db.rs`, and excludes `future_neighbor` (no `src/db.rs` ref).
    let ref_norm = engine.query(MemoryQuery {
        query: Some("Historical".to_owned()),
        reference: Some(RefQuery {
            kind: Some(RefTarget::KIND_FILE_SPAN),
            value: "./src/../src/db.rs".to_owned(),
            match_mode: RefMatchMode::Contains,
        }),
        tags: vec!["   ".to_owned(), "sql".to_owned()],
        associate_depth: 1,
        limit: 10,
        ..MemoryQuery::default()
    })?;
    assert!(!ref_norm.hits.is_empty());
    assert_eq!(ref_norm.hits[0].card.id, old.item.id);
    assert!(
        !ref_norm
            .hits
            .iter()
            .any(|h| h.card.id == future_neighbor.item.id),
        "neighbor without requested FileSpan reference must be filtered out"
    );

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_bundle_exact_ref_isolation_and_chunked_full_detail_fetch()
-> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));
    let explicit = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Exact session/branch/file items vs substring-colliding items (`s1` vs `s10`, `main` vs `maintenance`, `src/lib.rs` vs `other/src/lib.rs.bak`).
    let exact_hit = store
        .remember(MemoryDraft {
            summary: Some("Exact session/branch/file target".to_owned()),
            body: Some("Exact match body".to_owned()),
            namespace: "ctx/exact".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![
                RefTarget::Session {
                    agent: None,
                    session_id: "s1".to_owned(),
                    step: None,
                },
                RefTarget::GitObject {
                    repo: None,
                    kind: GitObjKind::Branch,
                    oid: "main".to_owned(),
                    path: None,
                },
                RefTarget::FileSpan {
                    path: "src/lib.rs".to_owned(),
                    line_start: Some(1),
                    line_end: Some(10),
                },
            ],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let colliding_hit = store
        .remember(MemoryDraft {
            summary: Some("Substring-colliding distractor".to_owned()),
            body: Some("Must NOT match exact context bundle probes".to_owned()),
            namespace: "ctx/other".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![
                RefTarget::Session {
                    agent: None,
                    session_id: "s10".to_owned(),
                    step: None,
                },
                RefTarget::GitObject {
                    repo: None,
                    kind: GitObjKind::Branch,
                    oid: "maintenance".to_owned(),
                    path: None,
                },
                RefTarget::FileSpan {
                    path: "other/src/lib.rs.bak".to_owned(),
                    line_start: Some(1),
                    line_end: Some(10),
                },
            ],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let ctx = engine.context_bundle(ContextRequest {
        namespace: None,
        session_id: Some("s1".to_owned()),
        git_branch: Some("main".to_owned()),
        active_files: vec!["src/lib.rs".to_owned()],
        task_hint: None,
        max_tokens: 1800,
        ..ContextRequest::default()
    })?;
    let ctx_ids: Vec<_> = ctx.hits.iter().map(|h| h.card.id).collect();
    assert_eq!(ctx_ids, vec![exact_hit.item.id]);
    assert!(!ctx_ids.contains(&colliding_hit.item.id));

    // Seed 20 items to span multiple FULL_FETCH_CHUNK=8 batches for DetailLevel::Full.
    for i in 0..20 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Chunked full fetch entry #{i}")),
                body: Some(format!(
                    "Body detail for chunked fetch #{i}: {}",
                    "z".repeat(120)
                )),
                namespace: "chunk/full".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec![],
                references: vec![],
                source: explicit.clone(),
                relations: vec![],
            })
            .await?;
    }

    let all_full = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("chunk/full")?),
        detail: DetailLevel::Full,
        associate_depth: 0,
        limit: 20,
        max_tokens: None,
        ..MemoryQuery::default()
    })?;
    assert_eq!(all_full.hits.len(), 20);
    assert!(all_full.hits.iter().all(|h| h.card.body.is_some()));

    let budgeted_full = engine.query(MemoryQuery {
        namespace: Some(Namespace::parse("chunk/full")?),
        detail: DetailLevel::Full,
        associate_depth: 0,
        limit: 20,
        max_tokens: Some(300),
        ..MemoryQuery::default()
    })?;
    assert!(budgeted_full.truncated);
    assert!(budgeted_full.hits.len() < 8);
    assert!(budgeted_full.hits.iter().all(|h| h.card.body.is_some()));

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layered_scopes_ancestors_persisted_rules_scoped_activation_and_qualifiers()
-> Result<(), Box<dyn Error>> {
    use mindex_core::ScopeRuleAction;

    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);
    let engine = QueryEngine::new(Arc::clone(&store));
    let explicit = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // Persist global rule: all `repo` namespaces inherit `user/preferences`.
    store
        .set_scope_rule(
            Namespace::parse("repo")?,
            Namespace::parse("user/preferences")?,
            ScopeRuleAction::Inherit,
            None,
            Some("Repos inherit user preferences".to_owned()),
        )
        .await?;

    let user_pref = store
        .remember(MemoryDraft {
            summary: Some("Use deterministic retry backoff discipline".to_owned()),
            body: Some("Global user engineering preference for retry backoff".to_owned()),
            namespace: "user/preferences".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["backoff".to_owned()],
            references: vec![],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let repo_root = store
        .remember(MemoryDraft {
            summary: Some("Mindex invariant: retry backoff never stalls readers".to_owned()),
            body: Some("Repo-wide invariant for retry backoff".to_owned()),
            namespace: "repo/mindex".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["backoff".to_owned()],
            references: vec![],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let storage_item = store
        .remember(MemoryDraft {
            summary: Some("Storage FTS retry backoff uses capped exponential delay".to_owned()),
            body: Some("FTS batcher retry backoff implementation".to_owned()),
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec!["backoff".to_owned()],
            references: vec![
                RefTarget::FileSpan {
                    path: "Cargo.toml".to_owned(),
                    line_start: None,
                    line_end: None,
                },
                RefTarget::GitObject {
                    repo: Some("mindex".to_owned()),
                    kind: GitObjKind::Branch,
                    oid: "main".to_owned(),
                    path: None,
                },
            ],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let storage_hop2 = store
        .remember(MemoryDraft {
            summary: Some(
                "Secondary storage note disconnected except via foreign bridge".to_owned(),
            ),
            body: Some("Unrelated lexical tokens xyzzy".to_owned()),
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;

    let foreign_bridge = store
        .remember(MemoryDraft {
            summary: Some("Foreign repo bridge about retry backoff".to_owned()),
            body: Some("Belongs to repo/other".to_owned()),
            namespace: "repo/other".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec!["backoff".to_owned()],
            references: vec![],
            source: explicit.clone(),
            relations: vec![
                RelationDraft {
                    target_id: storage_item.item.id,
                    kind: EdgeKind::RelatesTo,
                    rationale: None,
                },
                RelationDraft {
                    target_id: storage_hop2.item.id,
                    kind: EdgeKind::RelatesTo,
                    rationale: None,
                },
            ],
        })
        .await?;

    // Add live and retracted `EdgeKind::Scopes` qualifiers targeting `storage_item`.
    let live_scope_src = store
        .remember(MemoryDraft {
            summary: Some("Applies only on Linux x86_64".to_owned()),
            body: None,
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: explicit.clone(),
            relations: vec![RelationDraft {
                target_id: storage_item.item.id,
                kind: EdgeKind::Scopes,
                rationale: Some("Only when FTS batcher is active".to_owned()),
            }],
        })
        .await?;
    let retracted_scope_src = store
        .remember(MemoryDraft {
            summary: Some("Obsolete scope qualifier".to_owned()),
            body: None,
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: explicit.clone(),
            relations: vec![RelationDraft {
                target_id: storage_item.item.id,
                kind: EdgeKind::Scopes,
                rationale: Some("Obsolete qualifier must not appear".to_owned()),
            }],
        })
        .await?;
    let _retract_anchor = store
        .remember(MemoryDraft {
            summary: Some("Retract obsolete qualifier".to_owned()),
            body: None,
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: explicit.clone(),
            relations: vec![RelationDraft {
                target_id: retracted_scope_src.item.id,
                kind: EdgeKind::Retracts,
                rationale: None,
            }],
        })
        .await?;

    // Flood 15 foreign items on `Cargo.toml` and `branch:main` to verify zero context starvation.
    for i in 0..15 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Foreign Cargo.toml and main note #{i}")),
                body: None,
                namespace: "repo/other".to_owned(),
                kind: MemoryKind::Decision,
                tags: vec![],
                references: vec![
                    RefTarget::FileSpan {
                        path: "Cargo.toml".to_owned(),
                        line_start: None,
                        line_end: None,
                    },
                    RefTarget::GitObject {
                        repo: Some("other".to_owned()),
                        kind: GitObjKind::Branch,
                        oid: "main".to_owned(),
                        path: None,
                    },
                ],
                source: explicit.clone(),
                relations: vec![],
            })
            .await?;
    }
    store.flush().await?;

    // 1. Layered query with include_ancestors + persisted scope rules ranks primary > ancestor/inherited,
    // excludes repo/other, and surfaces live `scope_qualifiers`.
    let layered = engine.query(MemoryQuery {
        query: Some("retry backoff".to_owned()),
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        include_ancestors: true,
        use_scope_rules: true,
        associate_depth: 0,
        ..MemoryQuery::default()
    })?;
    let layered_ids: Vec<_> = layered.hits.iter().map(|h| h.card.id).collect();
    assert!(layered_ids.contains(&storage_item.item.id));
    assert!(layered_ids.contains(&repo_root.item.id));
    assert!(layered_ids.contains(&user_pref.item.id));
    assert!(!layered_ids.contains(&foreign_bridge.item.id));
    assert_eq!(
        layered.hits[0].card.id, storage_item.item.id,
        "primary scope item should outrank ancestor/inherited scopes via specificity_weight"
    );
    assert_eq!(
        layered.hits[0].card.scope_qualifiers,
        vec!["Only when FTS batcher is active".to_owned()]
    );

    // 2. Disabling scope rules and ancestors restricts strictly to `repo/mindex/storage`;
    // explicit `fallback_namespaces` selectively re-includes `user/preferences`.
    let strict_only = engine.query(MemoryQuery {
        query: Some("retry backoff".to_owned()),
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        include_ancestors: false,
        use_scope_rules: false,
        associate_depth: 0,
        ..MemoryQuery::default()
    })?;
    let strict_ids: Vec<_> = strict_only.hits.iter().map(|h| h.card.id).collect();
    assert_eq!(strict_ids, vec![storage_item.item.id]);

    let explicit_fb = engine.query(MemoryQuery {
        query: Some("retry backoff".to_owned()),
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        include_ancestors: false,
        use_scope_rules: false,
        fallback_namespaces: vec![Namespace::parse("user/preferences")?],
        associate_depth: 0,
        ..MemoryQuery::default()
    })?;
    let fb_ids: Vec<_> = explicit_fb.hits.iter().map(|h| h.card.id).collect();
    assert!(fb_ids.contains(&storage_item.item.id));
    assert!(fb_ids.contains(&user_pref.item.id));
    assert!(!fb_ids.contains(&repo_root.item.id));

    // 3. Stage 2 scoped spreading activation blocks hop-2 bounce-back and foreign ID leakage
    // unless `allow_cross_scope_activation = true`.
    let scoped_act = engine.query(MemoryQuery {
        seed_id: Some(storage_item.item.id),
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        include_ancestors: false,
        use_scope_rules: false,
        allow_cross_scope_activation: false,
        associate_depth: 2,
        ..MemoryQuery::default()
    })?;
    let scoped_act_ids: Vec<_> = scoped_act.hits.iter().map(|h| h.card.id).collect();
    assert!(!scoped_act_ids.contains(&storage_hop2.item.id));
    assert!(
        scoped_act.hits.iter().all(|h| {
            h.association_reasons
                .iter()
                .all(|r| !r.contains(&foreign_bridge.item.id.to_string()))
        }),
        "foreign MemoryId must not leak into association_reasons"
    );

    let cross_act = engine.query(MemoryQuery {
        seed_id: Some(storage_item.item.id),
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        include_ancestors: false,
        use_scope_rules: false,
        allow_cross_scope_activation: true,
        associate_depth: 2,
        ..MemoryQuery::default()
    })?;
    assert!(
        cross_act
            .hits
            .iter()
            .any(|h| h.card.id == storage_hop2.item.id),
        "opt-in cross-scope activation should traverse hop-2 bridge"
    );

    // 4. `context_bundle` inherits ancestor `repo/mindex` + persisted `user/preferences`,
    // and is NOT starved on `Cargo.toml` / `branch:main` by 15 foreign items.
    let ctx = engine.context_bundle(ContextRequest {
        namespace: Some(Namespace::parse("repo/mindex/storage")?),
        active_files: vec!["Cargo.toml".to_owned()],
        git_branch: Some("main".to_owned()),
        task_hint: Some("retry backoff".to_owned()),
        max_tokens: 2400,
        ..ContextRequest::default()
    })?;
    let ctx_ids: Vec<_> = ctx.hits.iter().map(|h| h.card.id).collect();
    assert!(ctx_ids.contains(&storage_item.item.id));
    assert!(ctx_ids.contains(&repo_root.item.id));
    assert!(ctx_ids.contains(&user_pref.item.id));
    assert!(
        ctx.hits
            .iter()
            .all(|h| h.card.namespace.as_str() != "repo/other")
    );
    let storage_ctx_hit = ctx
        .hits
        .iter()
        .find(|h| h.card.id == storage_item.item.id)
        .ok_or("storage_item missing from context bundle")?;
    assert!(
        storage_ctx_hit
            .association_reasons
            .iter()
            .any(|r| r == "active_file:Cargo.toml")
    );
    assert!(
        storage_ctx_hit
            .association_reasons
            .iter()
            .any(|r| r == "branch:main")
    );

    // 5. `get_memories` surfaces `scope_qualifiers` and isolates neighbors by default.
    let details_scoped =
        engine.get_memories(&[storage_item.item.id], true, false, false, None, 1)?;
    assert_eq!(details_scoped.len(), 1);
    assert_eq!(
        details_scoped[0].scope_qualifiers,
        vec!["Only when FTS batcher is active".to_owned()]
    );
    assert!(
        details_scoped[0]
            .neighbors
            .iter()
            .any(|n| n.card.id == live_scope_src.item.id)
    );
    assert!(
        !details_scoped[0]
            .neighbors
            .iter()
            .any(|n| n.card.id == foreign_bridge.item.id),
        "default get_memories neighbors must not leak foreign repo"
    );

    let details_cross = engine.get_memories_with_options(
        &[storage_item.item.id],
        true,
        false,
        false,
        None,
        1,
        true,
    )?;
    assert!(
        details_cross[0]
            .neighbors
            .iter()
            .any(|n| n.card.id == foreign_bridge.item.id)
    );

    store.close().await?;
    Ok(())
}
