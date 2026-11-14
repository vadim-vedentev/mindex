use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, EffectiveState, GitObjKind, MemoryDraft, MemoryKind,
    Namespace, RefTarget, RelationDraft,
};
use mindex_query::{
    ContextRequest, DetailLevel, MemoryQuery, QueryEngine, RefQuery, StatusFilter, parse_date_bound,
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
