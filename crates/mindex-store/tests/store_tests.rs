use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, EffectiveState, GitObjKind, MemoryDraft, MemoryKind,
    Namespace, RefTarget,
};
use mindex_store::{MemoryStore, StoreConfig};
use std::error::Error;
use std::sync::Arc;
use tempfile::TempDir;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_your_writes_and_tantivy_flush() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    let outcome = store
        .remember(MemoryDraft {
            summary: Some("Tokenize snake_case and CamelCase identifiers".to_owned()),
            body: Some(
                "Use CodeIdentTokenizer so TreeBuilder matches tree and builder.".to_owned(),
            ),
            namespace: "repo/mindex/fts".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["tantivy".to_owned(), "search".to_owned()],
            references: vec![RefTarget::FileSpan {
                path: "crates/mindex-store/src/fts.rs".to_owned(),
                line_start: Some(1),
                line_end: Some(40),
            }],
            source: CaptureSource {
                agent: Some("tester".to_owned()),
                session_id: Some("sess-1".to_owned()),
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;

    // Immediate read-your-writes BEFORE Tantivy background commit runs.
    let immediate = store.search_lexical("TreeBuilder", None, true, None, None, None, 10)?;
    assert!(
        immediate.iter().any(|(id, _)| *id == outcome.item.id),
        "expected HotDeltaBuffer to serve immediate lexical match"
    );

    // Sub-token query after Tantivy flush.
    store.flush().await?;
    let flushed = store.search_lexical(
        "builder",
        Some(&Namespace::parse("repo/mindex")?),
        true,
        Some(&[MemoryKind::Decision]),
        None,
        None,
        10,
    )?;
    assert!(flushed.iter().any(|(id, _)| *id == outcome.item.id));

    // Exact non-matching sibling namespace should exclude.
    let wrong_ns = store.search_lexical(
        "builder",
        Some(&Namespace::parse("repo/mindex2")?),
        true,
        None,
        None,
        None,
        10,
    )?;
    assert!(wrong_ns.is_empty());

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn parallel_non_blocking_writes_and_reads() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);

    let mut writers = Vec::new();
    for worker in 0..16_usize {
        let s = Arc::clone(&store);
        writers.push(tokio::spawn(async move {
            let mut ids = Vec::with_capacity(10);
            for seq in 0..10_usize {
                let res = s
                    .remember(MemoryDraft {
                        summary: Some(format!("worker {worker} memory item {seq}")),
                        body: Some(format!("parallel commit ring payload w{worker}-s{seq}")),
                        namespace: format!("bench/worker/{}", worker % 4),
                        kind: MemoryKind::Observation,
                        tags: vec![format!("w{worker}")],
                        references: vec![RefTarget::Session {
                            agent: Some("bench".to_owned()),
                            session_id: format!("sess-{worker}"),
                            step: Some(seq as u64),
                        }],
                        source: CaptureSource {
                            agent: Some("bench".to_owned()),
                            session_id: Some(format!("sess-{worker}")),
                            mode: CaptureMode::Explicit,
                        },
                        relations: vec![],
                    })
                    .await?;
                ids.push(res.item.id);
            }
            Ok::<Vec<_>, mindex_store::StoreError>(ids)
        }));
    }

    // Concurrent readers running while writers are active.
    let mut readers = Vec::new();
    for _ in 0..8_usize {
        let s = Arc::clone(&store);
        readers.push(tokio::spawn(async move {
            for _ in 0..20_usize {
                let _ = s.search_lexical("parallel", None, true, None, None, None, 20)?;
                let _ = s.scan_by_date(None, None, 20)?;
                tokio::task::yield_now().await;
            }
            Ok::<(), mindex_store::StoreError>(())
        }));
    }

    let mut total_written = 0_usize;
    for w in writers {
        total_written += w.await??.len();
    }
    for r in readers {
        r.await??;
    }

    assert_eq!(total_written, 160);
    assert_eq!(store.stats().total_memories, 160);

    store.flush().await?;
    let all_hits = store.search_lexical("parallel", None, true, None, None, None, 200)?;
    assert_eq!(all_hits.len(), 160);

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn references_links_dedup_recovery_and_jsonl() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    let first = store
        .remember(MemoryDraft {
            summary: Some("Initial auth flow uses HS256".to_owned()),
            body: Some("Legacy JWT signing notes".to_owned()),
            namespace: "auth".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec!["jwt".to_owned()],
            references: vec![RefTarget::GitObject {
                repo: None,
                kind: GitObjKind::Commit,
                oid: "deadbeef1234".to_owned(),
                path: None,
            }],
            source: CaptureSource {
                agent: Some("agent".to_owned()),
                session_id: Some("s1".to_owned()),
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        })
        .await?;

    // Auto duplicate should deduplicate instead of duplicating active node.
    let dup = store
        .remember(MemoryDraft {
            summary: Some("Initial auth flow uses HS256".to_owned()),
            body: Some("Legacy JWT signing notes".to_owned()),
            namespace: "auth".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec!["jwt".to_owned()],
            references: vec![],
            source: CaptureSource {
                agent: Some("agent".to_owned()),
                session_id: Some("s2".to_owned()),
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        })
        .await?;
    assert_eq!(dup.deduplicated_of, Some(first.item.id));

    // Explicit mode persists even if identical.
    let explicit_second = store
        .remember(MemoryDraft {
            summary: Some("Migrated auth flow to EdDSA".to_owned()),
            body: Some("New Ed25519 JWT signing".to_owned()),
            namespace: "auth/tokens".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["jwt".to_owned()],
            references: vec![],
            source: CaptureSource {
                agent: Some("agent".to_owned()),
                session_id: Some("s3".to_owned()),
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;

    let (_, new_state) = store
        .link(
            explicit_second.item.id,
            first.item.id,
            EdgeKind::Supersedes,
            Some("s3".to_owned()),
            Some("rotated signing algorithm".to_owned()),
        )
        .await?;
    assert_eq!(
        new_state,
        EffectiveState::Superseded {
            by: explicit_second.item.id
        }
    );

    let by_ref = store.scan_by_reference(None, "deadbeef", 10)?;
    assert_eq!(by_ref, vec![first.item.id]);

    let by_tag = store.scan_by_tag("jwt", 10)?;
    assert_eq!(by_tag.len(), 2);

    let export_path = dir.path().join("export.jsonl");
    let exported = store.export_jsonl(&export_path)?;
    assert_eq!(exported, 3); // 2 memories + 1 edge

    // Rebuild FTS test after deleting FTS directory.
    store.close().await?;
    std::fs::remove_dir_all(dir.path().join("fts"))?;

    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let rebuilt = reopened.rebuild_fts().await?;
    assert_eq!(rebuilt, 2);
    let found = reopened.search_lexical("EdDSA", None, true, None, None, None, 10)?;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, explicit_second.item.id);
    assert_eq!(
        reopened.effective_state(first.item.id, None),
        EffectiveState::Superseded {
            by: explicit_second.item.id
        }
    );
    reopened.close().await?;

    // Import JSONL into fresh store.
    let dir2 = TempDir::new()?;
    let store2 = MemoryStore::open(StoreConfig::new(dir2.path().to_path_buf())).await?;
    let (m_count, e_count) = store2.import_jsonl(&export_path).await?;
    assert_eq!((m_count, e_count), (2, 1));
    assert_eq!(
        store2.effective_state(first.item.id, None),
        EffectiveState::Superseded {
            by: explicit_second.item.id
        }
    );
    store2.close().await?;
    Ok(())
}
