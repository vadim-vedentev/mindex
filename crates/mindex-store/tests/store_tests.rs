use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, EffectiveState, GitObjKind, MemoryDraft, MemoryId,
    MemoryItem, MemoryKind, Namespace, RefTarget, RelationDraft,
};
use mindex_store::backend::{KvBackend, KvWriteTx, SurrealKvBackend};
use mindex_store::codec::encode_item;
use mindex_store::keys::{fts_pending_key, mem_key};
use mindex_store::{MemoryStore, StoreConfig, StoreError};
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
    let immediate = store.search_lexical("TreeBuilder", None, true, None, None, None, None, 10)?;
    assert!(
        immediate.iter().any(|(id, _)| *id == outcome.item.id),
        "expected HotDeltaBuffer to serve immediate lexical match"
    );

    // Sub-token query after Tantivy flush + tag pushdown filter.
    store.flush().await?;
    let flushed = store.search_lexical(
        "builder",
        Some(&Namespace::parse("repo/mindex")?),
        true,
        Some(&[MemoryKind::Decision]),
        Some(&["tantivy".to_owned()]),
        None,
        None,
        10,
    )?;
    assert!(flushed.iter().any(|(id, _)| *id == outcome.item.id));

    let missing_tag = store.search_lexical(
        "builder",
        None,
        true,
        None,
        Some(&["nonexistent-tag".to_owned()]),
        None,
        None,
        10,
    )?;
    assert!(missing_tag.is_empty());

    // Exact non-matching sibling namespace should exclude.
    let wrong_ns = store.search_lexical(
        "builder",
        Some(&Namespace::parse("repo/mindex2")?),
        true,
        None,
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
                let _ = s.search_lexical("parallel", None, true, None, None, None, None, 20)?;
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
    let all_hits = store.search_lexical("parallel", None, true, None, None, None, None, 200)?;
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
    let found = reopened.search_lexical("EdDSA", None, true, None, None, None, None, 10)?;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_replay_recovers_out_of_order_ids_without_duplicates() -> Result<(), Box<dyn Error>>
{
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    // Persist newer item and flush so Tantivy already indexed it.
    let newer = store
        .remember(MemoryDraft {
            summary: Some("Newer committed outbox item".to_owned()),
            body: Some("keyword_outbox_unique newer".to_owned()),
            namespace: "recovery".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        })
        .await?;
    store.flush().await?;
    store.close().await?;

    // Simulate an older out-of-order item written to KV with 0x0C outbox key still pending.
    let older_id = MemoryId::min_for_timestamp_ms(1_500_000_000_000);
    assert!(older_id < newer.item.id);
    let older_item = MemoryItem {
        id: older_id,
        created_at_ms: older_id.timestamp_ms(),
        namespace: Namespace::parse("recovery")?,
        kind: MemoryKind::Fact,
        summary: "Older uncommitted outbox item".to_owned(),
        body: "keyword_outbox_unique older_recovery_token".to_owned(),
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        content_hash: 42,
        simhash: 42,
    };

    let backend = SurrealKvBackend::open(&dir.path().join("kv")).await?;
    {
        let mut tx = backend.begin_write(mindex_store::Durability::Immediate)?;
        tx.set(&mem_key(older_id), &encode_item(&older_item)?)?;
        tx.set(&fts_pending_key(older_id), &[])?;
        tx.commit().await?;
    }
    backend.close().await?;

    // Reopening must recover the older 0x0C item AND stay idempotent on subsequent reopens.
    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let hits = reopened.search_lexical(
        "older_recovery_token",
        None,
        true,
        None,
        None,
        None,
        None,
        10,
    )?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, older_id);
    assert_eq!(reopened.stats().pending_fts_docs, 0);
    reopened.close().await?;

    // Reopen again to confirm idempotency and no duplicates.
    let reopened2 = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let all_hits = reopened2.search_lexical(
        "keyword_outbox_unique",
        None,
        true,
        None,
        None,
        None,
        None,
        10,
    )?;
    assert_eq!(all_hits.len(), 2);
    reopened2.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_rebuild_and_writes_lose_nothing() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);

    for i in 0..20 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("seed_rebuild_item_{i}")),
                body: Some("concurrent_rebuild_marker".to_owned()),
                namespace: "rebuild".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![],
                source: CaptureSource::default(),
                relations: vec![],
            })
            .await?;
    }

    let s_writer = Arc::clone(&store);
    let writer_task = tokio::spawn(async move {
        for i in 20..50 {
            s_writer
                .remember(MemoryDraft {
                    summary: Some(format!("live_rebuild_item_{i}")),
                    body: Some("concurrent_rebuild_marker".to_owned()),
                    namespace: "rebuild".to_owned(),
                    kind: MemoryKind::Observation,
                    tags: vec![],
                    references: vec![],
                    source: CaptureSource::default(),
                    relations: vec![],
                })
                .await?;
        }
        Ok::<(), StoreError>(())
    });

    let rebuilt = store.rebuild_fts().await?;
    assert!(rebuilt >= 20);
    writer_task.await??;

    store.flush().await?;
    assert_eq!(store.stats().total_memories, 50);
    let hits = store.search_lexical(
        "concurrent_rebuild_marker",
        None,
        true,
        None,
        None,
        None,
        None,
        100,
    )?;
    assert_eq!(hits.len(), 50);

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_auto_dedup_race_persists_once() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);

    let mut tasks = Vec::new();
    for i in 0..16_usize {
        let s = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            s.remember(MemoryDraft {
                summary: Some("Identical race condition memory summary".to_owned()),
                body: Some("Detailed invariant for striped auto dedup lock".to_owned()),
                namespace: "concurrency".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec![],
                references: vec![],
                source: CaptureSource {
                    agent: Some("worker".to_owned()),
                    session_id: Some(format!("s-{i}")),
                    mode: CaptureMode::Auto,
                },
                relations: vec![],
            })
            .await
        }));
    }

    let mut persisted = 0_usize;
    let mut deduped = 0_usize;
    for t in tasks {
        let out = t.await??;
        if out.deduplicated_of.is_some() {
            deduped += 1;
        } else {
            persisted += 1;
        }
    }

    assert_eq!(persisted, 1);
    assert_eq!(deduped, 15);
    assert_eq!(store.stats().total_memories, 1);

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remember_batch_atomic_and_cross_references() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    // Failing draft in batch aborts all drafts cleanly without partial commits.
    let bad_batch = vec![
        MemoryDraft {
            summary: Some("Clean first draft".to_owned()),
            body: Some("Should roll back when second draft fails".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        },
        MemoryDraft {
            summary: Some("Leaked second draft".to_owned()),
            body: Some("key=AKIAIOSFODNN7EXAMPLE".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        },
    ];
    let err = store.remember_batch(bad_batch).await;
    assert!(err.is_err());
    assert_eq!(store.stats().total_memories, 0);

    // Valid batch succeeds atomically and deduplicates auto duplicate within the same batch.
    let ok_batch = vec![
        MemoryDraft {
            summary: Some("Atomic batch memory A".to_owned()),
            body: Some("First distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec!["tag-a".to_owned()],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        },
        MemoryDraft {
            summary: Some("Atomic batch memory A".to_owned()),
            body: Some("First distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        },
        MemoryDraft {
            summary: Some("Atomic batch memory B".to_owned()),
            body: Some("Second distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![RelationDraft {
                target_id: MemoryId::min_for_timestamp_ms(1), // nonexistent target -> atomic fail
                kind: EdgeKind::RelatesTo,
                rationale: None,
            }],
        },
    ];
    assert!(matches!(
        store.remember_batch(ok_batch).await,
        Err(StoreError::MemoryNotFound(_))
    ));
    assert_eq!(store.stats().total_memories, 0);

    // Now without broken relation -> 2 entries in 3 drafts (1 deduped intra-batch).
    let valid_batch = vec![
        MemoryDraft {
            summary: Some("Atomic batch memory A".to_owned()),
            body: Some("First distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        },
        MemoryDraft {
            summary: Some("Atomic batch memory A".to_owned()),
            body: Some("First distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        },
        MemoryDraft {
            summary: Some("Atomic batch memory C".to_owned()),
            body: Some("Third distinct content".to_owned()),
            namespace: "batch".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        },
    ];
    let outcomes = store.remember_batch(valid_batch).await?;
    assert_eq!(outcomes.len(), 3);
    assert!(outcomes[0].deduplicated_of.is_none());
    assert_eq!(outcomes[1].deduplicated_of, Some(outcomes[0].item.id));
    assert!(outcomes[2].deduplicated_of.is_none());
    assert_eq!(store.stats().total_memories, 2);

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scan_by_namespace_starvation_free_and_many_subnamespaces() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    let explicit_source = || CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    // 25 older items in root/child_a, followed by 5 newer items in root/child_b.
    for i in 0..25 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("older child_a item {i}")),
                body: None,
                namespace: "root/child_a".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![],
                source: explicit_source(),
                relations: vec![],
            })
            .await?;
    }
    let mut newest_b = Vec::new();
    for i in 0..5 {
        let out = store
            .remember(MemoryDraft {
                summary: Some(format!("newer child_b item {i}")),
                body: None,
                namespace: "root/child_b".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![],
                source: explicit_source(),
                relations: vec![],
            })
            .await?;
        newest_b.push(out.item.id);
    }

    let root_ns = Namespace::parse("root")?;
    let top5 = store.scan_by_namespace(&root_ns, true, None, None, 5)?;
    let expected: Vec<MemoryId> = newest_b.into_iter().rev().collect();
    assert_eq!(top5, expected);

    // Populate >64 child namespaces to verify date-index fallback path returns newest accurately.
    let mut last_id = None;
    for idx in 0..70 {
        let out = store
            .remember(MemoryDraft {
                summary: Some(format!("fanout child {idx}")),
                body: None,
                namespace: format!("fanout/sub_{idx:02}"),
                kind: MemoryKind::Fact,
                tags: vec![],
                references: vec![],
                source: explicit_source(),
                relations: vec![],
            })
            .await?;
        last_id = Some(out.item.id);
    }
    let fanout_top = store.scan_by_namespace(&Namespace::parse("fanout")?, true, None, None, 3)?;
    assert_eq!(fanout_top.len(), 3);
    assert_eq!(fanout_top.first().copied(), last_id);

    // Invalid JSONL rejected cleanly without partial mutation, and scrub scans cleanly.
    let bad_jsonl = dir.path().join("bad.jsonl");
    std::fs::write(
        &bad_jsonl,
        "{\"record_type\":\"memory\",\"invalid\":true}\n",
    )?;
    assert!(matches!(
        store.import_jsonl(&bad_jsonl).await,
        Err(StoreError::InvalidImportLine { line: 1, .. })
    ));
    let scrub = store.scrub()?;
    assert_eq!(scrub.scanned_items, 100);
    assert!(scrub.findings.is_empty());

    store.close().await?;
    Ok(())
}
