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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scan_by_reference_falls_back_to_disk_beyond_128_peers() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let src = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    let mut all_ids = Vec::with_capacity(135);
    for chunk_start in (0..135).step_by(32) {
        let chunk_end = (chunk_start + 32).min(135);
        let drafts = (chunk_start..chunk_end)
            .map(|i| MemoryDraft {
                summary: Some(format!("Shared ref item {i}")),
                body: Some(format!("Detailed body {i}")),
                namespace: "refs/overflow".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![RefTarget::FileSpan {
                    path: "src/shared_hot.rs".to_owned(),
                    line_start: Some(i as u32 + 1),
                    line_end: None,
                }],
                source: src.clone(),
                relations: vec![],
            })
            .collect();
        for out in store.remember_batch(drafts).await? {
            all_ids.push(out.item.id);
        }
    }

    let full =
        store.scan_by_reference(Some(RefTarget::KIND_FILE_SPAN), "src/shared_hot.rs", 200)?;
    assert_eq!(full.len(), 135);
    let expected_rev: Vec<MemoryId> = all_ids.iter().copied().rev().collect();
    assert_eq!(full, expected_rev);

    let top5 = store.scan_by_reference(Some(RefTarget::KIND_FILE_SPAN), "src/shared_hot.rs", 5)?;
    assert_eq!(top5, expected_rev[..5]);

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tantivy_date_range_query_after_flush() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let src = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };

    let mut created = Vec::new();
    for i in 0..3 {
        if i > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let out = store
            .remember(MemoryDraft {
                summary: Some(format!("rangeprobe doc {i}")),
                body: Some("Check FastFieldRangeWeight on created_at_ms".to_owned()),
                namespace: "search/date".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec!["date".to_owned()],
                references: vec![],
                source: src.clone(),
                relations: vec![],
            })
            .await?;
        created.push(out.item);
    }

    store.flush().await?;

    let mid_ts = created[1].created_at_ms;
    assert!(created[0].created_at_ms < mid_ts && mid_ts < created[2].created_at_ms);

    let mid_only = store.search_lexical(
        "rangeprobe",
        None,
        true,
        None,
        None,
        Some(mid_ts),
        Some(mid_ts),
        10,
    )?;
    let mid_ids: Vec<MemoryId> = mid_only.into_iter().map(|(id, _)| id).collect();
    assert_eq!(mid_ids, vec![created[1].id]);

    let since_mid =
        store.search_lexical("rangeprobe", None, true, None, None, Some(mid_ts), None, 10)?;
    let since_ids: std::collections::HashSet<MemoryId> =
        since_mid.into_iter().map(|(id, _)| id).collect();
    assert_eq!(since_ids.len(), 2);
    assert!(since_ids.contains(&created[1].id));
    assert!(since_ids.contains(&created[2].id));

    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilds_fts_automatically_on_tantivy_schema_mismatch() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let outcome = store
        .remember(MemoryDraft {
            summary: Some("Schema mismatch recovery canary".to_owned()),
            body: Some("unique_schema_drift_canary_symbol should survive rebuild".to_owned()),
            namespace: "recovery/fts".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;
    store.close().await?;

    let fts_dir = dir.path().join("fts");
    std::fs::remove_dir_all(&fts_dir)?;
    std::fs::create_dir_all(&fts_dir)?;
    let mut bad_schema = tantivy::schema::Schema::builder();
    let legacy_field = bad_schema.add_text_field("legacy_only", tantivy::schema::TEXT);
    let bad_index = tantivy::Index::create_in_dir(&fts_dir, bad_schema.build())?;
    let mut writer: tantivy::IndexWriter<tantivy::TantivyDocument> =
        bad_index.writer_with_num_threads(1, 15_000_000)?;
    let mut doc = tantivy::TantivyDocument::new();
    doc.add_text(legacy_field, "obsolete schema");
    writer.add_document(doc)?;
    writer.commit()?;
    drop(writer);
    drop(bad_index);

    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let hits = reopened.search_lexical(
        "unique_schema_drift_canary_symbol",
        None,
        true,
        None,
        None,
        None,
        None,
        10,
    )?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, outcome.item.id);

    reopened.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scrub_reports_secrets_invalid_payloads_and_dangling_edges() -> Result<(), Box<dyn Error>> {
    use mindex_core::EdgeAssertion;
    use mindex_store::Durability;
    use mindex_store::codec::encode_edge;
    use mindex_store::keys::edge_key;

    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let valid = store
        .remember(MemoryDraft {
            summary: Some("Valid anchor record".to_owned()),
            body: None,
            namespace: "audit/scrub".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;
    store.close().await?;

    let kv_dir = dir.path().join("kv");
    let backend = SurrealKvBackend::open(&kv_dir).await?;
    let bad_item_id = MemoryId::new();
    let bad_item = MemoryItem {
        id: bad_item_id,
        created_at_ms: bad_item_id.timestamp_ms(),
        namespace: Namespace::parse("audit/scrub")?,
        kind: MemoryKind::Pitfall,
        summary: "Leaked key sk_live_0123456789abcdef012345".to_owned(),
        body: "x".repeat(9000),
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        content_hash: 1,
        simhash: 1,
    };
    let missing_id = MemoryId::new();
    let dangling_edge_id = MemoryId::new();
    let dangling_edge = EdgeAssertion {
        id: dangling_edge_id,
        from: missing_id,
        to: valid.item.id,
        kind: EdgeKind::RelatesTo,
        created_at_ms: dangling_edge_id.timestamp_ms(),
        session_id: None,
        rationale: Some("ghp_0123456789abcdefghij012345".to_owned()),
    };
    let self_edge_id = MemoryId::new();
    let self_edge = EdgeAssertion {
        id: self_edge_id,
        from: valid.item.id,
        to: valid.item.id,
        kind: EdgeKind::RelatesTo,
        created_at_ms: self_edge_id.timestamp_ms(),
        session_id: None,
        rationale: None,
    };

    let mut tx = backend.begin_write(Durability::Eventual)?;
    tx.set(&mem_key(bad_item_id), &encode_item(&bad_item)?)?;
    tx.set(&edge_key(dangling_edge_id), &encode_edge(&dangling_edge)?)?;
    tx.set(&edge_key(self_edge_id), &encode_edge(&self_edge)?)?;
    tx.commit().await?;
    backend.close().await?;

    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let report = reopened.scrub()?;
    assert_eq!(report.scanned_items, 2);
    assert_eq!(report.scanned_edges, 2);
    assert_eq!(report.findings.len(), 3);

    let item_finding = report
        .findings
        .iter()
        .find(|f| f.id == bad_item_id)
        .ok_or("missing bad_item finding")?;
    assert_eq!(item_finding.record_type, "memory");
    assert!(item_finding.rules.iter().any(|r| r == "stripe_key"));
    assert!(
        item_finding
            .rules
            .iter()
            .any(|r| r.starts_with("invalid_payload:"))
    );

    let dangling_finding = report
        .findings
        .iter()
        .find(|f| f.id == dangling_edge_id)
        .ok_or("missing dangling_edge finding")?;
    assert_eq!(dangling_finding.record_type, "edge");
    assert!(dangling_finding.rules.iter().any(|r| r == "github_pat"));
    assert!(dangling_finding.rules.iter().any(|r| r == "dangling_from"));

    let self_finding = report
        .findings
        .iter()
        .find(|f| f.id == self_edge_id)
        .ok_or("missing self_edge finding")?;
    assert_eq!(self_finding.record_type, "edge");
    assert!(self_finding.rules.iter().any(|r| r == "self_relation"));

    reopened.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleted_fts_auto_rebuilds_on_open_and_tracks_edge_stats() -> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    let first = store
        .remember(MemoryDraft {
            summary: Some("Persisted primary node for deleted FTS test".to_owned()),
            body: Some("unique_auto_fts_recovery_token alpha".to_owned()),
            namespace: "recovery/auto".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;
    let _second = store
        .remember(MemoryDraft {
            summary: Some("Linked refinement node".to_owned()),
            body: Some("unique_auto_fts_recovery_token beta".to_owned()),
            namespace: "recovery/auto".to_owned(),
            kind: MemoryKind::Decision,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![RelationDraft {
                target_id: first.item.id,
                kind: EdgeKind::Refines,
                rationale: Some("adds detail".to_owned()),
            }],
        })
        .await?;
    assert_eq!(store.stats().total_memories, 2);
    assert_eq!(store.stats().total_edges, 1);
    store.close().await?;

    // Delete the entire derived FTS directory without touching KV.
    std::fs::remove_dir_all(dir.path().join("fts"))?;

    // Reopening must auto-rebuild FTS immediately without requiring a manual rebuild_fts() call.
    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    assert_eq!(reopened.stats().total_memories, 2);
    assert_eq!(reopened.stats().total_edges, 1);
    let hits = reopened.search_lexical(
        "unique_auto_fts_recovery_token",
        None,
        true,
        None,
        None,
        None,
        None,
        10,
    )?;
    assert_eq!(hits.len(), 2);
    reopened.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fts_micro_batch_flushes_on_fixed_deadline_under_trickle_writes()
-> Result<(), Box<dyn Error>> {
    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    // Drip 8 writes spaced 20ms apart (~160ms total > 50ms fixed deadline).
    // Without a fixed deadline, each 20ms write would reset the 50ms timer and pending_fts_docs
    // would stay at 8 until flush().
    for i in 0..8 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Trickle write item #{i}")),
                body: Some(format!("fixed_deadline_probe_{i}")),
                namespace: "perf/trickle".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![],
                source: CaptureSource {
                    agent: None,
                    session_id: None,
                    mode: CaptureMode::Explicit,
                },
                relations: vec![],
            })
            .await?;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    assert!(
        store.stats().pending_fts_docs < 8,
        "expected fixed-deadline micro-batcher to commit earlier trickle writes before all 8 accumulated (pending={})",
        store.stats().pending_fts_docs
    );
    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_rebuild_produces_zero_duplicate_fts_docs_and_ref_match_modes()
-> Result<(), Box<dyn Error>> {
    use mindex_store::RefMatchMode;

    let dir = TempDir::new()?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?);

    for i in 0..15 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Pre-rebuild seed #{i}")),
                body: Some("zero_dup_rebuild_canary".to_owned()),
                namespace: "rebuild/exact".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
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

    let writer_store = Arc::clone(&store);
    let writer = tokio::spawn(async move {
        for i in 15..55 {
            writer_store
                .remember(MemoryDraft {
                    summary: Some(format!("Concurrent write #{i}")),
                    body: Some("zero_dup_rebuild_canary".to_owned()),
                    namespace: "rebuild/exact".to_owned(),
                    kind: MemoryKind::Observation,
                    tags: vec![],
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
        Ok::<(), StoreError>(())
    });

    let _ = store.rebuild_fts().await?;
    let _ = store.rebuild_fts().await?;
    writer.await??;
    store.flush().await?;

    assert_eq!(store.stats().total_memories, 55);
    assert_eq!(
        store.fts_num_docs(),
        55,
        "expected zero duplicate Tantivy documents after concurrent rebuilds"
    );

    // Exact vs Prefix vs Contains reference matching via sorted BTreeMap index.
    let explicit = CaptureSource {
        agent: None,
        session_id: None,
        mode: CaptureMode::Explicit,
    };
    let s1 = store
        .remember(MemoryDraft {
            summary: Some("Session s1 note".to_owned()),
            body: None,
            namespace: "refs/mode".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![
                RefTarget::Session {
                    agent: None,
                    session_id: "s1".to_owned(),
                    step: None,
                },
                RefTarget::GitObject {
                    repo: None,
                    kind: GitObjKind::Commit,
                    oid: "deadbeef01".to_owned(),
                    path: None,
                },
            ],
            source: explicit.clone(),
            relations: vec![],
        })
        .await?;
    let s10 = store
        .remember(MemoryDraft {
            summary: Some("Session s10 note".to_owned()),
            body: None,
            namespace: "refs/mode".to_owned(),
            kind: MemoryKind::Fact,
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
                    oid: "deadbeef02".to_owned(),
                    path: None,
                },
            ],
            source: explicit,
            relations: vec![],
        })
        .await?;

    assert_eq!(
        store.scan_by_reference_with_mode(
            Some(RefTarget::KIND_SESSION),
            "s1",
            RefMatchMode::Exact,
            10
        )?,
        vec![s1.item.id]
    );
    assert_eq!(
        store.scan_by_reference_with_mode(
            Some(RefTarget::KIND_GIT_OBJECT),
            "commit:dead",
            RefMatchMode::Prefix,
            10
        )?,
        vec![s1.item.id]
    );
    let contains = store.scan_by_reference_with_mode(
        Some(RefTarget::KIND_GIT_OBJECT),
        "deadbeef",
        RefMatchMode::Contains,
        10,
    )?;
    assert_eq!(contains.len(), 2);
    assert!(contains.contains(&s1.item.id) && contains.contains(&s10.item.id));

    // Single-pass import_jsonl deduplicates repeated IDs appearing within the same file.
    let export_path = dir.path().join("dup_import.jsonl");
    let _ = store.export_jsonl(&export_path)?;
    let raw = std::fs::read_to_string(&export_path)?;
    std::fs::write(&export_path, format!("{raw}{raw}"))?;
    store.close().await?;

    let dir2 = TempDir::new()?;
    let store2 = MemoryStore::open(StoreConfig::new(dir2.path().to_path_buf())).await?;
    let (m_count, e_count) = store2.import_jsonl(&export_path).await?;
    assert_eq!((m_count, e_count), (57, 0));
    assert_eq!(store2.stats().total_memories, 57);
    assert_eq!(store2.fts_num_docs(), 57);
    store2.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remember_batch_respects_intra_inactive_and_mock_kv_backend_seam()
-> Result<(), Box<dyn Error>> {
    use mindex_store::backend::{
        BoxFuture, Durability, KvBackend, KvIterator, KvReadTx, KvWriteTx,
    };
    use std::borrow::Cow;
    use std::collections::BTreeMap;
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Clone, Default)]
    struct MockKvBackend {
        data: Arc<RwLock<BTreeMap<Vec<u8>, Vec<u8>>>>,
        fail_commits: Arc<AtomicBool>,
    }

    struct MockIter {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        idx: Option<usize>,
    }

    impl KvIterator for MockIter {
        fn valid(&self) -> bool {
            self.idx.is_some_and(|i| i < self.entries.len())
        }
        fn seek_first(&mut self) -> Result<bool, StoreError> {
            self.idx = (!self.entries.is_empty()).then_some(0);
            Ok(self.valid())
        }
        fn seek_last(&mut self) -> Result<bool, StoreError> {
            self.idx = self.entries.len().checked_sub(1);
            Ok(self.valid())
        }
        fn next(&mut self) -> Result<bool, StoreError> {
            if let Some(i) = self.idx {
                self.idx = (i + 1 < self.entries.len()).then_some(i + 1);
            }
            Ok(self.valid())
        }
        fn prev(&mut self) -> Result<bool, StoreError> {
            if let Some(i) = self.idx {
                self.idx = i.checked_sub(1);
            }
            Ok(self.valid())
        }
        fn key(&self) -> &[u8] {
            self.idx.map_or(&[], |i| self.entries[i].0.as_slice())
        }
        fn value_ref(&self) -> Result<Cow<'_, [u8]>, StoreError> {
            Ok(Cow::Borrowed(
                self.idx.map_or(&[], |i| self.entries[i].1.as_slice()),
            ))
        }
    }

    struct MockReadTx {
        snap: BTreeMap<Vec<u8>, Vec<u8>>,
    }

    impl KvReadTx for MockReadTx {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
            Ok(self.snap.get(key).cloned())
        }
        fn range(&self, start: &[u8], end: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError> {
            let entries = self
                .snap
                .range(start.to_vec()..end.to_vec())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            Ok(Box::new(MockIter { entries, idx: None }))
        }
        fn scan_from(&self, start: &[u8]) -> Result<Box<dyn KvIterator + '_>, StoreError> {
            let entries = self
                .snap
                .range(start.to_vec()..)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            Ok(Box::new(MockIter { entries, idx: None }))
        }
    }

    struct MockWriteTx {
        backend: MockKvBackend,
        ops: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    }

    impl KvWriteTx for MockWriteTx {
        fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), StoreError> {
            self.ops.push((key.to_vec(), Some(value.to_vec())));
            Ok(())
        }
        fn delete(&mut self, key: &[u8]) -> Result<(), StoreError> {
            self.ops.push((key.to_vec(), None));
            Ok(())
        }
        fn commit(self) -> BoxFuture<'static, Result<(), StoreError>> {
            Box::pin(async move {
                if self.backend.fail_commits.load(Ordering::Acquire) {
                    return Err(StoreError::Backend("injected commit failure".to_owned()));
                }
                let mut guard = self
                    .backend
                    .data
                    .write()
                    .map_err(|_| StoreError::Backend("poisoned mock lock".to_owned()))?;
                for (k, v) in self.ops {
                    match v {
                        Some(val) => {
                            guard.insert(k, val);
                        }
                        None => {
                            guard.remove(&k);
                        }
                    }
                }
                Ok(())
            })
        }
    }

    impl KvBackend for MockKvBackend {
        type ReadTx<'a> = MockReadTx;
        type WriteTx = MockWriteTx;

        fn begin_read(&self) -> Result<Self::ReadTx<'_>, StoreError> {
            let guard = self
                .data
                .read()
                .map_err(|_| StoreError::Backend("poisoned mock lock".to_owned()))?;
            Ok(MockReadTx {
                snap: guard.clone(),
            })
        }
        fn begin_write(&self, _durability: Durability) -> Result<Self::WriteTx, StoreError> {
            Ok(MockWriteTx {
                backend: self.clone(),
                ops: Vec::new(),
            })
        }
        fn flush_wal(&self, _sync: bool) -> Result<(), StoreError> {
            Ok(())
        }
        fn close(&self) -> BoxFuture<'_, Result<(), StoreError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let dir = TempDir::new()?;
    let mock = MockKvBackend::default();
    let store =
        MemoryStore::open_with_backend(StoreConfig::new(dir.path().to_path_buf()), mock.clone())
            .await?;

    // Persist an initial active item.
    let first = store
        .remember(MemoryDraft {
            summary: Some("Initial active claim to supersede".to_owned()),
            body: Some("Original claim payload".to_owned()),
            namespace: "mock/batch".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        })
        .await?;

    // Single batch: draft 1 supersedes `first`, draft 2 re-introduces identical content in Auto mode.
    // Because `first` is superseded in the same batch (`intra_inactive`), draft 2 must NOT dedup
    // against `first`.
    let batch_res = store
        .remember_batch(vec![
            MemoryDraft {
                summary: Some("Replacement policy note".to_owned()),
                body: Some("Supersedes original claim".to_owned()),
                namespace: "mock/batch".to_owned(),
                kind: MemoryKind::Decision,
                tags: vec![],
                references: vec![],
                source: CaptureSource {
                    agent: None,
                    session_id: None,
                    mode: CaptureMode::Explicit,
                },
                relations: vec![RelationDraft {
                    target_id: first.item.id,
                    kind: EdgeKind::Supersedes,
                    rationale: Some("replaced".to_owned()),
                }],
            },
            MemoryDraft {
                summary: Some("Initial active claim to supersede".to_owned()),
                body: Some("Original claim payload".to_owned()),
                namespace: "mock/batch".to_owned(),
                kind: MemoryKind::Fact,
                tags: vec![],
                references: vec![],
                source: CaptureSource {
                    agent: None,
                    session_id: None,
                    mode: CaptureMode::Auto,
                },
                relations: vec![],
            },
        ])
        .await?;
    assert!(batch_res[0].deduplicated_of.is_none());
    assert!(
        batch_res[1].deduplicated_of.is_none(),
        "draft re-introducing content superseded earlier in the same batch must persist"
    );
    assert_eq!(store.stats().total_memories, 3);

    // Fault-injected commit failure leaves HotGraphCache unchanged and surfaces StoreError::Backend.
    mock.fail_commits.store(true, Ordering::Release);
    let err = store
        .remember(MemoryDraft {
            summary: Some("Should fail commit cleanly".to_owned()),
            body: None,
            namespace: "mock/batch".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await;
    std::assert_matches!(err, Err(StoreError::Backend(_)));
    assert_eq!(store.stats().total_memories, 3);

    mock.fail_commits.store(false, Ordering::Release);
    store.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scope_rules_prefix_override_cycles_rollups_advisory_warnings_and_scoped_ops()
-> Result<(), Box<dyn Error>> {
    use mindex_core::{ScopeFilter, ScopeRuleAction};
    use mindex_store::RefMatchMode;

    let dir = TempDir::new()?;
    let store = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;

    // 1. Append-only scope rules with prefix inheritance and specific Uninherit override.
    store
        .set_scope_rule(
            Namespace::parse("repo")?,
            Namespace::parse("user/preferences")?,
            ScopeRuleAction::Inherit,
            Some("s-init".to_owned()),
            Some("All repos inherit user preferences".to_owned()),
        )
        .await?;
    store
        .set_scope_rule(
            Namespace::parse("repo/mindex")?,
            Namespace::parse("lang/rust")?,
            ScopeRuleAction::Inherit,
            None,
            None,
        )
        .await?;
    store
        .set_scope_rule(
            Namespace::parse("repo/isolated")?,
            Namespace::parse("user/preferences")?,
            ScopeRuleAction::Uninherit,
            None,
            Some("Isolated repo opts out of user defaults".to_owned()),
        )
        .await?;

    let mindex_inherited =
        store.resolve_inherited_scopes(&Namespace::parse("repo/mindex/storage")?, None);
    let mindex_names: Vec<String> = mindex_inherited
        .iter()
        .map(|(ns, _)| ns.as_str().to_owned())
        .collect();
    assert_eq!(mindex_names, vec!["lang/rust", "user/preferences"]);

    let isolated_inherited =
        store.resolve_inherited_scopes(&Namespace::parse("repo/isolated/sub")?, None);
    assert!(
        isolated_inherited.is_empty(),
        "specific Uninherit on repo/isolated must suppress repo -> user/preferences"
    );

    // 2. Cycle detection catches direct, transitive, and prefix-induced cycles.
    let cycle_prefix = store
        .set_scope_rule(
            Namespace::parse("user/preferences")?,
            Namespace::parse("repo/mindex")?,
            ScopeRuleAction::Inherit,
            None,
            None,
        )
        .await;
    assert!(matches!(
        cycle_prefix,
        Err(StoreError::Core(mindex_core::CoreError::InvalidScopeRule(
            _
        )))
    ));
    let cycle_child = store
        .set_scope_rule(
            Namespace::parse("repo")?,
            Namespace::parse("repo/mindex")?,
            ScopeRuleAction::Inherit,
            None,
            None,
        )
        .await;
    assert!(matches!(
        cycle_child,
        Err(StoreError::Core(mindex_core::CoreError::InvalidScopeRule(
            _
        )))
    ));

    // 3. Advisory warnings: non-canonical root + inherited exact duplicate (still persists!).
    let user_pref = store
        .remember(MemoryDraft {
            summary: Some("Always run clippy with -D warnings".to_owned()),
            body: Some("Workspace lint discipline".to_owned()),
            namespace: "user/preferences".to_owned(),
            kind: MemoryKind::Procedure,
            tags: vec!["rust".to_owned()],
            references: vec![],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        })
        .await?;
    assert!(user_pref.advisory_warnings.is_empty());

    let dup_in_repo = store
        .remember(MemoryDraft {
            summary: Some("Always run clippy with -D warnings".to_owned()),
            body: Some("Workspace lint discipline".to_owned()),
            namespace: "repo/mindex/storage".to_owned(),
            kind: MemoryKind::Procedure,
            tags: vec!["rust".to_owned()],
            references: vec![RefTarget::GitObject {
                repo: Some("mindex".to_owned()),
                kind: GitObjKind::Branch,
                oid: "main".to_owned(),
                path: None,
            }],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Auto,
            },
            relations: vec![],
        })
        .await?;
    assert!(
        dup_in_repo.deduplicated_of.is_none(),
        "Auto dedup must stay exact-namespace and still persist"
    );
    assert!(
        dup_in_repo
            .advisory_warnings
            .iter()
            .any(|w| w.contains("ancestor/inherited scope 'user/preferences'")),
        "expected inherited exact-dup warning, got {:?}",
        dup_in_repo.advisory_warnings
    );

    let non_canon = store
        .remember(MemoryDraft {
            summary: Some("Legacy project namespace item".to_owned()),
            body: None,
            namespace: "project/legacy".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        })
        .await?;
    assert!(
        non_canon
            .advisory_warnings
            .iter()
            .any(|w| w.contains("non-canonical namespace root 'project'")),
        "expected non-canonical root warning, got {:?}",
        non_canon.advisory_warnings
    );

    // 4. Tree rollups in namespace_stats_with_rollups.
    let _query_item = store
        .remember(MemoryDraft {
            summary: Some("Query crate note".to_owned()),
            body: None,
            namespace: "repo/mindex/query".to_owned(),
            kind: MemoryKind::Fact,
            tags: vec![],
            references: vec![RefTarget::FileSpan {
                path: "Cargo.toml".to_owned(),
                line_start: None,
                line_end: None,
            }],
            source: CaptureSource {
                agent: None,
                session_id: None,
                mode: CaptureMode::Explicit,
            },
            relations: vec![],
        })
        .await?;

    let (concrete, rollups) =
        store.namespace_stats_with_rollups(Some(&Namespace::parse("repo/mindex")?));
    assert_eq!(concrete.len(), 2);
    let mindex_rollup = rollups
        .iter()
        .find(|r| r.namespace == "repo/mindex")
        .ok_or("missing virtual repo/mindex rollup")?;
    assert!(mindex_rollup.is_virtual);
    assert_eq!(mindex_rollup.direct_items, 0);
    assert_eq!(mindex_rollup.total_items, 2);
    assert_eq!(
        mindex_rollup.inherits,
        vec!["lang/rust".to_owned(), "user/preferences".to_owned()]
    );

    // 5. Scoped ref & git branch scans are not starved by 15 items in another repo.
    for i in 0..15 {
        store
            .remember(MemoryDraft {
                summary: Some(format!("Other repo branch/file note #{i}")),
                body: None,
                namespace: "repo/other".to_owned(),
                kind: MemoryKind::Observation,
                tags: vec![],
                references: vec![
                    RefTarget::GitObject {
                        repo: Some("other".to_owned()),
                        kind: GitObjKind::Branch,
                        oid: "main".to_owned(),
                        path: None,
                    },
                    RefTarget::FileSpan {
                        path: "Cargo.toml".to_owned(),
                        line_start: None,
                        line_end: None,
                    },
                ],
                source: CaptureSource {
                    agent: None,
                    session_id: None,
                    mode: CaptureMode::Explicit,
                },
                relations: vec![],
            })
            .await?;
    }
    let mindex_scope = ScopeFilter::single(Namespace::parse("repo/mindex")?, true, false);
    let branch_hits = store.scan_git_branch_scoped("main", 5, Some(&mindex_scope))?;
    assert_eq!(branch_hits, vec![dup_in_repo.item.id]);
    let file_hits = store.scan_by_reference_scoped(
        Some(RefTarget::KIND_FILE_SPAN),
        "Cargo.toml",
        RefMatchMode::Exact,
        5,
        Some(&mindex_scope),
    )?;
    assert_eq!(file_hits, vec![_query_item.item.id]);

    // 6. Scoped scrub & scoped export/import preserve 0x0B scope rules without dangling edge errors.
    let cross_edge = store
        .link(
            dup_in_repo.item.id,
            user_pref.item.id,
            EdgeKind::Refines,
            None,
            None,
        )
        .await?;
    assert_eq!(cross_edge.0.from, dup_in_repo.item.id);
    let scoped_scrub = store.scrub_scoped(Some(&Namespace::parse("repo/mindex")?))?;
    assert!(
        scoped_scrub.findings.is_empty(),
        "valid cross-namespace edge must not be flagged as dangling: {:?}",
        scoped_scrub.findings
    );
    assert_eq!(scoped_scrub.scanned_items, 2);
    assert_eq!(scoped_scrub.scanned_scope_rules, 1);

    let snap_path = dir.path().join("mindex_scoped.jsonl");
    let exported =
        store.export_jsonl_scoped(&snap_path, Some(&Namespace::parse("repo/mindex")?))?;
    assert_eq!(
        exported, 3,
        "2 memories + 1 scope_rule (cross-ns edge omitted)"
    );

    // Reopen original store to verify 0x0B hydration + import scoped snapshot into fresh store.
    store.close().await?;
    let reopened = MemoryStore::open(StoreConfig::new(dir.path().to_path_buf())).await?;
    assert_eq!(reopened.active_scope_links(None, None).len(), 2);
    reopened.close().await?;

    let dir2 = TempDir::new()?;
    let imported_store = MemoryStore::open(StoreConfig::new(dir2.path().to_path_buf())).await?;
    let (imp_mems, imp_edges) = imported_store.import_jsonl(&snap_path).await?;
    assert_eq!(imp_mems, 2);
    assert_eq!(imp_edges, 0);
    assert_eq!(
        imported_store
            .resolve_inherited_scopes(&Namespace::parse("repo/mindex/storage")?, None)
            .into_iter()
            .map(|(ns, _)| ns.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["lang/rust"]
    );
    imported_store.close().await?;
    Ok(())
}
