//! Throughput and latency benchmarks for `mindex-store` and `mindex-query`.
//!
//! Run in release mode (offline-safe):
//! `cargo run -p mindex-mcp --example bench --release --offline`

use anyhow::{Result, ensure};
use mindex_core::{
    CaptureMode, CaptureSource, EdgeKind, GitObjKind, MemoryDraft, MemoryId, MemoryKind, Namespace,
    RefTarget, RelationDraft,
};
use mindex_query::{DetailLevel, MemoryQuery, QueryEngine, StatusFilter};
use mindex_store::{MemoryStore, StoreConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;

struct TempBenchDir {
    path: PathBuf,
}

impl TempBenchDir {
    fn create(label: &str) -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "mindex-bench-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempBenchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn percentile_us(sorted_us: &[u64], pct: usize) -> u64 {
    if sorted_us.is_empty() {
        return 0;
    }
    let idx = ((sorted_us.len() - 1) * pct) / 100;
    sorted_us[idx]
}

fn sample_draft(idx: usize, parent: Option<MemoryId>) -> MemoryDraft {
    let topic = match idx % 4 {
        0 => "surrealkv commit ring lock-free parallel writes mvcc snapshot",
        1 => "tantivy bm25 lexical index hot delta buffer read-your-writes",
        2 => "spreading activation associative recall supersession graph walk",
        _ => "mcp streamable http stdio uds auto-broker failover session",
    };
    let kind = match idx % 4 {
        0 => MemoryKind::Decision,
        1 => MemoryKind::Fact,
        2 => MemoryKind::Pitfall,
        _ => MemoryKind::Procedure,
    };
    let ns = match idx % 3 {
        0 => "bench/storage",
        1 => "bench/query",
        _ => "bench/ipc",
    };
    let relations = parent
        .map(|target_id| {
            vec![RelationDraft {
                target_id,
                kind: if idx.is_multiple_of(5) {
                    EdgeKind::Refines
                } else {
                    EdgeKind::RelatesTo
                },
                rationale: None,
            }]
        })
        .unwrap_or_default();

    MemoryDraft {
        summary: Some(format!(
            "Benchmark item #{idx} (epoch-{}): {topic}",
            idx * 2654435761
        )),
        body: Some(format!(
            "Parallel throughput sample #{idx} in module-{mod_id} (key-{hex:08x}) covering {topic}. \
             Payload stays compact for context-window efficiency.",
            mod_id = idx % 37,
            hex = idx.wrapping_mul(0x9E37_79B9)
        )),
        namespace: ns.to_owned(),
        kind,
        tags: vec!["bench".to_owned(), format!("shard-{}", idx % 16)],
        references: vec![
            RefTarget::Session {
                agent: Some("bench".to_owned()),
                session_id: format!("bench-sess-{}", idx % 12),
                step: Some(idx as u64),
            },
            RefTarget::GitObject {
                repo: None,
                kind: GitObjKind::Commit,
                oid: format!("deadbeef{:04x}", idx % 24),
                path: None,
            },
        ],
        source: CaptureSource {
            agent: Some("bench".to_owned()),
            session_id: None,
            mode: CaptureMode::Explicit,
        },
        relations,
    }
}

async fn bench_parallel_writes(tasks: usize, total_items: usize, immediate: bool) -> Result<()> {
    let dir = TempBenchDir::create("writes")?;
    let cfg = StoreConfig::new(dir.path().to_path_buf()).with_immediate_durability(immediate);
    let store = Arc::new(MemoryStore::open(cfg).await?);

    // Seed one root node so concurrent writers attach immutable edges to an existing target.
    let seed = store.remember(sample_draft(0, None)).await?;
    let seed_id = seed.item.id;

    let per_task = total_items / tasks;
    let remainder = total_items % tasks;

    let start = Instant::now();
    let mut set: JoinSet<Result<Vec<u64>>> = JoinSet::new();

    for t in 0..tasks {
        let count = per_task + usize::from(t < remainder);
        let store = Arc::clone(&store);
        set.spawn(async move {
            let mut lats = Vec::with_capacity(count);
            for i in 0..count {
                let global_idx = t * 100_000 + i + 1;
                let t0 = Instant::now();
                let out = store
                    .remember(sample_draft(global_idx, Some(seed_id)))
                    .await?;
                ensure!(
                    out.deduplicated_of.is_none(),
                    "benchmark write unexpectedly deduplicated"
                );
                lats.push(t0.elapsed().as_micros() as u64);
            }
            Ok(lats)
        });
    }

    let mut all_lats = Vec::with_capacity(total_items);
    while let Some(joined) = set.join_next().await {
        all_lats.extend(joined??);
    }
    let elapsed = start.elapsed();

    let flush_t0 = Instant::now();
    store.flush().await?;
    let flush_ms = flush_t0.elapsed().as_secs_f64() * 1000.0;

    let total_stored = store.stats().total_memories;
    ensure!(
        total_stored == total_items + 1,
        "expected {} persisted items, got {total_stored}",
        total_items + 1
    );

    all_lats.sort_unstable();
    let ops_per_sec = total_items as f64 / elapsed.as_secs_f64();
    println!(
        "  writes | mode={:<9} tasks={:<2} items={:<4} | elapsed={:7.1}ms | {:9.1} ops/s | p50={:6.2}ms p99={:6.2}ms | fts_flush={:5.1}ms",
        if immediate { "immediate" } else { "eventual" },
        tasks,
        total_items,
        elapsed.as_secs_f64() * 1000.0,
        ops_per_sec,
        percentile_us(&all_lats, 50) as f64 / 1000.0,
        percentile_us(&all_lats, 99) as f64 / 1000.0,
        flush_ms,
    );

    store.close().await?;
    Ok(())
}

async fn seed_read_corpus(store: &Arc<MemoryStore>, count: usize) -> Result<Vec<MemoryId>> {
    let mut ids = Vec::with_capacity(count);
    let mut prev: Option<MemoryId> = None;
    let chunk_size = 32;
    let mut idx = 0;
    while idx < count {
        let end = (idx + chunk_size).min(count);
        let mut drafts = Vec::with_capacity(end - idx);
        for item_idx in idx..end {
            drafts.push(sample_draft(item_idx, prev));
        }
        let outcomes = store.remember_batch(drafts).await?;
        for outcome in outcomes {
            prev = Some(outcome.item.id);
            ids.push(outcome.item.id);
        }
        idx = end;
    }
    store.flush().await?;
    ensure!(
        store.stats().total_memories == count,
        "expected {count} seeded items, got {}",
        store.stats().total_memories
    );
    Ok(ids)
}

async fn bench_parallel_point_reads(
    store: &Arc<MemoryStore>,
    ids: &[MemoryId],
    tasks: usize,
    total_reads: usize,
) -> Result<()> {
    let per_task = total_reads / tasks;
    let remainder = total_reads % tasks;
    let ids = Arc::new(ids.to_vec());

    let start = Instant::now();
    let mut set: JoinSet<Result<Vec<u64>>> = JoinSet::new();

    for t in 0..tasks {
        let count = per_task + usize::from(t < remainder);
        let store = Arc::clone(store);
        let ids = Arc::clone(&ids);
        set.spawn(async move {
            let mut lats = Vec::with_capacity(count);
            for i in 0..count {
                let id = ids[(t * 997 + i * 31) % ids.len()];
                let t0 = Instant::now();
                let found = store.get(id)?;
                ensure!(found.is_some(), "missing seeded memory {id}");
                lats.push(t0.elapsed().as_micros() as u64);
            }
            Ok(lats)
        });
    }

    let mut all_lats = Vec::with_capacity(total_reads);
    while let Some(joined) = set.join_next().await {
        all_lats.extend(joined??);
    }
    let elapsed = start.elapsed();
    all_lats.sort_unstable();
    let ops_per_sec = total_reads as f64 / elapsed.as_secs_f64();

    println!(
        "  get    | tasks={:<2} reads={:<5} | elapsed={:6.1}ms | {:10.1} ops/s | p50={:6.1}us p99={:6.1}us",
        tasks,
        total_reads,
        elapsed.as_secs_f64() * 1000.0,
        ops_per_sec,
        percentile_us(&all_lats, 50) as f64,
        percentile_us(&all_lats, 99) as f64,
    );
    Ok(())
}

async fn bench_parallel_hybrid_queries(
    engine: &Arc<QueryEngine>,
    tasks: usize,
    total_queries: usize,
) -> Result<()> {
    let per_task = total_queries / tasks;
    let remainder = total_queries % tasks;
    let search_terms = Arc::new([
        "surrealkv lock-free writes",
        "tantivy bm25 delta buffer",
        "spreading activation recall",
        "uds auto-broker failover",
    ]);

    let start = Instant::now();
    let mut set: JoinSet<Result<(Vec<u64>, usize)>> = JoinSet::new();

    for t in 0..tasks {
        let count = per_task + usize::from(t < remainder);
        let engine = Arc::clone(engine);
        let search_terms = Arc::clone(&search_terms);
        set.spawn(async move {
            let mut lats = Vec::with_capacity(count);
            let mut hits_sum = 0usize;
            for i in 0..count {
                let term = search_terms[(t + i) % search_terms.len()];
                let ns = Namespace::parse("bench")?;
                let t0 = Instant::now();
                let res = engine.query(MemoryQuery {
                    query: Some(term.to_owned()),
                    namespace: Some(ns),
                    include_sub_namespaces: true,
                    status_filter: StatusFilter::ActiveOnly,
                    associate_depth: 2,
                    detail: DetailLevel::Cards,
                    limit: 12,
                    max_tokens: Some(1500),
                    ..MemoryQuery::default()
                })?;
                hits_sum += res.hits.len();
                lats.push(t0.elapsed().as_micros() as u64);
            }
            Ok((lats, hits_sum))
        });
    }

    let mut all_lats = Vec::with_capacity(total_queries);
    let mut hits_total = 0usize;
    while let Some(joined) = set.join_next().await {
        let (lats, hits) = joined??;
        all_lats.extend(lats);
        hits_total += hits;
    }
    let elapsed = start.elapsed();
    all_lats.sort_unstable();
    let qps = total_queries as f64 / elapsed.as_secs_f64();

    println!(
        "  query  | tasks={:<2} queries={:<4} | elapsed={:6.1}ms | {:9.1} qps   | p50={:6.2}ms p99={:6.2}ms | avg_hits={:.1}",
        tasks,
        total_queries,
        elapsed.as_secs_f64() * 1000.0,
        qps,
        percentile_us(&all_lats, 50) as f64 / 1000.0,
        percentile_us(&all_lats, 99) as f64 / 1000.0,
        hits_total as f64 / total_queries as f64,
    );
    Ok(())
}

async fn bench_mixed_read_write(
    store: &Arc<MemoryStore>,
    engine: &Arc<QueryEngine>,
    seed_id: MemoryId,
) -> Result<()> {
    let writer_tasks = 4usize;
    let writes_per_task = 150usize;
    let reader_tasks = 8usize;
    let queries_per_task = 150usize;

    let start = Instant::now();
    let mut writers: JoinSet<Result<Vec<u64>>> = JoinSet::new();
    for w in 0..writer_tasks {
        let store = Arc::clone(store);
        writers.spawn(async move {
            let mut lats = Vec::with_capacity(writes_per_task);
            for i in 0..writes_per_task {
                let idx = 500_000 + w * 10_000 + i;
                let t0 = Instant::now();
                store.remember(sample_draft(idx, Some(seed_id))).await?;
                lats.push(t0.elapsed().as_micros() as u64);
            }
            Ok(lats)
        });
    }

    let mut readers: JoinSet<Result<Vec<u64>>> = JoinSet::new();
    for r in 0..reader_tasks {
        let engine = Arc::clone(engine);
        readers.spawn(async move {
            let mut lats = Vec::with_capacity(queries_per_task);
            for i in 0..queries_per_task {
                let ns = Namespace::parse("bench")?;
                let t0 = Instant::now();
                let res = engine.query(MemoryQuery {
                    query: Some(if (r + i) % 2 == 0 {
                        "surrealkv lock-free writes".to_owned()
                    } else {
                        "spreading activation recall".to_owned()
                    }),
                    namespace: Some(ns),
                    include_sub_namespaces: true,
                    status_filter: StatusFilter::ActiveOnly,
                    associate_depth: 2,
                    detail: DetailLevel::Cards,
                    limit: 12,
                    max_tokens: Some(1500),
                    ..MemoryQuery::default()
                })?;
                ensure!(
                    !res.hits.is_empty(),
                    "expected non-empty hybrid query hits during mixed workload"
                );
                lats.push(t0.elapsed().as_micros() as u64);
                tokio::task::yield_now().await;
            }
            Ok(lats)
        });
    }

    let mut write_lats = Vec::new();
    while let Some(res) = writers.join_next().await {
        write_lats.extend(res??);
    }
    let write_elapsed = start.elapsed();

    let mut read_lats = Vec::new();
    while let Some(res) = readers.join_next().await {
        read_lats.extend(res??);
    }
    let total_elapsed = start.elapsed();

    write_lats.sort_unstable();
    read_lats.sort_unstable();
    let total_writes = writer_tasks * writes_per_task;
    let total_queries = reader_tasks * queries_per_task;

    println!(
        "  mixed  | writers={} ({} ops @ {:.1} ops/s, p50={:.2}ms p99={:.2}ms) | readers={} ({} queries @ {:.1} qps, p50={:.2}ms p99={:.2}ms)",
        writer_tasks,
        total_writes,
        total_writes as f64 / write_elapsed.as_secs_f64(),
        percentile_us(&write_lats, 50) as f64 / 1000.0,
        percentile_us(&write_lats, 99) as f64 / 1000.0,
        reader_tasks,
        total_queries,
        total_queries as f64 / total_elapsed.as_secs_f64(),
        percentile_us(&read_lats, 50) as f64 / 1000.0,
        percentile_us(&read_lats, 99) as f64 / 1000.0,
    );
    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    println!("=== mindex Phase 6 Concurrency & Throughput Benchmark ===");
    println!();

    println!("[1/4] Parallel Non-Blocking Writes (MemoryStore::remember, CaptureMode::Explicit):");
    for tasks in [1, 4, 8, 16] {
        bench_parallel_writes(tasks, 800, false).await?;
    }
    bench_parallel_writes(8, 200, true).await?;
    println!();

    let read_dir = TempBenchDir::create("reads")?;
    let store = Arc::new(MemoryStore::open(StoreConfig::new(read_dir.path().to_path_buf())).await?);
    let ids = seed_read_corpus(&store, 1000).await?;
    let engine = Arc::new(QueryEngine::new(Arc::clone(&store)));

    println!("[2/4] Parallel Lock-Free Point Lookups (1,000 persisted nodes):");
    for tasks in [1, 4, 8, 16] {
        bench_parallel_point_reads(&store, &ids, tasks, 20_000).await?;
    }
    println!();

    println!("[3/4] Parallel Hybrid Queries (BM25 + 2-hop Spreading Activation + Budget Pack):");
    for tasks in [1, 4, 8, 16] {
        bench_parallel_hybrid_queries(&engine, tasks, 1_200).await?;
    }
    println!();

    println!("[4/4] Concurrent Readers + Active Parallel Writers:");
    bench_mixed_read_write(&store, &engine, ids[0]).await?;

    store.close().await?;
    Ok(())
}
