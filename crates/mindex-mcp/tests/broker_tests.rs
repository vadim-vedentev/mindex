use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use std::process::Stdio;
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

fn mindex_bin() -> &'static str {
    env!("CARGO_BIN_EXE_mindex")
}

async fn send_line(stdin: &mut ChildStdin, msg: &Value) -> Result<()> {
    let raw = serde_json::to_string(msg)?;
    stdin.write_all(raw.as_bytes()).await?;
    stdin.write_all(b"\n").await?;
    stdin.flush().await?;
    Ok(())
}

async fn read_line(reader: &mut BufReader<ChildStdout>) -> Result<Value> {
    let mut line = String::new();
    let n = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        reader.read_line(&mut line),
    )
    .await
    .map_err(|_| anyhow!("timed out waiting for child stdout line"))??;
    if n == 0 {
        return Err(anyhow!("unexpected EOF from child process stdout"));
    }
    Ok(serde_json::from_str(line.trim())?)
}

fn spawn_stdio_child(
    data_dir: &std::path::Path,
) -> Result<(Child, ChildStdin, BufReader<ChildStdout>)> {
    let mut child = Command::new(mindex_bin())
        .arg("--data-dir")
        .arg(data_dir)
        .arg("stdio")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("failed to capture child stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("failed to capture child stdout"))?;
    Ok((child, stdin, BufReader::new(stdout)))
}

#[tokio::test]
async fn concurrent_multi_process_stdio_processes_share_store() -> Result<()> {
    let dir = tempdir()?;
    let data_dir = dir.path().to_path_buf();

    let worker_count = 6_usize;
    let done_barrier = std::sync::Arc::new(tokio::sync::Barrier::new(worker_count));
    let mut handles = Vec::with_capacity(worker_count);

    for idx in 0..worker_count {
        let dir_clone = data_dir.clone();
        let barrier = std::sync::Arc::clone(&done_barrier);
        handles.push(tokio::spawn(async move {
            let (child, mut stdin, mut reader) = spawn_stdio_child(&dir_clone)?;

            send_line(
                &mut stdin,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-11-25",
                        "capabilities": {},
                        "clientInfo": { "name": format!("worker-{idx}"), "version": "1.0" }
                    }
                }),
            )
            .await?;
            let init = read_line(&mut reader).await?;
            assert_eq!(init["result"]["serverInfo"]["name"], "mindex");

            send_line(
                &mut stdin,
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
            )
            .await?;

            // Write 2 unique memories from each child process concurrently.
            for item_i in 0..2_usize {
                let tag = format!("proc-{idx}-item-{item_i}");
                send_line(
                    &mut stdin,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": 10 + item_i,
                        "method": "tools/call",
                        "params": {
                            "name": "memory_remember",
                            "arguments": {
                                "capture_mode": "explicit",
                                "items": {
                                    "namespace": "multiprocess/stress",
                                    "kind": "observation",
                                    "summary": format!("Concurrent broker write {tag} marker_multiprocess"),
                                    "tags": [tag]
                                }
                            }
                        }
                    }),
                )
                .await?;
                let resp = read_line(&mut reader).await?;
                assert_eq!(resp["result"]["isError"], false, "write failed: {resp}");
            }

            // Read back immediately from this process.
            send_line(
                &mut stdin,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tools/call",
                    "params": {
                        "name": "memory_query",
                        "arguments": {
                            "query": "marker_multiprocess",
                            "namespace": "multiprocess/stress",
                            "limit": 20
                        }
                    }
                }),
            )
            .await?;
            let query_resp = read_line(&mut reader).await?;
            assert!(
                query_resp["result"]["structuredContent"]["hits"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty()),
                "expected read-your-writes across broker: {query_resp}"
            );

            // Wait for all peers to finish writes/reads before any process (including the leader) closes stdio.
            let _ = barrier.wait().await;

            drop(stdin);
            drop(reader);
            let output =
                tokio::time::timeout(std::time::Duration::from_secs(10), child.wait_with_output())
                    .await
                    .map_err(|_| anyhow!("child {idx} did not exit cleanly"))??;
            let stderr_text = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "child {idx} exited with {}: stderr={stderr_text}",
                output.status
            );
            anyhow::Ok(())
        }));
    }

    for h in handles {
        h.await??;
    }

    // Verify all 12 memories (6 processes * 2 items) are durably stored via CLI inspect --json.
    let inspect_out = Command::new(mindex_bin())
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("inspect")
        .arg("--prefix")
        .arg("multiprocess/stress")
        .arg("--limit")
        .arg("30")
        .arg("--json")
        .output()
        .await?;
    assert!(inspect_out.status.success());
    let inspect_json: Value = serde_json::from_slice(&inspect_out.stdout)?;
    assert_eq!(inspect_json["stats"]["total_memories"], 12);

    Ok(())
}

#[tokio::test]
async fn leader_handoff_preserves_running_follower_session() -> Result<()> {
    let dir = tempdir()?;
    let data_dir = dir.path().to_path_buf();

    // Start Process A cleanly first so it wins mindex.lock as Leader.
    let (mut child_a, mut stdin_a, mut reader_a) = spawn_stdio_child(&data_dir)?;
    send_line(
        &mut stdin_a,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": { "name": "leader-a", "version": "1.0" }
            }
        }),
    )
    .await?;
    let _ = read_line(&mut reader_a).await?;
    send_line(
        &mut stdin_a,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;
    send_line(
        &mut stdin_a,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": {
                        "namespace": "handoff/test",
                        "kind": "fact",
                        "summary": "Initial fact written by Leader A before handoff"
                    }
                }
            }
        }),
    )
    .await?;
    let rem_a = read_line(&mut reader_a).await?;
    assert_eq!(rem_a["result"]["isError"], false);

    // Start Process B as Follower connecting to Leader A via mindex.sock.
    let (mut child_b, mut stdin_b, mut reader_b) = spawn_stdio_child(&data_dir)?;
    send_line(
        &mut stdin_b,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": { "name": "follower-b", "version": "1.0" }
            }
        }),
    )
    .await?;
    let init_b = read_line(&mut reader_b).await?;
    assert_eq!(init_b["result"]["serverInfo"]["name"], "mindex");
    send_line(
        &mut stdin_b,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;

    // Process B reads Leader A's fact over UDS before handoff.
    send_line(
        &mut stdin_b,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "memory_query",
                "arguments": { "query": "Leader A", "namespace": "handoff/test" }
            }
        }),
    )
    .await?;
    let q1 = read_line(&mut reader_b).await?;
    assert_eq!(
        q1["result"]["structuredContent"]["hits"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    // Leader A finishes and closes its stdin while Follower B remains open!
    drop(stdin_a);
    let status_a = tokio::time::timeout(std::time::Duration::from_secs(10), child_a.wait())
        .await
        .map_err(|_| anyhow!("Leader A did not exit"))??;
    assert!(status_a.success());

    // Continue issuing calls on Follower B's unbroken stdio stream — B must self-promote cleanly.
    send_line(
        &mut stdin_b,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": {
                        "namespace": "handoff/test",
                        "kind": "fact",
                        "summary": "Follow-up fact written by promoted Follower B after Leader A exited"
                    }
                }
            }
        }),
    )
    .await?;
    let rem_b = read_line(&mut reader_b).await?;
    assert_eq!(
        rem_b["result"]["isError"], false,
        "post-handoff write failed: {rem_b}"
    );

    send_line(
        &mut stdin_b,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "memory_namespaces",
                "arguments": { "prefix": "handoff/test" }
            }
        }),
    )
    .await?;
    let ns_b = read_line(&mut reader_b).await?;
    assert_eq!(
        ns_b["result"]["structuredContent"]["namespaces"][0]["total_items"],
        2
    );

    drop(stdin_b);
    let status_b = tokio::time::timeout(std::time::Duration::from_secs(10), child_b.wait())
        .await
        .map_err(|_| anyhow!("Follower B did not exit cleanly"))??;
    assert!(status_b.success());

    Ok(())
}

#[tokio::test]
async fn cli_inspect_export_readonly_dir_and_unix_socket_mode() -> Result<()> {
    let dir = tempdir()?;
    let missing_dir = dir.path().join("never_created");

    // 1. `mindex inspect` on a nonexistent data_dir must succeed read-only without creating files.
    let inspect_missing = Command::new(mindex_bin())
        .arg("--data-dir")
        .arg(&missing_dir)
        .args(["inspect", "--json"])
        .output()
        .await?;
    assert!(inspect_missing.status.success());
    assert!(
        !missing_dir.exists(),
        "inspect must not create nonexistent data_dir"
    );
    let missing_json: Value = serde_json::from_slice(&inspect_missing.stdout)?;
    assert_eq!(missing_json["exists"], false);
    assert_eq!(missing_json["stats"]["total_memories"], 0);

    // 2. Start active stdio Leader and verify CLI inspect + external export forward over UDS.
    let data_dir = dir.path().join("live");
    let (mut child, mut stdin, mut reader) = spawn_stdio_child(&data_dir)?;
    send_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "cli-test", "version": "1.0" }
            }
        }),
    )
    .await?;
    let _ = read_line(&mut reader).await?;
    send_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let sock_meta = std::fs::metadata(data_dir.join("mindex.sock"))?;
        assert_eq!(sock_meta.permissions().mode() & 0o777, 0o600);
    }

    send_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": {
                        "namespace": "cli/uds",
                        "kind": "fact",
                        "summary": "Visible via CLI inspect over active UDS broker"
                    }
                }
            }
        }),
    )
    .await?;
    let rem = read_line(&mut reader).await?;
    assert_eq!(rem["result"]["isError"], false);

    let inspect_live = Command::new(mindex_bin())
        .arg("--data-dir")
        .arg(&data_dir)
        .args(["inspect", "--prefix", "cli/uds", "--json"])
        .output()
        .await?;
    assert!(inspect_live.status.success());
    let live_json: Value = serde_json::from_slice(&inspect_live.stdout)?;
    assert_eq!(live_json["exists"], true);
    assert_eq!(live_json["stats"]["total_memories"], 1);
    assert_eq!(live_json["recent"].as_array().map(Vec::len), Some(1));

    // Local CLI export to a path outside data_dir is allowed over UDS.
    let export_out = dir.path().join("external_export.jsonl");
    let export_cmd = Command::new(mindex_bin())
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("export")
        .arg(&export_out)
        .output()
        .await?;
    assert!(
        export_cmd.status.success(),
        "export stderr: {}",
        String::from_utf8_lossy(&export_cmd.stderr)
    );
    let export_json: Value = serde_json::from_slice(&export_cmd.stdout)?;
    assert_eq!(export_json["records_exported"], 1);
    assert!(export_out.is_file());

    drop(stdin);
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
        .await
        .map_err(|_| anyhow!("leader child did not exit cleanly"))??;
    assert!(status.success());
    Ok(())
}

#[tokio::test]
async fn fragmented_large_frames_failover_idempotency_and_sigkill_recovery() -> Result<()> {
    use tokio::io::AsyncReadExt;

    let dir = tempdir()?;
    let data_dir = dir.path().join("failover");
    std::fs::create_dir_all(&data_dir)?;
    let lock_path = data_dir.join("mindex.lock");
    let sock_path = data_dir.join("mindex.sock");

    // Step A: deterministic mid-flight disconnect test using a stalling mock leader socket.
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)?;
    lock_file.try_lock()?;
    let listener = tokio::net::UnixListener::bind(&sock_path)?;

    let (mut follower, mut stdin_f, mut reader_f) = spawn_stdio_child(&data_dir)?;
    let (mut mock_conn, _) =
        tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
            .await
            .map_err(|_| anyhow!("follower never connected to mock UDS"))??;

    // Initialize Follower through mock UDS so `init_params` + `saw_initialized` are recorded.
    send_line(
        &mut stdin_f,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "stall-test", "version": "1.0" }
            }
        }),
    )
    .await?;

    let mut mock_reader = BufReader::new(&mut mock_conn);
    let mut first_line = String::new();
    tokio::io::AsyncBufReadExt::read_line(&mut mock_reader, &mut first_line).await?;
    let init_req: Value = serde_json::from_str(first_line.trim())?;
    assert_eq!(init_req["method"], "initialize");
    let init_ok = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "protocolVersion": "2026-07-28",
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "mindex", "version": env!("CARGO_PKG_VERSION") }
        }
    }))?;
    mock_reader
        .get_mut()
        .write_all(format!("{init_ok}\n").as_bytes())
        .await?;
    let _ = read_line(&mut reader_f).await?;

    send_line(
        &mut stdin_f,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;

    // Send BOTH a non-idempotent mutation (id 50) and an idempotent read (id 51) before killing mock leader.
    send_line(
        &mut stdin_f,
        &json!({
            "jsonrpc": "2.0",
            "id": 50,
            "method": "tools/call",
            "params": {
                "name": "memory_remember",
                "arguments": {
                    "items": {
                        "namespace": "failover/test",
                        "kind": "fact",
                        "summary": "Ambiguous in-flight mutation must not be duplicated on failover"
                    }
                }
            }
        }),
    )
    .await?;
    send_line(
        &mut stdin_f,
        &json!({
            "jsonrpc": "2.0",
            "id": 51,
            "method": "tools/call",
            "params": {
                "name": "memory_namespaces",
                "arguments": {}
            }
        }),
    )
    .await?;

    // Wait until mock socket receives notification + id 50 + id 51 (4 lines total from initialize onward).
    let mut buf = Vec::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let mut chunk = [0_u8; 1024];
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(anyhow!(
                "timed out reading in-flight requests from mock UDS"
            ));
        }
        let n = tokio::time::timeout(rem, mock_reader.get_mut().read(&mut chunk))
            .await
            .map_err(|_| anyhow!("read timeout waiting for in-flight requests"))??;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        let lines = buf.iter().filter(|b| **b == b'\n').count();
        if lines >= 3 {
            break;
        }
    }

    // Drop mock leader abruptly without answering id 50 or id 51!
    drop(mock_conn);
    drop(listener);
    let _ = std::fs::remove_file(&sock_path);
    drop(lock_file);

    // Collect responses for both 50 and 51.
    let mut r50: Option<Value> = None;
    let mut r51: Option<Value> = None;
    for _ in 0..2 {
        let msg = read_line(&mut reader_f).await?;
        if msg["id"] == 50 {
            r50 = Some(msg);
        } else if msg["id"] == 51 {
            r51 = Some(msg);
        }
    }
    let msg50 = r50.ok_or_else(|| anyhow!("missing response for id 50"))?;
    assert_eq!(msg50["error"]["code"], -32000);
    let msg51 = r51.ok_or_else(|| anyhow!("missing response for id 51"))?;
    assert_eq!(msg51["result"]["isError"], false);
    // Confirm id 50 was NOT replayed onto promoted leader: store must still have 0 memories!
    assert_eq!(msg51["result"]["structuredContent"]["count"], 0);

    // Step B: fragmented large (>90 KB) JSON-RPC batch frame delivered in small 128-byte slices.
    let big_items: Vec<Value> = (0..16)
        .map(|i| {
            json!({
                "namespace": "failover/large",
                "kind": "fact",
                "summary": format!("Fragmented large frame item #{i}"),
                "body": format!("chunk-{i:02}-{}", "x".repeat(6000))
            })
        })
        .collect();
    let big_req = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": 52,
        "method": "tools/call",
        "params": {
            "name": "memory_remember",
            "arguments": {
                "capture_mode": "explicit",
                "items": big_items
            }
        }
    }))?;
    assert!(big_req.len() > 90_000);
    let mut payload = big_req.into_bytes();
    payload.push(b'\n');
    for chunk in payload.chunks(128) {
        stdin_f.write_all(chunk).await?;
        stdin_f.flush().await?;
    }
    let msg52 = read_line(&mut reader_f).await?;
    assert_eq!(msg52["id"], 52);
    assert_eq!(
        msg52["result"]["isError"], false,
        "unexpected msg52: {msg52}"
    );

    // Shut down promoted leader via kill, then spawn a fresh process to verify stale socket cleanup!
    follower.kill().await?;
    let _ = follower.wait().await;
    assert!(
        sock_path.exists(),
        "stale mindex.sock remains after abrupt kill"
    );

    let (mut child2, mut stdin2, mut reader2) = spawn_stdio_child(&data_dir)?;
    send_line(
        &mut stdin2,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "recovery-test", "version": "1.0" }
            }
        }),
    )
    .await?;
    let init2 = read_line(&mut reader2).await?;
    assert_eq!(init2["result"]["serverInfo"]["name"], "mindex");
    send_line(
        &mut stdin2,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;
    send_line(
        &mut stdin2,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "memory_namespaces", "arguments": {} }
        }),
    )
    .await?;
    let ns2 = read_line(&mut reader2).await?;
    assert_eq!(ns2["result"]["structuredContent"]["count"], 1);

    drop(stdin2);
    let st2 = tokio::time::timeout(std::time::Duration::from_secs(10), child2.wait())
        .await
        .map_err(|_| anyhow!("recovered leader failed to exit"))??;
    assert!(st2.success());
    Ok(())
}

#[tokio::test]
async fn in_flight_initialize_failover_and_non_request_id_frames() -> Result<()> {
    let dir = tempdir()?;
    let data_dir = dir.path().join("init_failover");
    std::fs::create_dir_all(&data_dir)?;
    let lock_path = data_dir.join("mindex.lock");
    let sock_path = data_dir.join("mindex.sock");

    // Hold lock + bind stalling mock leader socket that drops BEFORE answering `initialize`.
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)?;
    lock_file.try_lock()?;
    let listener = tokio::net::UnixListener::bind(&sock_path)?;

    let (mut follower, mut stdin_f, mut reader_f) = spawn_stdio_child(&data_dir)?;
    let (mut mock_conn, _) =
        tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
            .await
            .map_err(|_| anyhow!("follower never connected to mock UDS"))??;

    send_line(
        &mut stdin_f,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "init-race", "version": "1.0" }
            }
        }),
    )
    .await?;

    // Confirm mock received `initialize`, then abruptly release lock + close mock without replying.
    let mut mock_reader = BufReader::new(&mut mock_conn);
    let mut first_line = String::new();
    tokio::io::AsyncBufReadExt::read_line(&mut mock_reader, &mut first_line).await?;
    let init_req: Value = serde_json::from_str(first_line.trim())?;
    assert_eq!(init_req["method"], "initialize");

    drop(mock_conn);
    drop(listener);
    let _ = std::fs::remove_file(&sock_path);
    drop(lock_file);

    // Follower must self-promote and replay `initialize` ONCE (no double-initialize error).
    let init_resp = read_line(&mut reader_f).await?;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "mindex");

    send_line(
        &mut stdin_f,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await?;
    send_line(
        &mut stdin_f,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "memory_namespaces", "arguments": {} }
        }),
    )
    .await?;
    let ns_resp = read_line(&mut reader_f).await?;
    assert_eq!(ns_resp["id"], 2);
    assert_eq!(ns_resp["result"]["isError"], false);

    // A client frame carrying `id` without `method` (e.g., stray response) must NOT leak in_flight
    // or hang EOF shutdown.
    send_line(
        &mut stdin_f,
        &json!({ "jsonrpc": "2.0", "id": 999, "result": {} }),
    )
    .await?;

    drop(stdin_f);
    let status = tokio::time::timeout(std::time::Duration::from_secs(10), follower.wait())
        .await
        .map_err(|_| anyhow!("follower hung on EOF after stray response frame"))??;
    assert!(status.success());
    Ok(())
}
