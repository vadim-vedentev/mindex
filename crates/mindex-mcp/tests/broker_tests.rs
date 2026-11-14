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
    let mut handles = Vec::with_capacity(worker_count);

    for idx in 0..worker_count {
        let dir_clone = data_dir.clone();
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
