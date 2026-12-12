# 05 — MCP v2.x API & Automatic Agent Capture Design

Canonical specification for `mindex-mcp` protocol compliance, tools, resources, prompts, and capture hygiene.

---

## 1. MCP v2.x (`2026-07-28`) Compliance via `rmcp 3.10+`

`mindex-mcp` uses the official Rust SDK (`rmcp` `3.10+`) and derives JSON Schema `2020-12` tool schemas directly from `mindex-core` and `mindex-query` (`schemars` features) to target the **MCP `2026-07-28` specification** (while remaining backward compatible with `2025-11-25` clients):

1. **Stateless Core & Non-Blocking Tokio Runtime Isolation:**
   - Self-describing server metadata under `_meta["io.modelcontextprotocol/serverInfo"]`, capabilities for `tools`, `resources`, `prompts`, and `tasks`.
   - Zero mandatory session state required on the wire; all blocking synchronous store, query, resource read, export, and scrub calls execute inside `tokio::task::spawn_blocking` so concurrent requests never stall Tokio reactor threads.
2. **Transports, DNS-Rebinding Defense & Snapshot Containment Security:**
   - **Streamable HTTP (`transport-streamable-http-server` via Axum):**
     - Unified `/mcp` endpoint validating `Mcp-Method`, `Mcp-Name`, and `MCP-Protocol-Version` headers, bound to `127.0.0.1:8742` by default, guarded by Axum middleware enforcing loopback/allowed `Host` and rejecting non-loopback browser `Origin` headers with `403 Forbidden`.
     - Runs with `allow_external_paths = false`: `export_jsonl` / `import_jsonl` canonicalize nearest existing ancestors inside `spawn_blocking` and enforce strict containment inside `<data_dir>/snapshots/`, blocking `..` traversal, external absolute paths, symlink escapes, and overwrites of live `kv/`/`fts/`/`mindex.lock`/`mindex.sock` files.
   - **`stdio` (`transport-io`) & Local CLI UDS:**
     - Strict JSON-RPC framing on `stdout`, diagnostics via `tracing` strictly to `stderr`.
     - Backed automatically by the `LinesCodec` UDS Auto-Broker (`03-concurrency-and-ipc.md`) with `allow_external_paths = true` for trusted local CLI/stdio workflows.
3. **Response Caching Metadata (`_meta["io.modelcontextprotocol/cache"]`):**
   - `tools/list` (cached in `LazyLock`), `resources/templates/list`, `prompts/list`: `ttlMs: 300_000, cacheScope: "private"`.
   - `resources/list` (dynamic stats & top namespaces snapshot): `ttlMs: 5_000, cacheScope: "private"`.
   - Immutable single-item resource reads (`mindex://memory/{id}` — returns strictly immutable `MemoryItem` without mutable `effective_state`): `ttlMs: 86_400_000, cacheScope: "private"`.
   - Mutable/dynamic queries, stats & graph views (`memory_query`, `mindex://stats`, `mindex://namespace/.../recent`, `mindex://memory/{id}/graph`): `ttlMs: 0`.
4. **Tasks Extension (`sep-2663`) & MRTR:**
   - Long-running maintenance (`memory_maintain` with `async_task: true` when client capabilities advertise Tasks support) returns a trackable MCP Task (`tasks/get`, `tasks/update`, `tasks/cancel`).
   - Optional Multi Round-Trip Request (MRTR / Elicitation) confirmation hook ONLY when `require_confirmation: true` is passed for destructive-semantic operations (e.g., retracting a high-trust `Verified` memory); declining (`action != "accept"` or `confirm == false`) terminates cleanly with `{ cancelled: true }` rather than re-prompting. Automatic agent writes are never blocked by interactive prompts.

---

## 2. MCP Tools Surface (7 Focused, Low-Overhead Tools)

### 2.1 `memory_remember` — Store Single or Batch Memories
Designed for **zero-friction automatic capture** and **explicit user demand**:
- **Inputs:**
  - `items`: single object OR array of 1..=32 items (allows single-call turn wrap-up batching), each with:
    - `summary`: string *(<= 280 bytes; auto-derived from first line/sentence of `body` if omitted)*
    - `body`: string *(optional if `summary` suffices; <= 8,192 bytes)*
    - `namespace`: string *(default `"default"`; recommended convention `"repo/<name>/<area>"` or `"user/preferences"`)*
    - `kind`: `"fact" | "decision" | "procedure" | "pitfall" | "observation" | "task" | "session_digest"` *(default `"observation"`)*
    - `tags`: `string[]`
    - `references`: `RefTarget[]` *(git commit/branch, session ID, file span, URI)*
    - `relations`: `{ target_id, kind: EdgeKind, rationale? }[]`
  - `capture_mode`: `"auto" | "explicit"` *(default `"auto"`)*
  - `session_id` / `agent`: optional top-level defaults applied to all items in the batch.
- **Output:** `{ stored: [{ id, kind, created_at_ms, namespace, deduplicated_of?, edges_created, effective_state }], warnings: string[] }` *(includes soft-body warnings when a newly stored `body` exceeds `SOFT_BODY_BYTES = 2048` bytes and dedup suppression warnings)*.

### 2.2 `memory_get` — Fetch by ID(s)
- **Inputs:** `ids: MemoryId | MemoryId[]` (`1..=64` IDs), `include_relations: bool` (default `true`), `include_history: bool` (default `false`), `follow_supersedes: bool` (default `false`), `as_of: Option<DateTime>`, `neighbor_depth: Option<u8>` (`0..=2`, default `0`).
- **Output:** `{ memories: [...], count }` containing full `MemoryItem`(s), `EffectiveState`, typed edges, references, and optional lineage/neighbor views.

### 2.3 `memory_query` — Associative & Filtered Recall
- **Inputs:**
  - `query`: optional keyword/phrase query
  - `seed_id`: optional `MemoryId` (associative seed even without keywords)
  - `namespace`: optional prefix filter (`include_sub_namespaces: bool`, default `true`)
  - `reference`: optional `{ kind?, value }` (e.g., git SHA prefix, file path, session ID)
  - `date_from` / `date_to` / `as_of`: optional RFC-3339 or relative offset (`"-7d"`, `"-24h"`)
  - `kinds` / `tags` / `status_filter` (`"active_only" | "include_inactive" | "contested_only" | "tasks_open"`)
  - `associate_depth`: `0..=3` (default `1`)
  - `follow_supersedes`: `bool` (default `true`)
  - `detail`: `"cards" | "hybrid" | "full"` (default `"cards"`)
  - `limit`: `1..=50` (default `10`), `max_tokens`: `Option<usize>` (default `2000`), `cursor`: optional opaque keyset pagination cursor
- **Output:** Ranked results with `MemoryCard`/full body (plus 1-hop `edges` in `full`), `effective_state`, `score`, `association_reasons`, `supersedes_matched`, `estimated_tokens`, `truncated`, `next_cursor` (invalid cursor maps to JSON-RPC `INVALID_PARAMS`).

### 2.4 `memory_link` — Immutable Epistemic / Associative Assertion
- **Inputs:** `from_id?: MemoryId` *(or inline `rationale` creating an assertion-only anchor memory + edge atomically in one transaction)*, `to_id: MemoryId`, `kind: EdgeKind` (`supersedes`, `retracts`, `resolves`, `refines`, `merges`, `splits_from`, `corroborates`, `contradicts`, `scopes`, `depends_on`, `caused_by`, `leads_to`, `relates_to`), `rationale?: String`, `session_id?: String`, `namespace?: String`, `references?: RefTarget[]` *(only permitted when `from_id` is omitted for inline anchor creation)*, `require_confirmation?: bool` (default `false`).
- Validates argument shape (`from_id`, `to_id`, self-link guard, rejecting `from_id` + non-empty `references` as `invalid_link_args`, secret/length checks on `rationale`/`session_id`, inline rationale/namespace) and RAM `node_meta` / `effective_state` existence *before* triggering optional MRTR confirmation, avoiding wasted round-trips and disk seeks.
- **Output:** `{ edge_id, from_id, to_id, kind, created_at_ms, target_new_state }` (or `{ cancelled: true, reason: "user_declined", to_id, kind }` if MRTR confirmation is declined).

### 2.5 `memory_context` — Single-Call Session Bootstrap
- **Inputs:** `namespace?: String`, `session_id?: String`, `git_branch?: String`, `active_files?: String[]` (`<= 64` paths), `task_hint?: String`, `max_tokens?: usize` (default `1800`).
- **Behavior:** Executes sub-queries for (a) `task_hint` associative matches, (b) memories anchored to `active_files` or `git_branch`, (c) recent `Decision`/`Pitfall`/`Fact`/open `Task` items in namespace, and (d) current `session_id` memories inside a single `spawn_blocking` turn; deduplicates, prioritizes `Verified`/`Pitfall` cards, and packs strictly inside `max_tokens`.

### 2.6 `memory_namespaces` — Domain Discovery & Stats
- **Inputs:** `prefix?: String`.
- **Output:** Namespace tree with active/superseded/contested counts and last-write timestamp.

### 2.7 `memory_maintain` — Maintenance, Snapshot Export/Import & Diagnostics
- **Inputs:** `action: "stats" | "scrub" | "rebuild_fts" | "export_jsonl" | "import_jsonl"`, `path?: String`, `async_task?: bool` (default `false`).
- `"scrub"` delegates to `store.scrub()`, returning `scanned_items`, `scanned_edges`, and structured `findings` (secret leaks, invalid payloads, self/dangling edge endpoints).
- `"export_jsonl"` / `"import_jsonl"` enforce strict `<data_dir>/snapshots/` containment when `allow_external_paths = false` (HTTP `/mcp`), while permitting arbitrary paths on trusted local CLI/UDS transports (`allow_external_paths = true`).
- Supports MCP Tasks (`sep-2663`) when `async_task: true` and client Tasks capability is advertised.

---

## 3. MCP Resources & Prompts

### Resources (`resources/list` & `resources/templates/list`)
- `mindex://stats` — Live store statistics (`total_memories`, `total_edges`, `pending_fts_docs`, `namespaces`; `ttlMs: 0`)
- `mindex://memory/{id}` — Immutable readonly memory item JSON (`ttlMs: 86_400_000`; use `/graph` or `memory_get` for live `effective_state`)
- `mindex://memory/{id}/graph` — 1–2 hop lineage & epistemic neighborhood (`ttlMs: 0`)
- `mindex://namespace/{domain}/recent` — Latest active memories under domain (`ttlMs: 0`)
- `mindex://session/{session_id}` — Memories & assertions anchored to an agent session (`ttlMs: 0`)
- `mindex://git/{oid}` — Memories anchored to a git commit/branch/file revision (`ttlMs: 0`)

### Prompts (`prompts/list`)
- `mindex_session_bootstrap` — Accepts optional `namespace`, `session_id`, and `task_hint` and guides calling `memory_context` before planning.
- `mindex_capture_policy` — Guides automatic vs explicit capture hygiene during a session.
- `mindex_session_wrapup` — Distills session outcomes into atomic memories, links `resolves`/`corroborates`/`supersedes`, and attaches session + git commit references.

---

## 4. Automatic & User-Demanded Agent Capture Guardrails

1. **Auto-Capture Deduplication (`capture_mode = "auto"`):**
   - Step 1: Probe in-RAM `HotGraphCache::dedup_exact` (coordinated by a 64-stripe `ns`-hash mutex) -> exact duplicate active memory returns `deduplicated_of: existing_id` without creating bloat.
   - Step 2: Check recent active items in the same namespace via 64-bit `simhash` (Hamming distance `<= 3`) -> flags near-duplicate to prevent runaway agent loop spam.
   - `capture_mode = "explicit"` (user asked "remember this") bypasses auto-suppression so explicit user intent is always persisted verbatim.
2. **Secret & Credential Redaction Guard:**
   - Single-pass compiled `RegexSet` pre-write filter detects private key headers (`-----BEGIN ... PRIVATE KEY-----`), API token prefixes (`sk-`, `sk_live_`/`rk_live_`, `ghp_`/`gho_`..., `github_pat_`, `glpat-`, `xox...` `slack_token`, `AKIA...`, Bearer JWTs) across `summary`, `body`, normalized `tags`, `source.session_id`, `source.agent`, edge `rationale`/`session_id`, and all `RefTarget` text fields (`RefTarget::visit_text_fields`), rejecting the write with a clear `SecretDetected` tool error instructing the agent to store non-secret references instead.
3. **Automatic Metadata Enrichment (Single Core Pass):**
   - `mindex_core::validate_and_build` automatically injects `RefTarget::Session` if `source.session_id` is present and not already attached, while normalizing `tags` and lowercase `namespace` slugs.
