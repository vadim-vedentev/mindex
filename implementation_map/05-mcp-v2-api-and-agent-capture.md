# 05 — MCP v2.x API & Automatic Agent Capture Design

Canonical specification for `mindex-mcp` protocol compliance, tools, resources, prompts, and capture hygiene.

---

## 1. MCP v2.x (`2026-07-28`) Compliance via `rmcp 3.10+`

`mindex-mcp` uses the official Rust SDK (`rmcp` `3.10+`, `rmcp-macros`, `schemars` with JSON Schema `2020-12`) to target the **MCP `2026-07-28` specification** (while remaining backward compatible with `2025-11-25` clients):

1. **Stateless Core & Discovery (`server/discover`):**
   - Self-describing server metadata under `_meta["io.modelcontextprotocol/serverInfo"]`, capabilities for `tools`, `resources`, `prompts`, and `tasks`.
   - Zero mandatory session state required on the wire; any tool call is self-contained and safe across restarts or load-balanced/concurrent requests.
2. **Transports:**
   - **Streamable HTTP (`transport-streamable-http-server` via Axum):**
     - Unified `/mcp` endpoint validating `Mcp-Method`, `Mcp-Name`, and `MCP-Protocol-Version` headers.
     - Default bind `127.0.0.1:8742` (loopback-only with Host header allowlist against DNS rebinding; configurable via `--http`).
   - **`stdio` (`transport-io`):**
     - Strict JSON-RPC framing on `stdout`, diagnostics via `tracing` strictly to `stderr`.
     - Backed automatically by the UDS Auto-Broker (`03-concurrency-and-ipc.md`) so multiple local `stdio` agents share one database cleanly.
3. **Response Caching Metadata (`_meta["io.modelcontextprotocol/cache"]`):**
   - Tool/resource/prompt list responses (`tools/list`, `resources/list`, `prompts/list`): `ttlMs: 300_000, cacheScope: "private"`.
   - Immutable single-item resource reads (`mindex://memory/{id}`): `ttlMs: 86_400_000, cacheScope: "private"`.
   - Mutable/dynamic queries & graph views (`memory_query`, `mindex://namespace/.../recent`, `mindex://memory/{id}/graph`): `ttlMs: 0`.
4. **Tasks Extension (`sep-2663`) & MRTR:**
   - Long-running maintenance (`memory_maintain` full FTS rebuild / bulk JSONL import) returns a trackable MCP Task (`tasks/get`, `tasks/update`).
   - Optional Multi Round-Trip Request (MRTR / Elicitation) confirmation hook ONLY when `require_confirmation: true` is passed for destructive-semantic operations (e.g., retracting a high-trust `Verified` memory); automatic agent writes are never blocked by interactive prompts.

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
- **Output:** `{ stored: [{ id, created_at_ms, namespace, deduplicated_of?, effective_state }], warnings: string[] }`.

### 2.2 `memory_get` — Fetch by ID(s)
- **Inputs:** `ids: MemoryId | MemoryId[]`, `include_relations: bool` (default `true`), `include_history: bool` (default `false`), `follow_supersedes: bool` (default `false`), `as_of: Option<DateTime>`.
- **Output:** Full `MemoryItem`(s), `EffectiveState`, typed edges, and references.

### 2.3 `memory_query` — Associative & Filtered Recall
- **Inputs:**
  - `query`: optional keyword/phrase query
  - `seed_id`: optional `MemoryId` (associative seed even without keywords)
  - `namespace`: optional prefix filter (`include_sub_namespaces: bool`, default `true`)
  - `reference`: optional `{ kind?, value }` (e.g., git SHA prefix, file path, session ID)
  - `date_from` / `date_to`: optional RFC-3339 or relative offset (`"-7d"`, `"-24h"`)
  - `kinds` / `tags` / `status_filter` (`"active_only" | "include_inactive" | "contested_only" | "tasks_open"`)
  - `associate_depth`: `0..=3` (default `1`)
  - `follow_supersedes`: `bool` (default `true`)
  - `detail`: `"cards" | "hybrid" | "full"` (default `"cards"`)
  - `limit`: `1..=50` (default `10`), `max_tokens`: `Option<usize>` (default `2000`)
- **Output:** Ranked results with `MemoryCard`/full body, `effective_state`, `score`, `association_path`, `supersedes_matched`, `estimated_tokens`, `truncated`.

### 2.4 `memory_link` — Immutable Epistemic / Associative Assertion
- **Inputs:** `from_id: MemoryId` *(or inline `rationale` creating an assertion-only edge)*, `to_id: MemoryId`, `kind: EdgeKind` (`supersedes`, `retracts`, `resolves`, `refines`, `corroborates`, `contradicts`, `scopes`, `depends_on`, `caused_by`, `leads_to`, `relates_to`), `rationale?: String`, `session_id?: String`, `references?: RefTarget[]`.
- **Output:** `{ edge_id, created_at_ms, target_new_state }`.

### 2.5 `memory_context` — Single-Call Session Bootstrap
- **Inputs:** `namespace?: String`, `session_id?: String`, `git_branch?: String`, `active_files?: String[]`, `task_hint?: String`, `max_tokens?: usize` (default `1800`).
- **Behavior:** Runs parallel sub-queries for (a) recent `Decision`/`Pitfall`/`Fact` in namespace, (b) memories anchored to `active_files` or `git_branch`, (c) open `Task`s, and (d) `task_hint` associative matches; deduplicates, prioritizes `Verified`/`Pitfall` cards, and packs strictly inside `max_tokens`.

### 2.6 `memory_namespaces` — Domain Discovery & Stats
- **Inputs:** `prefix?: String`.
- **Output:** Namespace tree with active/superseded/contested counts and last-write timestamp.

### 2.7 `memory_maintain` — Maintenance, Snapshot Export/Import & Diagnostics
- **Inputs:** `action: "stats" | "scrub" | "rebuild_fts" | "export_jsonl" | "import_jsonl"`, `path?: String`.
- Supports MCP Tasks (`sep-2663`) for non-blocking background execution on rebuild/import/export.

---

## 3. MCP Resources & Prompts

### Resources (`resources/list` & `resources/templates/list`)
- `mindex://memory/{id}` — Readonly memory document (JSON or compact Markdown)
- `mindex://memory/{id}/graph` — 1–2 hop lineage & epistemic neighborhood
- `mindex://namespace/{domain}/recent` — Latest active memories under domain
- `mindex://session/{session_id}` — Memories & assertions anchored to an agent session
- `mindex://git/{oid}` — Memories anchored to a git commit/branch/file revision

### Prompts (`prompts/list`)
- `mindex_session_bootstrap` — Calls `memory_context` with workspace namespace, git branch, and active files before planning.
- `mindex_capture_policy` — Guides automatic vs explicit capture hygiene during a session.
- `mindex_session_wrapup` — Distills session outcomes into atomic memories, links `resolves`/`corroborates`/`supersedes`, and attaches session + git commit references.

---

## 4. Automatic & User-Demanded Agent Capture Guardrails

1. **Auto-Capture Deduplication (`capture_mode = "auto"`):**
   - Step 1: Probe `0x09dedup:<ns_hash>:<content_hash>` -> exact duplicate active memory returns `deduplicated_of: existing_id` without creating bloat (optionally attaching a new `Session` reference / lightweight `Corroborates` if `reinforce: true`).
   - Step 2: Check recent active items in the same namespace via 64-bit `simhash` (Hamming distance `<= 3`) -> flags near-duplicate to prevent runaway agent loop spam.
   - `capture_mode = "explicit"` (user asked "remember this") bypasses auto-suppression so explicit user intent is always persisted verbatim.
2. **Secret & Credential Redaction Guard:**
   - Fast compiled regex/entropy pre-write filter detects private key headers (`-----BEGIN ... PRIVATE KEY-----`), common API token prefixes (`sk-`, `ghp_`, `github_pat_`, `AKIA...`, Bearer JWTs) and rejects the write with a clear `SecretDetected` tool error instructing the agent to store non-secret references instead.
3. **Automatic Metadata Enrichment (Zero Extra Effort for Agents):**
   - If `references` omits `Session` while `session_id` is supplied at top level or in `_meta`, automatically inject `RefTarget::Session`.
   - Automatically split/normalize `tags` and `namespace` lowercase slugs.
