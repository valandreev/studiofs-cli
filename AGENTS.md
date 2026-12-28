# StudioFS agent contract

StudioFS is a Rust 2024 workspace for a local-first filesystem over
S3-compatible object storage with PostgreSQL-backed shared metadata. The mounted
foreground path must remain autonomous: local `redb` state serves the mount,
while PostgreSQL and object storage provide bootstrap, replication, and payload
publication.

## Instruction precedence and scope

- User instructions take precedence over skills and this file. A nested
  `AGENTS.md` is more specific than this file for work below its directory.
- Read the task-relevant contract and ADRs before editing. If instructions or
  skills conflict, name the exact source and follow the higher-priority rule.
- Start by recording the repository root, current branch, and `git status`.
  Preserve unrelated user changes; never use `git reset --hard` or destructive
  checkout operations without explicit authorization.
- Treat an action request as authorization to carry the work through to a
  reviewable result. Ask a question only for a genuine blocker or an
  irreversible external action after the reversible preparation is complete.

## Task workflow

1. Start from the supplied issue, artifact, failing test, commit, or review
   comment. Trace the actual code/event path before proposing a fix.
2. Use an ExecPlan for a significant feature, refactor, or multi-crate change;
   follow `.agent/PLANS.md` and keep the plan living. Small documentation or
   one-file fixes can use the same loop without a new plan.
3. Use test-driven development (TDD) for each behavior change, including
   review fixes. First add or select a focused test and run it against the
   current code. Confirm it fails for the expected reason (red). A broken
   environment or a filter that selects no tests cannot establish red.
4. Make the smallest change that passes the same test (green). Refactor with
   the test passing, then rerun it and relevant regression controls. Preserve
   existing commits, public contracts, security boundaries, and platform behavior.
5. Record the test commands, observed failure and passing counts in the handoff.
   For a behavior-preserving refactor, establish passing characterization tests
   first. For documentation-only edits, check the affected examples and links.
6. Validate the changed behavior with focused, nonzero tests and inspect the
   final diff. Report exactly what was run and what remains environment-gated.

## Discovery and external references

Use the Codebase Memory MCP first for code structure. Each machine keeps its
own persistent index in the local Codebase Memory cache, by default
`~/.cache/codebase-memory-mcp` (on Windows,
`%USERPROFILE%\.cache\codebase-memory-mcp`). Keep this cache outside the
repository and on local storage, not a shared or network filesystem.
Use `list_projects` to select the entry whose `root_path` is this checkout;
project names can differ between machines and clone paths. Omit `name` when
manually indexing so the local path-derived project is reused.

```text
index_repository(repo_path="<absolute repository root>", persistence=false)
```

Do not persist or commit `.codebase-memory/` artifacts. Keep `auto_index=true`,
`auto_watch=true`, and `watcher_enabled=true` on each machine so new checkouts
are indexed and existing indexes stay current; these settings are machine-local.
`watcher_enabled` is read when the daemon starts, so restart the daemon after
changing it.

If the MCP tools are not exposed in the current agent session, use the local
`codebase-memory-mcp` CLI when available and verify the project name with
`list_projects`; otherwise continue with `rg` and direct source inspection.

`.gitignore` excludes the entire `.codebase-memory/` directory. Each machine's
first index is local; its watcher refreshes that local index after source or Git
changes. Do not use Git as a Codebase Memory synchronization mechanism.

The MCP tools:

1. `search_graph` finds symbols and exact qualified names.
2. `trace_path` finds callers and callees.
3. `get_code_snippet` reads a symbol after discovery.
4. `query_graph` handles multi-hop questions; `search_code` adds graph context.
5. `check_index_coverage`/`index_status` establish coverage before relying on
   a graph result. Parse-partial and excluded files require direct inspection.

Use `rg`/PowerShell for literals, logs, configuration, Markdown, scripts, and
any graph-missed range. The graph is a discovery aid, never proof of exhaustive
absence. Use Context7 for current third-party library documentation and `gh`
for GitHub state. Use the configured Linear integration for issue operations;
Linear issues and GitHub comments are written in English.

Read these entry points as needed:

- `docs/local-first-rust-contract.md` — canonical mounted-IO contract
- `docs/architecture.md` — system boundaries and data flow
- `docs/agents-coding-guide.md` — detailed Rust and lifecycle rules
- `docs/local-first-validation-matrix.md` — invariant-to-test mapping
- `docs/platform-bridges.md` — FUSE/WinFSP adapter contract
- `docs/development.md`, `docs/tests.md`, `docs/contributing.md` — commands and gates
- `docs/agents/domain.md`, `docs/agents/issue-tracker.md` — domain and Linear rules

## Architecture invariants

- Dependency direction is `domain <- ports <- application <- adapters/runtime/API`.
- Foreground metadata operations use the local `redb` view. PostgreSQL is not a
  foreground read dependency; it bootstraps and replicates shared state.
- Local writer state can be newer than peer-visible state. Foreign apply must
  not overwrite newer local authority state.
- Publish invalidation/intents after the local commit, retain old namespace
  identity before rename/unlink replacement, and never recache a result that
  crossed invalidation.
- `write`, `flush`, `fsync`, and handle release have distinct local durability
  contracts. Do not add synchronous remote publication to callbacks.
- Client support window: a schema change in minor line 0.N keeps 0.(N-1).x
  clients (0.2.5+ for the 0.2 line) able to mount, read, write and delete as
  read-write clients for all of 0.N; they may only lose new features. Support
  may be dropped from 0.(N+1) on. Pre-0.2.5 and
  out-of-window releases get no compatibility code or tests. The full rule is
  in `docs/persisted-format-compatibility.md`.
- After 0.3.0, downgrading a client to an earlier release is not guaranteed.
  Do not promise it or mention it in release notes or upgrade instructions. The
  published 0.3.0 text about returning to 0.2.8 stays as it is. This does not
  change the client support window above.
- Credentials, full DSNs, tokens, and secret-bearing configuration must not
  appear in `Debug`, rendered errors, logs, plans, commits, or final reports.

## Rust, concurrency, and platform work

- Keep workspace lints in the root `Cargo.toml`. Use
  `#[expect(..., reason = "...")]` for justified production exceptions.
- Prefer typed `Result` errors, narrow ownership, and explicit async lifecycle.
  Join or otherwise own background tasks before releasing resources they retain.
- Follow the lock order implemented and documented by
  `crates/studiofs-vfs/src/lock_order.rs`. For races, synchronize on the actual
  condition with a bounded wait; never use sleeps or retry loops as proof.
- Use the narrowest `cfg` guard. Unit/compile checks do not prove a live FUSE or
  WinFSP mount, and a focused E2E runner check does not prove the full scenario
  gate. Preserve artifacts and state the unavailable prerequisite.
- Load `.env` only when the requested test needs it; import values without
  printing the file or secrets. Put temporary artifacts under `target/`.

## Qualification workflow

Use the [pre-sprint checklist and handoff](docs/lean-qa.md) at phase boundaries.
Keep one implementation owner and one integrated independent review. Report
material events only and measure raw provider tokens or explicit proxies.
No workflow budget reduces required tests or safety review. Native qualification
still requires explicit authorization.

## Validation and delivery

- Run the smallest relevant `cargo test -p ...`, `cargo check -p ...`, and
  `cargo clippy -p ... --all-targets -- -D warnings` set. Formatting and
  `git diff --check` are appropriate for every code or documentation change.
- Never run workspace-wide or full ignored suites unless the user explicitly
  requests them. A result with `running 0 tests` is invalid evidence.
- After a product source change, rebuild the binary before counting a mounted
  E2E rerun, so it tests the change. Back-to-back runs of an unchanged build,
  such as flakiness loops, reuse that binary. Use the
  registered `studiofs-e2e` scenario runner, bounded observable-state polling,
  retained diagnostics, and no fixed coordination sleeps.
- Before a PR, commit every intended task change, including related docs/config
  updates. Stage only the task's files and preserve unrelated worktree changes.
  Use `<type>: <subject>` commits (`docs`, `fix`, `test`, `refactor`, `perf`,
  `ci`, or `feat`). Do not create draft PRs unless asked.

## Code Review Rules

- Verify every recommendation against the current code and contract. For a
  confirmed race or lifecycle defect, reproduce it in the TDD loop using
  observable state and bounded waits.
- Comment on behavior, correctness, security, lifecycle, determinism, and
  missing validation. Reject incorrect suggestions with concrete evidence and
  call purely cosmetic or out-of-scope suggestions skipped.

Scoped contracts are loaded automatically from `crates/*/AGENTS.md` for the VFS,
metadata, cache, WinFSP, and mounted E2E areas.
