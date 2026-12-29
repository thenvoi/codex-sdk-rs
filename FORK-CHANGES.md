# thenvoi/codex-sdk-rs fork changes

Rev-pinned fork consumed by [thenvoi/tjam](https://github.com/thenvoi/tjam).
The fork changes only the Rust client library linked into Jam; users continue
installing and running the stock OpenAI Codex CLI and app-server.

## 1. Owned stdio lifecycle and child working directory

`CodexClient::spawn_stdio_owned` returns the normal protocol client together
with a `StdioProcess` handle. The handle exposes PID/status observation, bounded
stderr capture, stdin close, graceful wait, and forced termination after a
caller-provided timeout. The additive API also accepts `current_dir` without
changing the existing `StdioConfig` struct-literal contract.

This is required by long-running embedders that must prove app-server teardown
and run the same JSONL protocol through wrappers such as `sbx exec -i`. The
existing detached `spawn_stdio` behavior remains unchanged.

Upstream PR: [thehumanworks/codex-sdk-rs#8](https://github.com/thehumanworks/codex-sdk-rs/pull/8).

## 2. Native turn terminal status

`ThreadEvent::TurnCompleted` carries `terminal_status: Option<String>`: the
app-server's own status for the finished turn, such as `completed` or
`interrupted`. Older servers can omit it. tjam uses it to report a turn the
provider interrupted or cancelled as such, instead of as complete.

## 3. Thread settings serialized as Codex config (JAM-232)

`ThreadOptionsBuilder` sends reasoning effort as `config.model_reasoning_effort`
and web search as `config.web_search` on thread start and resume, and model
providers and web-search defaults are thread options only. Codex owns these on
thread start and resume, not on `turn/start`, so the per-turn
`model_provider` and web-search options and `ThreadStartParams::effort` are
removed. Explicit per-turn reasoning effort remains on `TurnOptionsBuilder`.

## 4. Owned stdio without chosen environment variables

`CodexClient::spawn_stdio_owned_without_env` is `spawn_stdio_owned` with a list
of variable names removed from the environment the app-server inherits. The
removal comes before `StdioConfig::env`, so a variable the embedder sets still
reaches the child. tjam uses it to keep jamd's own secrets (the person's Band
key, analytics keys) out of every Codex agent while the agent keeps `HOME`,
`PATH` and the user's other variables. The existing `StdioConfig` struct and
`spawn_stdio_owned` are unchanged.

## 5. No console window for stdio children on Windows

Every SDK-owned stdio child (`spawn_stdio`, `spawn_stdio_owned` and
`spawn_stdio_owned_without_env`) starts with `CREATE_NO_WINDOW`, so a GUI host
such as the tjam desktop does not flash a console window for the app-server.
Other platforms are unchanged.

## 6. Server-request handlers run as their own tasks

A registered server-request handler (`set_*_handler`) starts as a Tokio task.
The inbound loop does not wait for it: it goes on reading notifications,
responses and later server requests, and each handler's result is sent when
that handler finishes.

Jam registers handlers that wait for a person: a question to a human, a
permission decision. Awaited inside the inbound loop, one such handler held
every later frame of that app-server connection until the person answered. A
Codex that keeps working while a tool call is pending then showed no activity
and could not complete its other calls.

Responses can now leave in a different order than their requests arrived. Each
response carries its request id.

## 7. Bounded 128 MiB WebSocket frame and message limits

`connect_ws_transport` configures `tungstenite::protocol::WebSocketConfig` with
explicit `max_message_size` and `max_frame_size` caps of 128 MiB
(`DEFAULT_MAX_WS_MESSAGE_BYTES` / `DEFAULT_MAX_WS_FRAME_BYTES`) instead of
tungstenite's 16 MiB default frame cap, so large Codex `thread/resume` responses
sent in a single text frame succeed while remaining strictly bounded against
unbounded allocation. `CodexClient::connect_ws_with_limits` exposes custom
positive caps without altering `WsConfig`'s struct-literal contract.

## 8. Weekly upstream replay

`.github/workflows/jam-rebase-owned-stdio.yml` runs every Monday and on demand.
It derives every fork-only commit from the default maintenance branch, replays
that patch set onto current `thehumanworks/codex-sdk-rs` `main`, compares the
resulting tree with `jam-owned-stdio-latest`, validates the workspace plus SDK
unit tests, and force-with-lease updates the generated branch only when either
upstream or the maintained fork patch set changes.

A red run means upstream drifted under the patch and requires a manual rebase.
When the staged branch advances, tjam's `fork-freshness` workflow files an issue
until `Cargo.toml` and `Cargo.lock` pin the new revision.

### Manual conflict recovery

1. Record the failing workflow's upstream target and fork-only commit list.
2. Start a candidate branch at the latest `upstream/main` and replay those
   commits in order.
3. If upstream now provides a fork capability, omit that obsolete patch only
   after verifying the equivalent public API and its integration coverage.
4. Resolve remaining conflicts by preserving current upstream behavior and the
   smallest still-required fork delta, then run the workflow validation commands.
5. After review, update both `jam-owned-stdio` and
   `jam-owned-stdio-latest` to the same validated linear history with
   `--force-with-lease`, and dispatch this workflow once. Do not merge a recovery
   branch into the maintenance branch: the merge commit would itself become a
   fork-only replay input.

Merge every pull request into `jam-owned-stdio` with squash or rebase. The
replay cherry-picks each fork-only commit, and it cannot cherry-pick a merge
commit. A change merged only into `jam-owned-stdio-latest` is lost at the next
replay, because that branch is regenerated from `jam-owned-stdio`.

The July 2026 streamed-turn identity patch is intentionally absent from the
current fork delta because upstream now exposes `StreamedTurn::turn_id()` and
tests that the successful `turn/start` provider ID remains available.

## Upgrade procedure

1. Inspect the latest successful `jam-rebase-owned-stdio` run and its staged SHA.
2. Point tjam's `codex-app-server-sdk` git `rev` at that SHA.
3. Run `cargo update -p codex-app-server-sdk` and the full tjam verification gate.
4. Update tjam's fork comment and changelog if upstream behavior changed.
5. Remove the fork pin once a released upstream crate contains the owned-stdio API.
