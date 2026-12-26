# Tasks

*Historical baseline ledger migrated from the pre-graduation sandbox (`/matter`); entries marked `open` here reflect pre-graduation state. Authoritative current task status lives in [docs/task-log.md](docs/task-log.md) and [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md).*

## task-20261221-0001: Core Orchestration V2 engine, provider boundary, ACP adapter, and adapter contract harness

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: Session 1 deliverable
- Confidence: high
- Tags: session-1,core,orchestration-v2,acp

Completed and verified (`mix check` passing with 41 tests, 0 failures, 0 warnings):
- Mix OTP application scaffold (`T3Code`) + reproducible `scripts/setup_elixir.sh`
- `T3Code.Contracts.*`: Capabilities (12 groups), RuntimePolicy (modes, ceiling, redacted env, `"Default"` sentinel), Failure (6 classes, retry/failure turn items), Domain structs & helpers
- `T3Code.Orchestration.*`: Projector, Store (EventStore with bounded replay window, CommandReceiptStore, ProjectionStore, 4-lane EffectOutbox), EventSink (atomic commit + post-commit PubSub), Orchestrator (pure decider + serialized dispatcher), ProviderEventIngestor (streaming + terminal settlement), EffectExecutor, EffectWorker (4 independent lane workers), Runtime Supervisor
- `T3Code.Provider.*`: Adapter behaviour, SelectionTransition, AdapterRegistry (instance-scoped), SessionManager (DynamicSupervisor-managed sessions + crash settlement), and strict-ACP stdio JSON-RPC 2.0 `AcpAdapter`
- `T3Code.ProviderTesting.*`: ScriptedAdapter, AdapterHarness, and reusable `AdapterContract` ExUnit conformance suite verified against both `ScriptedAdapter` and a real external-process strict-ACP agent.

## task-20261221-0002: Port additional native provider adapters (Codex, Claude, Pi, OpenCode)

- Ledger: tasks
- Status: open
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: T3 Code v0.1.17 roadmap
- Confidence: high
- Tags: providers,codex,claude,pi,opencode

Implement native external-process adapters matching `CodexAdapter` (`packages/effect-codex-app-server`), `ClaudeAdapter`, and `packages/provider-pi`, plus `AcpAdapter` replay fixtures & `session/fork` / `session/set_config_option` / elicitation support, all verified through `T3Code.ProviderTesting.AdapterContract`.

## task-20261221-0003: Port Git hidden-ref CheckpointService, ContextHandoffBudget, and Subagent delegation

- Ledger: tasks
- Status: open
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: T3 Code v0.1.17 roadmap
- Confidence: high
- Tags: checkpoints,handoff,subagents,mcp

Implement hidden Git-ref workspace snapshots (`CheckpointCaptureService`, `CheckpointRollbackService`, `CheckpointRestoreSafety`), `ContextHandoffBudget` & `BackgroundCompaction`/`IdleCompaction`, and `delegated_task.*` subagent completion cohorts and wake policies.

## task-20261221-0004: Port durable SQLite persistence, crash recovery, and authenticated RPC/WebSocket transport

- Ledger: tasks
- Status: open
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: T3 Code v0.1.17 roadmap
- Confidence: high
- Tags: persistence,recovery,rpc,websocket

Add a SQLite storage backend behind `T3Code.Orchestration.Store`, implement `ProviderRuntimeRecoveryService` (retiring lost-process effects and `provider-runtime.continue`), and expose authenticated RPC/WebSocket streams with `ThreadLiveEventCoalescer`, `WireProjection`, and `CommandOutputHub`.

## task-20261221-0005: Preserve approval scope and latest queue decisions across capture boundaries

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: Session 2 deliverable
- Confidence: high
- Tags: session-2,acp,approval,checkpoint,queue

Completed and verified (`mix check` passing with 47 tests, 0 failures, 0 warnings; new tests reproduced both symptoms before the fix):
- `T3Code.Provider.AcpAdapter.select_permission_option_id/2` now mirrors `selectPermissionOptionId` exactly (`:accept` -> `allow_once` or cancelled; `:accept_for_session` -> `allow_always` then `allow_once`; `:decline` -> `reject_once`); `allow_always` maps to decision `:accept_for_session`. Fake ACP agent offers an `allow_always`/`reject_once` card (`NEEDS_PERMISSION_ALWAYS`) and 5 contract tests cover every decision.
- `T3Code.Orchestration.Orchestrator.commit_under_lock/3` runs a pure `builder(projection)` against the thread's current projection inside the orchestrator's command serialization boundary and commits atomically (mirror of `threadCommands.withLock(threadId, reread; commitCommand)`).
- `EffectExecutor.execute_checkpoint_capture` runs the (slow) checkpoint handler outside the lock and finalizes through `commit_finalization/3`: the queue advance is decided from state at commit time, so a `queued-run.cancel` during capture stays cancelled and a message queued during capture is promoted instead of stranded. `EffectExecutor` is wired with `orchestrator:` by `Runtime`.

## task-20261221-0006: Extend commit-under-lock to remaining read->decide->commit writers and port ACP client policy

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-22
- Source: Session 3 deliverable (Oracle guidance + Session 2 follow-up)
- Confidence: high
- Tags: session-3,concurrency,ingestor,checkpoint,delete,stop,acp,client-policy

Completed and verified (`mix check` passing 5x consecutive runs with 65 tests, 0 failures, 0 warnings; reproduction tests confirmed all three capture/delete/stop/failure symptoms before the fix):
- `thread.delete` & deleted-thread parity (`ThreadDeletion.ts`, `Orchestrator.ts:2880`, `ProviderTurnStartService.ts:966`): `Orchestrator.decide(%{type: :"thread.delete"}, ...)` emits `thread.deleted`, cancels active/queued runs (clearing `checkpoint_pending`), attempts, nodes, provider turns, pending runtime requests, detaches sessions, and cancels unsettled turn/capture/rollback/title/continue effects; `Projector` reduces `thread.deleted`; `Orchestrator` rejects new work on deleted threads (`{:error, :thread_deleted}`); `ProviderEventIngestor.maybe_promote_next_queued_run/3` checks `deleted_at` and `archived_at`; `EffectExecutor.execute_checkpoint_capture` and `execute_turn_start` guard `deleted_at` both pre-I/O and under the orchestrator lock before binding/promoting.
- `thread.stop` & `run.interrupt` queue-holding parity (`Orchestrator.ts:15500-15550`, `16605-16735`): `thread.stop` selects only actually interruptible runs (`status in [:preparing, :starting, :running, :waiting]`, not `:completed` with `checkpoint_pending: true`), holds all unheld `:queued` runs even when no run is interruptible (e.g. during post-turn checkpoint capture or when interrupt is unsupported), and no longer returns `already_terminal` while letting the queue advance; `run.interrupt` honors `hold_queue: true` across `:preparing`, active, and terminal clauses.
- Failed `checkpoint.capture` reaction (`reactAfterFailedCapture` in `Orchestrator.ts:19634-19763`): `EffectWorker` settles `Store.fail_effect` before invoking `EffectExecutor.fail_checkpoint_capture/4` (and wakes unblocked sibling lanes after both `succeed_effect` and `fail_effect`), clearing `checkpoint_pending: false` under the orchestrator lock and promoting the next unheld queued run if this run is still the latest started run on a live thread.
- Full `Orchestrator.commit_under_lock/3` serialization across remaining writers: `ProviderEventIngestor` (all state-dependent writes, terminal settlement, crash settlement — wired with `orchestrator:` by `Runtime`, with `Orchestrator` ordered ahead of `SessionSupervisor`/`SessionManager` for safe teardown), `EffectExecutor.fail_starting_run/4` (advancing queued runs on non-usage-limit failure while holding queue on `:usage_limit`), `execute_turn_start/4` bind commit, and `execute_rollback/3`.
- Ported `packages/provider-acp/src/server/clientPolicy.ts` into `T3Code.Provider.AcpClientPolicy` (changed-path extraction, symlink-safe canonical workspace containment failing closed on escapes/broken symlinks, all 4 runtime modes + sandbox policies, MCP elicitation policy, and `Grants` for execute approvals) and wired it into `T3Code.Provider.AcpAdapter` with `select_auto_approved_permission_option_id/1` (preferring `allow_once`, then `allow_always`) and tracked-tool metadata inheritance for ID-only permission requests.

## task-20261221-0007: OpenAI-compatible adapter for the local Qwen target

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-22
- Source: Operator target environment (see known-20261221-0003)
- Confidence: high
- Tags: session-4,providers,qwen,openai-compatible

Completed and verified (`T3Code.Provider.OpenAiCompatibleAdapter`, passing `T3Code.ProviderTesting.AdapterContract` against local deterministic `:gen_tcp` stub server and verified live against local Qwen `qwen3.6-a3b` via SSE streaming for both plain turns and multi-step `tool_calls` + `tool_executor`):
- Zero-dependency Erlang `:httpc` + Elixir `JSON` implementation supporting non-streamed (`stream: false`) and SSE streamed (`stream: true`) `/chat/completions`, `reasoning_content`, `tools`/`tool_calls` with optional `tool_executor` loop, HTTP 429 `Retry-After` -> `:usage_limit` classification, in-flight `interrupt_turn`, `fork_thread`, and `rollback_thread`.
- Reads `QWEN_BASE_URL`, `QWEN_MODEL`, and `QWEN_API_KEY` from the environment (or explicit config overrides) with zero hardcoded URLs, models, or credentials.

## task-20261222-0001: Preserve queue eligibility across cancellation/retries/archive and enforce ACP session isolation + protocol parity

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: Session 4 deliverable (Oracle guidance + v0.1.17 ACP & Orchestrator parity)
- Confidence: high
- Tags: session-4,queue,archive,retries,acp,session-isolation,elicitation,session-config

Completed and verified (`mix check` passing 5x consecutive runs with 97 tests, 0 failures, 0 warnings):
- `T3Code.Contracts.Domain`: ported v0.1.17 `cancelled_before_start?/1` (`RestartBackgroundNote.ts:407`), `latest_started_run/1` (`Orchestrator.ts:1499`), `run_ran_after?/2`, `latest_executed_run/1` (`orchestrationV2ThreadError.ts:62`), `latest_root_provider_failure/2`, and `usage_limit_holds_queue?/3` (`Orchestrator.ts:1283`); added `last_error` to `ProviderSession`.
- Queue eligibility across cancellation, retries, archive, and explicit resume (`EffectExecutor`, `Orchestrator`, `ProviderEventIngestor`):
  - `EffectExecutor.fail_checkpoint_capture/4` now uses `Domain.latest_started_run/1` (excluding runs cancelled before start), so cancelling the first queued message while capture is paused and then letting capture fail 3 times promotes the remaining queued message instead of stranding it; also guards `deleted_at` and cancelled/rolled-back runs across capture finalization.
  - `Orchestrator.decide/3` rejects `queue.resume`, `queued-run.start`, `message.dispatch`, `queued-message.promote-to-steer`, `prepared-run.release`, and `checkpoint.rollback` on archived threads (`{:error, :thread_archived}`), enforces `thread.archive` (`:thread_already_archived`) and `thread.unarchive` (`:thread_not_archived`) guards, and enforces `Domain.usage_limit_holds_queue?/3` on both manual resume/start (`{:error, :usage_limit_holds_queue}`) and automatic promotion in `ProviderEventIngestor.maybe_promote_next_queued_run/3`.
- ACP session isolation and v0.1.17 protocol parity (`AcpAdapter`, `AcpSessionConfig`, `AcpElicitationForm`):
  - `AcpAdapter.Session` tracks `active_session_id` and enforces strict `sessionId` matching on `session/update`, `session/request_permission` tracked-tool inheritance (`with_tracked_permission_tool_call/2` mirroring `runtimeModel.ts:1330` and `adapter.ts:9990,10044,10064,8920`), and `elicitation/create`. An ID-only permission request with a mismatched `sessionId` never borrows tracked edit metadata under `auto_accept_edits` and asks the user instead of selecting `allow_once`; cross-session updates never leak into the active turn; tracked tool state is cleared on turn completion/error.
  - Ported `packages/provider-acp/src/server/sessionConfig.ts` -> `T3Code.Provider.AcpSessionConfig` and `packages/provider-acp/src/server/elicitationForm.ts` -> `T3Code.Provider.AcpElicitationForm`, and wired `session/fork`, `session/set_config_option`, `session/set_mode`, `config_option_update`, `current_mode_update`, and `elicitation/create` (including `AcpClientPolicy.mcp_tool_approval_elicitation_disposition/3`) into `T3Code.Provider.AcpAdapter`.

## task-20261222-0002: Scope native HTTP tool execution to declared tools and live turns

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: T3 Code v0.1.17 and local HTTP/ACP regression fixtures
- Confidence: high
- Tags: native-http,tool-approval,session-lifecycle,provider-switch

- The OpenAI-compatible adapter validates the configured function name and JSON object arguments before invoking its executor. Supervised mode issues one live request per valid call, with a single-use grant bound to the requesting thread and turn. Full access permits declared calls without a prompt. Stored Auto and Auto-accept edits modes fall back to Supervised for opaque callbacks. [Provider permission modes](https://github.com/pingdotgg/t3code/blob/v0.1.17/docs/user/providers-pi.md)
- Response effects require a committed, resolved live request in the same provider session. The HTTP worker rechecks its bound run before local execution. Deletion cancels queued responses and open tool items. Interrupt and session teardown stop the session's affected workers. [RuntimeRequestService](https://github.com/pingdotgg/t3code/blob/v0.1.17/apps/server/src/orchestration-v2/RuntimeRequestService.ts) [ThreadDeletion](https://github.com/pingdotgg/t3code/blob/v0.1.17/apps/server/src/orchestration-v2/ThreadDeletion.ts)
- Thread detach removes the departing thread's workers and history from a shared HTTP session. The session closes when its final thread leaves. A native fork switched to ACP while its source retained the complete streamed tool exchange. [ProviderSessionManager](https://github.com/pingdotgg/t3code/blob/v0.1.17/apps/server/src/orchestration-v2/ProviderSessionManager.ts)
- Verified with a clean `mix check` and `mix test --seed 0 --warnings-as-errors`. Both ran 107 tests with zero failures.

## task-20261222-0003: Settle and reload detached provider threads

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: T3 Code v0.1.17 detach and native session recovery
- Confidence: high
- Tags: session-lifecycle,detach,provider-thread-context

- The session manager tracks attached app threads separately from loaded native threads. It clears the departing thread's load state on detach and forgets a stale load after a rejected start. The detach effect records closure once the adapter has released the thread and submitted terminal events. The surviving attachment keeps its native thread and active turn. [ProviderSessionManager](https://github.com/pingdotgg/t3code/blob/v0.1.17/apps/server/src/orchestration-v2/ProviderSessionManager.ts)
- The OpenAI-compatible adapter reloads committed user and assistant messages when its in-memory conversation was unloaded. It recovers the conversation for the same logical provider thread, including eligible handoff messages, and excludes interrupted and rolled-back runs. Live HTTP tool-call exchanges remain process-local. [ProviderTurnStartService](https://github.com/pingdotgg/t3code/blob/v0.1.17/apps/server/src/orchestration-v2/ProviderTurnStartService.ts)
- ACP uses the agent's advertised session load or resume method. An explicitly unavailable native session is replaced under the same logical thread, with a handoff built from its completed conversation. Intentional close settles the old turn and cancels pending live requests. [ACP adapter](https://github.com/pingdotgg/t3code/blob/v0.1.17/packages/provider-acp/src/server/adapter.ts)
- Verified with 113 tests passing in a clean `mix check` and seven seeded runs. Reproduced the shared HTTP and scripted regressions before fixing them. Verified both ACP recovery tests fail when recovery is disabled, while the native resume test still passes.

## task-20261222-0004: Preserve fork-point conversation history across detach, recovery, rollback, and provider switches

- Ledger: tasks
- Status: completed
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: T3 Code v0.1.17 fork inheritance and context-boundary parity
- Confidence: high
- Tags: fork,conversation-history,detach,recovery,context-boundary,v0.1.17

- Added `T3Code.Orchestration.ConversationHistory` mirroring `contextBoundary.ts` and `ContextHandoffService.ts` (`readOwnHistoryItems`, `readInheritedHandoffItems`, `readForkHistoryItems`) in T3 Code v0.1.17, plus `ProviderThread.forked_from` (`OrchestrationV2ProviderThread.forkedFrom`).
- `Orchestrator` resolves and snapshots the fork source run (`:from_run_id`, `:from_checkpoint_id`, or latest completed run) and `source_run_ids` at `thread.fork` time, pre-loads fork ancestor projections into decision context while keeping `decide/3` pure, includes inherited fork history in `provider.switch` and portable fork handoffs when no `fresh_context` reset has cleared the thread, and converts pending `:native_fork` transfers to `:handoff` when switching providers before a fork's first turn.
- `EffectExecutor` records `forked_from` on natively forked `ProviderThread`s, preserves `forked_from` across `resume_thread` and `:native_thread_unavailable` replacements, reloads unloaded provider threads via `ConversationHistory.provider_thread_history/4` (recursing across chained forks without leaking subsequent source turns, respecting `fresh_context` resets, and preserving runs rolled back on the source after the fork), passes `from_run_ordinal` and inherited `conversation_history` into `fork_thread`, and falls back to portable handoff when `fork_thread` returns `:native_thread_unavailable` (including ACP JSON-RPC `-32601`/`-32002`).
- `OpenAiCompatibleAdapter` enables `can_fork_from_turn: true`, slices live source history at `from_run_ordinal` (falling back to inherited `conversation_history` when the source was unloaded or rolled back past the fork point), and tags inherited entries with `run_ordinal: 0` so local fork rollbacks preserve inherited turns.
- Verified by reproducing the exact HTTP native-fork detach/return loss first, then passing `mix check` (126 tests, 0 failures, 0 warnings) and multi-seed test runs covering HTTP, ACP, chained forks, fresh-context resets, rollbacks, pre-first-turn source advances/detaches/switches, and ACP native-fork recovery/fallback.
