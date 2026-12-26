# Knowns

*Historical baseline ledger migrated from the pre-graduation sandbox (`/matter`). Authoritative current insights and work-graph status live in [docs/insight-log.md](docs/insight-log.md) and [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md).*

## known-20261221-0001: T3 Code v0.1.17 orchestration and provider contract inventory

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: pingdotgg/t3code v0.1.17 (packages/contracts/src/orchestrationV2.ts, EffectOutbox.ts, ProviderAdapter.ts)
- Confidence: high
- Tags: contracts,inventory,v0.1.17

Verified counts and enums in upstream `v0.1.17`:
- 24 `OrchestrationV2DomainEvent` types
- 87 `OrchestrationV2Command` types (5 dispatch modes: `defer_start`, `steer_active`, `restart_active`, `queue_after_active`, `start_immediately`)
- 18 `OrchestrationEffectRequestV2` types across 4 lanes (`control`, `turns`, `titles`, `housekeeping`)
- 17 `ProviderAdapterEvent` types (including `turn.terminal` success and failure variants)
- 12 capability groups in `OrchestrationV2ProviderCapabilities`
- 10 `OrchestrationV2RunStatus` states: `preparing`, `queued`, `starting`, `running`, `waiting`, `completed`, `interrupted`, `failed`, `cancelled`, `rolled_back`
- 4 `RuntimeMode` levels ranked: `approval-required` (0) < `auto-accept-edits` (1) < `auto` (2) < `full-access` (3)
- 2 `ProviderInteractionMode` values: `default`, `plan`
- 6 `OrchestrationV2ProviderFailureClass` values: `usage_limit`, `provider_error`, `transport_error`, `permission_error`, `validation_error`, `unknown`

## known-20261221-0002: ACP approval scope and capture finalization semantics in v0.1.17

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: pingdotgg/t3code v0.1.17 (packages/provider-acp/src/server/adapter.ts:1920-1942, 10146-10168; apps/server/src/orchestration-v2/CheckpointCaptureService.ts:249-252; Orchestrator.ts:19624-19735)
- Confidence: high
- Tags: acp,approval,checkpoint,queue,parity

- `selectPermissionOptionId`: `acceptForSession` -> `allow_always ?? allow_once`; `accept` -> `allow_once` only; anything else -> `reject_once`. No matching option -> the permission is answered `cancelled`. An explicit `accept` therefore never selects an agent's persistent `allow_always` (Kiro's `allow_always` saves a workspace rule).
- Queue advance after a completed run is a reaction to the *second* `run.updated` (the one carrying `checkpointId`), not to the pre-capture snapshot. Git captures outside the thread lock; `CheckpointCaptureService` then does `threadCommands.withLock(threadId, reread runs; commitCommand)`, and `startNextQueuedRun` reads the projection fresh under the thread dispatch lock. A `queued-run.cancel` committed during capture is honored, and a message queued during capture is seen.
- A failed capture writes no run update; `reactAfterFailedCapture` re-runs the queue reaction when the effect settles `failed` (not yet ported).

## known-20261221-0003: Locally hosted Qwen OpenAI-compatible endpoint probe

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: curl against http://172.17.0.1:8742/v1 from the workspace
- Confidence: high
- Tags: provider,qwen,openai-compatible,tool-calling

- `/health` -> `{"status":"ok"}`; `/v1/models` -> id `qwen3.6-a3b` (llama.cpp, n_ctx 57344). Unauthenticated from the container; no `QWEN_API_KEY` set in the workspace.
- Plain turn: `finish_reason: "stop"`, `message.content` string (e.g. "PONG").
- Tool call with OpenAI `tools`/`tool_choice: "auto"`: `finish_reason: "tool_calls"`, `message.content: ""`, `message.tool_calls: [%{"type": "function", "function": %{"name": ..., "arguments": "<json string>"}, "id": ...}]`.
- Implication for the planned adapter: map `tool_calls` -> `tool_call` turn items (arguments is a JSON string), `stop` -> `turn.terminal` completed; keep base URL/model/bearer key in `QWEN_BASE_URL`, `QWEN_MODEL`, `QWEN_API_KEY`.

## known-20261222-0001: v0.1.17 delete, stop, failed-capture, and ACP client-policy invariants

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: pingdotgg/t3code v0.1.17 (`ThreadDeletion.ts`, `Orchestrator.ts:2880,15500-15550,16605-16735,19634-19763`, `ProviderTurnStartService.ts:966`, `packages/provider-acp/src/server/clientPolicy.ts`, `adapter.ts:1936-1943,10020-10170`)
- Confidence: high
- Tags: orchestration,checkpoint,delete,stop,acp,client-policy,v0.1.17

- `startNextQueuedRunOnce` checks `archivedAt !== null || deletedAt !== null` before promoting any queued run; `ThreadDeletion.planThreadDeletion` emits `thread.deleted`, cancels all active/queued runs/attempts/nodes/turns/pending requests, detaches live sessions, and cancels unsettled start/restart/rollback/title/continue effects; `ProviderTurnStartService` skips when `deletedAt != null || run.status !== "starting"`.
- `dispatchThreadStop` targets only `preparing | starting | running` (not `completed` awaiting capture) and always calls `holdStoppedThread` (`queueHeld: true` on all queued runs) when no active turn is interrupted or when interrupt fails, and no-ops when `deletedAt !== null`.
- `reactAfterFailedCapture` fires once `checkpoint.capture` settles `failed` and re-runs queue promotion if no newer started run superseded it; `Store.fail_effect` must settle before promoting `provider-turn.start` so FIFO outbox serialization does not block `:turns`.
- `clientPolicy.ts`: read kinds (`read`, `search`, `think`) never ask; `approval-required` asks for mutations/execute; `auto-accept-edits` auto-allows workspace-contained mutations (symlink-canonicalized, fail-closed on broken symlinks or `:unknown` paths) and asks for out-of-workspace mutations or execute; `auto`/`full-access` auto-allow using `selectAutoApprovedPermissionOption` (`allow_once` preferred over `allow_always`); only `execute` approvals record turn/session execute grants.

## known-20261222-0002: v0.1.17 queue eligibility, archive rejection, and ACP session-isolation invariants

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: pingdotgg/t3code v0.1.17 (`Orchestrator.ts:1283,1499,5257,5286,8542,13753,16759,18719-18785,19697-19705`, `RestartBackgroundNote.ts:400-411`, `packages/shared/src/orchestrationV2ThreadError.ts:62-115`, `packages/provider-acp/src/server/adapter.ts:8919-8922,9988-10068,10200-10312`, `runtimeModel.ts:1330-1375`, `sessionConfig.ts`, `elicitationForm.ts`)
- Confidence: high
- Tags: orchestration,queue,archive,usage-limit,acp,session-isolation,elicitation,session-config,v0.1.17

- `latestStartedRun(runs)` excludes `run.status === "queued"` AND `cancelledBeforeStart(run)` (`status === "cancelled" && startedAt === null && restartContinuationOfRunId === undefined`). Without excluding cancelled-before-start runs, cancelling a queued run during paused checkpoint capture causes `reactAfterFailedCapture` to think the capturing run was superseded and strand subsequent queued runs.
- `Orchestrator.ts` rejects `queue.resume`, `queued-run.start`, `message.dispatch`, `queued-message.promote-to-steer`, and `checkpoint.rollback` when `thread.archivedAt !== null`, rejects `thread.archive` when already archived and `thread.unarchive` when not archived, and rejects manual `queue.resume`/`queued-run.start` when `latestExecutedRun(runs)` failed with `usage_limit` on the next run's provider instance.
- In `packages/provider-acp/src/server/adapter.ts`, ACP `toolCallId`s are only unique per session and `trackedTurn.tools` holds root-session tools: `withTrackedPermissionToolCall` and `policyRequest` ONLY consult tracked tools when `params.sessionId === activeSessionId`, so an ID-only `session/request_permission` from another `sessionId` evaluates without tracked metadata (`:ask` under `auto_accept_edits`, never auto-selecting `allow_once`).
- `elicitation/create` checks `mcpToolApprovalElicitationDisposition` first (`:allow` -> `{"action": "accept", "content": {}}`), declines non-form or unaskable schemas (`{"action": "decline"}`), and otherwise emits a `:user_input` `RuntimeRequest` validated/typed through `parseElicitationForm`.

## known-20261222-0003: v0.1.17 fork-point snapshotting, inherited history, and context-boundary invariants

- Ledger: knowns
- Status: verified
- Repository: /matter
- Created: 2026-12-22
- Updated: 2026-12-22
- Source: pingdotgg/t3code v0.1.17 (`ProjectionStore.ts:3186-3202`, `ContextHandoffService.ts:160-230`, `contextBoundary.ts`, `Orchestrator.ts:3283-3375,10326`, `ProviderTurnStartService.ts:2200-2526`)
- Confidence: high
- Tags: fork,conversation-history,context-boundary,recovery,v0.1.17

- At `thread.fork` time, the source run and completed `source_run_ids` up through that run (since the latest `fresh_context` boundary) are snapshotted into `source_point` and `forked_from`, isolating the fork from subsequent source turns AND protecting inherited turns if the source later rolls back past the fork point.
- Storing `forked_from` on the natively forked `ProviderThread` (and preserving it across `resume_thread` and `:native_thread_unavailable` replacement) cleanly separates native-fork lineage from a later `fresh_context: true` `ProviderThread` (`forked_from: nil`) without losing inherited turns on unload/return or duplicating them on repeated recovery.
- In `OpenAiCompatibleAdapter`, tagging inherited fork entries with `run_ordinal: 0` ensures local `rollback_thread` (`entry.run_ordinal <= target_ord`) trims only local fork turns `> target_ord` while preserving all inherited ancestor history, and slicing live source history by `entry.run_ordinal <= from_run_ordinal` (with `conversation_history` fallback when unloaded/rolled back) keeps subsequent source turns out of the fork's first turn too.
