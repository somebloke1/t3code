# Elixir/OTP Agentic Harness (Unofficial Fork of T3 Code v0.1.17)

> **Unofficial Fork Notice:** This repository branch (`elixir-port`) is an **unofficial** derivative work based on the MIT-licensed source code of [`pingdotgg/t3code`](https://github.com/pingdotgg/t3code) pinned at `v0.1.17` (`7d83e0cad934e53da313b1e4e410695d9706669d`). It is **not** affiliated with, endorsed by, sponsored by, or maintained by T3 Tools, Inc. See [TRADEMARK.md](./TRADEMARK.md) and [LICENSE](./LICENSE).

## Scope

This fork implements the **agentic harness backend — not the GUI — in Elixir/OTP** under [`apps/server-elixir/`](./apps/server-elixir/README.md).

- **Included in `apps/server-elixir/`:**
  - Zero-dependency OTP core (`mix.exs`, strictly `deps: []`, no root `mix.lock`): Contracts, Orchestration V2 (`Orchestrator`, `Projector`, `Store`, 4-lane `EffectOutbox`, `ProviderEventIngestor`, `EffectExecutor`, `ProviderRuntimeRecoveryService`, Git hidden-ref `CheckpointService` / `CheckpointRestoreSafety` / `CheckpointCaptureService` / `CheckpointRollbackService`, `ContextHandoffBudget`), Provider Adapters (`AcpAdapter`, `AcpLiveRecovery`, `OpenAiCompatibleAdapter`, `LiteLLMConfig`, `McpClient`, `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, `OpenCodeAdapter`), and `ProviderTesting` harnesses.
  - Isolated SQLite persistence adapter (`apps/server-elixir/adapters/t3_code_sqlite/`, `exqlite`).
  - Isolated Option `W1` authenticated HTTP/WebSocket transport adapter (`apps/server-elixir/adapters/t3_code_web/`, `bandit`, `plug`, `websock_adapter`).
- **Deferred / Not Included:**
  - Native Elixir GUI port (`ABI-003`) — intentionally out of scope for this backend-only fork.
  - **Option `W1` vs upstream `apps/web/` protocol status:** `adapters/t3_code_web/` currently implements the Elixir Option `W1` authenticated RPC/WebSocket contract (`/api/v2/shell`, `/api/v2/threads/:id`, `/api/v2/rpc`, `/ws`, `orchestration.v2.*`). Connecting the upstream `apps/web/` frontend directly requires an explicit client/protocol compatibility shim and browser E2E verification, which are **not yet implemented** in this release.

## Standalone Library Modules vs Wired Runtime Flows

- **Wired into production runtime paths:** `CheckpointRestoreSafety` / `CheckpointRollbackService` (via `EffectExecutor.execute_rollback/3` on `checkpoint.rollback`), `ContextHandoffBudget.fit_handoff/2` (via `Orchestrator.build_context_handoff/6`), and `CommandOutputHub` (subscribing to `Runtime.pubsub` `{:t3_command_output_delta, ...}` broadcasts).
- **Standalone verified library building blocks (daemon/RPC wiring deferred):** `DelegatedTaskCohorts`, `BackgroundCompaction`, and `IdleCompaction`.
- **Restart recovery:** Host supervisors/callers explicitly invoke `T3Code.Orchestration.Runtime.recover/2` on startup after restart.

## Quick Verification

Requires Elixir `~> 1.18` / Erlang/OTP `27` and Node `>= 22` (for fixture scripts and DAG/GPU helper tests).

```bash
cd apps/server-elixir

# Zero-dependency core
mix check

# Isolated SQLite persistence adapter
(cd adapters/t3_code_sqlite && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Isolated Option W1 RPC/WebSocket adapter (includes cross-provider E2E suite)
(cd adapters/t3_code_web && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# DAG lockstep & operational script tests
node scripts/validate-work-graph.mjs --parallel-ready
node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs
```

## Documentation

- Backend overview & opt-in live gates: [apps/server-elixir/README.md](./apps/server-elixir/README.md)
- Roadmap: [apps/server-elixir/ROADMAP.md](./apps/server-elixir/ROADMAP.md)
- Project Work Graph (DAG): [apps/server-elixir/docs/WORK_GRAPH.md](./apps/server-elixir/docs/WORK_GRAPH.md) ([JSON](./apps/server-elixir/docs/WORK_GRAPH.json) · [HTML](./apps/server-elixir/docs/WORK_GRAPH.html))
- Decisions & logs: [decision-log.md](./apps/server-elixir/docs/decision-log.md) · [abeyant-intent-log.md](./apps/server-elixir/docs/abeyant-intent-log.md) · [insight-log.md](./apps/server-elixir/docs/insight-log.md) · [task-log.md](./apps/server-elixir/docs/task-log.md)

## License & Trademarks

Source code is derived from the MIT-licensed repository (`LICENSE`). Trademarks and brand assets belong to T3 Tools, Inc. and are **not** licensed for fork branding (`TRADEMARK.md`).
