# Elixir/OTP Agentic Harness (Unofficial Fork of T3 Code v0.1.17)

> **Unofficial Fork Notice:** This repository branch (`elixir-port`) is an **unofficial** derivative work based on the MIT-licensed source code of [`pingdotgg/t3code`](https://github.com/pingdotgg/t3code) pinned at `v0.1.17` (`7d83e0cad934e53da313b1e4e410695d9706669d`). It is **not** affiliated with, endorsed by, sponsored by, or maintained by T3 Tools, Inc. See [TRADEMARK.md](./TRADEMARK.md) and [LICENSE](./LICENSE).

## Scope

This fork implements the **agentic harness backend — not the GUI — in Elixir/OTP** under [`apps/server-elixir/`](./apps/server-elixir/README.md).

- **Included in `apps/server-elixir/`:**
  - Zero-dependency OTP core (`mix.exs`, strictly `deps: []`, no root `mix.lock`): Contracts, Orchestration V2 (`Orchestrator`, `Projector`, `Store`, 4-lane `EffectOutbox`, `ProviderEventIngestor`, `EffectExecutor`, `ProviderRuntimeRecoveryService`, Git hidden-ref `CheckpointService` / `CheckpointRestoreSafety` / `CheckpointCaptureService` / `CheckpointRollbackService`, `ContextHandoffBudget`), Provider Adapters (`AcpAdapter`, `AcpLiveRecovery`, `OpenAiCompatibleAdapter`, `LiteLLMConfig`, `McpClient`, `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, `OpenCodeAdapter`), and `ProviderTesting` harnesses.
  - Isolated SQLite persistence adapter (`apps/server-elixir/adapters/t3_code_sqlite/`, `exqlite`).
  - Isolated HTTP/WebSocket transport adapter (`apps/server-elixir/adapters/t3_code_web/`, `bandit`, `plug`, `websock_adapter`) speaking both Option `W1` (`/api/v2/*`, JSON-RPC 2.0) and the upstream `v0.1.17` HTTP + Effect RPC JSON compatibility protocol (`/.well-known/t3/environment`, `/api/auth/*`, `/api/orchestration/*`, `/api/projects*`, and Effect RPC frames on `/ws`).
  - Runnable OTP server & CLI host (`apps/server-elixir/adapters/t3_code_server/`, `mix t3_code.server`) composing `t3_code` + `t3_code_sqlite` + `t3_code_web` with automatic startup `Runtime.recover/2`.
- **Deferred / Not Included:**
  - Native Elixir GUI port (`ABI-003`) — intentionally out of scope for this backend-only fork.
  - **Local GPU inference conformance (`ABI-001`):** Deferred until local GPU capacity is idle.
- **Verified Live Browser E2E (`apps/web/` -> `T3CodeServer`):** Verified against the upstream `apps/web/` Vite dev proxy (`T3CODE_SINGLE_ORIGIN_DEV=1`) with a fixture `CodexAdapter` (zero LLM tokens, zero GPU): pairing-token cookie login, `settings.providerInstances` recognition, `orchestration.launchThread`, multi-turn live streaming via `orchestration.subscribeThread` snapshot updates, `visibleTurnItems` rendering, and cold-VM SQLite restart/reload persistence.

## Wired Runtime Flows

- **All core orchestration subsystems are wired into `T3Code.Orchestration.Runtime`:** `CheckpointRestoreSafety` / `CheckpointRollbackService` (via `EffectExecutor.execute_rollback/3` on `checkpoint.rollback`), `ContextHandoffBudget.fit_handoff/2` (via `Orchestrator.build_context_handoff/6`), `CommandOutputHub` (subscribing to `Runtime.pubsub` `{:t3_command_output_delta, ...}` broadcasts), supervised `CohortManager` (wrapping `DelegatedTaskCohorts` with live parent runtime-mode lookup, PubSub wake events, and WS/JSON-RPC/Effect RPC exposure), and supervised `CompactionScheduler` (reactive `BackgroundCompaction.should_trigger?/3` / `invalidated_by_event?/3` + periodic/on-demand `IdleCompaction.sweep/3`).
- **Restart recovery:** `T3CodeServer` (`adapters/t3_code_server/`) invokes `T3Code.Orchestration.Runtime.recover/2` automatically on boot before binding HTTP/WebSocket, and `SqliteStoreBackend.init/1` preloads `:t3_code` domain modules so persisted projections decode safely with `:erlang.binary_to_term(blob, [:safe])` on cold BEAM restarts. Direct `T3Code.Orchestration.Runtime` embedders invoke `Runtime.recover/2` explicitly after restart.

## Quick Verification

Requires Elixir `~> 1.18` / Erlang/OTP `27` and Node `>= 22` (for fixture scripts and DAG/GPU helper tests).

```bash
cd apps/server-elixir

# Zero-dependency core
mix check

# Isolated SQLite persistence adapter
(cd adapters/t3_code_sqlite && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Isolated Option W1 + upstream v0.1.17 HTTP/Effect RPC adapter
(cd adapters/t3_code_web && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Runnable server & CLI host (with automatic boot recovery)
(cd adapters/t3_code_server && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Start the server locally
(cd adapters/t3_code_server && mix t3_code.server --port 3773)

# DAG lockstep & operational script tests
node scripts/validate-work-graph.mjs --parallel-ready
node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs
```

Portable GitHub Actions CI runs this verification matrix on pushes and pull requests touching `apps/server-elixir/` ([`.github/workflows/elixir-harness.yml`](./.github/workflows/elixir-harness.yml)).

## Documentation

- Backend overview & opt-in live gates: [apps/server-elixir/README.md](./apps/server-elixir/README.md)
- Roadmap: [apps/server-elixir/ROADMAP.md](./apps/server-elixir/ROADMAP.md)
- Project Work Graph (DAG): [apps/server-elixir/docs/WORK_GRAPH.md](./apps/server-elixir/docs/WORK_GRAPH.md) ([JSON](./apps/server-elixir/docs/WORK_GRAPH.json) · [HTML](./apps/server-elixir/docs/WORK_GRAPH.html))
- Decisions & logs: [decision-log.md](./apps/server-elixir/docs/decision-log.md) · [abeyant-intent-log.md](./apps/server-elixir/docs/abeyant-intent-log.md) · [insight-log.md](./apps/server-elixir/docs/insight-log.md) · [task-log.md](./apps/server-elixir/docs/task-log.md)

## License & Trademarks

Source code is derived from the MIT-licensed repository (`LICENSE`). Trademarks and brand assets belong to T3 Tools, Inc. and are **not** licensed for fork branding (`TRADEMARK.md`).
