# T3Code Elixir/OTP Agentic Harness Backend

> **Scope notice:** This unofficial Elixir/OTP fork implements the **agentic harness backend — not the GUI** (derived from MIT-licensed `pingdotgg/t3code` `v0.1.17`, `7d83e0cad934e53da313b1e4e410695d9706669d`; not affiliated with or endorsed by T3 Tools, Inc.). `adapters/t3_code_web/` implements both Option `W1` (`/api/v2/*`, JSON-RPC 2.0) and the upstream `v0.1.17` HTTP + Effect RPC JSON compatibility layer (`/.well-known/t3/environment`, `/api/auth/*`, `/api/orchestration/*`, `/api/projects*`, and Effect RPC frames on `/ws`, `DEC-010`), verified live end-to-end in a browser with the upstream `apps/web/` Vite frontend (`T3CODE_SINGLE_ORIGIN_DEV=1`) against `T3CodeServer` (cookie pairing auth, `orchestration.launchThread`, multi-turn fixture `CodexAdapter` responses, live `subscribeThread` snapshot updates, and cold-VM SQLite reload persistence). Any native Elixir GUI port is an optional, deferred phase (`ABI-003`).

Pinned upstream parity target: **`pingdotgg/t3code` `v0.1.17`** (`7d83e0cad934e53da313b1e4e410695d9706669d`, published `2026-12-19T03:06:50Z`).

- Roadmap: [ROADMAP.md](ROADMAP.md)
- Work graph (DAG): [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md) ([JSON](docs/WORK_GRAPH.json) · [HTML](docs/WORK_GRAPH.html)) — **18/21 units done** (`3` historical `superseded`, `0` remaining; Schemes 1–6 complete)
- Release qualification (`S-QA@1`): [docs/RELEASE_QUALIFICATION_SQA1.md](docs/RELEASE_QUALIFICATION_SQA1.md) (**`RELEASE`**, commit `3e4a9a10`)
- Decisions & logs: [docs/decision-log.md](docs/decision-log.md) · [docs/abeyant-intent-log.md](docs/abeyant-intent-log.md) · [docs/insight-log.md](docs/insight-log.md) · [docs/task-log.md](docs/task-log.md)

## Layout (Zero-Dependency Core + Isolated Adapters)

- **Root core (`mix.exs`, strictly `deps: []`, zero Hex dependencies):**
  - `T3Code.Contracts.*`: 12-group provider capabilities, domain structs, ranked `RuntimePolicy` modes, redacted env wrappers, 6 failure classes.
  - `T3Code.Orchestration.*`: Pure `Orchestrator` (wiring `ContextHandoffBudget.fit_handoff/2` into `build_context_handoff/6`), deterministic `Projector`, `ConversationHistory`, `StoreBackend` + `StoreBackend.Memory`, 4-lane `EffectOutbox`, `EventSink`, `EffectWorker`, `EffectExecutor` (wiring `CheckpointRestoreSafety` and `CheckpointRollbackService` into `execute_rollback/3`), `ProviderEventIngestor`, `ProviderRuntimeRecoveryService` (invoked automatically by `T3CodeServer` on boot or explicitly via `Runtime.recover/2`), Git hidden-ref `CheckpointService`, supervised `CohortManager` (wrapping `DelegatedTaskCohorts` with parent runtime-mode lookup, PubSub broadcast, and RPC exposure), and supervised `CompactionScheduler` (listening to `Runtime.pubsub` for reactive `BackgroundCompaction.should_trigger?/3` / `invalidated_by_event?/3` and periodic/on-demand `IdleCompaction.sweep/3`).
  - `T3Code.Provider.*`: `Adapter` behaviour, `AdapterRegistry`, `SessionManager`, `StdioJsonLineSession`, `AcpAdapter` (+ policy, session config, elicitation form, `AcpLiveRecovery`), `OpenAiCompatibleAdapter` (resolves `QWEN_*` directly unless configured via `LiteLLMConfig.resolve/1`, which resolves `LITELLM_*` -> `QWEN_*`) + `LiteLLMConfig`, `McpClient`, `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, and `OpenCodeAdapter`.
  - `T3Code.ProviderTesting.*`: `ScriptedAdapter`, `AdapterHarness`, and reusable `AdapterContract` ExUnit conformance suite.
- **Isolated sibling Mix apps (`adapters/`, per `DEC-007`):**
  - [`adapters/t3_code_sqlite/`](adapters/t3_code_sqlite/mix.exs) — Durable WAL SQLite backend (`exqlite`) implementing `T3Code.Orchestration.StoreBackend` with atomic transactions, cold-boot domain-module preloading for `:erlang.binary_to_term(blob, [:safe])`, and crash-recovery parity.
  - [`adapters/t3_code_web/`](adapters/t3_code_web/mix.exs) — Authenticated HTTP/WebSocket server (`bandit`, `plug`, `websock_adapter`) speaking both Option `W1` JSON-RPC 2.0 (including `orchestration.v2.{dispatchCohort,getCohort,listCohorts,compactionStatus,runCompactionSweep}`) and upstream `v0.1.17` HTTP + Effect RPC JSON (`Auth` with HMAC cookies & `wsTicket`, `ProjectRegistry`, `UpstreamCompat` with full `ThreadProjection`/`visibleTurnItems` normalization, `EffectRpc` with `orchestration.launchThread` and startup helpers, batch JSON array dispatch, `ThreadLiveEventCoalescer`, `CommandOutputHub`, allowlist `CommandDecoder`).
  - [`adapters/t3_code_server/`](adapters/t3_code_server/mix.exs) — Runnable OTP server & CLI host (`mix t3_code.server`) composing `t3_code`, `t3_code_sqlite`, and `t3_code_web` with automatic synchronous `Runtime.recover/2` on boot and OTP release configuration.

## Setup & Verification

Requires Elixir `~> 1.18` / Erlang/OTP `27` (plus Node `>= 22` for fixture scripts and DAG/GPU helper tests).

```bash
# Core (zero Hex dependencies)
mix check

# Isolated SQLite persistence adapter
(cd adapters/t3_code_sqlite && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Isolated Option W1 + upstream v0.1.17 HTTP/Effect RPC adapter
(cd adapters/t3_code_web && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Runnable server & CLI host (automatic boot recovery)
(cd adapters/t3_code_server && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)
(cd adapters/t3_code_server && mix t3_code.server --port 3773)

# DAG lockstep & operational script tests
node scripts/validate-work-graph.mjs --parallel-ready
node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs
```

### Opt-in Live Conformance Gates (Zero Local GPU Required by Default)

- `RUN_LIVE_LITELLM=1 mix test test/t3_code/provider/litellm_mcp_conformance_test.exs --only live_litellm` — requires `LITELLM_BASE_URL`, `LITELLM_MODEL`, and `LITELLM_API_KEY` in the runtime environment.
- `RUN_LIVE_ACP=1 mix test test/t3_code/provider/acp_live_recovery_test.exs --only live_acp` — exercises live `opencode acp --pure` (`OPENCODE_BIN` or `PATH` lookup) without burning LLM tokens.
- `RUN_LIVE_NATIVE_CLI=1 mix test test/t3_code/provider/native_adapters_contract_test.exs --only live_native_cli` — checks installed native provider CLI versions and `OpenCode` ACP initialization.

Never commit credentials, `.env*`, `*.key`, `*.pem`, `.operator/`, `.run/`, or local SQLite databases; all are excluded by `.gitignore`.
