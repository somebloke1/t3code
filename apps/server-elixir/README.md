# T3Code Elixir/OTP Agentic Harness Backend

> **Scope notice:** This Elixir/OTP project implements the **T3 Code `v0.1.17` agentic harness backend — not the GUI**. It is designed to serve the upstream T3 Code web frontend (`apps/web/`) over the authenticated RPC/WebSocket transport in `adapters/t3_code_web/` (Option `W1`, `DEC-010`). Any native Elixir GUI port is an optional, deferred phase (`ABI-003`).

Pinned upstream parity target: **`pingdotgg/t3code` `v0.1.17`** (`7d83e0cad934e53da313b1e4e410695d9706669d`, published `2026-12-19T03:06:50Z`).

- Roadmap: [ROADMAP.md](ROADMAP.md)
- Work graph (DAG): [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md) ([JSON](docs/WORK_GRAPH.json) · [HTML](docs/WORK_GRAPH.html)) — **16/21 units done** (`3` superseded, `1` ready: `WU-QUAL-01`, `1` future: `WU-QUAL-02`; Schemes 1–5 complete)
- Decisions & logs: [docs/decision-log.md](docs/decision-log.md) · [docs/abeyant-intent-log.md](docs/abeyant-intent-log.md) · [docs/insight-log.md](docs/insight-log.md) · [docs/task-log.md](docs/task-log.md)

## Layout (Zero-Dependency Core + Isolated Adapters)

- **Root core (`mix.exs`, strictly `deps: []`, zero Hex dependencies):**
  - `T3Code.Contracts.*`: 12-group provider capabilities, domain structs, ranked `RuntimePolicy` modes, redacted env wrappers, 6 failure classes.
  - `T3Code.Orchestration.*`: Pure `Orchestrator`, deterministic `Projector`, `ConversationHistory`, `StoreBackend` + `StoreBackend.Memory`, 4-lane `EffectOutbox`, `EventSink`, `EffectWorker`, `EffectExecutor`, `ProviderEventIngestor`, `ProviderRuntimeRecoveryService`, Git hidden-ref `CheckpointService` / `CheckpointRestoreSafety` / `CheckpointCaptureService` / `CheckpointRollbackService`, `ContextHandoffBudget` / `BackgroundCompaction` / `IdleCompaction`, and `DelegatedTaskCohorts`.
  - `T3Code.Provider.*`: `Adapter` behaviour, `AdapterRegistry`, `SessionManager`, `StdioJsonLineSession`, `AcpAdapter` (+ policy, session config, elicitation form, `AcpLiveRecovery`), `OpenAiCompatibleAdapter` (+ `LiteLLMConfig`, `McpClient`), `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, and `OpenCodeAdapter`.
  - `T3Code.ProviderTesting.*`: `ScriptedAdapter`, `AdapterHarness`, and reusable `AdapterContract` ExUnit conformance suite.
- **Isolated sibling Mix apps (`adapters/`, per `DEC-007`):**
  - [`adapters/t3_code_sqlite/`](adapters/t3_code_sqlite/mix.exs) — Durable WAL SQLite backend (`exqlite`) implementing `T3Code.Orchestration.StoreBackend` with atomic transactions and crash-recovery parity.
  - [`adapters/t3_code_web/`](adapters/t3_code_web/mix.exs) — Authenticated HTTP/WebSocket server (`bandit`, `plug`, `websock_adapter`) speaking Option `W1` camelCase wire projections with constant-time auth, `ThreadLiveEventCoalescer`, `CommandOutputHub`, allowlist `CommandDecoder`, and reconnect `afterSequence` replay.

## Setup & Verification

Requires Elixir `~> 1.18` / Erlang/OTP `27` (plus Node `>= 22` for fixture scripts and DAG/GPU helper tests).

```bash
# Core (zero Hex dependencies)
mix check

# Isolated SQLite persistence adapter
(cd adapters/t3_code_sqlite && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# Isolated Option W1 RPC/WebSocket adapter
(cd adapters/t3_code_web && mix deps.get && mix format --check-formatted && mix compile --warnings-as-errors && mix test)

# DAG lockstep & operational script tests
node scripts/validate-work-graph.mjs --parallel-ready
node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs
```

### Opt-in Live Conformance Gates (Zero Local GPU Required by Default)

- `RUN_LIVE_LITELLM=1 mix test test/t3_code/provider/litellm_mcp_conformance_test.exs --only live_litellm` — requires `LITELLM_BASE_URL`, `LITELLM_MODEL`, and `LITELLM_API_KEY` in the runtime environment.
- `RUN_LIVE_ACP=1 mix test test/t3_code/provider/acp_live_recovery_test.exs --only live_acp` — exercises live `opencode acp --pure` (`OPENCODE_BIN` or `PATH` lookup) without burning LLM tokens.
- `RUN_LIVE_NATIVE_CLI=1 mix test test/t3_code/provider/native_adapters_contract_test.exs --only live_native_cli` — checks installed native provider CLI versions and `OpenCode` ACP initialization.

Never commit credentials, `.env*`, `*.key`, `*.pem`, `.operator/`, `.run/`, or local SQLite databases; all are excluded by `.gitignore`.
