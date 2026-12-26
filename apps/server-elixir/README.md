# T3Code Elixir/OTP Agentic Harness Backend

> **Scope notice:** This unofficial Elixir/OTP fork implements the **agentic harness backend — not the GUI** (derived from MIT-licensed `pingdotgg/t3code` `v0.1.17`, `7d83e0cad934e53da313b1e4e410695d9706669d`; not affiliated with or endorsed by T3 Tools, Inc.). `adapters/t3_code_web/` implements the Option `W1` authenticated HTTP/WebSocket backend contract (`/api/v2/shell`, `/api/v2/threads/:id`, `/api/v2/rpc`, `/ws`, `orchestration.v2.*`, `DEC-010`). Connecting the upstream `apps/web/` frontend directly requires an explicit client/protocol compatibility shim and live browser E2E verification, which are not yet implemented. Any native Elixir GUI port is an optional, deferred phase (`ABI-003`).

Pinned upstream parity target: **`pingdotgg/t3code` `v0.1.17`** (`7d83e0cad934e53da313b1e4e410695d9706669d`, published `2026-12-19T03:06:50Z`).

- Roadmap: [ROADMAP.md](ROADMAP.md)
- Work graph (DAG): [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md) ([JSON](docs/WORK_GRAPH.json) · [HTML](docs/WORK_GRAPH.html)) — **18/21 units done** (`3` historical `superseded`, `0` remaining; Schemes 1–6 complete)
- Release qualification (`S-QA@1`): [docs/RELEASE_QUALIFICATION_SQA1.md](docs/RELEASE_QUALIFICATION_SQA1.md) (**`RELEASE`**, commit `3e4a9a10`)
- Decisions & logs: [docs/decision-log.md](docs/decision-log.md) · [docs/abeyant-intent-log.md](docs/abeyant-intent-log.md) · [docs/insight-log.md](docs/insight-log.md) · [docs/task-log.md](docs/task-log.md)

## Layout (Zero-Dependency Core + Isolated Adapters)

- **Root core (`mix.exs`, strictly `deps: []`, zero Hex dependencies):**
  - `T3Code.Contracts.*`: 12-group provider capabilities, domain structs, ranked `RuntimePolicy` modes, redacted env wrappers, 6 failure classes.
  - `T3Code.Orchestration.*`: Pure `Orchestrator` (wiring `ContextHandoffBudget.fit_handoff/2` into `build_context_handoff/6`), deterministic `Projector`, `ConversationHistory`, `StoreBackend` + `StoreBackend.Memory`, 4-lane `EffectOutbox`, `EventSink`, `EffectWorker`, `EffectExecutor` (wiring `CheckpointRestoreSafety` and `CheckpointRollbackService` into `execute_rollback/3`), `ProviderEventIngestor`, `ProviderRuntimeRecoveryService` (invoked explicitly via `Runtime.recover/2` on startup after restart), Git hidden-ref `CheckpointService`, and verified standalone library building blocks (`BackgroundCompaction`, `IdleCompaction`, and `DelegatedTaskCohorts`, whose autonomous daemon timers / WS RPC command wiring are deferred follow-on work).
  - `T3Code.Provider.*`: `Adapter` behaviour, `AdapterRegistry`, `SessionManager`, `StdioJsonLineSession`, `AcpAdapter` (+ policy, session config, elicitation form, `AcpLiveRecovery`), `OpenAiCompatibleAdapter` (resolves `QWEN_*` directly unless configured via `LiteLLMConfig.resolve/1`, which resolves `LITELLM_*` -> `QWEN_*`) + `LiteLLMConfig`, `McpClient`, `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, and `OpenCodeAdapter`.
  - `T3Code.ProviderTesting.*`: `ScriptedAdapter`, `AdapterHarness`, and reusable `AdapterContract` ExUnit conformance suite.
- **Isolated sibling Mix apps (`adapters/`, per `DEC-007`):**
  - [`adapters/t3_code_sqlite/`](adapters/t3_code_sqlite/mix.exs) — Durable WAL SQLite backend (`exqlite`) implementing `T3Code.Orchestration.StoreBackend` with atomic transactions and crash-recovery parity.
  - [`adapters/t3_code_web/`](adapters/t3_code_web/mix.exs) — Authenticated HTTP/WebSocket server (`bandit`, `plug`, `websock_adapter`) speaking Option `W1` camelCase wire projections with constant-time auth, `ThreadLiveEventCoalescer`, `CommandOutputHub` (subscribed to `Runtime.pubsub` `{:t3_command_output_delta, ...}` broadcasts), allowlist `CommandDecoder`, and reconnect `afterSequence` replay. Upstream `apps/web/` direct pairing requires a protocol compatibility shim (not yet implemented).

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
