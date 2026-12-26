# Independent `S-QA@1` Release Qualification Report (`WU-QUAL-02`)

- **Target parity pin:** `pingdotgg/t3code` `v0.1.17` (`7d83e0cad934e53da313b1e4e410695d9706669d`)
- **Qualified branch / path:** `elixir-port` · `apps/server-elixir/` (commit `3e4a9a10`)
- **Scope:** Unofficial Elixir/OTP **agentic harness backend — not the GUI** (Option `W1`, `DEC-010`; native Elixir GUI deferred as `ABI-003`)
- **Dependency invariant (`DEC-007`):** Root `apps/server-elixir/mix.exs` strictly `deps: []` (zero Hex dependencies, no root `mix.lock`); external packages isolated in `adapters/t3_code_sqlite/` (`exqlite 0.44.0`) and `adapters/t3_code_web/` (`bandit 1.16.0`, `plug 1.21.0`, `websock_adapter 0.7.2`; `t3_code_sqlite` `only: :test`).
- **Final independent verdict:** **`RELEASE`** (qualified backend-only release after bounded remediation of initial `HOLD` findings)

## Audit Cycle Summary

1. **Initial independent audit (`HOLD`):** An independent read-only `independent-qa` auditor (distinct from the author of `WU-QUAL-01` and all Wave 1–3 implementation custodians) identified four release-blocking/major gaps:
   - Unwired production modules vs parity claims (`CheckpointRollbackService`/`CheckpointRestoreSafety`, `ContextHandoffBudget`, `CommandOutputHub` PubSub bridge, and standalone `DelegatedTaskCohorts`/`BackgroundCompaction`/`IdleCompaction`).
   - `cross_provider_e2e_test.exs` bypassing WS RPC / `ProviderEventIngestor` for rollback and command output and describing standalone `DelegatedTaskCohorts` contract checks as E2E.
   - Unqualified Option `W1` wire-contract claims (`orchestration.v2.*`, `/api/v2/*` have zero matches in upstream `apps/web/`, `packages/`, or `apps/server/src`) and upstream T3 branding remaining in root `README.md` contrary to `TRADEMARK.md`.
   - Uncommitted `WU-QUAL-01` working tree, plus minor findings (`acp_adapter.ex` broad `-32602` mapping, `litellm_config.ex` `String.to_atom/1` in list branch, legacy ledger headers, and env/recovery docs).
2. **Bounded remediation (commit `3e4a9a10`):**
   - Wired `EffectExecutor.execute_rollback/3` to run `CheckpointRestoreSafety.check_isolated/3` (before provider rollback) and `CheckpointRollbackService.restore_checkpoint/3` (`:restore_files` and `:conversation_only`).
   - Wired `Orchestrator.build_context_handoff/6` to `ContextHandoffBudget.fit_handoff/2`.
   - Wired `Server.init/1` → `CommandOutputHub` (`pubsub: runtime.pubsub`) to bridge `{:t3_command_output_delta, ...}` broadcasts to WS `subscribeCommandOutput`, with a safe catch-all for unrelated `:all` topic broadcasts.
   - Re-scoped `DelegatedTaskCohorts`, `BackgroundCompaction`, and `IdleCompaction` explicitly as verified standalone zero-dep library building blocks (daemon timers / WS RPC command wiring deferred).
   - Upgraded `cross_provider_e2e_test.exs` Test 1 to drive `checkpoint.rollback` (unsupported-provider rejection, conflicting-sibling refusal, clean isolated restore) over authenticated WS RPC and command output deltas through `ProviderEventIngestor.ingest/3`; retitled Test 2 honestly as a standalone contract check; strengthened Test 3 to assert `r2` (`interrupted`) and `r3` (`completed`) `run.updated` events in `replayed_frames` and document explicit `Runtime.recover/2`.
   - Rewrote root `README.md` as an unmistakably unofficial fork per `TRADEMARK.md` (zero T3 logos/wordmarks/icons) and qualified Option `W1` vs upstream `apps/web/` shim requirements across `README.md`, `apps/server-elixir/README.md`, `ROADMAP.md`, and `docs/decision-log.md` (`DEC-010`).
   - Narrowed `AcpAdapter`'s `-32602` mapping via `session_invalid_params?/1`, replaced `String.to_atom/1` with `to_known_key/1` in `LiteLLMConfig.to_opt_map/1`, and added historical-provenance headers to legacy `DECISIONS.md`, `TASKS.md`, and `KNOWNS.md`.
   - Verified `sanitize_check.py` `exit 0` (`findings=0`, `forbidden_matches=0`, `read_errors=0`) and committed cleanly at `3e4a9a10`.
3. **Targeted continuation review (`RELEASE`):** The same independent `independent-qa` auditor re-inspected the repaired source files and verification receipts on `3e4a9a10`, confirmed all blocker, major, and minor findings resolved, and issued **`RELEASE`**.

## Verification Matrix (Commit `3e4a9a10`)

| Check | Mode | Result |
| --- | --- | --- |
| Root core `mix format --check-formatted && mix check` | Offline / Fixture (`deps: []`, no root `mix.lock`) | **202 tests, 0 failures, 7 skipped**, 0 warnings |
| `adapters/t3_code_sqlite` (`format`, `compile --warnings-as-errors`, `test`) | Offline / Temp WAL SQLite | **6 tests, 0 failures**, 0 warnings |
| `adapters/t3_code_web` (`format`, `compile --warnings-as-errors`, `test`) | Offline / Fixture (incl. full-stack `cross_provider_e2e_test.exs`) | **10 tests, 0 failures, 1 skipped**, 0 warnings |
| `RUN_LIVE_ACP=1` `acp_live_recovery_test.exs --only live_acp` | Live native ACP (CLI `1.19.3`, ACP `agentInfo.version: "1.17.7"`, zero LLM tokens, zero GPU) | **7 total, 3 live executed, 0 failures, 4 excluded** (10.3 s) |
| `RUN_LIVE_LITELLM=1` `cross_provider_e2e_test.exs --only live_litellm` | Live cloud gateway (`glm-5.3-flash`, zero local GPU) | **4 total, 1 live executed, 0 failures, 3 excluded** (2.0 s on rerun; see `EP-007` note below) |
| `node scripts/validate-work-graph.mjs --parallel-ready` | Deterministic DAG lockstep | **PASS** (`EXIT=0`, 21 nodes, 6 schemes, 38 edges, 0 cycles) |
| `node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs` | Offline Node unit tests | **12/12 passed, 0 failures** |
| `sanitize_check.py --root apps/server-elixir` | Deterministic leak / forbidden-file scan | **OK** (`EXIT=0`, `findings=0`, `forbidden_matches=0`, `read_errors=0`) |

*Execution note:* Mix, live, and sanitization commands were executed by the integrator on `3e4a9a10` and supplied as receipts to the read-only `independent-qa` auditor; the auditor performed independent `read_file` verification of the source code and tests.

## `EP-007` & Non-Blocking Disclosures

- **Live `glm-5.3-flash` flake disclosure:** During post-remediation verification, the first `RUN_LIVE_LITELLM=1` attempt returned an erratic upstream refusal (referencing unrelated entities "GoEDU"/"educarte") and failed the literal `QUAL_E2E_LIVE_OK` echo assertion; the immediate rerun passed in `2.0 s`. Live E2E checks protocol transport, streaming, and SQLite persistence — not open-ended semantic quality.
- **OpenCode version reporting:** Local CLI `--version` prints `1.19.3`, while `opencode acp --pure` reports `agentInfo.version: "1.17.7"` during ACP `initialize`, returning `-32603` (`data.service: "session"`) on missing `session/load` and `-32602` (`"Invalid params: session not found: ..."`) on closed `session/set_mode`.
- **`command_output.delta` origin:** Fixture E2E verifies the `ProviderEventIngestor.ingest/3` → `Runtime.pubsub` → `CommandOutputHub` → WS `subscribeCommandOutput` bridge; external provider subprocesses emitting live `:command_output.delta` events are not exercised by fixture scripts.
- **Post-rollback 2PC boundary:** In `EffectExecutor.perform_rollback/10`, if external `rollback_thread/2` succeeds and local Git restore subsequently fails, `rollback_failure` is committed without marking runs `:rolled_back` (inherent without two-phase commit against external OS processes; isolation safety is always verified before `rollback_thread/2`).

## Qualified / Deferred Boundaries (Not Claimed)

- **Native Elixir GUI (`ABI-003`):** Out of scope / deferred (backend harness only).
- **Upstream `apps/web/` live browser E2E:** Untested; requires a client/protocol compatibility shim over the Option `W1` backend contract (`/api/v2/*`, `orchestration.v2.*`).
- **Standalone deferred daemon/RPC wiring:** `DelegatedTaskCohorts`, `BackgroundCompaction`, and `IdleCompaction`.
- **Local GPU inference conformance (`ABI-001`):** Held pending `gpu-activity-probe.mjs --watch` (`GPU_IDLE_READY`, 3 × 30 min `<= 10%`).
- **Live LLM turns for Codex, Claude, and Pi:** Verified via `fake_native_providers.mjs` fixture contracts and CLI `--version` discovery probe only.
- **Runtime startup recovery:** Host callers explicitly invoke `T3Code.Orchestration.Runtime.recover/2` after restart.
