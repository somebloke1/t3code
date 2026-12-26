# `elixir-general-agentic-system` — Roadmap

**Graduated:** `2026-12-25` (from Trial 3 `4af7466` + Trial 0 governance/DAG assets)
**Target parity:** `pingdotgg/t3code` `v0.1.17` (`7d83e0cad934e53da313b1e4e410695d9706669d`)
**Fork scope:** Unofficial Elixir/OTP **agentic harness backend — not the GUI** (fork branch `elixir-port`, `apps/server-elixir/`), Option `W1` + upstream `v0.1.17` HTTP/Effect RPC JSON compatibility layer (`DEC-010`; runnable via `adapters/t3_code_server/`; live browser E2E against built `apps/web/` not yet run; native Elixir GUI deferred as optional `ABI-003`).
**Runtime vs library status:** `CheckpointRestoreSafety` / `CheckpointRollbackService`, `ContextHandoffBudget.fit_handoff/2`, and `CommandOutputHub` PubSub bridging are wired into production runtime flows; `DelegatedTaskCohorts`, `BackgroundCompaction`, and `IdleCompaction` are verified standalone zero-dep library building blocks (daemon/RPC wiring deferred). Host callers invoke `Runtime.recover/2` explicitly on startup after restart.
**Canonical DAG:** [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md) ([JSON](docs/WORK_GRAPH.json) · [HTML](docs/WORK_GRAPH.html))

## Completed Schemes (Schemes 1–6 — 18/21 units `done`, 3 historical `superseded`)
- **Scheme 1 — Historical Trial Lineage & Platform Hardening (`done`):** Trials 0–2 (`WU-H0..H2`, `superseded`), `intention-loop` `v0.20.0` (`WU-PLAT-20`), Trial 3 OTP baseline (`WU-H3`, `4af7466`).
- **Scheme 2 — Governance, GPU Probe & Graduation (`done`):** GPU activity probe (`WU-GOV-01`), unified DAG (`WU-GOV-02`), full governance & Mentality host-path verification (`WU-GOV-03`, `DEC-006`), standalone graduation & Trial 0 cleanup (`WU-GOV-04`, `DEC-004`/`005`/`009`).
- **Scheme 3 — Orchestration V2 Parity Closure (`done`):**
  - `WU-ORCH-01`: `fresh_context: true` handoff supersession, stale handoff guards, `:source_checkpoint_pending` fork guard.
  - `WU-ORCH-02`: Hidden Git-ref `CheckpointService`, `CheckpointRestoreSafety`, `CheckpointCaptureService`, `CheckpointRollbackService`.
  - `WU-ORCH-03`: `ContextHandoffBudget`, `BackgroundCompaction`, `IdleCompaction`.
  - `WU-ORCH-04`: `DelegatedTaskCohorts` (`delegated_task.*` event-sourced cohorts, runtime-mode non-escalation, 5 wake policies, exact replay).
- **Scheme 4 — Durable Persistence, Crash Recovery & Authenticated Transport (`done`):**
  - `WU-PERS-00`: Zero-dep core + isolated `adapters/` policy (`DEC-007`).
  - `WU-PERS-01`: `StoreBackend`, `StoreBackend.Memory`, `ProviderRuntimeRecoveryService`, and `adapters/t3_code_sqlite` (`exqlite`, WAL, live `EffectWorker` restart recovery).
  - `WU-PERS-02`: Option `W1` (`DEC-010`) authenticated RPC/WebSocket transport in `adapters/t3_code_web` (`bandit`, `plug`, `websock_adapter`) with `Auth`, camelCase `WireProjection`, `ThreadLiveEventCoalescer`, `CommandOutputHub`, allowlist `CommandDecoder`, and reconnect replay.
- **Scheme 5 — Native Provider Adapters & Live Conformance (`done`):**
  - `WU-PROV-01`: `AcpLiveRecovery` + OpenCode live recovery/isolation interop fixes (CLI `1.19.3`, ACP `agentInfo.version: "1.17.7"`).
  - `WU-PROV-02`: `StdioJsonLineSession` + `CodexAdapter`, `ClaudeAdapter`, `PiAdapter`, `OpenCodeAdapter` with `AdapterContract` + behavioral suites and gated CLI discovery.
  - `WU-PROV-03`: Zero-dep `LiteLLMConfig` (`max_tokens >= 512`) + `McpClient` Streamable-HTTP tool bridge with offline + live `glm-5.3-flash` / Mentality MCP conformance.
- **Scheme 6 — End-to-End Parity, Operator UX & Release Qualification (`done`):**
  - `WU-QUAL-01`: Full-stack `adapters/t3_code_web/test/t3_code_web/cross_provider_e2e_test.exs` (3 `@tag :fixture` + 1 `@tag :live_litellm` test) exercising WS RPC `checkpoint.rollback` safety/restore, `ProviderEventIngestor` → `CommandOutputHub` WS bridge, provider switches, `fresh_context: true`, forced SQLite restart + `afterSequence` replay, standalone `DelegatedTaskCohorts` contract check, and live `glm-5.3-flash` persistence.
  - `WU-QUAL-02`: Independent `S-QA@1` release audit cycle — initial `HOLD` → bounded remediations (`3e4a9a10`) → continuation **`RELEASE`** ([docs/RELEASE_QUALIFICATION_SQA1.md](docs/RELEASE_QUALIFICATION_SQA1.md)).

## Post-Qualification Engineering (Delivered on `elixir-port`)
- **Portable GitHub Actions CI:** `.github/workflows/elixir-harness.yml` runs zero-dep core verification, all three isolated adapter suites, DAG lockstep validation, and Node script tests.
- **Upstream `v0.1.17` HTTP + Effect RPC JSON compatibility layer (`adapters/t3_code_web/`):** Adds `/.well-known/t3/environment`, `/api/auth/{session,browser-session,websocket-ticket}`, `/api/orchestration/{shell,threads/:id,threads/:id/bounded}`, `/api/projects*`, `426` protocol-version checks, loopback CORS, and Effect RPC JSON frames (`Ping`/`Pong`, `Ack`, `Interrupt`, `Request`/`Chunk`/`Exit`) alongside preserved Option `W1` endpoints.
- **Runnable OTP server & CLI host (`adapters/t3_code_server/`):** Composes `t3_code` + `t3_code_sqlite` + `t3_code_web` with automatic synchronous `Runtime.recover/2` on boot, auto-discovered local CLI/env providers, `mix t3_code.server`, and Unix release config.

## Qualified / Deferred Follow-Ons
- **Live browser E2E against built `apps/web/`:** Protocol layer implemented and loopback-tested; full Vite frontend browser run remains pending.
- **Standalone library daemon/RPC wiring:** `DelegatedTaskCohorts`, `BackgroundCompaction`, and `IdleCompaction`.
- **Local GPU inference conformance (`ABI-001`):** Held pending `gpu-activity-probe.mjs --watch` (`GPU_IDLE_READY`).
- **Optional deferred (`ABI-003`):** Native Elixir web UI port (not part of this backend-only fork).
