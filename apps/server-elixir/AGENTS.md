# `apps/server-elixir` — Contributor & Agent Operating Guide

Elixir/OTP implementation of the **T3 Code `v0.1.17` agentic harness backend (not the GUI)** under `apps/server-elixir/` in this fork of `pingdotgg/t3code`.

- Overview: [README.md](README.md)
- Roadmap: [ROADMAP.md](ROADMAP.md)
- Pins: [UPSTREAM_PINS.json](UPSTREAM_PINS.json)
- Work graph (DAG): [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md) ([JSON](docs/WORK_GRAPH.json) · [HTML](docs/WORK_GRAPH.html))
- Subsystem ownership: [docs/custodians.md](docs/custodians.md)
- Project logs: [docs/decision-log.md](docs/decision-log.md) · [docs/abeyant-intent-log.md](docs/abeyant-intent-log.md) · [docs/insight-log.md](docs/insight-log.md) · [docs/task-log.md](docs/task-log.md)
- Scripts: [scripts/README.md](scripts/README.md)

## 1. Scope & Upstream Parity

- **Backend harness only:** Implements the T3 Code `v0.1.17` (`7d83e0cad934e53da313b1e4e410695d9706669d`) orchestration core, provider adapters, SQLite persistence adapter, and Option `W1` RPC/WebSocket transport designed to serve upstream `apps/web/`.
- **GUI out of scope (optional later phase):** Do not replace or rewrite `apps/web/` unless explicitly authorized (`ABI-003`).

## 2. Build & Dependency Invariant (`DEC-007`)

- Root `mix.exs` (`apps/server-elixir/mix.exs`) MUST remain **`deps: []`** (zero Hex dependencies, no root `mix.lock`).
- External Hex dependencies live strictly in isolated sibling Mix apps under `adapters/`:
  - `adapters/t3_code_sqlite/` (`exqlite`)
  - `adapters/t3_code_web/` (`bandit`, `plug`, `websock_adapter`)
- Verification commands:
  - Core: `mix check`
  - Adapters: `mix format --check-formatted && mix compile --warnings-as-errors && mix test`
  - DAG & scripts: `node scripts/validate-work-graph.mjs --parallel-ready && node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs`

## 3. GPU Stewardship, Credentials & Public Hygiene

- **GPU stewardship (`DEC-008`):** Check active workloads with `node scripts/gpu-activity-probe.mjs` before loading local GPU models; wait for 3 consecutive 30-minute low-utilization checks (`<= 10%`) via `--watch` before reserving GPUs. Default live OpenAI-compatible tests target a non-GPU gateway via `LITELLM_BASE_URL`, `LITELLM_MODEL`, and `LITELLM_API_KEY`.
- **Credential safety:** Never hardcode, print, or commit API keys, `.env*`, `*.key`, `*.pem`, `.operator/`, `.run/`, local configs, or SQLite files. Always read secrets from the runtime environment.

## 4. Parallel Execution & Evaluation Rules

- Always run `node scripts/validate-work-graph.mjs --parallel-ready` before dispatching concurrent units. Execute work units in parallel only when hard dependencies are met, no direct/transitive advisory path links them, and write surfaces are disjoint.
- Keep `docs/WORK_GRAPH.json`, `docs/WORK_GRAPH.md` (`flowchart LR`), and `docs/WORK_GRAPH.html` (`flowchart TB`) in lockstep.
- Use deterministic checks for syntax, schemas, structured counts, and exact contracts; use calibrated contextual model or human review for semantic meaning (`EP-007`). Run one independent `S-QA@1` review before release (`WU-QUAL-02`).
