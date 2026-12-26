# Subsystem Custodians

Disjoint ownership boundaries for safe parallel execution inside `apps/server-elixir/`. Always run `node scripts/validate-work-graph.mjs --parallel-ready` before dispatching concurrent edits.

| Scope | Owner / Track | Work Units | Constraints |
| --- | --- | --- | --- |
| `lib/t3_code/contracts/**`, `test/t3_code/contracts/**` | Contracts (core, zero-dep) | Shared contract base | Zero Hex deps; coordinate contract additions across lanes |
| `lib/t3_code/orchestration/{orchestrator,effect_executor,provider_event_ingestor,conversation_history,projector,effect_outbox,effect_worker,event_sink,checkpoint_*,context_handoff_budget,background_compaction,idle_compaction,delegated_task_cohorts}.ex` | Orchestration (`3-orchestration`) | `WU-ORCH-01..04` | Pure decider + atomic commit + 4-lane outbox; zero Hex deps |
| `lib/t3_code/orchestration/{store,store_backend,store_backend/*,runtime,provider_runtime_recovery_service}.ex`, `adapters/t3_code_sqlite/**` | Persistence & Recovery (`4-persistence`) | `WU-PERS-01` | Root stays zero-dep; `exqlite` isolated inside `adapters/t3_code_sqlite/` |
| `adapters/t3_code_web/**` | Transport (`4-persistence`) | `WU-PERS-02` | Option `W1` wire transport; `bandit`/`plug`/`websock_adapter` isolated inside `adapters/t3_code_web/` |
| `lib/t3_code/provider/**`, `lib/t3_code/provider_testing/**`, `test/t3_code/provider/**` | Providers (`5-providers`) | `WU-PROV-01..03` | Zero Hex deps in root; use env-configured non-GPU gateway or `3x30m` probe before local GPU load |
| `AGENTS.md`, `ROADMAP.md`, `UPSTREAM_PINS.json`, `docs/**`, `scripts/**` | Governance & Release (`2-governance`, `6-qualification`) | `WU-GOV-01..04`, `WU-QUAL-02` | Edit `docs/WORK_GRAPH.json` first and keep `.md`/`.html` in lockstep; never commit credentials or private paths |
