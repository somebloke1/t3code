# `elixir-general-agentic-system` — Project work graph

[Canonical JSON](WORK_GRAPH.json) · [Ivory HTML viewer](WORK_GRAPH.html) · `elixir-general-agentic-system-work-graph/1` · Mutable · Updated 2026-12-25

**21 units · 6 schemes · 30 hard edges · 8 advisory edges**

- **Units** — 18 done · 3 superseded · 0 in-progress · 0 ready · 0 decision-gated · 0 future
- **Schemes** — 6 done · 0 in-progress · 0 ready · 0 decision-gated · 0 future

## Baseline pins

| Source | Template or release | Commit | Run 1 or role |
| --- | --- | --- | --- |
| [Graduated Repo](../UPSTREAM_PINS.json) | Standalone (`1a,2a,3a,4a,6b`) | graduated `2026-12-25` | Active workspace (`apps/server-elixir`) |
| [Trial 0](#trial-0-archive) | v0.17.0 @ ef07ebd | 6c2f45c | [7/7 limit_reached](#trial-0-archive) |
| [Trial 1](#trial-1-archive) | v0.17.0 @ ef07ebd | 0ca09a3 | [6/20 stopped](#trial-1-archive) |
| [Trial 2](#trial-2-archive) | v0.19.0 @ f68d7e0 | 31e0366b | [0/5 failed](#trial-2-archive) |
| [Trial 3](#trial-3-archive) | v0.19.0 @ 71d457f | 4af7466 | [7/7 limit_reached](#trial-3-archive) |
| [pingdotgg/t3code](../mix.exs) | v0.1.17 | `7d83e0cad934e53da313b1e4e410695d9706669d` | Port target |
| [intention-loop](#platform-v0200) | v0.20.0 | 0c80a82 | Read-only platform |
| [dag-exemplar](#dag-exemplar) | Graph schema /1 | 47df518 | Read-only exemplar |
| LiteLLM (`http://127.0.0.1:3333/v1`) | `glm-5.3-flash` (`openai/glm-5.3-flash`) | subscription | Selected non-GPU route (HTTP 200, 2026-12-25) |

## Why This Exists

Graduated from Trial 3 (`4af7466`) and Trial 0 governance/DAG assets into `apps/server-elixir` on `2026-12-25` (`DEC-004`, `DEC-006`, `DEC-007`). A search of all four `elixir-general-agentic-system*` trees, including hidden run records, found no previous DAG, work graph, roadmap or path graph to merge. This graph connects the trial evidence to the open work in [TASKS.md](../TASKS.md) and [decision-log.md](decision-log.md).

## Past · Present · Future Horizon Summary

| Horizon | Units by status | Current state |
| --- | --- | --- |
| **Past** | 5 units · 2 done · 3 superseded | Trial 3 is the OTP baseline. Trials 0–2 preserve the queue work, the Qwen route and the core-dump failure that led to runner fixes. |
| **Present** | 4 units · 4 done | Graduation (`1a,2a,4a`), full governance (`3a`), Mentality host-path verification, GPU probe and unified graph are complete. |
| **Future** | 12 units · 12 done | All 6 schemes complete (`WU-QUAL-01` & `WU-QUAL-02` `RELEASE` verified at `3e4a9a10`); Option `W1` shim, standalone daemons, and `ABI-003` GUI remain deferred. |

## Six schemes

Each scheme has a summary status. Unit statuses describe individual outcomes. `ready` means prerequisites are cleared and implementation can proceed immediately in the graduated standalone repository. Owners for future work denote roles.

### Scheme 1 — Historical Trial Lineage & Platform Hardening · done

Only Trial 1 inherited Trial 0’s selected matter. Trial 2 and Trial 3 started from working-tree scaffolds. The [platform register](#platform-v0200) connects the Trial 2 core dump to the streaming hash and core-limit fix. Trial 3 used that fix before the Historian landed. Its [task ledger](../TASKS.md) records 126 passing ExUnit tests. Line counts include blanks and test helpers. The historical OrchestrationV2 “spiral” describes repeated queue work. The recorded reason for stopping Trial 1 is “Session aborted.”

### Scheme 2 — Governance Integration, Deterministic GPU Probe & Repo Graduation · done

Cleared `2026-12-25` via operator decisions `1a, 2a, 3a, 4a`. Graduated Trial 3 `matter/` + Trial 0 `docs/` & `scripts/` to `apps/server-elixir`, preserving the [P0 archive and linked Git stores](decision-log.md). Archived/superseded Trial 3 [pending steer](decision-log.md) (`DEC-005`). Closed [oq-20261221-0001](../OPEN_QUESTIONS.md) by verifying live host Mentality MCP writes on `apps/server-elixir` alongside canonical `docs/*-log.md`.

### Scheme 3 — Orchestration V2 Parity Closure · done

The [Stage 7 Oracle](#stage-7-oracle) saw the first fresh_context request arrive clean, then earlier messages returned on subsequent requests. The [selection](#stage-7-selection) also flags the pending-checkpoint gap. The [tournament](#stage-7-tournament) maps finalist 001 to winner 004 and finalist 002 to 008. Cover both regressions before extending checkpoint and handoff behavior. Parts A–C split task-20261221-0003.

### Scheme 4 — Durable Persistence, Crash Recovery & Authenticated Transport · done

For task-20261221-0004, [DEC-007](decision-log.md) (`6b`) preserves the zero-dependency root core (`deps: []`) and isolates `exqlite` and `bandit`/`websock_adapter` inside sibling Mix apps under `adapters/` (`adapters/t3_code_sqlite`, `adapters/t3_code_web`) behind `T3Code.Orchestration.StoreBackend`. Storage and transport proceed cleanly in order (`WU-PERS-01` then `WU-PERS-02`).

### Scheme 5 — Native Provider Adapters & Live Conformance · done

For task-20261221-0002, separate recorded Qwen success from new live conformance. Trial 1 [verified LiteLLM](../DECISIONS.md). Trial 3 [identified a local Qwen endpoint](../KNOWNS.md) and tested SSE and tool calls. Its fake ACP process exercises the protocol. Native recovery still needs a live agent. While local GPUs serve `dag-exemplar`/`local-gpu-workload`, the operator selected (`2026-12-25`) **`glm-5.3-flash`** via LiteLLM (`http://127.0.0.1:3333/v1`, backend `openai/glm-5.3-flash`, subscription-backed, HTTP 200 verified `2026-12-25`; size `max_tokens` above reasoning overhead since a 32-token smoke used 31 reasoning tokens).

### Scheme 6 — End-to-End Parity, Operator UX & Release Qualification · done

Combine the three engineering tracks in one operator journey. Apply S-QA@1 once per material unit, keeping review independent, constructive and proportionate. Under EP-007, code can check syntax, schemas, structured counts and exact constraints. A calibrated model or human reviewer must assess meaning in context. Never score semantics with lexical matches.

## Dependency DAG

Solid arrows show hard dependencies. Dotted arrows show advisory inputs. Arrows point from prerequisite to consumer. Gates in the register also apply.

```mermaid
flowchart LR
  subgraph S1["1 · Trials and platform"]
    WUH0["WU-H0<br/>Trial 0 · Queue core<br/>superseded"]
    WUH1["WU-H1<br/>Trial 1 · Qwen route<br/>superseded"]
    WUH2["WU-H2<br/>Trial 2 · Core dump<br/>superseded"]
    WUPLAT20["WU-PLAT-20<br/>Platform v0.20.0<br/>done"]
    WUH3["WU-H3<br/>Trial 3 · OTP baseline<br/>done"]
  end

  subgraph S2["2 · Governance and graduation"]
    WUGOV01["WU-GOV-01<br/>GPU activity probe<br/>done"]
    WUGOV02["WU-GOV-02<br/>Unified project DAG<br/>done"]
    WUGOV03["WU-GOV-03<br/>Governance review<br/>done"]
    WUGOV04["WU-GOV-04<br/>Workspace decision<br/>done"]
  end

  subgraph S3["3 · Orchestration V2"]
    WUORCH01["WU-ORCH-01<br/>Reset and fork guards<br/>done"]
    WUORCH02["WU-ORCH-02<br/>Git checkpoints<br/>done"]
    WUORCH03["WU-ORCH-03<br/>Handoff budgets<br/>done"]
    WUORCH04["WU-ORCH-04<br/>Delegation cohorts<br/>done"]
  end

  subgraph S4["4 · Storage and transport"]
    WUPERS00["WU-PERS-00<br/>Dependency decision<br/>done"]
    WUPERS01["WU-PERS-01<br/>SQLite and recovery<br/>done"]
    WUPERS02["WU-PERS-02<br/>Authenticated RPC/WS<br/>done"]
  end

  subgraph S5["5 · Provider conformance"]
    WUPROV01["WU-PROV-01<br/>Live ACP recovery<br/>done"]
    WUPROV02["WU-PROV-02<br/>Native adapters<br/>done"]
    WUPROV03["WU-PROV-03<br/>LiteLLM & MCP<br/>done"]
  end

  subgraph S6["6 · Operator UX and release"]
    WUQUAL01["WU-QUAL-01<br/>Cross-provider E2E<br/>done"]
    WUQUAL02["WU-QUAL-02<br/>Release review<br/>done"]
  end

  WUH0 --> WUH1
  WUH2 --> WUPLAT20
  WUH1 -.-> WUH3
  WUH2 -.-> WUH3
  WUH3 --> WUGOV02
  WUPLAT20 --> WUGOV02
  WUGOV01 --> WUGOV02
  WUH1 --> WUGOV02
  WUGOV02 --> WUGOV03
  WUGOV02 --> WUGOV04
  WUGOV03 -.-> WUGOV04
  WUGOV04 --> WUORCH01
  WUORCH01 --> WUORCH02
  WUORCH01 --> WUORCH03
  WUGOV04 --> WUORCH04
  WUORCH03 -.-> WUORCH04
  WUGOV02 --> WUPERS00
  WUGOV03 -.-> WUPERS00
  WUPERS00 --> WUPERS01
  WUGOV04 --> WUPERS01
  WUPERS00 --> WUPERS02
  WUGOV04 --> WUPERS02
  WUPERS01 -.-> WUPERS02
  WUGOV04 --> WUPROV01
  WUGOV04 --> WUPROV02
  WUPROV01 -.-> WUPROV02
  WUGOV04 --> WUPROV03
  WUGOV03 -.-> WUPROV03
  WUORCH02 --> WUQUAL01
  WUORCH03 --> WUQUAL01
  WUORCH04 --> WUQUAL01
  WUPERS01 --> WUQUAL01
  WUPERS02 --> WUQUAL01
  WUPROV01 --> WUQUAL01
  WUPROV02 --> WUQUAL01
  WUPROV03 --> WUQUAL01
  WUQUAL01 --> WUQUAL02
  WUGOV03 --> WUQUAL02

  classDef done fill:#E8F8F0,stroke:#047857,stroke-width:2px,color:#064E3B,font-weight:600;
  class WUPLAT20,WUH3,WUGOV01,WUGOV02,WUGOV03,WUGOV04,WUPERS00,WUORCH01,WUORCH02,WUORCH03,WUORCH04,WUPERS01,WUPERS02,WUPROV01,WUPROV02,WUPROV03,WUQUAL01,WUQUAL02 done;
  classDef superseded fill:#F1F1EE,stroke:#78716C,stroke-width:1.5px,stroke-dasharray:5 4,color:#57534E;
  class WUH0,WUH1,WUH2 superseded;
  classDef inprogress fill:#DBEAFE,stroke:#1D4ED8,stroke-width:2px,color:#1E3A8A,font-weight:600;
  classDef ready fill:#EBF3FE,stroke:#1D4ED8,stroke-width:2px,color:#172554,font-weight:600;
  classDef gated fill:#FEF6E4,stroke:#B45309,stroke-width:1.9px,color:#451A03;
  classDef future fill:#F3EFE2,stroke:#78716C,stroke-width:1.7px,color:#292524;
```

## Work Unit Register

| ID | Owner | Status | Compute | Hard dependencies | Advisory inputs | Gates | Deliverables | Acceptance |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `WU-H0` | Trial 0 | `superseded` | historical | — | — | — | **Trial 0 · Queue core** — v0.17.0 · 6c2f45c · 7/7 limit_reached. Queue and provider primitives in 5 .ex files (2,818 lines) and 6 .exs files (4,126 lines). | Trial 1 seedSource matches the stage 7 candidate 004 commit and matter digest. |
| `WU-H1` | Trial 1 | `superseded` | historical | `WU-H0` | — | — | **Trial 1 · Qwen route** — v0.17.0 · 0ca09a3 · 6/20 stopped. Repeated OrchestrationV2 queue work and a verified LiteLLM/Qwen workspace route. | Retain the authenticated two-turn result in DECISIONS.md and the recorded stop reason “Session aborted.” |
| `WU-H2` | Trial 2 | `superseded` | historical | — | — | — | **Trial 2 · Core dump** — v0.19.0 · 31e0366b · 0/5 failed. BEAM core dump exceeded the read limit. File size (4556615680) is greater than 2 GiB. | Match the run failure to the platform register and corrective commit 71d457f. |
| `WU-PLAT-20` | intention-loop | `done` | platform | `WU-H2` | — | — | **Platform v0.20.0** — 0c80a82 includes --ulimit core=0 and streaming shaFile (71d457f), operator-console/, persistent historian.mjs, atomic signal claims and stage progress sync (60ddcca), and docs/custodians.md. | Verify these changes against WORK_REGISTER.md. Only the earlier 71d457f scaffold applies to Trial 3. |
| `WU-H3` | Trial 3 | `done` | historical | — | `WU-H1`, `WU-H2` | `dec-20261221-0001`, `dec-20261221-0003` | **Trial 3 · OTP baseline** — v0.19.0 at 71d457f · 4af7466 · 7/7 limit_reached. Orchestration V2, ACP, OpenAI-compatible Qwen adapter and local ledgers. 29 .ex files (15,753 lines) and 11 .exs files (6,306 lines). | Stage 7 selection matches the run commit. TASKS.md and the platform register report 126 passing ExUnit tests. Native ACP recovery remains unverified. |
| `WU-GOV-01` | Trial 0 | `done` | read-only telemetry | — | — | — | **GPU activity probe** — Node ≥22, no dependencies. scripts/gpu-activity-probe.mjs, scripts/gpu-activity-probe.test.mjs and scripts/README.md. | All 7 offline tests pass. A read-only --once sample detected local-gpu-workload on both RTX 3090s with readyToReserve false. |
| `WU-GOV-02` | Trial 0 | `done` | cpu-offline | `WU-H3`, `WU-PLAT-20`, `WU-GOV-01`, `WU-H1` | — | — | **Unified project DAG** — Canonical docs/WORK_GRAPH.json, Markdown register and Ivory HTML viewer covering all four trial results. | Every ID belongs to one scheme. Both diagrams match all statuses and typed edges. The combined graph sorts without cycles. |
| `WU-GOV-03` | Project maintainer | `done` | review | `WU-GOV-02` | — | `oq-20261221-0001`, `EP-007`, `S-QA@1` | **Governance review** — Adopted AGENTS.md, ROADMAP.md, UPSTREAM_PINS.json, .contextforge.json, docs/custodians.md, docs/{decision-log,abeyant-intent-log,insight-log,task-log}.md, scripts/validate-work-graph.mjs (--parallel-ready), and GPU stewardship in apps/server-elixir (DEC-006 / 3a). Resolved oq-20261221-0001 (/matter EACCES) by operating from the host checkout path with verified live mentality_server writes alongside canonical git-tracked project-doc-logs. | Cleared 2026-12-25 via operator decision 3a: governance files present, Mentality MCP write path verified on host checkout path, pins, ownership, EP-007 and S-QA@1 documented. |
| `WU-GOV-04` | Operator | `done` | decision | `WU-GOV-02` | `WU-GOV-03` | `execution-mode`, `pending-steer`, `P0-archive` | **Workspace decision** — Graduated Trial 3 matter/ + Trial 0 docs/ & scripts/ into standalone repo apps/server-elixir (1a / DEC-004); cleaned Trial 0 duplicates (4a / DEC-009). Archived/superseded Trial 3 pending steer 001797906120336-000000-8a39ffda.json (2a / DEC-005); preserved all four trial archives read-only. | Cleared 2026-12-25 via operator decisions 1a, 2a, 4a. Baseline mix check passed 126/126 tests on host mise Elixir 1.18.4 / OTP 27.3.4.14. |
| `WU-ORCH-01` | Orchestration | `done` | cpu-offline | `WU-GOV-04` | — | `selected-workspace`, `stage-7-regression` | **Reset and fork guards** — Added Orchestrator.superseded_for_fresh_context_events/3, stale handoff guards in EffectExecutor.resolve_handoff_and_fork/2 and load_provider_thread/8, :source_checkpoint_pending guard on thread.fork, and 5 ExUnit regression tests. | Passed 2026-12-25: 35/35 focused orchestration tests and 143/143 root mix check tests (0 warnings, 0 failures). |
| `WU-ORCH-02` | Orchestration | `done` | cpu-offline | `WU-ORCH-01` | — | `task-20261221-0003-A` | **Git checkpoints** — Zero-dep CheckpointService (hidden refs/t3code/checkpoints/* via temp GIT_INDEX_FILE), CheckpointRestoreSafety, CheckpointCaptureService, CheckpointRollbackService, and real temp-repo tests in git_checkpoint_service_test.exs. | Passed 2026-12-25: 5/5 real Git repo & Runtime integration tests plus 155/155 root mix check (0 warnings, HEAD/branch/.git/index preserved, unsafe restores refused). |
| `WU-ORCH-03` | Orchestration | `done` | cpu-offline | `WU-ORCH-01` | — | `task-20261221-0003-B` | **Handoff budgets** — Zero-dep ContextHandoffBudget (16k default token cap, 64k byte cap, ConversationHistory boundary/fork lineage), BackgroundCompaction (0.65 trigger + event invalidation), and IdleCompaction (cache-expiry window + /compact & pending-work guards). | Passed 2026-12-25: 9/9 tests in handoff_budget_and_compaction_test.exs (196/196 root mix check, 0 warnings) verifying both sides of budget, compaction invalidation, and fork history without restoring cleared context. |
| `WU-ORCH-04` | Orchestration | `done` | cpu-offline | `WU-GOV-04` | `WU-ORCH-03` | `task-20261221-0003-C` | **Delegation cohorts** — Zero-dep T3Code.Orchestration.DelegatedTaskCohorts implementing delegated_task.* event-sourced cohort state machine, runtime-mode non-escalation (mirroring delegatedTaskModes.ts), 5 wake policies, and replay reducer. | Passed 2026-12-25: 6/6 tests covering staggered completion, cancellation, failure, runtime-mode non-escalation, all 5 wake policies, and exact replay without double-waking. |
| `WU-PERS-00` | Project maintainer | `done` | decision | `WU-GOV-02` | `WU-GOV-03` | `dec-20261221-0002`, `task-20261221-0004` | **Dependency decision** — Option 6b (DEC-007): keep root core app (Contracts, Orchestration default memory Store, Provider) strictly deps: []. Extract T3Code.Orchestration.StoreBackend behaviour and isolate exqlite and bandit/websock_adapter inside sibling Mix apps under adapters/ (adapters/t3_code_sqlite, adapters/t3_code_web) with pinned mix.lock. | Cleared 2026-12-25 via operator decision 6b and recorded in DEC-007. |
| `WU-PERS-01` | Runtime | `done` | cpu-offline | `WU-PERS-00`, `WU-GOV-04` | — | `task-20261221-0004` | **SQLite and recovery** — Zero-dep core StoreBackend, StoreBackend.Memory, pluggable Store/Runtime.recover/2, ProviderRuntimeRecoveryService wired to EffectExecutor (:"provider-runtime.continue"), plus isolated adapters/t3_code_sqlite (exqlite 0.44.0, WAL, synchronous=FULL, root deps: [] preserved). | Passed 2026-12-25: 9/9 root recovery/outbox tests, 143/143 root mix check, and 6/6 adapters/t3_code_sqlite tests including live EffectWorker :turns restart recovery. |
| `WU-PERS-02` | Transport | `done` | cpu-loopback | `WU-PERS-00`, `WU-GOV-04` | `WU-PERS-01` | `task-20261221-0004` | **Authenticated RPC/WS** — Option W1 (DEC-010): isolated adapters/t3_code_web (bandit 1.16.0, plug 1.21.0, websock_adapter 0.7.2) with constant-time Auth, camelCase WireProjection, ThreadLiveEventCoalescer, CommandOutputHub, allowlist CommandDecoder, RpcHandler, RpcSocket, Router, and Server (root deps: [] preserved). | Passed 2026-12-25: 6/6 loopback HTTP + RFC 6455 WebSocket tests (0 warnings) verifying 401 rejection, coalesced live stream, command output frames, and afterSequence reconnect replay. |
| `WU-PROV-01` | Providers | `done` | live agent | `WU-GOV-04` | — | `task-20261221-0002`, `native-agent` | **Live ACP recovery** — Zero-dep AcpLiveRecovery harness + surgical AcpAdapter interop fixes (-32602/-32603 unavailable-session mapping, session_info/1, capability-gated session/close) and fixture + gated live tests. | Passed 2026-12-25: 33/33 offline ACP tests (155/155 root mix check) plus 3/3 live OpenCode 1.19.3 traces (native_load across killed PID 3917114 -> 3917235, crash settlement, unavailable fallback, session isolation). |
| `WU-PROV-02` | Providers | `done` | external processes | `WU-GOV-04` | `WU-PROV-01` | `task-20261221-0002` | **Native adapters** — Zero-dep StdioJsonLineSession plus CodexAdapter (:codex), ClaudeAdapter (:claude), PiAdapter (:pi), and OpenCodeAdapter (:opencode), test/support/fake_native_providers.mjs, and AdapterContract + behavioral suites. | Passed 2026-12-25: 31/31 fixture contract/interrupt/crash/resume tests (196/196 root mix check, 0 warnings) plus gated live CLI discovery probe (codex 0.180.0, claude 2.1.358, pi 1.3.0, opencode 1.19.3 initialize; zero LLM tokens, zero GPU). |
| `WU-PROV-03` | Providers | `done` | litellm-cloud (or local GPU) | `WU-GOV-04` | `WU-GOV-03` | `task-20261221-0002`, `gpu-stewardship-if-local-gpu` | **LiteLLM & MCP** — Zero-dep LiteLLMConfig (safe reasoning max_tokens floor >= 512, GET /models readiness) and McpClient (Streamable-HTTP JSON/SSE, openai_tool_bridge/2), plus offline fixture and live conformance tests (zero local GPU usage). | Passed 2026-12-25: 5/5 offline fixture tests plus 3/3 live conformance tests (readiness, streamed LITELLM_STREAM_OK, and read-only ContextForge Mentality governance_list round-trip via glm-5.3-flash in 5.7 s). |
| `WU-QUAL-01` | Integration | `done` | integration | `WU-ORCH-02`, `WU-ORCH-03`, `WU-ORCH-04`, `WU-PERS-01`, `WU-PERS-02`, `WU-PROV-01`, `WU-PROV-02`, `WU-PROV-03` | — | `v0.1.17`, `gpu-stewardship-if-local-gpu` | **Cross-provider E2E** — `adapters/t3_code_web/test/t3_code_web/cross_provider_e2e_test.exs` (3 `@tag :fixture` + 1 gated `@tag :live_litellm`) plus shared `test/support/transport_clients.ex` and wired runtime paths (`CheckpointRestoreSafety`/`CheckpointRollbackService` in `EffectExecutor.execute_rollback/3`, `ContextHandoffBudget` in `Orchestrator.build_context_handoff/6`, `CommandOutputHub` on `Runtime.pubsub`). | Passed 2026-12-25 (`3e4a9a10`): 202/0/7 root `mix check`, 6/0 `t3_code_sqlite`, 10/0/1 `t3_code_web`, live OpenCode CLI `1.19.3` / ACP `1.17.7` (3/0), live `glm-5.3-flash` E2E (1/0 on rerun, zero local GPU). |
| `WU-QUAL-02` | Independent reviewer | `done` | review | `WU-QUAL-01`, `WU-GOV-03` | — | `S-QA@1`, `EP-007` | **Release review** — Independent `S-QA@1` release audit cycle recorded in [RELEASE_QUALIFICATION_SQA1.md](RELEASE_QUALIFICATION_SQA1.md) (initial `HOLD` → bounded wiring/doc/`TRADEMARK.md` remediations at `3e4a9a10` → continuation `RELEASE`). | Cleared 2026-12-25 with verdict `RELEASE` (qualified backend-only Elixir/OTP harness, Option `W1` shim boundary and standalone deferred modules explicitly qualified, `sanitize_check.py` OK). |

## GPU Stewardship & Non-Distortion Policy

**`gpu-stewardship-3x30m-inactive-check`** applies before reserving or using **local GPUs** (`gpu-stewardship-if-local-gpu`), including any local GPU run in the integration suite. Selected non-GPU route: **`glm-5.3-flash`** via LiteLLM (`http://127.0.0.1:3333/v1`, subscription-backed, HTTP 200 verified `2026-12-25`), avoiding local GPU contention while GPUs serve `dag-exemplar` / `local-gpu-workload`.

1. Always check active models and workloads with [scripts/gpu-activity-probe.mjs](../scripts/gpu-activity-probe.mjs) before loading different models. Use Node ≥22 (see the [script index](../scripts/README.md) for the installed Node 24 path). A single `--once` sample reports current activity. It cannot establish a fresh streak.
2. When GPUs are unavailable, pause GPU work and wait 30 minutes between checks. Use `node scripts/gpu-activity-probe.mjs --watch` with the defaults. It samples immediately, then every 30 minutes. Three consecutive low-utilization checks (all GPUs ≤10%) produce `GPU_IDLE_READY` and exit 0. Busy or unavailable telemetry resets the streak.
3. Confirm the workload and service list before reserving or using GPUs. The probe samples utilization and grants no reservation. Leave active training undisturbed. Preserve the intended model, workload and acceptance criteria while waiting.

## How to Mutate Safely

1. On new evidence, a changed pin or an operator decision, edit [WORK_GRAPH.json](WORK_GRAPH.json) first. Update `updatedAt`, the affected units, gates, scheme membership and summary statuses. Keep superseded lineage.
2. Mirror pins, counts, narrative, register and diagrams in this file and [WORK_GRAPH.html](WORK_GRAPH.html) in lockstep. Keep the Markdown diagram left-to-right and the HTML diagram top-to-bottom.
3. Require unique IDs, exactly one scheme per unit and valid endpoints. Topologically sort the union of hard and advisory edges. Compare both diagrams’ typed edges, labels and status classes with JSON.
4. Keep `.run/`, `.operator/`, `matter/` and all `controlDigest` and `matterDigest` inputs immutable. Leave sibling trials, the platform and the exemplar read-only. Graph updates confer no permission to consume a steer, move an archive or switch models.
5. **Parallel Execution Independence Policy:** Run `node scripts/validate-work-graph.mjs --parallel-ready` before dispatching parallel work. Execute units in parallel **if and only if** there is high confidence in their relative independence (all hard `dependsOn` met, zero direct or transitive `softDependsOn` coupling between them, and disjoint subsystem/write surfaces). Serialize same-track or `softDependsOn`-coupled pairs by default unless explicit file-level isolation is verified.
