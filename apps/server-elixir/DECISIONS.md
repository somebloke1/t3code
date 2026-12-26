# Decisions

*Historical baseline ledger migrated from the pre-graduation sandbox (`/matter`). Authoritative current decisions live in [docs/decision-log.md](docs/decision-log.md) and [docs/WORK_GRAPH.md](docs/WORK_GRAPH.md).*

## dec-20261221-0001: Pin upstream source to T3 Code v0.1.17

- Ledger: decisions
- Status: accepted
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: GitHub Releases API (pingdotgg/t3code/releases/latest)
- Confidence: high
- Tags: upstream,version,baseline

Selected `pingdotgg/t3code` release `v0.1.17` (commit `7d83e0cad934e53da313b1e4e410695d9706669d`, published `2026-12-19T03:06:50Z`) as the canonical upstream source for this Elixir port.

All future sessions MUST continue porting from `v0.1.17` (`https://api.github.com/repos/pingdotgg/t3code/tarball/v0.1.17`) to maintain exact schema, capability, event, command, and adapter parity without drifting across nightly snapshots.

## dec-20261221-0002: Target Elixir 1.18 / OTP 27 with zero-dependency core OTP engine

- Ledger: decisions
- Status: accepted
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: Session 1 architecture
- Confidence: high
- Tags: elixir,otp,tooling,architecture

Target Elixir `1.18.6` on Erlang/OTP `27.3.4.9` (`elixir: "~> 1.18"`).
Use Elixir 1.18 built-in `JSON` and OTP stdlib (`GenServer`, `Supervisor`, `DynamicSupervisor`, `Registry`, `:ets`) with zero mandatory Hex dependencies for the core orchestration engine so builds and tests are deterministic, fast, and offline-safe.
Maintain `scripts/setup_elixir.sh` for reproducible toolchain bootstrap into `/usr/local/otp` and `/usr/local/elixir`.

## dec-20261221-0003: Mirror T3 Code Orchestration V2 event-sourced outbox and adapter boundary

- Ledger: decisions
- Status: accepted
- Repository: /matter
- Created: 2026-12-21
- Updated: 2026-12-21
- Source: T3 Code v0.1.17 docs/internals/01_architecture.md and 03_providers.md
- Confidence: high
- Tags: orchestration-v2,architecture,parity

Preserve T3 Code Orchestration V2's exact separation of concerns:
1. `T3Code.Orchestration.Orchestrator` decides events and outbox effects purely from current projection state without I/O, serialized per thread.
2. `T3Code.Orchestration.EventSink` + `T3Code.Orchestration.Store` commit events, projections, idempotent command receipts (`command_id`), and outbox effects atomically in one transaction, broadcasting to `Registry` subscribers strictly after commit.
3. `T3Code.Orchestration.EffectOutbox` enforces the exact 4 worker lanes (`:control`, `:turns`, `:titles`, `:housekeeping`), per-thread FIFO serialization for non-title effects, independent title serialization, interrupt-overtakes-steer, and conversation-only rollback bypass.
4. `T3Code.Provider.Adapter` keeps all provider protocols behind an adapter boundary; orchestration reads 12-group `Capabilities`, never provider names, and routes strictly by `provider_instance_id`.
5. `T3Code.Orchestration.ProviderEventIngestor` normalizes `ProviderAdapterEvent`s and enforces terminal settlement across all terminal paths (completion, interrupt, failure, process exit).
