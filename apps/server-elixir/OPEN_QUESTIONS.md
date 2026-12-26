# Open Questions

<!-- governance-crud:start id=oq-20261221-0001 -->
## oq-20261221-0001: Governance MCP write permissions for container workspace path

- Ledger: open-questions
- Status: answered
- Repository: apps/server-elixir
- Created: 2026-12-21
- Updated: 2026-12-25
- Tags: tooling,governance
- Source: DEC-006 / host verification 2026-12-25
- Confidence: high

Resolved 2026-12-25 via standalone graduation: the governance MCP service runs on the host where the container-only `/matter` mount path does not exist (causing `EACCES`). Operating from a host checkout path with the required `governance-crud` comment markers resolved writes cleanly. Canonical git-tracked logs live in `docs/{decision-log,abeyant-intent-log,insight-log,task-log}.md`.
<!-- governance-crud:end id=oq-20261221-0001 -->
