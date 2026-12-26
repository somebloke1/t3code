# Abeyant Intent Log

Affirmed intents deliberately held until their stated lifting condition is met.

| ID | Intent | Context / Why Held | Owner / Lift Authority | Status / Lifting Condition |
| --- | --- | --- | --- | --- |
| `ABI-001` | Local GPU live inference conformance | Avoid contending with active local GPU workloads; non-GPU gateway route (`glm-5.3-flash`) covers live conformance meanwhile (`DEC-008`). | Operator | Held — lift when `node scripts/gpu-activity-probe.mjs --watch` reports `GPU_IDLE_READY` (3 consecutive 30-minute checks `<= 10%` utilization) and operator authorizes GPU use. |
| `ABI-002` | Additional automated loop trials | Direct repository development in `apps/server-elixir/` supersedes further loop trials as the primary track (`DEC-004`). | Operator | Held — lift only if operator explicitly commissions a comparative loop trial from a pinned commit. |
| `ABI-003` | Optional native Elixir web UI port (Phoenix LiveView) | Option `W1` (`DEC-010`) connects the upstream `pingdotgg/t3code` `v0.1.17` frontend (`apps/web/`) directly to `adapters/t3_code_web/` first. | Operator | Held — optional later phase; lift only if operator requests replacing the upstream frontend after backend and wire parity stabilize. |
