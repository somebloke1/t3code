# Scripts

Operational scripts bundled with `apps/server-elixir/` (Node `>= 22`, zero external dependencies).

## `setup_elixir.sh`
Reproducible bootstrap script for installing Erlang/OTP `27.3.4.9` and Elixir `1.18.6` on Debian 12 containers without Elixir preinstalled.

## `gpu-activity-probe.mjs` & `gpu-activity-probe.test.mjs`
Deterministic read-only GPU utilization probe implementing `gpu-stewardship-3x30m-inactive-check`:
- `--once`: prints a single read-only sample (`nvidia-smi` + optional model service state) without modifying files unless `--state <path>` is passed.
- `--watch`: checks immediately and every 30 minutes; exits `0` with `GPU_IDLE_READY` only after 3 consecutive low-utilization checks (`<= 10%` on every GPU). Busy or unavailable telemetry fails closed and resets the streak.

## `validate-work-graph.mjs` & `validate-work-graph.test.mjs`
Deterministic lockstep validator and parallel-independence analyzer for `docs/WORK_GRAPH.{json,md,html}`:
- Enforces schema validity, unique IDs, 1:1 scheme membership, acyclicity across `dependsOn` and `softDependsOn`, and exact Mermaid/register/legend parity across JSON, Markdown (`flowchart LR`), and HTML (`flowchart TB`).
- `--parallel-ready`: classifies unblocked work units as `high-confidence-parallel` (disjoint tracks, zero direct or transitive coupling) or `coupled-serialize-by-default`.

```bash
node scripts/validate-work-graph.mjs --parallel-ready
node --test scripts/gpu-activity-probe.test.mjs scripts/validate-work-graph.test.mjs
```
