# Insight Log

Append-only log of verified, non-obvious findings established with concrete evidence.

| ID | Finding | Context & Evidence | Owner | Status / Source |
| --- | --- | --- | --- | --- |
| `INS-001` | `oq-20261221-0001` `/matter` `EACCES` root cause | The governance MCP service executes on the host where the container-only `/matter` mount path does not exist, causing `mkdir /matter` → `EACCES`. Operating from a host checkout path with `<!-- governance-crud:start/end -->` comment markers resolves writes cleanly. | Governance | Verified (`2026-12-25`). |
| `INS-002` | Trial 3 Stage 7 regression root causes (`WU-ORCH-01`) | (1) On `fresh_context: true`, `orchestrator.ex` superseded pending `:fork` `ContextTransfer`s without emitting `:"context-handoff.updated"` (`status: :superseded`) for `:ready` `ContextHandoff`s, and `effect_executor.ex` re-injected stale `:ready` handoffs on loaded/resumed threads. (2) `thread.fork` only rejected `:rolled_back` runs and did not guard `source_run.checkpoint_pending == true`. Both fixed in `WU-ORCH-01`. | Orchestration | Verified (`2026-12-25`). |
| `INS-003` | Live `glm-5.3-flash` SSE + `tool_calls` compatibility & reasoning overhead | Probed streaming `/chat/completions` (`stream: true`, `max_tokens: 512`): HTTP 200 `text/event-stream`, `[DONE]`, `finish_reason: "tool_calls"`, `reasoning_content` + OpenAI-format `tool_calls` delta matching `OpenAiCompatibleAdapter`. A 32-token smoke used 31 reasoning tokens, so live requests should set `max_tokens >= 512`. | Providers | Verified live (`2026-12-25`, zero local GPU). |
| `INS-004` | Toolchain & `OpenCode` ACP wire quirks | Host Elixir `~> 1.18` / OTP 27 + `gcc`/`make`/`sqlite3` run the zero-dep core and both adapters cleanly. Live `OpenCode 1.19.3` (`opencode acp --pure`) returns JSON-RPC `-32603` (`data.service == "session"`) and `-32602` for missing/closed sessions, now mapped to `:native_thread_unavailable` in `AcpAdapter`. | Maintainer | Verified (`2026-12-25`). |
