#!/usr/bin/env node
import readline from "node:readline";

process.stdout.on("error", (err) => {
  if (err.code !== "EPIPE") throw err;
});

function parseMode(argv) {
  const idx = argv.indexOf("--mode");
  if (idx !== -1 && argv[idx + 1]) {
    return argv[idx + 1];
  }
  return "codex";
}

const mode = parseMode(process.argv);
const lostSession = process.argv.includes("--lost-session");

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

let nextId = 1;
const knownIds = new Set();
const heldTurns = new Map();
const pendingApprovals = new Map();

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + "\n");
}

function makeNativeId(prefix) {
  const id = `${prefix}${process.pid}_${nextId++}`;
  knownIds.add(id);
  return id;
}

function isValidNativeId(prefix, id) {
  if (lostSession || typeof id !== "string" || id === "" || id === "ses_missing") {
    return false;
  }
  if (knownIds.has(id)) {
    return true;
  }
  const escaped = prefix.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`^${escaped}\\d+_\\d+$`).test(id);
}

// --- Codex App-Server (JSON-RPC 2.0) ---

function handleCodex(msg) {
  // Response from client to server approval request
  if (msg.id !== undefined && !msg.method && pendingApprovals.has(msg.id)) {
    const { threadId, turnId } = pendingApprovals.get(msg.id);
    pendingApprovals.delete(msg.id);
    const decision = msg.result?.decision || "decline";
    send({
      jsonrpc: "2.0",
      method: "item/agentMessage/delta",
      params: { threadId, turnId, delta: `Approved: ${decision}` }
    });
    send({
      jsonrpc: "2.0",
      method: "turn/completed",
      params: { threadId, turn: { id: turnId, status: "completed" } }
    });
    return;
  }

  switch (msg.method) {
    case "initialize": {
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { userAgent: "fake-codex-app-server/1.0.0" }
      });
      return;
    }

    case "initialized": {
      return;
    }

    case "thread/start": {
      const threadId = makeNativeId("codex_thr_");
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { thread: { id: threadId } }
      });
      return;
    }

    case "thread/resume": {
      const threadId = msg.params?.threadId;
      if (!isValidNativeId("codex_thr_", threadId)) {
        send({
          jsonrpc: "2.0",
          id: msg.id,
          error: { code: -32002, message: "Thread not found", data: { threadId } }
        });
        return;
      }
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { thread: { id: threadId } }
      });
      return;
    }

    case "thread/fork": {
      const sourceId = msg.params?.threadId;
      if (!isValidNativeId("codex_thr_", sourceId)) {
        send({
          jsonrpc: "2.0",
          id: msg.id,
          error: { code: -32002, message: "Thread not found", data: { threadId: sourceId } }
        });
        return;
      }
      const forkedId = makeNativeId("codex_thr_");
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { thread: { id: forkedId } }
      });
      return;
    }

    case "thread/rollback": {
      const threadId = msg.params?.threadId;
      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: {
          thread: { id: threadId },
          rolledBackToOrdinal: msg.params?.targetTurnOrdinal ?? 0
        }
      });
      return;
    }

    case "turn/start": {
      const threadId = msg.params?.threadId;
      const turnId = `codex_turn_${nextId++}`;
      const text = (msg.params?.input || []).map((part) => part.text || "").join("");

      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { turn: { id: turnId, status: "inProgress" } }
      });
      send({
        jsonrpc: "2.0",
        method: "turn/started",
        params: { threadId, turn: { id: turnId, status: "inProgress" } }
      });

      if (text.includes("CRASH_TURN")) {
        send({
          jsonrpc: "2.0",
          method: "item/agentMessage/delta",
          params: { threadId, turnId, delta: "About to crash..." }
        });
        setTimeout(() => process.exit(1), 25);
        return;
      }

      if (text.includes("SLOW_TURN")) {
        heldTurns.set(threadId, { turnId });
        send({
          jsonrpc: "2.0",
          method: "item/agentMessage/delta",
          params: { threadId, turnId, delta: "Working..." }
        });
        return;
      }

      if (text.includes("NEEDS_APPROVAL")) {
        const reqId = `codex_perm_${nextId++}`;
        pendingApprovals.set(reqId, { threadId, turnId });
        send({
          jsonrpc: "2.0",
          id: reqId,
          method: "item/commandExecution/requestApproval",
          params: {
            threadId,
            turnId,
            itemId: `item_cmd_${nextId++}`,
            command: "echo deploy",
            reason: "Run command"
          }
        });
        return;
      }

      send({
        jsonrpc: "2.0",
        method: "item/reasoning/summaryTextDelta",
        params: { threadId, turnId, delta: "Thinking..." }
      });
      send({
        jsonrpc: "2.0",
        method: "item/started",
        params: {
          threadId,
          turnId,
          item: { id: "cmd_1", type: "commandExecution", command: "ls", status: "inProgress" }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "item/completed",
        params: {
          threadId,
          turnId,
          item: { id: "cmd_1", type: "commandExecution", command: "ls", status: "completed" }
        }
      });
      send({
        jsonrpc: "2.0",
        method: "item/agentMessage/delta",
        params: { threadId, turnId, delta: "Codex(" }
      });
      send({
        jsonrpc: "2.0",
        method: "item/agentMessage/delta",
        params: { threadId, turnId, delta: `${text})` }
      });
      send({
        jsonrpc: "2.0",
        method: "turn/completed",
        params: { threadId, turn: { id: turnId, status: "completed" } }
      });
      return;
    }

    case "turn/steer": {
      const threadId = msg.params?.threadId;
      const turnId = msg.params?.expectedTurnId || heldTurns.get(threadId)?.turnId || "unknown";
      const steerText = (msg.params?.input || []).map((part) => part.text || "").join("");

      send({
        jsonrpc: "2.0",
        id: msg.id,
        result: { turnId }
      });
      send({
        jsonrpc: "2.0",
        method: "item/agentMessage/delta",
        params: { threadId, turnId, delta: ` [steered: ${steerText}]` }
      });
      return;
    }

    case "turn/interrupt": {
      const threadId = msg.params?.threadId;
      const held = heldTurns.get(threadId);
      send({ jsonrpc: "2.0", id: msg.id, result: {} });
      if (held) {
        heldTurns.delete(threadId);
        send({
          jsonrpc: "2.0",
          method: "turn/completed",
          params: { threadId, turn: { id: held.turnId, status: "interrupted" } }
        });
      }
      return;
    }
  }
}

// --- Claude Stream-JSON NDJSON ---

let claudeActiveSessionId = null;

function extractClaudeText(msg) {
  const content = msg.message?.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    return content.map((part) => part.text || "").join("");
  }
  return "";
}

function handleClaude(msg) {
  switch (msg.type) {
    case "session.init": {
      const sessionId = makeNativeId("claude_ses_");
      claudeActiveSessionId = sessionId;
      send({
        type: "session.init",
        request_id: msg.request_id,
        session_id: sessionId
      });
      return;
    }

    case "session.resume": {
      const sessionId = msg.session_id;
      if (!isValidNativeId("claude_ses_", sessionId)) {
        send({
          type: "session.resume",
          request_id: msg.request_id,
          ok: false,
          error: "session_not_found"
        });
        return;
      }
      claudeActiveSessionId = sessionId;
      send({
        type: "session.resume",
        request_id: msg.request_id,
        session_id: sessionId,
        ok: true
      });
      return;
    }

    case "user": {
      const sessionId = msg.session_id || claudeActiveSessionId;
      const text = extractClaudeText(msg);

      if (text.includes("CRASH_TURN")) {
        send({
          type: "stream_event",
          event: {
            type: "content_block_delta",
            delta: { type: "text_delta", text: "Starting..." }
          }
        });
        setTimeout(() => process.exit(1), 25);
        return;
      }

      if (text.includes("SLOW_TURN")) {
        heldTurns.set(sessionId, { sessionId });
        send({
          type: "stream_event",
          event: {
            type: "content_block_delta",
            delta: { type: "text_delta", text: "Working..." }
          }
        });
        return;
      }

      if (text.includes("NEEDS_APPROVAL")) {
        const reqId = `claude_perm_${nextId++}`;
        pendingApprovals.set(reqId, { sessionId });
        send({
          type: "permission_request",
          request_id: reqId,
          tool_name: "Bash",
          input: { command: "echo deploy" }
        });
        return;
      }

      send({
        type: "stream_event",
        event: {
          type: "content_block_delta",
          delta: { type: "thinking_delta", thinking: "Reasoning..." }
        }
      });
      send({
        type: "stream_event",
        event: {
          type: "content_block_delta",
          delta: { type: "text_delta", text: "Claude(" }
        }
      });
      send({
        type: "stream_event",
        event: {
          type: "content_block_delta",
          delta: { type: "text_delta", text: `${text})` }
        }
      });
      send({
        type: "result",
        subtype: "success",
        is_error: false,
        session_id: sessionId,
        result: `Claude(${text})`
      });
      return;
    }

    case "permission_response": {
      const pending = pendingApprovals.get(msg.request_id);
      if (pending) {
        pendingApprovals.delete(msg.request_id);
        const decision = msg.decision || msg.behavior || "deny";
        send({
          type: "stream_event",
          event: {
            type: "content_block_delta",
            delta: { type: "text_delta", text: `Permission: ${decision}` }
          }
        });
        send({
          type: "result",
          subtype: "success",
          is_error: false,
          session_id: pending.sessionId,
          result: `Permission: ${decision}`
        });
      }
      return;
    }

    case "interrupt": {
      const sessionId = msg.session_id || claudeActiveSessionId;
      if (heldTurns.has(sessionId)) {
        heldTurns.delete(sessionId);
        send({
          type: "result",
          subtype: "interrupted",
          is_error: false,
          session_id: sessionId,
          stop_reason: "interrupted"
        });
      }
      return;
    }
  }
}

// --- Pi RPC Mode ---

function handlePi(msg) {
  switch (msg.type) {
    case "session.new": {
      const sessionId = makeNativeId("pi_ses_");
      send({
        id: msg.id,
        type: "response",
        command: "session.new",
        success: true,
        data: { sessionId }
      });
      return;
    }

    case "session.resume": {
      const sessionId = msg.sessionId;
      if (!isValidNativeId("pi_ses_", sessionId)) {
        send({
          id: msg.id,
          type: "response",
          command: "session.resume",
          success: false,
          error: "session_not_found"
        });
        return;
      }
      send({
        id: msg.id,
        type: "response",
        command: "session.resume",
        success: true,
        data: { sessionId }
      });
      return;
    }

    case "fork": {
      const sourceId = msg.sessionId;
      if (!isValidNativeId("pi_ses_", sourceId)) {
        send({
          id: msg.id,
          type: "response",
          command: "fork",
          success: false,
          error: "session_not_found"
        });
        return;
      }
      const forkedId = makeNativeId("pi_ses_");
      send({
        id: msg.id,
        type: "response",
        command: "fork",
        success: true,
        data: { sessionId: forkedId }
      });
      return;
    }

    case "rollback": {
      send({
        id: msg.id,
        type: "response",
        command: "rollback",
        success: true,
        data: {
          sessionId: msg.sessionId,
          targetTurnOrdinal: msg.targetTurnOrdinal ?? 0
        }
      });
      return;
    }

    case "prompt": {
      const sessionId = msg.sessionId;
      const text = msg.message || "";

      send({
        id: msg.id,
        type: "response",
        command: "prompt",
        success: true,
        data: {}
      });

      if (text.includes("CRASH_TURN")) {
        send({
          type: "event",
          event: {
            type: "message_update",
            assistantMessageEvent: { type: "text_delta", delta: "Crashing..." }
          }
        });
        setTimeout(() => process.exit(1), 25);
        return;
      }

      if (text.includes("SLOW_TURN")) {
        heldTurns.set(sessionId, { sessionId });
        send({
          type: "event",
          event: {
            type: "message_update",
            assistantMessageEvent: { type: "text_delta", delta: "Working..." }
          }
        });
        return;
      }

      if (text.includes("NEEDS_APPROVAL")) {
        const reqId = `pi_ui_${nextId++}`;
        pendingApprovals.set(reqId, { sessionId });
        send({
          type: "event",
          event: {
            type: "extension_ui_request",
            requestId: reqId,
            title: "Confirm action"
          }
        });
        return;
      }

      send({
        type: "event",
        event: {
          type: "tool_execution_start",
          toolCallId: "pi_tc_1",
          toolName: "bash",
          args: { command: "pwd" }
        }
      });
      send({
        type: "event",
        event: {
          type: "tool_execution_end",
          toolCallId: "pi_tc_1",
          toolName: "bash",
          result: "ok",
          isError: false
        }
      });
      send({
        type: "event",
        event: {
          type: "message_update",
          assistantMessageEvent: { type: "text_delta", delta: "Pi(" }
        }
      });
      send({
        type: "event",
        event: {
          type: "message_update",
          assistantMessageEvent: { type: "text_delta", delta: `${text})` }
        }
      });
      send({
        type: "event",
        event: {
          type: "agent_end",
          stopReason: "end_turn"
        }
      });
      return;
    }

    case "extension_ui_response": {
      const pending = pendingApprovals.get(msg.requestId);
      if (pending) {
        pendingApprovals.delete(msg.requestId);
        const decision = msg.decision || "decline";
        send({
          type: "event",
          event: {
            type: "message_update",
            assistantMessageEvent: { type: "text_delta", delta: `UI decision: ${decision}` }
          }
        });
        send({
          type: "event",
          event: {
            type: "agent_end",
            stopReason: "end_turn"
          }
        });
      }
      return;
    }

    case "steer": {
      send({
        id: msg.id,
        type: "response",
        command: "steer",
        success: true,
        data: {}
      });
      send({
        type: "event",
        event: {
          type: "message_update",
          assistantMessageEvent: { type: "text_delta", delta: ` [steered: ${msg.message}]` }
        }
      });
      return;
    }

    case "abort": {
      const sessionId = msg.sessionId;
      send({
        id: msg.id,
        type: "response",
        command: "abort",
        success: true,
        data: {}
      });
      if (heldTurns.has(sessionId)) {
        heldTurns.delete(sessionId);
        send({
          type: "event",
          event: {
            type: "agent_end",
            aborted: true,
            stopReason: "aborted"
          }
        });
      }
      return;
    }
  }
}

rl.on("line", (line) => {
  if (!line.trim()) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }

  if (mode === "codex") handleCodex(msg);
  else if (mode === "claude") handleClaude(msg);
  else if (mode === "pi") handlePi(msg);
});
