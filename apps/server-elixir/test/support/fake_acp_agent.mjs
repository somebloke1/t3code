import readline from "node:readline";

process.stdout.on("error", (err) => {
  if (err.code !== "EPIPE") throw err;
});

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
const noSessionLoad = process.argv.includes("--no-session-load");
const lostSession = process.argv.includes("--lost-session");
const lostFork = process.argv.includes("--lost-fork");
const resumeOnly = process.argv.includes("--resume-only");

let nextSessionId = 1;
const pendingPermissions = new Map();
const pendingElicitations = new Map();
const heldPrompts = new Map();
const sessionConfigs = new Map();

function defaultSessionSetup(sessionId) {
  const configOptions = [
    {
      id: "reasoning_effort",
      name: "Reasoning",
      category: "thought_level",
      type: "select",
      currentValue: "medium",
      options: [
        { value: "low", name: "Low" },
        { value: "medium", name: "Medium" },
        { value: "high", name: "High" }
      ]
    },
    {
      id: "fast_mode",
      name: "Fast mode",
      type: "boolean",
      currentValue: false
    }
  ];
  const modes = {
    currentModeId: "code",
    availableModes: [
      { id: "code", name: "Code", description: "Default coding mode" },
      { id: "architect", name: "Architect", description: "Design mode" }
    ]
  };
  sessionConfigs.set(sessionId, { configOptions, modes });
  return { sessionId, configOptions, modes };
}

function send(obj) {
  process.stdout.write(JSON.stringify(obj) + "\n");
}

function sendUpdate(sessionId, update) {
  send({ jsonrpc: "2.0", method: "session/update", params: { sessionId, update } });
}

rl.on("line", (line) => {
  if (!line.trim()) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }

  // Response from client to agent's session/request_permission
  if (msg.id !== undefined && !msg.method && pendingPermissions.has(msg.id)) {
    const { promptId, sessionId } = pendingPermissions.get(msg.id);
    pendingPermissions.delete(msg.id);
    const outcome = msg.result?.outcome;
    const text =
      outcome?.outcome === "selected"
        ? `Permission selected: ${outcome.optionId}`
        : "Permission cancelled";
    sendUpdate(sessionId, {
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text }
    });
    send({ jsonrpc: "2.0", id: promptId, result: { stopReason: "end_turn" } });
    return;
  }

  // Response from client to agent's elicitation/create
  if (msg.id !== undefined && !msg.method && pendingElicitations.has(msg.id)) {
    const { promptId, sessionId } = pendingElicitations.get(msg.id);
    pendingElicitations.delete(msg.id);
    const res = msg.result || {};
    const text = `Elicitation ${res.action}: ${JSON.stringify(res.content ?? null)}`;
    sendUpdate(sessionId, {
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text }
    });
    send({ jsonrpc: "2.0", id: promptId, result: { stopReason: "end_turn" } });
    return;
  }

  if (msg.method === "initialize") {
    send({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 1,
        agentInfo: { name: "fake-acp-agent", version: "1.0.0" },
        agentCapabilities: {
          loadSession: !noSessionLoad && !resumeOnly,
          sessionCapabilities: resumeOnly ? { fork: {}, resume: {} } : { fork: {} }
        }
      }
    });
    return;
  }

  if (msg.method === "session/new") {
    const sessionId = `acp_ses_${process.pid}_${nextSessionId++}`;
    send({ jsonrpc: "2.0", id: msg.id, result: defaultSessionSetup(sessionId) });
    return;
  }

  if (msg.method === "session/load" || msg.method === "session/resume") {
    const sessionId = msg.params?.sessionId;
    const methodSupported = !noSessionLoad &&
      msg.method === (resumeOnly ? "session/resume" : "session/load");
    if (!methodSupported || lostSession) {
      send({
        jsonrpc: "2.0",
        id: msg.id,
        error: !methodSupported
          ? { code: -32601, message: "Method not found" }
          : { code: -32002, message: "Resource not found", data: { sessionId } }
      });
      return;
    }
    const existing = sessionConfigs.get(sessionId);
    send({ jsonrpc: "2.0", id: msg.id, result: existing || {} });
    return;
  }

  if (msg.method === "session/fork") {
    if (lostFork) {
      send({
        jsonrpc: "2.0",
        id: msg.id,
        error: {
          code: -32002,
          message: "Resource not found",
          data: { sessionId: msg.params?.sessionId }
        }
      });
      return;
    }
    const sessionId = `acp_ses_${nextSessionId++}`;
    send({ jsonrpc: "2.0", id: msg.id, result: defaultSessionSetup(sessionId) });
    return;
  }

  if (msg.method === "session/set_config_option") {
    const { sessionId, configId, value } = msg.params || {};
    const cfg = sessionConfigs.get(sessionId);
    if (cfg) {
      cfg.configOptions = cfg.configOptions.map((opt) =>
        opt.id === configId ? { ...opt, currentValue: value } : opt
      );
      send({ jsonrpc: "2.0", id: msg.id, result: { configOptions: cfg.configOptions } });
    } else {
      send({ jsonrpc: "2.0", id: msg.id, result: {} });
    }
    return;
  }

  if (msg.method === "session/set_mode") {
    const { sessionId, modeId } = msg.params || {};
    const cfg = sessionConfigs.get(sessionId);
    if (cfg && cfg.modes) {
      cfg.modes = { ...cfg.modes, currentModeId: modeId };
      send({ jsonrpc: "2.0", id: msg.id, result: { modes: cfg.modes } });
    } else {
      send({ jsonrpc: "2.0", id: msg.id, result: {} });
    }
    return;
  }

  if (msg.method === "session/cancel") {
    const sessionId = msg.params?.sessionId;
    const held = heldPrompts.get(sessionId);
    if (held) {
      heldPrompts.delete(sessionId);
      send({ jsonrpc: "2.0", id: held.promptId, result: { stopReason: "cancelled" } });
    }
    return;
  }

  if (msg.method === "session/prompt") {
    const sessionId = msg.params?.sessionId;
    const text = (msg.params?.prompt || []).map((p) => p.text || "").join("");

    // Mirrors agents (e.g. Kiro) whose card offers a persistent "allow always"
    // plus a one-shot reject, but no one-shot allow.
    if (text.includes("NEEDS_PERMISSION_ALWAYS")) {
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: { toolCallId: "tc_perm_2", title: "Save workspace rule" },
          options: [
            { optionId: "allow_always", name: "Always allow", kind: "allow_always" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    if (text.includes("NEEDS_READ_PERMISSION")) {
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: { toolCallId: "tc_perm_read", title: "Read file", kind: "read" },
          options: [
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    if (text.includes("NEEDS_EXEC_PERMISSION")) {
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: { toolCallId: "tc_perm_exec", title: "Run build", kind: "execute" },
          options: [
            { optionId: "allow_always", name: "Always allow", kind: "allow_always" },
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    const editMatch = text.match(/NEEDS_EDIT_PERMISSION:(\S+)/);
    if (editMatch) {
      const targetPath = editMatch[1];
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: {
            toolCallId: "tc_perm_edit",
            title: `Edit ${targetPath}`,
            kind: "edit",
            locations: [{ path: targetPath }]
          },
          options: [
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    // Mirrors agents (e.g. Kiro) that send kind/locations on tool_call and omit them
    // on the follow-up session/request_permission for the same toolCallId.
    const crossSessionTrackedEditMatch = text.match(
      /NEEDS_CROSS_SESSION_TRACKED_EDIT_PERMISSION:(\S+)/
    );
    if (crossSessionTrackedEditMatch) {
      const targetPath = crossSessionTrackedEditMatch[1];
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      // Tracked edit belongs to the active session.
      sendUpdate(sessionId, {
        sessionUpdate: "tool_call",
        toolCallId: "tc_cross_edit",
        title: `Edit ${targetPath}`,
        kind: "edit",
        status: "in_progress",
        locations: [{ path: targetPath }]
      });
      // Follow-up ID-only permission request carries a DIFFERENT sessionId.
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId: `${sessionId}_other`,
          toolCall: { toolCallId: "tc_cross_edit" },
          options: [
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    if (text.includes("CROSS_SESSION_UPDATE_NOISE")) {
      const otherSessionId = `${sessionId}_other`;
      sendUpdate(otherSessionId, {
        sessionUpdate: "tool_call",
        toolCallId: "tc_foreign",
        title: "Foreign session tool",
        kind: "edit",
        status: "in_progress",
        locations: [{ path: "src/foreign.ex" }]
      });
      sendUpdate(otherSessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "FOREIGN_NOISE" }
      });
      sendUpdate(sessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "ACTIVE_ONLY" }
      });
      send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
      return;
    }

    if (text.includes("NEEDS_ELICITATION_FORM")) {
      const reqId = `elic_${msg.id}`;
      pendingElicitations.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "elicitation/create",
        params: {
          sessionId,
          mode: "form",
          message: "Configure deploy",
          requestedSchema: {
            type: "object",
            required: ["env", "replicas"],
            properties: {
              env: { type: "string", title: "Environment", enum: ["staging", "prod"] },
              replicas: { type: "integer", title: "Replicas" },
              dry_run: { type: "boolean", title: "Dry run" }
            }
          }
        }
      });
      return;
    }

    if (text.includes("NEEDS_MCP_APPROVAL_ELICITATION")) {
      const reqId = `mcp_tool_call_approval_${msg.id}`;
      pendingElicitations.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "elicitation/create",
        params: {
          sessionId,
          mode: "form",
          message: "Approve MCP tool call?",
          _meta: { codex_approval_kind: "mcp_tool_call" },
          requestedSchema: {
            type: "object",
            properties: {
              approve: { type: "boolean", title: "Approve" }
            }
          }
        }
      });
      return;
    }

    if (text.includes("NEEDS_CROSS_SESSION_ELICITATION")) {
      const reqId = `elic_cross_${msg.id}`;
      pendingElicitations.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "elicitation/create",
        params: {
          sessionId: `${sessionId}_other`,
          mode: "form",
          message: "Foreign form",
          requestedSchema: {
            type: "object",
            properties: { note: { type: "string" } }
          }
        }
      });
      return;
    }

    if (text.includes("NEEDS_UNASKABLE_ELICITATION")) {
      const reqId = `elic_bad_${msg.id}`;
      pendingElicitations.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "elicitation/create",
        params: {
          sessionId,
          mode: "form",
          message: "Unsupported schema",
          requestedSchema: {
            type: "object",
            properties: { nested: { type: "object" } }
          }
        }
      });
      return;
    }

    const trackedEditMatch = text.match(/NEEDS_TRACKED_EDIT_PERMISSION:(\S+)/);
    if (trackedEditMatch) {
      const targetPath = trackedEditMatch[1];
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      sendUpdate(sessionId, {
        sessionUpdate: "tool_call",
        toolCallId: "tc_tracked_edit",
        title: `Edit ${targetPath}`,
        kind: "edit",
        status: "in_progress",
        locations: [{ path: targetPath }]
      });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: { toolCallId: "tc_tracked_edit", title: `Edit ${targetPath}` },
          options: [
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    if (text.includes("NEEDS_PERMISSION")) {
      const reqId = `perm_${msg.id}`;
      pendingPermissions.set(reqId, { promptId: msg.id, sessionId });
      send({
        jsonrpc: "2.0",
        id: reqId,
        method: "session/request_permission",
        params: {
          sessionId,
          toolCall: { toolCallId: "tc_perm_1", title: "Run shell deploy" },
          options: [
            { optionId: "allow_once", name: "Allow once", kind: "allow_once" },
            { optionId: "reject_once", name: "Reject", kind: "reject_once" }
          ]
        }
      });
      return;
    }

    if (text.includes("HOLD_UNTIL_CANCEL")) {
      sendUpdate(sessionId, {
        sessionUpdate: "tool_call",
        toolCallId: "tc_long_1",
        title: "Long running command",
        kind: "execute",
        status: "in_progress"
      });
      heldPrompts.set(sessionId, { promptId: msg.id });
      return;
    }

    // Standard streaming turn: reasoning + tool_call + plan + chunked message
    sendUpdate(sessionId, {
      sessionUpdate: "agent_thought_chunk",
      content: { type: "text", text: "Thinking carefully..." }
    });
    sendUpdate(sessionId, {
      sessionUpdate: "tool_call",
      toolCallId: "tc_1",
      title: "Inspect project",
      kind: "execute",
      status: "in_progress",
      rawInput: { command: "ls" }
    });
    sendUpdate(sessionId, {
      sessionUpdate: "tool_call_update",
      toolCallId: "tc_1",
      title: "Inspect project",
      kind: "execute",
      status: "completed",
      rawOutput: { stdout: "mix.exs" }
    });
    sendUpdate(sessionId, {
      sessionUpdate: "plan",
      entries: [
        { content: "Inspect codebase", status: "completed" },
        { content: "Respond to user", status: "in_progress" }
      ]
    });
    sendUpdate(sessionId, {
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: "ACP(" }
    });
    sendUpdate(sessionId, {
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: `${text})` }
    });
    send({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
  }
});
