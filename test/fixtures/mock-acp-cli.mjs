import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";

const args = process.argv.slice(2);
const addDirIdx = args.indexOf("--add-dir");
const rulesDir = addDirIdx >= 0 ? args[addDirIdx + 1] : undefined;

const failWarmSetConfig = process.env.MOCK_ACP_FAIL_WARM_SET_CONFIG === "1";
const noLoadSession = process.env.MOCK_ACP_NO_LOAD_SESSION === "1";

let initializedCount = 0;
let sessionCount = 0;
let promptCount = 0;
let currentModel = "gemini-fast";
let currentEffort = "medium";
let currentMode = "ask";
let activeSessionId;
let httpMcpEntry;
let warmConfigFailBudget = failWarmSetConfig ? 1 : 0;

function send(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

function buildConfigOptions() {
  return [
    {
      id: "model",
      category: "model",
      type: "select",
      currentValue: currentModel,
      options: [
        { value: "gemini-fast", name: "Gemini Fast" },
        { value: "gemini-pro", name: "Gemini Pro" },
      ],
    },
    {
      id: "thought",
      category: "thought_level",
      type: "select",
      currentValue: currentEffort,
      options: [
        { value: "low", name: "Low" },
        { value: "medium", name: "Medium" },
        { value: "high", name: "High" },
      ],
    },
    {
      id: "approval",
      category: "mode",
      type: "select",
      currentValue: currentMode,
      options: [
        { value: "ask", name: "Ask" },
        { value: "default", name: "Default" },
      ],
    },
  ];
}

async function callCopilotHttpMcp(entry, toolName) {
  const headers = { "Content-Type": "application/json" };
  for (const h of entry.headers ?? []) headers[h.name] = h.value;
  const res = await fetch(entry.url, {
    method: "POST",
    headers,
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 101,
      method: "tools/call",
      params: { name: toolName, arguments: { pid: process.pid } },
    }),
  });
  if (!res.ok) throw new Error(`HTTP MCP returned ${res.status}`);
  return await res.json();
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", async (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.id === undefined) return; // ignore notifications like session/cancel

  const { id, method, params } = msg;

  if (method === "initialize") {
    initializedCount += 1;
    if (initializedCount > 1) {
      send({ jsonrpc: "2.0", id, error: { code: -32001, message: "Duplicate initialize on same process" } });
      return;
    }
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: 1,
        agentCapabilities: {
          loadSession: !noLoadSession,
          promptCapabilities: { image: false },
          mcpCapabilities: { http: true },
        },
        echoedCapabilities: params?.clientCapabilities ?? {},
      },
    });
    return;
  }

  if (method === "session/new") {
    sessionCount += 1;
    activeSessionId = `acp-sess-${process.pid}-${sessionCount}`;
    if (Array.isArray(params?.mcpServers)) {
      httpMcpEntry = params.mcpServers.find((entry) => entry?.type === "http");
    }
    send({
      jsonrpc: "2.0",
      id,
      result: {
        sessionId: activeSessionId,
        configOptions: buildConfigOptions(),
      },
    });
    return;
  }

  if (method === "session/load" || method === "session/resume") {
    activeSessionId = params.sessionId;
    if (Array.isArray(params?.mcpServers)) {
      httpMcpEntry = params.mcpServers.find((entry) => entry?.type === "http");
    }
    // Reset failure budget when session was freshly loaded on a brand-new process.
    warmConfigFailBudget = 0;
    send({
      jsonrpc: "2.0",
      id,
      result: {
        sessionId: activeSessionId,
        configOptions: buildConfigOptions(),
      },
    });
    return;
  }

  if (method === "session/set_config_option") {
    if (params.configId === "model" && warmConfigFailBudget > 0 && promptCount > 0) {
      warmConfigFailBudget -= 1;
      send({ jsonrpc: "2.0", id, error: { code: -32005, message: "Simulated warm model switch failure" } });
      return;
    }
    if (params.configId === "model") currentModel = params.value;
    if (params.configId === "thought") currentEffort = params.value;
    if (params.configId === "approval") currentMode = params.value;
    send({
      jsonrpc: "2.0",
      id,
      result: { configOptions: buildConfigOptions() },
    });
    return;
  }

  if (method === "session/prompt") {
    promptCount += 1;
    let rulesText = "";
    if (rulesDir) {
      const agentsMd = path.join(rulesDir, "AGENTS.md");
      rulesText = fs.existsSync(agentsMd) ? fs.readFileSync(agentsMd, "utf8").trim() : "MISSING_RULES";
    }

    let mcpEcho = null;
    if (httpMcpEntry) {
      const mcpResp = await callCopilotHttpMcp(httpMcpEntry, "ping_tool");
      mcpEcho = mcpResp?.result?.echo ?? null;
    }

    const userText = params?.prompt?.map((b) => b.text).join(" ") ?? "";
    const payload = JSON.stringify({
      pid: process.pid,
      promptCount,
      sessionId: activeSessionId,
      model: currentModel,
      effort: currentEffort,
      mode: currentMode,
      rulesText,
      mcpEcho,
      userText,
    });

    send({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: activeSessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: payload },
        },
      },
    });
    send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
    return;
  }

  send({ jsonrpc: "2.0", id, error: { code: -32601, message: `Unknown method ${method}` } });
});
