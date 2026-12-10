import readline from "node:readline";

const args = process.argv.slice(2);

if (args.includes("--version")) {
  process.stdout.write("codex-cli 0.153.4\n");
  process.exit(0);
}

const failWarmResume = process.env.MOCK_CODEX_FAIL_WARM_RESUME === "1";
let initCount = 0;
let resumeCount = 0;
let turnCount = 0;
let activeThreadId;
let currentModel = "gpt-5-codex";
let warmResumeFailBudget = failWarmResume ? 1 : 0;

function send(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);

  if (msg.method === "initialized") {
    // Emit dsh_federated ready ONLY once per app-server process!
    send({
      jsonrpc: "2.0",
      method: "mcpServer/startupStatus/updated",
      params: { name: "dsh_federated", status: "ready" },
    });
    return;
  }

  if (msg.id === undefined) return;
  const { id, method, params } = msg;

  if (method === "initialize") {
    initCount += 1;
    if (initCount > 1) {
      send({ jsonrpc: "2.0", id, error: { code: -32001, message: "Duplicate initialize on codex app-server" } });
      return;
    }
    send({ jsonrpc: "2.0", id, result: { serverInfo: { name: "mock-codex", pid: process.pid } } });
    return;
  }

  if (method === "thread/start") {
    activeThreadId = `codex-thread-${process.pid}`;
    if (typeof params?.model === "string") currentModel = params.model;
    send({
      jsonrpc: "2.0",
      id,
      result: {
        thread: { id: activeThreadId, model: currentModel, path: "" },
      },
    });
    return;
  }

  if (method === "thread/resume") {
    resumeCount += 1;
    if (activeThreadId !== undefined && warmResumeFailBudget > 0) {
      warmResumeFailBudget -= 1;
      send({ jsonrpc: "2.0", id, error: { code: -32002, message: "Thread already open on server" } });
      return;
    }
    activeThreadId = params.threadId;
    if (typeof params?.model === "string") currentModel = params.model;
    send({
      jsonrpc: "2.0",
      id,
      result: {
        thread: { id: activeThreadId, model: currentModel, path: "" },
      },
    });
    return;
  }

  if (method === "turn/start") {
    turnCount += 1;
    const turnId = `turn-${process.pid}-${turnCount}`;
    const effort = params?.effort ?? null;
    send({ jsonrpc: "2.0", id, result: { turn: { id: turnId } } });
    const text = JSON.stringify({
      pid: process.pid,
      turnCount,
      resumeCount,
      threadId: activeThreadId,
      model: currentModel,
      effort,
      prompt: params?.input?.[0]?.text ?? "",
    });
    send({
      jsonrpc: "2.0",
      method: "item/completed",
      params: {
        threadId: activeThreadId,
        turnId,
        item: { id: `msg-${turnId}`, type: "agentMessage", phase: "final_answer", text },
      },
    });
    send({
      jsonrpc: "2.0",
      method: "turn/completed",
      params: {
        threadId: activeThreadId,
        turn: { id: turnId, status: "completed" },
      },
    });
    return;
  }

  if (method === "turn/interrupt") {
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  send({ jsonrpc: "2.0", id, error: { code: -32601, message: `Unknown Codex method ${method}` } });
});
