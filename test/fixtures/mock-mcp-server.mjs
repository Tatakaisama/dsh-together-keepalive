import readline from "node:readline";

let callCount = 0;

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.id === undefined) return;
  const { id, method, params } = msg;

  if (method === "initialize") {
    process.stdout.write(
      `${JSON.stringify({
        jsonrpc: "2.0",
        id,
        result: {
          protocolVersion: params?.protocolVersion ?? "2025-03-26",
          capabilities: { tools: { listChanged: true } },
          serverInfo: { name: "mock-mcp", version: "1.0.0" },
        },
      })}\n`,
    );
    return;
  }

  if (method === "ping") {
    process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, result: {} })}\n`);
    return;
  }

  if (method === "tools/list") {
    process.stdout.write(
      `${JSON.stringify({
        jsonrpc: "2.0",
        id,
        result: {
          tools: [
            {
              name: "ping_tool",
              description: "Mock ping tool",
              inputSchema: { type: "object", properties: {} },
            },
          ],
        },
      })}\n`,
    );
    return;
  }

  if (method === "tools/call") {
    callCount += 1;
    process.stdout.write(
      `${JSON.stringify({
        jsonrpc: "2.0",
        id,
        result: {
          echo: {
            mcpPid: process.pid,
            callCount,
            tool: params?.name,
            cliPid: params?.arguments?.pid ?? null,
          },
        },
      })}\n`,
    );
    return;
  }

  process.stdout.write(
    `${JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32601, message: `Unsupported ${method}` } })}\n`,
  );
});
