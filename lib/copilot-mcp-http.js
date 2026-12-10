import { Buffer } from "node:buffer";
import { randomBytes, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import { LineJsonRpcReader, isPlainObject, isRpcResponse, writeJsonRpc } from "./jsonrpc.js";

const MAX_BODY_BYTES = 1024 * 1024;
const ALLOWED_METHODS = new Set(["initialize", "ping", "tools/list", "tools/call"]);

async function readJsonBody(req) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += buf.length;
    if (size > MAX_BODY_BYTES) {
      const error = new Error("MCP request too large");
      error.statusCode = 413;
      throw error;
    }
    chunks.push(buf);
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

/**
 * Session-lived local loopback HTTP MCP bridge for GitHub Copilot ACP.
 *
 * Replaces the per-turn `openAcpMcpHttp()` server so a persistent Copilot ACP process
 * can continue calling `dsh-federated` and `dsh-remote` MCP tools across turns without
 * hitting ECONNREFUSED after Turn 1 finishes.
 *
 * Implements MCP Streamable HTTP JSON response mode (POST /mcp -> application/json)
 * with zero external runtime dependencies.
 */
export async function openPersistentCopilotMcpHttp({ spawnReal, name, launch, cwd, graceMs = 2000 }) {
  const secret = Buffer.from(`Bearer ${randomBytes(32).toString("base64url")}`);
  const child = spawnReal({
    argv: [launch.command, ...launch.args],
    cwd,
    env: launch.env,
    stdio: { stdin: "pipe", stdout: "pipe", stderr: { maxBytes: 4096 } },
    graceMs,
  });

  if (!child.stdin || !child.stdout) {
    child.terminate();
    await child.waitForExit().catch(() => {});
    throw new Error("dsh-together-keepalive: persistent Copilot MCP child did not expose stdio");
  }

  let closed = false;
  let nextId = 0;
  const pending = new Map();
  let authority;

  const failAllPending = (error) => {
    for (const entry of pending.values()) {
      entry.reject(error);
    }
    pending.clear();
  };

  const reader = new LineJsonRpcReader(child.stdout, {
    onMessage(msg) {
      if (isRpcResponse(msg)) {
        const waiter = pending.get(msg.id);
        if (!waiter) return;
        pending.delete(msg.id);
        if ("error" in msg) {
          waiter.reject(new Error(msg.error?.message ?? "MCP server error"));
        } else {
          waiter.resolve(msg.result);
        }
      } else if (isPlainObject(msg) && typeof msg.method === "string" && msg.id !== undefined) {
        // MCP server should not invoke client requests on this bridge.
        writeJsonRpc(child.stdin, {
          jsonrpc: "2.0",
          id: msg.id,
          error: { code: -32601, message: "MCP client operation unavailable" },
        });
      }
    },
    onError(error) {
      failAllPending(error);
      void close().catch(() => {});
    },
    onEnd() {
      failAllPending(new Error("Persistent Copilot MCP stdio closed"));
      void close().catch(() => {});
    },
  });

  const rpcRequest = (method, params, signal) =>
    new Promise((resolve, reject) => {
      if (closed) {
        reject(new Error("Persistent Copilot MCP bridge closed"));
        return;
      }
      if (signal?.aborted) {
        reject(signal.reason instanceof Error ? signal.reason : new Error("MCP request aborted"));
        return;
      }
      const id = ++nextId;
      const onAbort = () => {
        if (!pending.delete(id)) return;
        reject(signal.reason instanceof Error ? signal.reason : new Error("MCP request aborted"));
      };
      pending.set(id, {
        resolve: (value) => {
          signal?.removeEventListener("abort", onAbort);
          resolve(value);
        },
        reject: (error) => {
          signal?.removeEventListener("abort", onAbort);
          reject(error);
        },
      });
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        const ok = writeJsonRpc(child.stdin, { jsonrpc: "2.0", id, method, params });
        if (!ok) throw new Error("Persistent Copilot MCP stdin closed");
      } catch (error) {
        pending.delete(id);
        signal?.removeEventListener("abort", onAbort);
        reject(error);
      }
    });

  const server = createServer((req, res) => {
    const credential = Buffer.from(req.headers.authorization ?? "");
    if (
      closed ||
      authority === undefined ||
      req.headers.host !== authority ||
      req.headers.origin !== undefined ||
      req.url !== "/mcp" ||
      credential.length !== secret.length ||
      !timingSafeEqual(credential, secret)
    ) {
      res.writeHead(403).end();
      return;
    }

    if (req.method !== "POST") {
      res.writeHead(405, { Allow: "POST" }).end();
      return;
    }

    if (Number(req.headers["content-length"]) > MAX_BODY_BYTES) {
      res.writeHead(413, { Connection: "close" }).end();
      return;
    }

    const disconnected = new AbortController();
    res.once("close", () => disconnected.abort());

    void (async () => {
      let packet;
      try {
        packet = await readJsonBody(req);
      } catch (error) {
        const status = error?.statusCode === 413 ? 413 : 400;
        if (!res.headersSent) res.writeHead(status, { Connection: "close" }).end();
        return;
      }

      if (!isPlainObject(packet) || typeof packet.method !== "string") {
        if (!res.headersSent) res.writeHead(400).end();
        return;
      }

      // JSON-RPC notification (no id)
      if (!("id" in packet) || packet.id === undefined || packet.id === null) {
        if (packet.method === "notifications/initialized" && !closed) {
          writeJsonRpc(child.stdin, {
            jsonrpc: "2.0",
            method: packet.method,
            ...(packet.params === undefined ? {} : { params: packet.params }),
          });
        }
        if (!res.headersSent) res.writeHead(202).end();
        return;
      }

      try {
        if (!ALLOWED_METHODS.has(packet.method)) {
          throw new Error("MCP operation unavailable");
        }
        const result = await rpcRequest(packet.method, packet.params, disconnected.signal);
        if (!isPlainObject(result)) {
          throw new Error("MCP bridge returned an invalid result");
        }
        if (!disconnected.signal.aborted && !res.headersSent) {
          const payload = JSON.stringify({ jsonrpc: "2.0", id: packet.id, result });
          res.writeHead(200, { "Content-Type": "application/json" }).end(payload);
        }
      } catch {
        if (!disconnected.signal.aborted && !res.headersSent) {
          const payload = JSON.stringify({
            jsonrpc: "2.0",
            id: packet.id,
            error: { code: -32603, message: "DSH MCP bridge request failed" },
          });
          res.writeHead(200, { "Content-Type": "application/json" }).end(payload);
        }
      }
    })().catch(() => {
      try {
        res.destroy();
      } catch {}
    });
  });

  let closePromise;
  const close = () =>
    (closePromise ??= (async () => {
      closed = true;
      failAllPending(new Error("Persistent Copilot MCP bridge closed"));
      reader.close();
      const stopped = new Promise((resolve) => server.close(() => resolve()));
      server.closeAllConnections?.();
      try {
        child.stdin?.end();
      } catch {}
      child.terminate();
      await Promise.allSettled([stopped, child.waitForExit()]);
    })());

  void child.done.then(
    () => void close().catch(() => {}),
    () => void close().catch(() => {}),
  );

  try {
    await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        server.off("error", reject);
        resolve();
      });
    });
    server.on("error", () => void close().catch(() => {}));
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("Persistent Copilot MCP bridge did not bind a TCP port");
    }
    authority = `127.0.0.1:${address.port}`;
    return {
      entry: {
        type: "http",
        name,
        url: `http://${authority}/mcp`,
        headers: [{ name: "Authorization", value: secret.toString() }],
      },
      alive: () => !closed,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
