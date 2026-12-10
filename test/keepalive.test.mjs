import assert from "node:assert/strict";
import { spawn as nodeSpawn } from "node:child_process";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { apply } from "../index.js";
import { apply as applyTrim } from "../../dsh-together-trim/index.js";
import { LineJsonRpcReader, writeJsonRpc } from "../lib/jsonrpc.js";
import { extractAcpRulesSpec } from "../lib/native-rules.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MOCK_ACP = path.join(__dirname, "fixtures", "mock-acp-cli.mjs");
const MOCK_CODEX = path.join(__dirname, "fixtures", "mock-codex-cli.mjs");
const MOCK_MCP = path.join(__dirname, "fixtures", "mock-mcp-server.mjs");

function createRealSubprocessService() {
  const spawnLog = [];
  return {
    spawnLog,
    spawn(spec) {
      spawnLog.push({ argv: [...spec.argv], cwd: spec.cwd, env: spec.env });
      const [cmd, ...args] = spec.argv;
      const proc = nodeSpawn(cmd, args, {
        cwd: spec.cwd ?? process.cwd(),
        env: { ...process.env, ...(spec.env ?? {}) },
        stdio: ["pipe", "pipe", "pipe"],
      });

      let stdoutText = "";
      let stderrText = "";
      const collectStdout = typeof spec.stdio?.stdout === "object";
      const collectStderr = typeof spec.stdio?.stderr === "object";
      if (collectStdout) proc.stdout.on("data", (c) => { stdoutText += String(c); });
      if (collectStderr) proc.stderr.on("data", (c) => { stderrText += String(c); });

      const done = new Promise((resolve) => {
        proc.once("exit", (exitCode, signal) => resolve({ exitCode, signal }));
        proc.once("error", () => resolve({ exitCode: 1, signal: null }));
      });

      const onAbort = () => {
        try { proc.kill(); } catch {}
      };
      if (spec.signal) {
        if (spec.signal.aborted) onAbort();
        else spec.signal.addEventListener("abort", onAbort, { once: true });
        void done.finally(() => spec.signal.removeEventListener("abort", onAbort));
      }

      return {
        pid: proc.pid,
        stdin: spec.stdio?.stdin === "ignore" ? undefined : proc.stdin,
        stdout: collectStdout ? undefined : proc.stdout,
        stderr: collectStderr ? undefined : proc.stderr,
        collected: {
          stdout: collectStdout ? { readFrom: (offset = 0) => ({ text: stdoutText.slice(offset) }) } : undefined,
          stderr: collectStderr ? { readFrom: (offset = 0) => ({ text: stderrText.slice(offset) }) } : undefined,
        },
        done,
        terminate() {
          try { proc.kill(); } catch {}
        },
        async waitForExit() {
          await done;
          return true;
        },
      };
    },
  };
}

function createHarnessHost(subprocess) {
  const effects = [];
  const commands = new Map();
  const selections = new Map();

  const runtime = {
    providers: new Map(),
    state: {
      async read(session) {
        return {
          selected: selections.get(String(session.id)) ?? {
            harness: "dsh",
            mode: "default",
            model: undefined,
            effort: undefined,
          },
        };
      },
      async select(session, harness, mode, model, effort) {
        const selected = { harness, mode, model, effort };
        selections.set(String(session.id), selected);
        return { selected };
      },
    },
    register(provider) {
      this.providers.set(provider.info.id, provider);
    },
    async select(agent, harness, mode, model, resetModel = false, effort, resetEffort = false) {
      const current = await this.state.read(agent.session);
      const nextModel = resetModel ? undefined : (model ?? current.selected.model);
      const nextEffort = resetEffort ? undefined : (effort ?? current.selected.effort);
      const changed =
        current.selected.harness !== harness ||
        current.selected.mode !== mode ||
        current.selected.model !== nextModel ||
        current.selected.effort !== nextEffort;
      const selected = await this.state.select(agent.session, harness, mode, nextModel, nextEffort);
      if (agent.status === "idle" && current.selected.harness !== "dsh" && changed) {
        await this.providers.get(current.selected.harness)?.closeSession?.(agent.session.id);
      }
      return selected;
    },
  };

  const logger = { info() {}, warn() {}, debug() {}, error() {} };
  const baseCtx = {
    logger,
    subprocess,
    federatedHarness: runtime,
    commands: {
      register(def) {
        commands.set(def.name, def);
        return () => commands.delete(def.name);
      },
    },
    inject(deps, fn) {
      fn(baseCtx);
    },
    effect(fn) {
      const cleanup = fn();
      if (typeof cleanup === "function") effects.push(cleanup);
    },
  };

  return {
    ctx: baseCtx,
    runtime,
    commands,
    async teardown() {
      for (const cleanup of effects.reverse()) {
        await cleanup();
      }
    },
  };
}

/**
 * Faithful minimal simulator of AcpManagedProvider.runTurn (matching dsh-harness-together v0.1.9).
 */
function createMockAcpProvider(ctx, productId, extraEnv = {}) {
  const provider = {
    ctx,
    product: { id: productId, name: productId, command: process.execPath, argv: [MOCK_ACP] },
    info: { id: productId, name: productId },
    config: { disposeGraceMs: 1000, env: extraEnv },
    async runTurn(request) {
      let rulesDir;
      const argv = [process.execPath, MOCK_ACP];
      if (productId === "antigravity" && request.customSystemPrompt) {
        rulesDir = await fsp.mkdtemp(path.join(os.tmpdir(), "dsh-acp-rules-"));
        await fsp.writeFile(path.join(rulesDir, "AGENTS.md"), `${request.customSystemPrompt}\n`, "utf8");
        argv.push("--add-dir", rulesDir);
      }

      const child = this.ctx.subprocess.spawn({
        argv,
        cwd: request.cwd,
        env: { ...this.config.env },
        stdio: { stdin: "pipe", stdout: "pipe", stderr: { maxBytes: 4096 } },
        graceMs: 1000,
      });

      const pending = new Map();
      let nextId = 0;
      let chunkText = "";
      const reader = new LineJsonRpcReader(child.stdout, {
        requireJsonRpc2: true,
        onMessage(msg) {
          if (msg.method === "session/update") {
            chunkText += msg.params?.update?.content?.text ?? "";
            return;
          }
          if (msg.id !== undefined) {
            const waiter = pending.get(msg.id);
            if (!waiter) return;
            pending.delete(msg.id);
            if ("error" in msg) waiter.reject(new Error(msg.error.message));
            else waiter.resolve(msg.result);
          }
        },
      });

      const rpc = (method, params) =>
        new Promise((resolve, reject) => {
          const id = ++nextId;
          pending.set(id, { resolve, reject });
          writeJsonRpc(child.stdin, { jsonrpc: "2.0", id, method, params });
        });

      const copilotDummyChildren = [];
      try {
        const cursorParams = productId === "cursor" && !/\[[^\[\]]*\]$/u.test(request.model ?? "");
        const initRes = await rpc("initialize", {
          protocolVersion: 1,
          clientCapabilities: cursorParams ? { _meta: { parameterizedModelPicker: true } } : {},
          clientInfo: { name: "dsh-harness-together", version: "0.1.9" },
        });

        const mcpServers = [];
        if (productId === "copilot" && request.federatedMcp) {
          // Simulates openAcpMcpHttp() spawning federated-mcp and registering an HTTP MCP entry
          const bridgeChild = this.ctx.subprocess.spawn({
            argv: [request.federatedMcp.command, ...request.federatedMcp.args],
            cwd: request.cwd,
            env: request.federatedMcp.env,
            stdio: { stdin: "pipe", stdout: "pipe", stderr: { maxBytes: 4096 } },
            graceMs: 1000,
          });
          copilotDummyChildren.push(bridgeChild);
          mcpServers.push({
            type: "http",
            name: "dsh-federated",
            url: "http://127.0.0.1:1/unused-by-keepalive",
            headers: [{ name: "Authorization", value: "Bearer dummy" }],
          });
        }

        let opened;
        let sessionId;
        if (!request.binding) {
          opened = await rpc("session/new", { cwd: request.cwd, mcpServers });
          sessionId = opened.sessionId;
        } else {
          if (initRes.agentCapabilities?.loadSession !== true) {
            throw new Error("CLI does not advertise loadSession");
          }
          sessionId = request.binding.nativeSessionId;
          opened = await rpc("session/load", { sessionId, cwd: request.cwd, mcpServers });
        }

        const findOpt = (cat) => opened?.configOptions?.find((o) => o.category === cat);
        const modelOpt = findOpt("model");
        if (request.model && modelOpt && modelOpt.currentValue !== request.model) {
          opened = await rpc("session/set_config_option", {
            sessionId,
            configId: modelOpt.id,
            value: request.model,
          });
        }
        const effortOpt = findOpt("thought_level");
        if (request.effort && effortOpt && effortOpt.currentValue !== request.effort) {
          opened = await rpc("session/set_config_option", {
            sessionId,
            configId: effortOpt.id,
            value: request.effort,
          });
        }
        const modeOpt = findOpt("mode");
        if (productId === "antigravity" && modeOpt && modeOpt.currentValue !== "default") {
          opened = await rpc("session/set_config_option", {
            sessionId,
            configId: modeOpt.id,
            value: "default",
          });
        }

        request.signal.throwIfAborted();
        await rpc("session/prompt", {
          sessionId,
          prompt: [{ type: "text", text: request.prompt }],
        });

        return {
          status: "completed",
          binding: { nativeSessionId: sessionId, cursor: (request.binding?.cursor ?? 0) + 1 },
          data: JSON.parse(chunkText),
        };
      } finally {
        reader.close();
        for (const c of copilotDummyChildren) {
          c.terminate();
          await c.waitForExit();
        }
        child.terminate();
        const exited = await child.waitForExit();
        if (exited && rulesDir) {
          await fsp.rm(rulesDir, { recursive: true, force: true });
        }
      }
    },
    async dispose() {},
  };
  return provider;
}

/**
 * Faithful minimal simulator of CodexManagedProvider.runTurn (matching dsh-harness-together v0.1.9).
 */
function createMockCodexProvider(ctx, extraEnv = {}) {
  return {
    ctx,
    info: { id: "codex", name: "Codex" },
    config: { disposeGraceMs: 1000, env: extraEnv },
    async runTurn(request) {
      // 1. Version probe (just like resolveAppServerLaunch in system mode!)
      const verChild = this.ctx.subprocess.spawn({
        argv: [process.execPath, MOCK_CODEX, "--version"],
        cwd: process.cwd(),
        stdio: { stdin: "ignore", stdout: { maxBytes: 1024 }, stderr: { maxBytes: 1024 } },
        graceMs: 1000,
      });
      await verChild.done;
      const versionLine = verChild.collected.stdout.readFrom(0).text.trim();
      assert.match(versionLine, /^codex-cli /);
      verChild.terminate();
      await verChild.waitForExit();

      // 2. Spawn app-server (note: passes per-turn signal just like CodexManagedProvider!)
      const mcpArgv = request.federatedMcp
        ? ["-c", `mcp_servers.dsh_federated.args=${JSON.stringify(request.federatedMcp.args)}`]
        : [];
      const child = this.ctx.subprocess.spawn({
        argv: [process.execPath, MOCK_CODEX, "app-server", ...mcpArgv],
        cwd: request.cwd,
        env: { ...this.config.env },
        stdio: { stdin: "pipe", stdout: "pipe", stderr: "pipe" },
        graceMs: 1000,
        signal: request.signal,
      });

      const pending = new Map();
      const mcpReady = new Set();
      const mcpWaiters = [];
      let nextId = 0;
      let answerText = "";
      let resolveTurnCompleted;
      const turnCompleted = new Promise((r) => { resolveTurnCompleted = r; });

      const reader = new LineJsonRpcReader(child.stdout, {
        onMessage(msg) {
          if (msg.method === "mcpServer/startupStatus/updated" && msg.params?.status === "ready") {
            mcpReady.add(msg.params.name);
            for (const wake of mcpWaiters.splice(0)) wake();
            return;
          }
          if (msg.method === "item/completed" && msg.params?.item?.type === "agentMessage") {
            answerText = msg.params.item.text;
            return;
          }
          if (msg.method === "turn/completed") {
            resolveTurnCompleted(msg.params.turn);
            return;
          }
          if (msg.id !== undefined) {
            const waiter = pending.get(msg.id);
            if (!waiter) return;
            pending.delete(msg.id);
            if ("error" in msg) waiter.reject(new Error(msg.error.message));
            else waiter.resolve(msg.result);
          }
        },
      });

      const rpc = (method, params) =>
        new Promise((resolve, reject) => {
          const id = ++nextId;
          pending.set(id, { resolve, reject });
          writeJsonRpc(child.stdin, { jsonrpc: "2.0", id, method, params });
        });

      try {
        await rpc("initialize", { clientInfo: { name: "codex-tui", version: "0.153.4" } });
        writeJsonRpc(child.stdin, { jsonrpc: "2.0", method: "initialized" });

        const threadRes = !request.binding
          ? await rpc("thread/start", { cwd: request.cwd, model: request.model })
          : await rpc("thread/resume", {
              threadId: request.binding.nativeSessionId,
              cwd: request.cwd,
              model: request.model,
            });
        const threadId = threadRes.thread.id;

        // Mirrors CodexAppServerProtocol.waitForMcpReady("dsh_federated", 10000)
        // Use a tight 500ms budget in tests to prove replay happens instantaneously!
        if (request.federatedMcp && !mcpReady.has("dsh_federated")) {
          await Promise.race([
            new Promise((resolve) => mcpWaiters.push(resolve)),
            new Promise((_, reject) =>
              setTimeout(() => reject(new Error("Timed out waiting for dsh_federated ready")), 500),
            ),
          ]);
        }

        request.signal.throwIfAborted();
        const turnRes = await rpc("turn/start", {
          threadId,
          input: [{ type: "text", text: request.prompt }],
          effort: request.effort,
        });
        const settled = await turnCompleted;

        return {
          status: settled.status,
          binding: { nativeSessionId: threadId, turnId: turnRes.turn.id, cursor: (request.binding?.cursor ?? 0) + 1 },
          data: JSON.parse(answerText),
        };
      } finally {
        reader.close();
        try { child.stdin?.end(); } catch {}
        child.terminate();
        await child.waitForExit();
        await child.done.catch(() => {});
      }
    },
    async dispose() {},
  };
}

test("Antigravity (agy): reuses warm process, preserves pool-owned AGENTS.md, rebuilds on rules change", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");
  host.runtime.register(agy);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, hotSwitchModel: true });

  try {
    const t1 = await agy.runTurn({
      dshSessionId: "s-agy-1",
      cwd: process.cwd(),
      prompt: "hello 1",
      customSystemPrompt: "Rule v1",
      model: "gemini-fast",
      effort: "medium",
      signal: new AbortController().signal,
    });
    assert.equal(t1.data.rulesText, "Rule v1");
    assert.equal(t1.data.mode, "default");
    assert.equal(subprocess.spawnLog.length, 1);

    // Turn 2: same rules & settings -> MUST reuse exact same PID, AGENTS.md still readable!
    const t2 = await agy.runTurn({
      dshSessionId: "s-agy-1",
      cwd: process.cwd(),
      prompt: "hello 2",
      customSystemPrompt: "Rule v1",
      model: "gemini-fast",
      effort: "medium",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid, "Turn 2 should reuse same agy PID");
    assert.equal(t2.data.promptCount, 2);
    assert.equal(t2.data.rulesText, "Rule v1");
    assert.equal(subprocess.spawnLog.length, 1, "No new process should be spawned on Turn 2");

    // Turn 3: rules content changed -> MUST cleanly rebuild process with new rules!
    const t3 = await agy.runTurn({
      dshSessionId: "s-agy-1",
      cwd: process.cwd(),
      prompt: "hello 3",
      customSystemPrompt: "Rule v2",
      model: "gemini-fast",
      effort: "medium",
      binding: t2.binding,
      signal: new AbortController().signal,
    });
    assert.notEqual(t3.data.pid, t1.data.pid, "Changed rules content must spawn a fresh process");
    assert.equal(t3.data.rulesText, "Rule v2");
    assert.equal(subprocess.spawnLog.length, 2);
  } finally {
    await host.teardown();
  }
});

test("Antigravity (agy): hot-switch model & effort via runtime.select() without restarting process", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");
  host.runtime.register(agy);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, hotSwitchModel: true });

  const agent = { status: "idle", session: { id: "s-hot-1" } };
  await host.runtime.select(agent, "antigravity", "default", "gemini-fast", false, "low");

  try {
    const t1 = await agy.runTurn({
      dshSessionId: "s-hot-1",
      cwd: process.cwd(),
      prompt: "turn 1",
      model: "gemini-fast",
      effort: "low",
      signal: new AbortController().signal,
    });
    assert.equal(t1.data.model, "gemini-fast");
    assert.equal(t1.data.effort, "low");

    // Hot-switch BOTH model and effort via runtime.select()!
    await host.runtime.select(agent, "antigravity", "default", "gemini-pro", false, "high");

    const t2 = await agy.runTurn({
      dshSessionId: "s-hot-1",
      cwd: process.cwd(),
      prompt: "turn 2",
      model: "gemini-pro",
      effort: "high",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid, "Hot-switch must keep same agy PID");
    assert.equal(t2.data.model, "gemini-pro");
    assert.equal(t2.data.effort, "high");
    assert.equal(subprocess.spawnLog.length, 1);

    // Switching to another harness (e.g. dsh) MUST close the pooled agy process!
    await host.runtime.select(agent, "dsh", "default");
    const statusRes = await host.commands.get("keepalive").handler({ rawInput: "status" });
    assert.match(statusRes.text, /\(none\)/);
  } finally {
    await host.teardown();
  }
});

test("Antigravity (agy): self-heals transparently if warm model hot-switch fails", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity", { MOCK_ACP_FAIL_WARM_SET_CONFIG: "1" });
  host.runtime.register(agy);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, hotSwitchModel: true });

  const agent = { status: "idle", session: { id: "s-heal-1" } };
  await host.runtime.select(agent, "antigravity", "default", "gemini-fast");

  try {
    const t1 = await agy.runTurn({
      dshSessionId: "s-heal-1",
      cwd: process.cwd(),
      prompt: "turn 1",
      model: "gemini-fast",
      signal: new AbortController().signal,
    });

    await host.runtime.select(agent, "antigravity", "default", "gemini-pro");
    const t2 = await agy.runTurn({
      dshSessionId: "s-heal-1",
      cwd: process.cwd(),
      prompt: "turn 2",
      model: "gemini-pro",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.notEqual(t2.data.pid, t1.data.pid, "Self-heal should respawn on warm set_config_option failure");
    assert.equal(t2.data.model, "gemini-pro");
    assert.equal(t2.status, "completed");
  } finally {
    await host.teardown();
  }
});

test("Grok / non-loadSession ACP CLI: continues warm session even when loadSession=false", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const grok = createMockAcpProvider(host.ctx, "grok", { MOCK_ACP_NO_LOAD_SESSION: "1" });
  host.runtime.register(grok);

  apply(host.ctx, { defaultIdleTtlMs: 60_000 });

  try {
    const t1 = await grok.runTurn({
      dshSessionId: "s-grok-1",
      cwd: process.cwd(),
      prompt: "hi grok 1",
      signal: new AbortController().signal,
    });
    const t2 = await grok.runTurn({
      dshSessionId: "s-grok-1",
      cwd: process.cwd(),
      prompt: "hi grok 2",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid);
    assert.equal(t2.data.promptCount, 2);
  } finally {
    await host.teardown();
  }
});

test("Codex: reuses app-server, caches --version, replays MCP ready in 0ms, hot-switches effort & model", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const codex = createMockCodexProvider(host.ctx);
  host.runtime.register(codex);

  apply(host.ctx, { codexIdleTtlMs: 60_000, hotSwitchModel: true, cacheCodexVersion: true });

  const agent = { status: "idle", session: { id: "s-codex-1" } };
  await host.runtime.select(agent, "codex", "default", "gpt-5-codex", false, "medium");

  const federatedMcp = { command: process.execPath, args: ["federated-mcp.js", "--session", "s-codex-1"] };

  try {
    const t1 = await codex.runTurn({
      dshSessionId: "s-codex-1",
      cwd: process.cwd(),
      prompt: "codex 1",
      model: "gpt-5-codex",
      effort: "medium",
      federatedMcp,
      sharedToolsSignature: "present",
      signal: new AbortController().signal,
    });

    // Hot-switch effort ONLY -> same PID, 0 thread/resume calls, 0 new --version spawns, instant MCP ready!
    await host.runtime.select(agent, "codex", "default", "gpt-5-codex", false, "high");
    const t2 = await codex.runTurn({
      dshSessionId: "s-codex-1",
      cwd: process.cwd(),
      prompt: "codex 2",
      model: "gpt-5-codex",
      effort: "high",
      federatedMcp,
      sharedToolsSignature: "present",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid);
    assert.equal(t2.data.effort, "high");
    assert.equal(t2.data.resumeCount, 0, "Effort-only switch should short-circuit thread/resume");

    // Hot-switch model -> same PID via warm thread/resume!
    await host.runtime.select(agent, "codex", "default", "gpt-5.4-codex", false, "high");
    const t3 = await codex.runTurn({
      dshSessionId: "s-codex-1",
      cwd: process.cwd(),
      prompt: "codex 3",
      model: "gpt-5.4-codex",
      effort: "high",
      federatedMcp,
      sharedToolsSignature: "present",
      binding: t2.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t3.data.pid, t1.data.pid, "Warm model switch should keep same codex app-server PID");
    assert.equal(t3.data.model, "gpt-5.4-codex");
    assert.equal(t3.data.resumeCount, 1);

    // Total real spawns across 3 turns: 1x `--version` + 1x `app-server` = 2!
    const versionSpawns = subprocess.spawnLog.filter((s) => s.argv.includes("--version"));
    const appServerSpawns = subprocess.spawnLog.filter((s) => s.argv.includes("app-server"));
    assert.equal(versionSpawns.length, 1, "codex --version should be cached");
    assert.equal(appServerSpawns.length, 1, "codex app-server should be spawned only once");

    // `replacesTurnId` must close warm server and spawn a fresh process!
    const t4 = await codex.runTurn({
      dshSessionId: "s-codex-1",
      cwd: process.cwd(),
      prompt: "codex rewrite",
      model: "gpt-5.4-codex",
      effort: "high",
      federatedMcp,
      sharedToolsSignature: "present",
      binding: t3.binding,
      replacesTurnId: t3.binding.turnId,
      signal: new AbortController().signal,
    });
    assert.notEqual(t4.data.pid, t1.data.pid, "replacesTurnId must bypass pool and run fresh");
  } finally {
    await host.teardown();
  }
});

test("Codex: self-heals transparently if warm thread/resume fails during model hot-switch", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const codex = createMockCodexProvider(host.ctx, { MOCK_CODEX_FAIL_WARM_RESUME: "1" });
  host.runtime.register(codex);

  apply(host.ctx, { codexIdleTtlMs: 60_000, hotSwitchModel: true });

  const agent = { status: "idle", session: { id: "s-codex-heal" } };
  await host.runtime.select(agent, "codex", "default", "gpt-5-codex");

  try {
    const t1 = await codex.runTurn({
      dshSessionId: "s-codex-heal",
      cwd: process.cwd(),
      prompt: "first",
      model: "gpt-5-codex",
      signal: new AbortController().signal,
    });
    await host.runtime.select(agent, "codex", "default", "gpt-5.4-codex");
    const t2 = await codex.runTurn({
      dshSessionId: "s-codex-heal",
      cwd: process.cwd(),
      prompt: "second",
      model: "gpt-5.4-codex",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.notEqual(t2.data.pid, t1.data.pid);
    assert.equal(t2.data.model, "gpt-5.4-codex");
    assert.equal(t2.status, "completed");
  } finally {
    await host.teardown();
  }
});

test("Copilot: persistent loopback HTTP MCP bridge serves tools across turns with 0 extra spawns", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const copilot = createMockAcpProvider(host.ctx, "copilot");
  host.runtime.register(copilot);

  apply(host.ctx, { defaultIdleTtlMs: 60_000 });

  const federatedMcp = { command: process.execPath, args: [MOCK_MCP] };
  try {
    const t1 = await copilot.runTurn({
      dshSessionId: "s-copilot-1",
      cwd: process.cwd(),
      prompt: "copilot 1",
      federatedMcp,
      sharedToolsSignature: "present",
      signal: new AbortController().signal,
    });
    assert.equal(t1.data.mcpEcho.tool, "ping_tool");
    assert.equal(t1.data.mcpEcho.callCount, 1);

    const spawnsAfterT1 = subprocess.spawnLog.length;
    assert.equal(spawnsAfterT1, 2, "Should spawn only 1 copilot CLI + 1 persistent MCP child");

    const t2 = await copilot.runTurn({
      dshSessionId: "s-copilot-1",
      cwd: process.cwd(),
      prompt: "copilot 2",
      federatedMcp,
      sharedToolsSignature: "present",
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid);
    assert.equal(t2.data.mcpEcho.mcpPid, t1.data.mcpEcho.mcpPid, "Same persistent MCP server across turns");
    assert.equal(t2.data.mcpEcho.callCount, 2);
    assert.equal(subprocess.spawnLog.length, spawnsAfterT1, "Zero new spawns on Copilot Turn 2");
  } finally {
    await host.teardown();
  }
});

test("Pool controls: LRU eviction, Idle TTL, Claude background protection, and /keepalive command", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");

  // Mock Claude provider with a session having pending background work (must NOT be evicted by TTL!)
  let claudeClosed = [];
  const claude = {
    info: { id: "claude", name: "Claude" },
    sessions: new Map([
      ["s-claude-bg", { runner: { busy: false, hasPending: true } }],
      ["s-claude-idle", { runner: { busy: false, hasPending: false } }],
    ]),
    async runTurn(req) {
      return { status: "completed", binding: { nativeSessionId: req.dshSessionId } };
    },
    async closeSession(id) {
      claudeClosed.push(String(id));
      this.sessions.delete(String(id));
    },
    async dispose() {},
  };

  host.runtime.register(agy);
  host.runtime.register(claude);

  apply(host.ctx, {
    defaultIdleTtlMs: 120,
    claudeIdleTtlMs: 80,
    maxPooledProcesses: 2,
  });

  try {
    // Trigger Claude idle timers for both sessions
    await claude.runTurn({ dshSessionId: "s-claude-bg" });
    await claude.runTurn({ dshSessionId: "s-claude-idle" });

    // Open 3 agy sessions sequentially with pool cap = 2 -> s1 must be LRU-evicted
    await agy.runTurn({ dshSessionId: "s1", cwd: process.cwd(), prompt: "1", signal: new AbortController().signal });
    await agy.runTurn({ dshSessionId: "s2", cwd: process.cwd(), prompt: "2", signal: new AbortController().signal });
    await agy.runTurn({ dshSessionId: "s3", cwd: process.cwd(), prompt: "3", signal: new AbortController().signal });

    const status = await host.commands.get("keepalive").handler({ rawInput: "status" });
    assert.match(status.text, /Pooled CLI processes \(2\/2\)/);
    assert.doesNotMatch(status.text, /session=s1/);
    assert.match(status.text, /session=s2/);
    assert.match(status.text, /session=s3/);

    // Wait for Idle TTLs to fire
    await new Promise((r) => setTimeout(r, 200));

    // Claude idle session closed, Claude background session preserved!
    assert.ok(claudeClosed.includes("s-claude-idle"), "Idle Claude session should close after TTL");
    assert.ok(!claudeClosed.includes("s-claude-bg"), "Claude session with pending background work must survive TTL");

    // Idle agy processes auto-evicted after 120ms TTL
    const afterTtl = await host.commands.get("keepalive").handler({ rawInput: "status" });
    assert.match(afterTtl.text, /Pooled CLI processes: \(none\)/);
  } finally {
    await host.teardown();
  }
});

test("Shared-tools change on disk triggers clean rebuild regardless of plugin load order", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");
  host.runtime.register(agy);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, restartOnSharedToolsChange: true });

  const handoffDir = await fsp.mkdtemp(path.join(os.tmpdir(), "dsh-handoff-test-"));
  const writeTools = (names) =>
    fs.writeFileSync(
      path.join(handoffDir, "shared-tools.json"),
      JSON.stringify({ turnId: "t", tools: names.map((n) => ({ name: n, dshTool: n })) }),
      "utf8",
    );

  const federatedMcp = { command: process.execPath, args: ["federated-mcp.js", "--handoff", handoffDir] };

  try {
    writeTools(["dsh_tool_present"]);
    const t1 = await agy.runTurn({
      dshSessionId: "s-tools",
      cwd: process.cwd(),
      prompt: "turn 1",
      federatedMcp,
      signal: new AbortController().signal,
    });

    // Same shared-tools.json -> reuse!
    const t2 = await agy.runTurn({
      dshSessionId: "s-tools",
      cwd: process.cwd(),
      prompt: "turn 2",
      federatedMcp,
      binding: t1.binding,
      signal: new AbortController().signal,
    });
    assert.equal(t2.data.pid, t1.data.pid);

    // User enables another shared tool on disk -> clean rebuild!
    writeTools(["dsh_tool_present", "dsh_tool_web_search"]);
    const t3 = await agy.runTurn({
      dshSessionId: "s-tools",
      cwd: process.cwd(),
      prompt: "turn 3",
      federatedMcp,
      binding: t2.binding,
      signal: new AbortController().signal,
    });
    assert.notEqual(t3.data.pid, t1.data.pid, "Changed shared-tools.json must trigger clean rebuild");
  } finally {
    await host.teardown();
    await fsp.rm(handoffDir, { recursive: true, force: true });
  }
});

test("Cursor: initialize capability change during hot-switch triggers clean respawn", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const cursor = createMockAcpProvider(host.ctx, "cursor");
  host.runtime.register(cursor);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, hotSwitchModel: true });

  const agent = { status: "idle", session: { id: "s-cursor-1" } };
  await host.runtime.select(agent, "cursor", "default", "gemini-fast");

  try {
    // Turn 1: non-bracketed model -> parameterizedModelPicker = true
    const t1 = await cursor.runTurn({
      dshSessionId: "s-cursor-1",
      cwd: process.cwd(),
      prompt: "cursor 1",
      model: "gemini-fast",
      signal: new AbortController().signal,
    });

    // Hot-switch to bracketed model -> parameterizedModelPicker = false -> initialize params change!
    await host.runtime.select(agent, "cursor", "default", "gemini-pro[high]");
    const t2 = await cursor.runTurn({
      dshSessionId: "s-cursor-1",
      cwd: process.cwd(),
      prompt: "cursor 2",
      model: "gemini-pro[high]",
      binding: t1.binding,
      signal: new AbortController().signal,
    });

    assert.notEqual(t2.data.pid, t1.data.pid, "Changed initialize clientCapabilities must cleanly respawn Cursor");
    assert.equal(subprocess.spawnLog.length, 2);
  } finally {
    await host.teardown();
  }
});

test("Dirty-state safety: aborted turn kills and evicts pooled process for both agy and codex", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");
  const codex = createMockCodexProvider(host.ctx);
  host.runtime.register(agy);
  host.runtime.register(codex);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, codexIdleTtlMs: 60_000 });

  try {
    // Establish warm agy & codex processes first
    const agy1 = await agy.runTurn({
      dshSessionId: "s-abort",
      cwd: process.cwd(),
      prompt: "ok",
      signal: new AbortController().signal,
    });
    const codex1 = await codex.runTurn({
      dshSessionId: "s-abort",
      cwd: process.cwd(),
      prompt: "ok",
      signal: new AbortController().signal,
    });

    // Aborted turns must throw AND evict the warm processes
    const abortedAgy = new AbortController();
    abortedAgy.abort(new Error("user cancelled"));
    await assert.rejects(() =>
      agy.runTurn({
        dshSessionId: "s-abort",
        cwd: process.cwd(),
        prompt: "abort me",
        binding: agy1.binding,
        signal: abortedAgy.signal,
      }),
    );

    const abortedCodex = new AbortController();
    abortedCodex.abort(new Error("user cancelled"));
    await assert.rejects(() =>
      codex.runTurn({
        dshSessionId: "s-abort",
        cwd: process.cwd(),
        prompt: "abort me",
        binding: codex1.binding,
        signal: abortedCodex.signal,
      }),
    );

    // Next healthy turns must spawn brand-new PIDs
    const agy2 = await agy.runTurn({
      dshSessionId: "s-abort",
      cwd: process.cwd(),
      prompt: "fresh agy",
      binding: agy1.binding,
      signal: new AbortController().signal,
    });
    const codex2 = await codex.runTurn({
      dshSessionId: "s-abort",
      cwd: process.cwd(),
      prompt: "fresh codex",
      binding: codex1.binding,
      signal: new AbortController().signal,
    });

    assert.notEqual(agy2.data.pid, agy1.data.pid, "Aborted agy process must be evicted");
    assert.notEqual(codex2.data.pid, codex1.data.pid, "Aborted codex process must be evicted");
  } finally {
    await host.teardown();
  }
});

test("Concurrent multi-session isolation + /keepalive release + clean plugin teardown", async () => {
  const subprocess = createRealSubprocessService();
  const host = createHarnessHost(subprocess);
  const agy = createMockAcpProvider(host.ctx, "antigravity");
  const origCtx = agy.ctx;
  const origRunTurn = agy.runTurn;
  host.runtime.register(agy);

  apply(host.ctx, { defaultIdleTtlMs: 60_000, maxPooledProcesses: 4 });

  // Run two distinct sessions concurrently
  const [a1, b1] = await Promise.all([
    agy.runTurn({ dshSessionId: "s-A", cwd: process.cwd(), prompt: "msg-A1", signal: new AbortController().signal }),
    agy.runTurn({ dshSessionId: "s-B", cwd: process.cwd(), prompt: "msg-B1", signal: new AbortController().signal }),
  ]);
  assert.notEqual(a1.data.pid, b1.data.pid);
  assert.equal(a1.data.userText, "msg-A1");
  assert.equal(b1.data.userText, "msg-B1");

  // Run second turn on both sessions concurrently -> each must reuse its own PID
  const [a2, b2] = await Promise.all([
    agy.runTurn({ dshSessionId: "s-A", cwd: process.cwd(), prompt: "msg-A2", binding: a1.binding, signal: new AbortController().signal }),
    agy.runTurn({ dshSessionId: "s-B", cwd: process.cwd(), prompt: "msg-B2", binding: b1.binding, signal: new AbortController().signal }),
  ]);
  assert.equal(a2.data.pid, a1.data.pid);
  assert.equal(b2.data.pid, b1.data.pid);
  assert.equal(a2.data.userText, "msg-A2");
  assert.equal(b2.data.userText, "msg-B2");

  // Manual `/keepalive release antigravity` clears both
  const rel = await host.commands.get("keepalive").handler({ rawInput: "release antigravity" });
  assert.match(rel.text, /Released 2 pooled antigravity/);

  // Plugin teardown restores provider.ctx and provider.runTurn cleanly
  await host.teardown();
  assert.equal(agy.ctx, origCtx, "provider.ctx should be restored on teardown");
  assert.equal(agy.runTurn, origRunTurn, "provider.runTurn should be restored on teardown");
  assert.equal(agy.closeSession, undefined, "injected closeSession should be removed on teardown");
});

test("OpenCode / Copilot / Cursor nativeRules extraction produces stable hashes and rewrites pool paths", async () => {
  const tmp1 = await fsp.mkdtemp(path.join(os.tmpdir(), "dsh-acp-rules-"));
  const tmp2 = await fsp.mkdtemp(path.join(os.tmpdir(), "dsh-acp-rules-"));
  try {
    // OpenCode OPENCODE_CONFIG mode
    const inst1 = path.join(tmp1, "instructions.md");
    const cfg1 = path.join(tmp1, "opencode.json");
    await fsp.writeFile(inst1, "Same rules\n", "utf8");
    await fsp.writeFile(cfg1, JSON.stringify({ instructions: [inst1] }), "utf8");

    const inst2 = path.join(tmp2, "instructions.md");
    const cfg2 = path.join(tmp2, "opencode.json");
    await fsp.writeFile(inst2, "Same rules\n", "utf8");
    await fsp.writeFile(cfg2, JSON.stringify({ instructions: [inst2] }), "utf8");

    const s1 = extractAcpRulesSpec("opencode", ["opencode", "acp"], { OPENCODE_CONFIG: cfg1 });
    const s2 = extractAcpRulesSpec("opencode", ["opencode", "acp"], { OPENCODE_CONFIG: cfg2 });
    assert.equal(s1.hasRules, true);
    assert.equal(s1.rulesHash, s2.rulesHash, "Identical rule files in different random temp dirs must share hash");
    assert.deepEqual(s1.normalizedEnv, s2.normalizedEnv);

    const mat = s1.materialize();
    try {
      const parsed = JSON.parse(fs.readFileSync(mat.env.OPENCODE_CONFIG, "utf8"));
      assert.ok(fs.existsSync(parsed.instructions[0]), "Pool-owned opencode.json must point to pool-owned instructions.md");
      assert.notEqual(parsed.instructions[0], inst1);
    } finally {
      await mat.cleanup();
    }
  } finally {
    await fsp.rm(tmp1, { recursive: true, force: true });
    await fsp.rm(tmp2, { recursive: true, force: true });
  }
});

test("Order-independent interop with dsh-together-trim (keepalive before trim AND trim before keepalive)", async () => {
  for (const order of ["trim-first", "keepalive-first"]) {
    const subprocess = createRealSubprocessService();
    const host = createHarnessHost(subprocess);
    const agy = createMockAcpProvider(host.ctx, "antigravity");
    host.runtime.register(agy);

    const trimCfg = {
      cleanManagedSkills: false,
      stripManagedMemorySkills: false,
      stripCollaborationPrompt: false,
      stripHostGuidance: false,
      stripNativeTogetherTools: false,
      stripUnifiedPrompt: true,
    };

    if (order === "trim-first") {
      applyTrim(host.ctx, trimCfg);
      apply(host.ctx, { defaultIdleTtlMs: 60_000 });
    } else {
      apply(host.ctx, { defaultIdleTtlMs: 60_000 });
      applyTrim(host.ctx, trimCfg);
    }

    try {
      // Turn 1 has unifiedHandoffPrompt; Turn 2 has notesMechanismPrompt.
      // Because dsh-together-trim strips unifiedPrompt, BOTH load orders must reuse the SAME PID!
      const t1 = await agy.runTurn({
        dshSessionId: `s-interop-${order}`,
        cwd: process.cwd(),
        prompt: "turn 1",
        unifiedPrompt: "HANDOFF PROMPT TURN 1",
        signal: new AbortController().signal,
      });
      const t2 = await agy.runTurn({
        dshSessionId: `s-interop-${order}`,
        cwd: process.cwd(),
        prompt: "turn 2",
        unifiedPrompt: "NOTES PROMPT TURN 2",
        binding: t1.binding,
        signal: new AbortController().signal,
      });

      assert.equal(t2.data.pid, t1.data.pid, `PID must be reused when order=${order}`);
      assert.equal(subprocess.spawnLog.length, 1, `Only 1 process spawn expected when order=${order}`);
    } finally {
      await host.teardown();
    }
  }
});
