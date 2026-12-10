import fs from "node:fs";
import {
  LineJsonRpcReader,
  canonicalJson,
  isPlainObject,
  isRpcNotification,
  isRpcRequest,
  isRpcResponse,
  writeJsonRpc,
} from "./jsonrpc.js";
import { createSyntheticVersionChild, createVirtualChild } from "./virtual-child.js";
import { readSharedToolsSignature } from "./shared-tools.js";

const VERSION_CACHE_TTL_MS = 5 * 60_000;

function cloneJson(value) {
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
}

function isActiveWriterError(rpcError) {
  const text = typeof rpcError?.message === "string" ? rpcError.message : JSON.stringify(rpcError ?? "");
  return /active writer/iu.test(text);
}

function threadResumeSignature(params) {
  if (!isPlainObject(params)) return "";
  return canonicalJson({
    cwd: params.cwd ?? null,
    model: params.model ?? null,
    developerInstructions: params.developerInstructions ?? null,
    config: params.config ?? null,
  });
}

function versionCacheKey(argv) {
  if (!Array.isArray(argv) || argv.length === 0) return undefined;
  const executable = argv[0];
  let statPart = "";
  try {
    const stat = fs.statSync(executable);
    statPart = `${stat.mtimeMs}:${stat.size}`;
  } catch {
    // Executable might be resolved via PATH; key on argv alone.
  }
  return `${argv.join("\0")}\0${statPart}`;
}

/**
 * Persistent driver for one `codex app-server` child process.
 *
 * Key behaviors:
 *  - Spawns `codex app-server` WITHOUT per-turn `request.signal` so aborting a turn
 *    does not bypass clean `turn/interrupt` shutdown.
 *  - Caches `initialize` response and swallows duplicate `initialized` notifications.
 *  - Replays `mcpServer/startupStatus/updated` (`status: "ready"`) notifications on warm
 *    reattach so `CodexAppServerProtocol.waitForMcpReady("dsh_federated", 10000)` returns in 0ms.
 *  - Short-circuits `thread/resume` when threadId + thread-level params are unchanged.
 *  - Supports hot-switching model/effort without killing `codex app-server` (and self-heals
 *    with a transparent respawn if a warm `thread/resume` fails before `turn/start`).
 */
export class CodexSessionDriver {
  constructor({ spawnReal, spawnSpec, graceMs = 2000, cfg, logger }) {
    this.spawnReal = spawnReal;
    this.baseSpawnSpec = spawnSpec;
    this.graceMs = graceMs;
    this.cfg = cfg;
    this.logger = logger;

    this.alive = false;
    this.closed = false;
    this.realChild = undefined;
    this.upstreamReader = undefined;
    this.upstreamNextId = 0;
    this.pendingUpstream = new Map();
    this.exitCallbacks = [];

    // Cached Codex protocol state across warm turns
    this.cachedInitParams = undefined;
    this.cachedInitResult = undefined;
    this.readyMcpServers = new Set();
    this.activeThreadId = undefined;
    this.activeThreadSignature = undefined;
    this.cachedThreadResponse = undefined;

    this.activeTurn = undefined;

    this._startRealProcess();
  }

  isAlive() {
    return !this.closed && this.alive;
  }

  describe() {
    const tid = this.activeThreadId ? `thread=${this.activeThreadId.slice(0, 12)}` : "uninitialized";
    const mcps = this.readyMcpServers.size > 0 ? `, mcp=[${[...this.readyMcpServers].join(",")}]` : "";
    return `codex (${tid}${mcps})`;
  }

  onUnexpectedExit(cb) {
    this.exitCallbacks.push(cb);
  }

  _startRealProcess() {
    // Strip per-turn `signal` so a single-turn abort does not kill the process directly.
    const { signal: _ignoredSignal, ...restSpec } = this.baseSpawnSpec;
    const realChild = this.spawnReal({
      ...restSpec,
      stdio: { stdin: "pipe", stdout: "pipe", stderr: "pipe" },
      graceMs: this.graceMs,
    });

    if (!realChild.stdin || !realChild.stdout) {
      realChild.terminate();
      throw new Error("dsh-together-keepalive: codex app-server subprocess did not expose stdio");
    }

    this.realChild = realChild;
    this.alive = true;
    this.upstreamNextId = 0;
    this.pendingUpstream.clear();

    realChild.stderr?.on("data", (chunk) => {
      this.activeTurn?.virtualChild._pushStderr(chunk);
    });

    const reader = new LineJsonRpcReader(realChild.stdout, {
      requireJsonRpc2: false,
      onMessage: (msg) => this._onUpstreamMessage(msg),
      onError: (error) => this._onRealProcessBroken(realChild, error),
      onEnd: () => this._onRealProcessBroken(realChild, new Error("codex app-server stdout closed")),
    });
    this.upstreamReader = reader;

    void realChild.done.then(
      () => this._onRealProcessBroken(realChild, new Error("codex app-server exited")),
      (error) =>
        this._onRealProcessBroken(
          realChild,
          error instanceof Error ? error : new Error("codex app-server failed"),
        ),
    );
  }

  async _stopRealProcessOnly() {
    const child = this.realChild;
    const reader = this.upstreamReader;

    this.realChild = undefined;
    this.upstreamReader = undefined;
    this.alive = false;

    reader?.close();
    const err = new Error("codex app-server stopped");
    for (const waiter of this.pendingUpstream.values()) {
      waiter.reject(err);
    }
    this.pendingUpstream.clear();

    if (child) {
      try {
        child.stdin?.end();
      } catch {}
      child.terminate();
      await child.waitForExit().catch(() => {});
    }
  }

  async _respawnFreshRealProcess() {
    await this._stopRealProcessOnly();
    this.cachedInitParams = undefined;
    this.cachedInitResult = undefined;
    this.readyMcpServers.clear();
    this.activeThreadId = undefined;
    this.activeThreadSignature = undefined;
    this.cachedThreadResponse = undefined;
    this._startRealProcess();
  }

  _onRealProcessBroken(child, error) {
    if (this.realChild !== child) return;
    this.alive = false;
    this.upstreamReader?.close();
    for (const waiter of this.pendingUpstream.values()) {
      waiter.reject(error);
    }
    this.pendingUpstream.clear();

    if (this.activeTurn) {
      this.activeTurn.dirty = true;
      this.activeTurn.virtualChild._finish({ exitCode: 1, signal: null });
    }

    if (!this.closed) {
      for (const cb of this.exitCallbacks) {
        try {
          cb(error);
        } catch {}
      }
    }
  }

  _sendUpstreamRequest(method, params) {
    return new Promise((resolve, reject) => {
      if (!this.alive || !this.realChild?.stdin) {
        reject(new Error("codex app-server is not alive"));
        return;
      }
      const id = ++this.upstreamNextId;
      this.pendingUpstream.set(id, { resolve, reject });
      try {
        const ok = writeJsonRpc(this.realChild.stdin, {
          jsonrpc: "2.0",
          id,
          method,
          ...(params === undefined ? {} : { params }),
        });
        if (!ok) {
          this.pendingUpstream.delete(id);
          reject(new Error("codex app-server stdin is closed"));
        }
      } catch (error) {
        this.pendingUpstream.delete(id);
        reject(error);
      }
    });
  }

  _sendUpstreamRaw(message) {
    if (!this.alive || !this.realChild?.stdin) return false;
    try {
      return writeJsonRpc(this.realChild.stdin, message);
    } catch {
      return false;
    }
  }

  _onUpstreamMessage(msg) {
    // 1. Response to client->server request
    if (isRpcResponse(msg)) {
      const waiter = this.pendingUpstream.get(msg.id);
      if (!waiter) return;
      this.pendingUpstream.delete(msg.id);
      if ("error" in msg) {
        waiter.resolve({ __rpcError: msg.error });
      } else {
        waiter.resolve({ __rpcResult: msg.result });
      }
      return;
    }

    // 2. Server->client notification
    if (isRpcNotification(msg)) {
      if (
        msg.method === "mcpServer/startupStatus/updated" &&
        typeof msg.params?.name === "string" &&
        msg.params?.status === "ready"
      ) {
        this.readyMcpServers.add(msg.params.name);
      }

      if (msg.method === "turn/completed" && this.activeTurn && !this.activeTurn.detached) {
        const turnObj = msg.params?.turn;
        const completedId = typeof turnObj?.id === "string" ? turnObj.id : undefined;
        if (
          this.activeTurn.activeTurnId === undefined ||
          completedId === undefined ||
          completedId === this.activeTurn.activeTurnId
        ) {
          this.activeTurn.sawTurnCompleted = true;
          this.activeTurn.lastTurnStatus = typeof turnObj?.status === "string" ? turnObj.status : undefined;
        }
      }

      if (this.activeTurn && !this.activeTurn.detached) {
        writeJsonRpc(this.activeTurn.virtualChild.stdout, msg);
      }
      return;
    }

    // 3. Server->client request (approvals, requestUserInput, elicitation, dynamic tool call)
    if (isRpcRequest(msg)) {
      if (this.activeTurn && !this.activeTurn.detached) {
        writeJsonRpc(this.activeTurn.virtualChild.stdout, msg);
      } else {
        // Decline stray server requests arriving while idle so app-server never blocks.
        if (msg.method === "mcpServer/elicitation/request") {
          this._sendUpstreamRaw({
            jsonrpc: "2.0",
            id: msg.id,
            result: { action: "decline", content: null, _meta: null },
          });
        } else if (msg.method.endsWith("/requestApproval")) {
          this._sendUpstreamRaw({
            jsonrpc: "2.0",
            id: msg.id,
            result: { decision: "decline" },
          });
        } else {
          this._sendUpstreamRaw({
            jsonrpc: "2.0",
            id: msg.id,
            error: { code: -32601, message: "Client idle" },
          });
        }
      }
    }
  }

  _replayReadyMcpServers(virtualChild) {
    if (virtualChild._isSettled()) return;
    for (const name of this.readyMcpServers) {
      writeJsonRpc(virtualChild.stdout, {
        jsonrpc: "2.0",
        method: "mcpServer/startupStatus/updated",
        params: { name, status: "ready" },
      });
    }
  }

  attachTurn({ request, onReleased }) {
    if (this.activeTurn) {
      throw new Error("dsh-together-keepalive: codex driver already has an active turn");
    }

    const turn = {
      request,
      detached: false,
      dirty: false,
      reusedAtStart: this.cachedInitResult !== undefined,
      warmInitReplied: false,
      replayedMcpReady: false,
      turnStarted: false,
      activeTurnId: undefined,
      sawTurnCompleted: false,
      lastTurnStatus: undefined,
      inFlightRequestCount: 0,
      virtualChild: undefined,
      clientReader: undefined,
      queue: Promise.resolve(),
    };

    const virtualChild = createVirtualChild({
      onTerminate: async () => {
        if (turn.detached) return { exitCode: 0, signal: null };
        turn.detached = true;
        turn.clientReader?.close();
        if (this.activeTurn === turn) {
          this.activeTurn = undefined;
        }

        const clean =
          !turn.dirty &&
          !request.signal?.aborted &&
          turn.turnStarted &&
          turn.sawTurnCompleted &&
          turn.lastTurnStatus === "completed" &&
          turn.inFlightRequestCount === 0 &&
          this.isAlive();

        const reason = clean
          ? "clean"
          : request.signal?.aborted
            ? "turn-aborted"
            : !turn.turnStarted
              ? "no-turn-started"
              : !turn.sawTurnCompleted
                ? "turn-incomplete"
                : turn.lastTurnStatus !== "completed"
                  ? `turn-status-${String(turn.lastTurnStatus)}`
                  : !this.isAlive()
                    ? "process-dead"
                    : "turn-dirty";

        await onReleased?.({ clean, reason });
        return { exitCode: clean ? 0 : 1, signal: null };
      },
    });

    turn.virtualChild = virtualChild;
    this.activeTurn = turn;

    const replyToClient = (localId, outcome, jsonrpc = "2.0") => {
      if (turn.detached || virtualChild._isSettled()) return;
      if ("__rpcError" in outcome) {
        writeJsonRpc(virtualChild.stdout, { jsonrpc, id: localId, error: outcome.__rpcError });
      } else {
        writeJsonRpc(virtualChild.stdout, { jsonrpc, id: localId, result: outcome.__rpcResult });
      }
    };

    const handleClientMessage = async (msg) => {
      if (turn.detached) return;

      // Client response answering a server->client approval/question request
      if (isRpcResponse(msg)) {
        this._sendUpstreamRaw(msg);
        return;
      }

      // Client notification (notably `initialized`)
      if (isRpcNotification(msg)) {
        if (msg.method === "initialized" && turn.warmInitReplied) {
          // Swallow duplicate `initialized` and immediately replay ready MCP statuses so
          // CodexAppServerProtocol.waitForMcpReady("dsh_federated", 10000) resolves in 0ms!
          if (!turn.replayedMcpReady) {
            turn.replayedMcpReady = true;
            this._replayReadyMcpServers(virtualChild);
          }
          return;
        }
        this._sendUpstreamRaw(msg);
        return;
      }

      if (!isRpcRequest(msg)) return;

      const { id: localId, method, params } = msg;
      const rpcVer = msg.jsonrpc ?? "2.0";
      turn.inFlightRequestCount += 1;

      try {
        // 1. initialize
        if (method === "initialize") {
          if (this.cachedInitResult !== undefined) {
            turn.warmInitReplied = true;
            replyToClient(localId, { __rpcResult: cloneJson(this.cachedInitResult) }, rpcVer);
            return;
          }
          const outcome = await this._sendUpstreamRequest(method, params);
          if ("__rpcResult" in outcome) {
            this.cachedInitParams = cloneJson(params);
            this.cachedInitResult = cloneJson(outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome, rpcVer);
          return;
        }

        // 2. thread/start
        if (method === "thread/start") {
          const outcome = await this._sendUpstreamRequest(method, params);
          if ("__rpcResult" in outcome && isPlainObject(outcome.__rpcResult?.thread)) {
            this.activeThreadId = outcome.__rpcResult.thread.id;
            this.activeThreadSignature = threadResumeSignature(params);
            this.cachedThreadResponse = cloneJson(outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome, rpcVer);
          return;
        }

        // 3. thread/resume
        if (method === "thread/resume") {
          if (turn.warmInitReplied && !turn.replayedMcpReady) {
            turn.replayedMcpReady = true;
            this._replayReadyMcpServers(virtualChild);
          }
          const targetThreadId = params?.threadId;
          const nextSig = threadResumeSignature(params);

          // Exact warm hit: thread already open in memory with identical thread-level parameters.
          // (Per-turn knobs like sandboxPolicy / approvalPolicy / effort / collaborationMode
          // are always sent fresh on `turn/start`.)
          if (
            typeof targetThreadId === "string" &&
            targetThreadId === this.activeThreadId &&
            nextSig === this.activeThreadSignature &&
            this.cachedThreadResponse !== undefined
          ) {
            replyToClient(localId, { __rpcResult: cloneJson(this.cachedThreadResponse) }, rpcVer);
            return;
          }

          // Warm process hit with changed model / developerInstructions / cwd (e.g. hot-switch model):
          // Try forwarding `thread/resume` on the warm server; if rejected (non-active-writer),
          // transparently respawn a fresh `codex app-server` and retry once before any turn begins!
          let outcome = await this._sendUpstreamRequest(method, params);
          if (
            "__rpcError" in outcome &&
            turn.reusedAtStart &&
            !turn.turnStarted &&
            !request.signal?.aborted &&
            !isActiveWriterError(outcome.__rpcError)
          ) {
            const savedInitParams = this.cachedInitParams;
            this.logger?.warn?.(
              "dsh-together-keepalive: codex warm thread/resume failed (%s); falling back to clean respawn",
              outcome.__rpcError?.message ?? "unknown",
            );
            try {
              await this._respawnFreshRealProcess();
              const initOutcome = await this._sendUpstreamRequest("initialize", savedInitParams);
              if ("__rpcResult" in initOutcome) {
                this.cachedInitParams = savedInitParams;
                this.cachedInitResult = cloneJson(initOutcome.__rpcResult);
                this._sendUpstreamRaw({ jsonrpc: "2.0", method: "initialized" });
                outcome = await this._sendUpstreamRequest(method, params);
              }
            } catch {
              // Keep original outcome and mark dirty below.
            }
          }

          if ("__rpcResult" in outcome && isPlainObject(outcome.__rpcResult?.thread)) {
            this.activeThreadId = outcome.__rpcResult.thread.id;
            this.activeThreadSignature = nextSig;
            this.cachedThreadResponse = cloneJson(outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome, rpcVer);
          return;
        }

        // 4. turn/start
        if (method === "turn/start") {
          turn.turnStarted = true;
          turn.sawTurnCompleted = false;
          turn.lastTurnStatus = undefined;
          const outcome = await this._sendUpstreamRequest(method, params);
          if ("__rpcResult" in outcome) {
            const tid = outcome.__rpcResult?.turn?.id;
            if (typeof tid === "string") turn.activeTurnId = tid;
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome, rpcVer);
          return;
        }

        // 5. turn/interrupt marks the turn dirty so the process is cleanly recycled after abort
        if (method === "turn/interrupt") {
          turn.dirty = true;
          const outcome = await this._sendUpstreamRequest(method, params);
          replyToClient(localId, outcome, rpcVer);
          return;
        }

        // 6. All other requests (turn/steer, thread/turns/list, thread/revert, etc.)
        const outcome = await this._sendUpstreamRequest(method, params);
        replyToClient(localId, outcome, rpcVer);
      } catch (error) {
        turn.dirty = true;
        replyToClient(
          localId,
          { __rpcError: { code: -32603, message: error instanceof Error ? error.message : String(error) } },
          rpcVer,
        );
      } finally {
        turn.inFlightRequestCount -= 1;
      }
    };

    turn.clientReader = new LineJsonRpcReader(virtualChild.stdin, {
      requireJsonRpc2: false,
      onMessage: (msg) => {
        // Keep approvals, turn/steer, turn/interrupt, and thread/turns/list unblocked during an active turn!
        if (
          isRpcResponse(msg) ||
          (isRpcRequest(msg) &&
            (msg.method === "turn/steer" ||
              msg.method === "turn/interrupt" ||
              msg.method === "thread/turns/list"))
        ) {
          void handleClientMessage(msg);
          return;
        }
        turn.queue = turn.queue.then(() => handleClientMessage(msg)).catch(() => {});
      },
      onError: () => {
        turn.dirty = true;
      },
    });

    return virtualChild;
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    if (this.activeTurn) {
      this.activeTurn.dirty = true;
      this.activeTurn.virtualChild._finish({ exitCode: 1, signal: null });
      this.activeTurn = undefined;
    }
    await this._stopRealProcessOnly();
  }
}

/**
 * Create a handler for `CodexManagedProvider`'s `ctx.subprocess.spawn` calls during `runTurn`.
 */
export function createCodexSpawnInterceptor({ pool, cfg, logger }) {
  const versionCache = new Map();

  return function handleCodexSpawn({ provider, spawnReal, spec, turnContext }) {
    const argv = Array.isArray(spec?.argv) ? spec.argv : [];

    // 1. Lightweight cache for `codex --version` probes called at the start of every `system` turn.
    if (cfg.cacheCodexVersion && argv.at(-1) === "--version") {
      const key = versionCacheKey(argv);
      const cached = key !== undefined ? versionCache.get(key) : undefined;
      if (cached !== undefined && Date.now() - cached.at < VERSION_CACHE_TTL_MS) {
        return createSyntheticVersionChild(cached.text);
      }
      const realChild = spawnReal(spec);
      if (key !== undefined) {
        void realChild.done
          .then((outcome) => {
            if (outcome?.exitCode === 0) {
              const text = realChild.collected?.stdout?.readFrom?.(0)?.text;
              if (typeof text === "string" && text.trim() !== "") {
                versionCache.set(key, { text, at: Date.now() });
              }
            }
          })
          .catch(() => {});
      }
      return realChild;
    }

    // Only pool `app-server` spawns.
    if (!argv.includes("app-server")) {
      return spawnReal(spec);
    }

    const { request } = turnContext;
    turnContext.mainSpawnCount = (turnContext.mainSpawnCount ?? 0) + 1;

    // 2. Bypass pool for reconnect attempts (2nd spawn in same turn) or history rewrites (`replacesTurnId`).
    if (turnContext.mainSpawnCount > 1 || request.replacesTurnId !== undefined) {
      if (request.replacesTurnId !== undefined) {
        // Ensure no stale pooled server holds an active writer lock on this thread before reverting.
        void pool.closeSession("codex", request.dshSessionId, "replaces-turn").catch(() => {});
      }
      return spawnReal(spec);
    }

    const sharedTools = readSharedToolsSignature({
      request,
      codexArgv: argv,
      enabled: cfg.restartOnSharedToolsChange,
    });
    const fingerprint = canonicalJson({
      harness: "codex",
      argv,
      cwd: spec.cwd ?? request.cwd,
      env: spec.env ?? null,
      sharedTools,
    });

    const graceMs = spec.graceMs ?? provider.config?.disposeGraceMs ?? 2000;
    const sessionId = request.dshSessionId;

    // Fast synchronous warm-hit check.
    const existing = pool.get("codex", sessionId);
    if (
      existing !== undefined &&
      !existing.busy &&
      !existing.closed &&
      existing.driver.isAlive() &&
      existing.fingerprint === fingerprint
    ) {
      pool._clearIdleTimer(existing);
      existing.busy = true;
      existing.turnCount += 1;
      existing.reusedTurns += 1;
      existing.lastUsedAt = Date.now();
      turnContext.poolEntry = existing;
      logger?.info?.(
        "dsh-together-keepalive: reusing warm codex app-server for session %s (turn #%d)",
        String(sessionId),
        existing.turnCount,
      );
      return existing.driver.attachTurn({
        request,
        onReleased: ({ clean, reason }) => pool.release(existing, { clean, reason }),
      });
    }

    // Cold start or fingerprint mismatch: queue stdin writes until pool.acquire resolves.
    let innerChild;
    let terminatedEarly = false;
    let readyError;

    const readyPromise = pool
      .acquire({
        harness: "codex",
        sessionId,
        fingerprint,
        create: async () =>
          new CodexSessionDriver({
            spawnReal,
            spawnSpec: spec,
            graceMs,
            cfg,
            logger,
          }),
      })
      .then(({ entry }) => {
        turnContext.poolEntry = entry;
        if (terminatedEarly) {
          return pool.release(entry, { clean: false, reason: "aborted-before-ready" }).then(() => undefined);
        }
        innerChild = entry.driver.attachTurn({
          request,
          onReleased: ({ clean, reason }) => pool.release(entry, { clean, reason }),
        });
        return innerChild;
      })
      .catch((error) => {
        readyError = error;
        return undefined;
      });

    const outerChild = createVirtualChild({
      onTerminate: async () => {
        terminatedEarly = true;
        const child = await readyPromise;
        if (child) {
          child.terminate();
          await child.waitForExit();
          return await child.done;
        }
        return { exitCode: 1, signal: null };
      },
    });

    const bufferedWrites = [];
    let stdinEnded = false;
    outerChild.stdin.on("data", (chunk) => {
      if (innerChild) {
        innerChild.stdin.write(chunk);
      } else {
        bufferedWrites.push(chunk);
      }
    });
    outerChild.stdin.on("end", () => {
      stdinEnded = true;
      if (innerChild) innerChild.stdin.end();
    });

    void readyPromise.then((child) => {
      if (!child) {
        if (readyError) {
          outerChild._pushStderr(`${readyError instanceof Error ? readyError.message : String(readyError)}\n`);
        }
        outerChild._finish({ exitCode: 1, signal: null });
        return;
      }
      child.stdout.on("data", (chunk) => {
        if (!outerChild.stdout.destroyed && !outerChild.stdout.writableEnded) {
          outerChild.stdout.write(chunk);
        }
      });
      child.stdout.on("end", () => {
        if (!outerChild._isSettled()) outerChild.stdout.end();
      });
      child.stderr.on("data", (chunk) => outerChild._pushStderr(chunk));
      void child.done.then((outcome) => outerChild._finish(outcome));

      for (const chunk of bufferedWrites.splice(0)) {
        child.stdin.write(chunk);
      }
      if (stdinEnded) child.stdin.end();
    });

    return outerChild;
  };
}
