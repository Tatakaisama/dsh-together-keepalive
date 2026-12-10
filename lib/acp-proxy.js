import {
  LineJsonRpcReader,
  canonicalJson,
  isPlainObject,
  isRpcNotification,
  isRpcRequest,
  isRpcResponse,
  writeJsonRpc,
} from "./jsonrpc.js";
import { createNoopBridgeChild, createVirtualChild } from "./virtual-child.js";
import { extractAcpRulesSpec } from "./native-rules.js";
import { openPersistentCopilotMcpHttp } from "./copilot-mcp-http.js";
import { readSharedToolsSignature } from "./shared-tools.js";

function cloneJson(value) {
  return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
}

function mergeOpenedState(previous, method, params, response) {
  const base = isPlainObject(previous) ? cloneJson(previous) : {};
  const next = isPlainObject(response) ? cloneJson(response) : {};

  if (Array.isArray(next.configOptions)) {
    base.configOptions = next.configOptions;
  }
  if (isPlainObject(next.models)) {
    base.models = next.models;
  }
  if (isPlainObject(next.modes)) {
    base.modes = next.modes;
  }
  if (typeof next.sessionId === "string" && next.sessionId !== "") {
    base.sessionId = next.sessionId;
  }

  // Keep legacy currentModelId / currentModeId / configOption.currentValue synchronized
  // even when a CLI returns an empty {} acknowledgement for set_model / set_mode.
  if (method === "session/set_model" && typeof params?.modelId === "string") {
    if (isPlainObject(base.models)) {
      base.models.currentModelId = params.modelId;
    }
  } else if (method === "session/set_mode" && typeof params?.modeId === "string") {
    if (isPlainObject(base.modes)) {
      base.modes.currentModeId = params.modeId;
    }
  } else if (
    method === "session/set_config_option" &&
    !Array.isArray(next.configOptions) &&
    Array.isArray(base.configOptions) &&
    typeof params?.configId === "string"
  ) {
    for (const option of base.configOptions) {
      if (isPlainObject(option) && option.id === params.configId) {
        option.currentValue = params.value;
      }
    }
  }

  return base;
}

function mcpSignatureForSession({ request, mcpServers, copilotLaunches, restartOnSharedToolsChange }) {
  const sharedSig = readSharedToolsSignature({
    request,
    mcpServers,
    enabled: restartOnSharedToolsChange,
  });
  if (Array.isArray(copilotLaunches) && copilotLaunches.length > 0) {
    return canonicalJson({
      copilotLaunches: copilotLaunches.map((item) => ({
        command: item.command,
        args: item.args,
        env: item.env ?? null,
      })),
      sharedTools: sharedSig,
    });
  }
  if (Array.isArray(mcpServers)) {
    return canonicalJson({
      mcpServers: stripEphemeralHttpMcpDetails(mcpServers),
      sharedTools: sharedSig,
    });
  }
  return canonicalJson({
    federatedMcp: request?.federatedMcp ?? null,
    remoteMcp: request?.remoteMcp ?? null,
    sharedTools: sharedSig,
  });
}

function stripEphemeralHttpMcpDetails(mcpServers) {
  if (!Array.isArray(mcpServers)) return [];
  return mcpServers.map((entry) => {
    if (isPlainObject(entry) && entry.type === "http") {
      return { type: "http", name: entry.name };
    }
    return entry;
  });
}

/**
 * Persistent driver for one ACP CLI child process (antigravity/agy, opencode, cursor, grok, copilot).
 *
 * Maintains a single live CLI process + pool-owned nativeRules dir + Copilot HTTP MCP bridges,
 * multiplexing sequential virtual turns from `AcpManagedProvider.runTurn()`.
 */
export class AcpSessionDriver {
  constructor({ productId, spawnReal, spawnSpec, rulesSpec, graceMs = 2000, cfg, logger }) {
    this.productId = productId;
    this.spawnReal = spawnReal;
    this.baseSpawnSpec = spawnSpec;
    this.rulesSpec = rulesSpec;
    this.graceMs = graceMs;
    this.cfg = cfg;
    this.logger = logger;

    this.alive = false;
    this.closed = false;
    this.realChild = undefined;
    this.rulesCleanup = undefined;
    this.upstreamReader = undefined;
    this.upstreamNextId = 0;
    this.pendingUpstream = new Map();
    this.exitCallbacks = [];

    // Cached protocol state across warm turns
    this.cachedInitParams = undefined;
    this.cachedInitParamsKey = undefined;
    this.cachedInitResult = undefined;
    this.activeSessionId = undefined;
    this.cachedCwd = undefined;
    this.cachedMcpSignature = undefined;
    this.cachedSessionMcpServers = undefined;
    this.cachedSystemPromptKey = undefined;
    this.cachedSystemPrompt = undefined;
    this.cachedOpened = undefined;

    // Copilot persistent HTTP MCP bridges owned by this pooled process
    this.copilotBridges = [];

    // Currently attached virtual turn
    this.activeTurn = undefined;

    this._startRealProcess();
  }

  isAlive() {
    return !this.closed && this.alive && this.copilotBridges.every((bridge) => bridge.alive());
  }

  describe() {
    const sid = this.activeSessionId ? `session=${this.activeSessionId.slice(0, 12)}` : "uninitialized";
    return `${this.productId} (${sid})`;
  }

  onUnexpectedExit(cb) {
    this.exitCallbacks.push(cb);
  }

  _startRealProcess() {
    const materialized = this.rulesSpec.materialize();
    this.rulesCleanup = materialized.cleanup;

    const realChild = this.spawnReal({
      ...this.baseSpawnSpec,
      argv: materialized.argv,
      env: materialized.env,
      stdio: { stdin: "pipe", stdout: "pipe", stderr: "pipe" },
      graceMs: this.graceMs,
      signal: undefined,
    });

    if (!realChild.stdin || !realChild.stdout) {
      realChild.terminate();
      void materialized.cleanup();
      throw new Error(`dsh-together-keepalive: ACP ${this.productId} subprocess did not expose stdio`);
    }

    this.realChild = realChild;
    this.alive = true;
    this.upstreamNextId = 0;
    this.pendingUpstream.clear();

    realChild.stderr?.on("data", (chunk) => {
      this.activeTurn?.virtualChild._pushStderr(chunk);
    });

    const reader = new LineJsonRpcReader(realChild.stdout, {
      requireJsonRpc2: true,
      onMessage: (msg) => this._onUpstreamMessage(msg),
      onError: (error) => this._onRealProcessBroken(realChild, error),
      onEnd: () => this._onRealProcessBroken(realChild, new Error(`ACP ${this.productId} stdout closed`)),
    });
    this.upstreamReader = reader;

    void realChild.done.then(
      () => this._onRealProcessBroken(realChild, new Error(`ACP ${this.productId} process exited`)),
      (error) => this._onRealProcessBroken(realChild, error instanceof Error ? error : new Error(`ACP ${this.productId} process failed`)),
    );
  }

  async _stopRealProcessOnly() {
    const child = this.realChild;
    const reader = this.upstreamReader;
    const rulesCleanup = this.rulesCleanup;

    this.realChild = undefined;
    this.upstreamReader = undefined;
    this.rulesCleanup = undefined;
    this.alive = false;

    reader?.close();
    const err = new Error(`ACP ${this.productId} process stopped`);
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
    if (rulesCleanup) {
      await rulesCleanup();
    }
  }

  async _closeCopilotBridges() {
    const bridges = this.copilotBridges;
    this.copilotBridges = [];
    await Promise.allSettled(bridges.map((bridge) => bridge.close()));
  }

  async _respawnFreshRealProcess() {
    await this._stopRealProcessOnly();
    await this._closeCopilotBridges();
    this.cachedInitParams = undefined;
    this.cachedInitParamsKey = undefined;
    this.cachedInitResult = undefined;
    this.activeSessionId = undefined;
    this.cachedCwd = undefined;
    this.cachedMcpSignature = undefined;
    this.cachedSessionMcpServers = undefined;
    this.cachedSystemPromptKey = undefined;
    this.cachedSystemPrompt = undefined;
    this.cachedOpened = undefined;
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
        reject(new Error(`ACP ${this.productId} process is not alive`));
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
          reject(new Error(`ACP ${this.productId} stdin is closed`));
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
    // 1. Response to one of our client->server requests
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

    // 2. Server->client request (e.g. session/request_permission, elicitation/create)
    if (isRpcRequest(msg)) {
      if (this.activeTurn && !this.activeTurn.detached) {
        writeJsonRpc(this.activeTurn.virtualChild.stdout, msg);
      } else {
        // Safely decline stray server requests arriving while idle so the CLI never deadlocks.
        if (msg.method === "session/request_permission") {
          this._sendUpstreamRaw({ jsonrpc: "2.0", id: msg.id, result: { outcome: { outcome: "cancelled" } } });
        } else if (msg.method === "elicitation/create") {
          this._sendUpstreamRaw({ jsonrpc: "2.0", id: msg.id, result: { action: "cancel" } });
        } else {
          this._sendUpstreamRaw({
            jsonrpc: "2.0",
            id: msg.id,
            error: { code: -32601, message: "Client idle" },
          });
        }
      }
      return;
    }

    // 3. Server->client notification (e.g. session/update)
    if (isRpcNotification(msg)) {
      if (this.activeTurn && !this.activeTurn.detached) {
        writeJsonRpc(this.activeTurn.virtualChild.stdout, msg);
      }
    }
  }

  async _prepareSessionMcpServers(rawMcpServers, request, cwd, copilotLaunches) {
    if (!Array.isArray(rawMcpServers)) return [];
    if (this.productId !== "copilot") return rawMcpServers;

    const hasHttp = rawMcpServers.some((entry) => isPlainObject(entry) && entry.type === "http");
    if (!hasHttp) return rawMcpServers;

    await this._closeCopilotBridges();
    const rewritten = [];
    const launchesByName = new Map([
      ["dsh-federated", request?.federatedMcp],
      ["dsh-remote", request?.remoteMcp],
    ]);
    let httpIdx = 0;

    for (const entry of rawMcpServers) {
      if (isPlainObject(entry) && entry.type === "http") {
        // Prefer the exact post-trim launch captured from openAcpMcpHttp's spawn(spec).
        const launch = copilotLaunches?.[httpIdx] ?? launchesByName.get(entry.name);
        httpIdx += 1;
        if (launch) {
          const bridge = await openPersistentCopilotMcpHttp({
            spawnReal: this.spawnReal,
            name: entry.name,
            launch,
            cwd,
            graceMs: this.graceMs,
          });
          this.copilotBridges.push(bridge);
          rewritten.push(bridge.entry);
          continue;
        }
      }
      rewritten.push(entry);
    }
    return rewritten;
  }

  /**
   * Attach a new virtual turn to this persistent ACP driver.
   */
  attachTurn({ request, turnContext, onReleased }) {
    if (this.activeTurn) {
      throw new Error(`dsh-together-keepalive: ACP ${this.productId} driver already has an active turn`);
    }

    const turn = {
      request,
      detached: false,
      dirty: false,
      reusedAtStart: this.cachedInitResult !== undefined,
      turnStartedPrompt: false,
      inFlightPromptCount: 0,
      inFlightRequestCount: 0,
      sawPromptResponse: false,
      lastPromptStopReason: undefined,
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
          turn.sawPromptResponse &&
          turn.lastPromptStopReason !== "cancelled" &&
          turn.inFlightPromptCount === 0 &&
          turn.inFlightRequestCount === 0 &&
          this.isAlive();

        const reason = clean
          ? "clean"
          : request.signal?.aborted
            ? "turn-aborted"
            : turn.lastPromptStopReason === "cancelled"
              ? "turn-cancelled"
              : turn.inFlightPromptCount > 0 || turn.inFlightRequestCount > 0
                ? "in-flight-unfinished"
                : !this.isAlive()
                  ? "process-dead"
                  : "turn-dirty";

        await onReleased?.({ clean, reason });
        return { exitCode: clean ? 0 : 1, signal: null };
      },
    });

    turn.virtualChild = virtualChild;
    this.activeTurn = turn;

    const replyToClient = (localId, outcome) => {
      if (turn.detached || virtualChild._isSettled()) return;
      if ("__rpcError" in outcome) {
        writeJsonRpc(virtualChild.stdout, { jsonrpc: "2.0", id: localId, error: outcome.__rpcError });
      } else {
        writeJsonRpc(virtualChild.stdout, { jsonrpc: "2.0", id: localId, result: outcome.__rpcResult });
      }
    };

    const handleClientMessage = async (msg) => {
      if (turn.detached) return;

      // Client response to a server->client request (permission / elicitation)
      if (isRpcResponse(msg)) {
        this._sendUpstreamRaw(msg);
        return;
      }

      // Client notification (e.g. session/cancel)
      if (isRpcNotification(msg)) {
        this._sendUpstreamRaw(msg);
        return;
      }

      if (!isRpcRequest(msg)) return;

      const { id: localId, method, params } = msg;
      turn.inFlightRequestCount += 1;

      try {
        // 1. initialize
        if (method === "initialize") {
          const paramsKey = canonicalJson(params ?? {});
          if (this.cachedInitResult !== undefined && this.cachedInitParamsKey === paramsKey) {
            const reply = cloneJson(this.cachedInitResult);
            // If this warm process already holds the requested session in memory, allow
            // AcpManagedProvider to issue session/load even if the CLI didn't advertise disk loadSession.
            const targetSid = request?.binding?.nativeSessionId;
            if (
              typeof targetSid === "string" &&
              targetSid === this.activeSessionId &&
              isPlainObject(reply)
            ) {
              const caps = isPlainObject(reply.agentCapabilities) ? reply.agentCapabilities : {};
              const hasNativeResume =
                caps.loadSession === true || isPlainObject(caps.sessionCapabilities?.resume);
              if (!hasNativeResume) {
                reply.agentCapabilities = { ...caps, loadSession: true };
              }
            }
            replyToClient(localId, { __rpcResult: reply });
            return;
          }

          if (this.cachedInitResult !== undefined && this.cachedInitParamsKey !== paramsKey) {
            // Initialize capabilities changed (e.g., Cursor parameterizedModelPicker toggled during hot-switch).
            this.logger?.info?.(
              "dsh-together-keepalive: ACP %s initialize capabilities changed; respawning fresh process",
              this.productId,
            );
            await this._respawnFreshRealProcess();
          }

          const outcome = await this._sendUpstreamRequest(method, params);
          if ("__rpcResult" in outcome) {
            this.cachedInitParams = cloneJson(params);
            this.cachedInitParamsKey = paramsKey;
            this.cachedInitResult = cloneJson(outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome);
          return;
        }

        // 2. session/new
        if (method === "session/new") {
          const cwd = params?.cwd ?? request?.cwd;
          const copilotLaunches = turnContext?.copilotMcpLaunches;
          const rewrittenMcp = await this._prepareSessionMcpServers(params?.mcpServers, request, cwd, copilotLaunches);
          const forwardParams = { ...(params ?? {}), mcpServers: rewrittenMcp };
          const outcome = await this._sendUpstreamRequest(method, forwardParams);
          if ("__rpcResult" in outcome && isPlainObject(outcome.__rpcResult)) {
            this.activeSessionId = outcome.__rpcResult.sessionId;
            this.cachedCwd = cwd;
            this.cachedMcpSignature = mcpSignatureForSession({
              request,
              mcpServers: params?.mcpServers,
              copilotLaunches,
              restartOnSharedToolsChange: this.cfg.restartOnSharedToolsChange,
            });
            this.cachedSessionMcpServers = cloneJson(rewrittenMcp);
            this.cachedSystemPrompt = cloneJson(params?.systemPrompt);
            this.cachedSystemPromptKey = canonicalJson(params?.systemPrompt ?? null);
            this.cachedOpened = cloneJson(outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome);
          return;
        }

        // 3. session/load or session/resume
        if (method === "session/load" || method === "session/resume") {
          const targetSid = params?.sessionId;
          const cwd = params?.cwd ?? request?.cwd;
          const copilotLaunches = turnContext?.copilotMcpLaunches;
          const nextMcpSig = mcpSignatureForSession({
            request,
            mcpServers: params?.mcpServers,
            copilotLaunches,
            restartOnSharedToolsChange: this.cfg.restartOnSharedToolsChange,
          });
          const nextSystemPromptKey = canonicalJson(params?.systemPrompt ?? null);
          const sameSession =
            typeof targetSid === "string" &&
            targetSid === this.activeSessionId &&
            cwd === this.cachedCwd &&
            nextMcpSig === this.cachedMcpSignature &&
            nextSystemPromptKey === this.cachedSystemPromptKey &&
            this.cachedOpened !== undefined;

          if (sameSession) {
            replyToClient(localId, { __rpcResult: cloneJson(this.cachedOpened) });
            return;
          }

          // If this process already had a session or MCP changed, respawn cleanly so old MCPs don't leak.
          if (this.activeSessionId !== undefined) {
            const savedInitParams = this.cachedInitParams;
            const savedInitParamsKey = this.cachedInitParamsKey;
            await this._respawnFreshRealProcess();
            const initOutcome = await this._sendUpstreamRequest("initialize", savedInitParams);
            if ("__rpcError" in initOutcome) {
              turn.dirty = true;
              replyToClient(localId, initOutcome);
              return;
            }
            this.cachedInitParams = savedInitParams;
            this.cachedInitParamsKey = savedInitParamsKey;
            this.cachedInitResult = cloneJson(initOutcome.__rpcResult);
          }

          const rewrittenMcp = await this._prepareSessionMcpServers(params?.mcpServers, request, cwd, copilotLaunches);
          const forwardParams = { ...(params ?? {}), mcpServers: rewrittenMcp };
          const outcome = await this._sendUpstreamRequest(method, forwardParams);
          if ("__rpcResult" in outcome) {
            this.activeSessionId = targetSid;
            this.cachedCwd = cwd;
            this.cachedMcpSignature = nextMcpSig;
            this.cachedSessionMcpServers = cloneJson(rewrittenMcp);
            this.cachedSystemPrompt = cloneJson(params?.systemPrompt);
            this.cachedSystemPromptKey = nextSystemPromptKey;
            this.cachedOpened = isPlainObject(outcome.__rpcResult)
              ? { sessionId: targetSid, ...cloneJson(outcome.__rpcResult) }
              : { sessionId: targetSid };
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome);
          return;
        }

        // 4. session/set_config_option / session/set_model / session/set_mode (supports hot-switch + self-heal)
        if (
          method === "session/set_config_option" ||
          method === "session/set_model" ||
          method === "session/set_mode"
        ) {
          let outcome = await this._sendUpstreamRequest(method, params);

          // Self-healing fallback: if a warm hot-switch fails before any prompt was sent,
          // transparently respawn a fresh process, replay initialize + session/load, and retry once.
          if (
            "__rpcError" in outcome &&
            turn.reusedAtStart &&
            !turn.turnStartedPrompt &&
            !request.signal?.aborted &&
            this.activeSessionId !== undefined
          ) {
            const canLoad =
              this.cachedInitResult?.agentCapabilities?.loadSession === true ||
              isPlainObject(this.cachedInitResult?.agentCapabilities?.sessionCapabilities?.resume);
            if (canLoad) {
              const loadMethod =
                this.cachedInitResult?.agentCapabilities?.loadSession === true
                  ? "session/load"
                  : "session/resume";
              const savedInitParams = this.cachedInitParams;
              const savedInitParamsKey = this.cachedInitParamsKey;
              const savedSid = this.activeSessionId;
              const savedCwd = this.cachedCwd;
              const savedMcpSig = this.cachedMcpSignature;
              const savedMcpServers = this.cachedSessionMcpServers;
              const savedSystemPrompt = this.cachedSystemPrompt;
              const savedSystemPromptKey = this.cachedSystemPromptKey;

              this.logger?.warn?.(
                "dsh-together-keepalive: ACP %s warm %s failed; falling back to clean respawn",
                this.productId,
                method,
              );

              try {
                await this._respawnFreshRealProcess();
                const initRes = await this._sendUpstreamRequest("initialize", savedInitParams);
                if ("__rpcResult" in initRes) {
                  this.cachedInitParams = savedInitParams;
                  this.cachedInitParamsKey = savedInitParamsKey;
                  this.cachedInitResult = cloneJson(initRes.__rpcResult);

                  const rebuiltMcp = await this._prepareSessionMcpServers(
                    stripEphemeralHttpMcpDetails(savedMcpServers),
                    request,
                    savedCwd,
                    turnContext?.copilotMcpLaunches,
                  );
                  const loadRes = await this._sendUpstreamRequest(loadMethod, {
                    sessionId: savedSid,
                    cwd: savedCwd,
                    mcpServers: rebuiltMcp,
                    ...(savedSystemPrompt === undefined ? {} : { systemPrompt: savedSystemPrompt }),
                  });
                  if ("__rpcResult" in loadRes) {
                    this.activeSessionId = savedSid;
                    this.cachedCwd = savedCwd;
                    this.cachedMcpSignature = savedMcpSig;
                    this.cachedSessionMcpServers = cloneJson(rebuiltMcp);
                    this.cachedSystemPrompt = savedSystemPrompt;
                    this.cachedSystemPromptKey = savedSystemPromptKey;
                    this.cachedOpened = isPlainObject(loadRes.__rpcResult)
                      ? { sessionId: savedSid, ...cloneJson(loadRes.__rpcResult) }
                      : { sessionId: savedSid };
                    outcome = await this._sendUpstreamRequest(method, params);
                  }
                }
              } catch {
                // Keep original outcome and mark dirty below.
              }
            }
          }

          if ("__rpcResult" in outcome) {
            this.cachedOpened = mergeOpenedState(this.cachedOpened, method, params, outcome.__rpcResult);
          } else {
            turn.dirty = true;
          }
          replyToClient(localId, outcome);
          return;
        }

        // 5. session/prompt
        if (method === "session/prompt") {
          turn.turnStartedPrompt = true;
          turn.inFlightPromptCount += 1;
          try {
            const outcome = await this._sendUpstreamRequest(method, params);
            if ("__rpcResult" in outcome) {
              turn.sawPromptResponse = true;
              turn.lastPromptStopReason = outcome.__rpcResult?.stopReason;
            } else {
              turn.dirty = true;
            }
            replyToClient(localId, outcome);
          } finally {
            turn.inFlightPromptCount -= 1;
          }
          return;
        }

        // 6. Any other request: transparent pass-through
        const outcome = await this._sendUpstreamRequest(method, params);
        replyToClient(localId, outcome);
      } catch (error) {
        turn.dirty = true;
        replyToClient(localId, {
          __rpcError: { code: -32603, message: error instanceof Error ? error.message : String(error) },
        });
      } finally {
        turn.inFlightRequestCount -= 1;
      }
    };

    // Note: session/prompt is dispatched without blocking the queue so that mid-turn
    // permission responses and session/cancel notifications flow immediately!
    turn.clientReader = new LineJsonRpcReader(virtualChild.stdin, {
      requireJsonRpc2: true,
      onMessage: (msg) => {
        if (isRpcRequest(msg) && msg.method === "session/prompt") {
          // Wait for any prior setup requests (initialize/load/set_config_option) to settle,
          // then launch session/prompt without blocking subsequent cancel/approval frames.
          void turn.queue.then(() => handleClientMessage(msg));
          return;
        }
        if (isRpcResponse(msg) || isRpcNotification(msg)) {
          // Never queue approvals or session/cancel behind setup/prompt!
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
    await this._closeCopilotBridges();
  }
}

/**
 * Intercept `ctx.subprocess.spawn(spec)` for an ACP provider inside an active `runTurn`.
 */
export function handleAcpSpawn({ pool, provider, spawnReal, spec, turnContext, cfg, logger }) {
  const productId = provider.product?.id ?? provider.info?.id;

  // Copilot's per-turn `openAcpMcpHttp()` calls spawn() AFTER the main ACP process is already spawned.
  // Capture the exact post-trim MCP launch parameters and return a lightweight no-op child so Copilot
  // does not spin up a throwaway `federated-mcp` process on every turn!
  if (productId === "copilot" && turnContext.mainSpawned) {
    turnContext.copilotMcpLaunches ??= [];
    if (Array.isArray(spec.argv) && spec.argv.length > 0) {
      turnContext.copilotMcpLaunches.push({
        command: spec.argv[0],
        args: spec.argv.slice(1),
        env: spec.env,
        cwd: spec.cwd,
      });
    }
    return createNoopBridgeChild();
  }

  turnContext.mainSpawned = true;
  const { request } = turnContext;
  const rulesSpec = extractAcpRulesSpec(productId, spec.argv, spec.env);
  const fingerprint = canonicalJson({
    productId,
    argv: rulesSpec.normalizedArgv,
    cwd: spec.cwd ?? request.cwd,
    env: rulesSpec.normalizedEnv ?? null,
    rulesHash: rulesSpec.rulesHash,
    sharedTools: readSharedToolsSignature({
      request,
      enabled: cfg.restartOnSharedToolsChange,
    }),
  });

  const graceMs = spec.graceMs ?? provider.config?.disposeGraceMs ?? 2000;
  const sessionId = request.dshSessionId;

  // Fast synchronous warm-hit check when an idle, matching entry already exists.
  const existing = pool.get(productId, sessionId);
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
      "dsh-together-keepalive: reusing warm %s process for session %s (turn #%d)",
      productId,
      String(sessionId),
      existing.turnCount,
    );
    return existing.driver.attachTurn({
      request,
      turnContext,
      onReleased: ({ clean, reason }) => pool.release(existing, { clean, reason }),
    });
  }

  // Cold start or fingerprint mismatch: return a synchronous wrapper VirtualChild whose
  // stdin is piped once `pool.acquire(...)` finishes tearing down any stale entry and spawns fresh.
  let innerChild;
  let terminatedEarly = false;
  let readyError;

  const readyPromise = pool
    .acquire({
      harness: productId,
      sessionId,
      fingerprint,
      create: async () =>
        new AcpSessionDriver({
          productId,
          spawnReal,
          spawnSpec: spec,
          rulesSpec,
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
        turnContext,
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

  // Wire outerChild <-> innerChild streams once ready.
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
}
