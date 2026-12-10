import { AsyncLocalStorage } from "node:async_hooks";
import { PersistentProcessPool } from "./lib/pool.js";
import { handleAcpSpawn } from "./lib/acp-proxy.js";
import { createCodexSpawnInterceptor } from "./lib/codex-proxy.js";

export const name = "dsh-together-keepalive";

const DEFAULT_ENABLED_HARNESSES = [
  "antigravity",
  "codex",
  "opencode",
  "cursor",
  "grok",
  "copilot",
];

const ACP_HARNESS_IDS = new Set([
  "antigravity",
  "opencode",
  "cursor",
  "grok",
  "copilot",
]);

function normalizePositiveMs(value, fallback) {
  if (value === 0) return 0;
  if (typeof value === "number" && Number.isFinite(value) && value > 0) {
    return Math.floor(value);
  }
  return fallback;
}

function normalizePositiveInt(value, fallback) {
  if (value === 0) return 0;
  if (typeof value === "number" && Number.isFinite(value) && value >= 1) {
    return Math.floor(value);
  }
  return fallback;
}

function stringList(value, fallback) {
  if (!Array.isArray(value)) return [...fallback];
  return [
    ...new Set(
      value
        .filter((item) => typeof item === "string")
        .map((item) => item.trim().toLowerCase())
        .filter((item) => item !== ""),
    ),
  ];
}

export function resolveConfig(raw = {}) {
  return {
    enabledHarnesses: stringList(raw.enabledHarnesses, DEFAULT_ENABLED_HARNESSES),
    defaultIdleTtlMs: normalizePositiveMs(raw.defaultIdleTtlMs, 15 * 60_000),
    codexIdleTtlMs: normalizePositiveMs(raw.codexIdleTtlMs, 5 * 60_000),
    claudeIdleTtlMs: normalizePositiveMs(raw.claudeIdleTtlMs, 15 * 60_000),
    maxPooledProcesses: normalizePositiveInt(raw.maxPooledProcesses, 4),
    hotSwitchModel: raw.hotSwitchModel !== false,
    restartOnSharedToolsChange: raw.restartOnSharedToolsChange !== false,
    cacheCodexVersion: raw.cacheCodexVersion !== false,
    registerCommand: raw.registerCommand !== false,
  };
}

function tryPatchMethod(target, prop, makeWrapper, logger) {
  if (!target || typeof target[prop] !== "function") return undefined;
  const orig = target[prop];
  const hadOwn = Object.prototype.hasOwnProperty.call(target, prop);
  const desc = hadOwn ? Object.getOwnPropertyDescriptor(target, prop) : undefined;
  if (desc && desc.configurable === false && desc.writable === false) {
    logger?.warn?.("dsh-together-keepalive: property %s is non-writable, skipping patch", prop);
    return undefined;
  }
  const wrapped = makeWrapper(orig);
  target[prop] = wrapped;
  return () => {
    if (target[prop] !== wrapped) return;
    if (hadOwn && desc) {
      Object.defineProperty(target, prop, desc);
    } else {
      delete target[prop];
    }
  };
}

function formatDuration(ms) {
  if (!Number.isFinite(ms) || ms <= 0) return "0s";
  const sec = Math.floor(ms / 1000);
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  const rem = sec % 60;
  return rem === 0 ? `${min}m` : `${min}m${rem}s`;
}

export function apply(ctx, rawConfig = {}) {
  const cfg = resolveConfig(rawConfig);
  const enabledSet = new Set(cfg.enabledHarnesses);
  const turnStorage = new AsyncLocalStorage();
  const selectStorage = new AsyncLocalStorage();

  let activePool;
  let activeRuntime;
  let activeClaudeTimers = new Map();

  const clearClaudeTimer = (sessionKey) => {
    const timer = activeClaudeTimers.get(sessionKey);
    if (timer !== undefined) {
      clearTimeout(timer);
      activeClaudeTimers.delete(sessionKey);
    }
  };

  const clearAllClaudeTimers = () => {
    for (const timer of activeClaudeTimers.values()) clearTimeout(timer);
    activeClaudeTimers.clear();
  };

  const armClaudeIdleTimer = (provider, sessionId, logger) => {
    if (cfg.claudeIdleTtlMs <= 0) return;
    const sessionKey = String(sessionId);
    clearClaudeTimer(sessionKey);
    const timer = setTimeout(() => {
      activeClaudeTimers.delete(sessionKey);
      const owned = provider.sessions instanceof Map ? provider.sessions.get(sessionKey) : undefined;
      if (!owned) return;
      // Never evict an active turn or a session waiting on Claude background subagents/tasks.
      if (owned.runner?.busy || owned.runner?.hasPending) return;
      logger?.info?.(
        "dsh-together-keepalive: closing idle claude session %s after %ds",
        sessionKey,
        Math.round(cfg.claudeIdleTtlMs / 1000),
      );
      void provider.closeSession?.(sessionId)?.catch?.(() => {});
    }, cfg.claudeIdleTtlMs);
    timer.unref?.();
    activeClaudeTimers.set(sessionKey, timer);
  };

  ctx.inject(["federatedHarness"], (innerCtx) => {
    innerCtx.effect(() => {
      const runtime = innerCtx.federatedHarness;
      if (!runtime) return;

      const logger = innerCtx.logger;
      const pool = new PersistentProcessPool({
        defaultIdleTtlMs: cfg.defaultIdleTtlMs,
        codexIdleTtlMs: cfg.codexIdleTtlMs,
        maxPooledProcesses: cfg.maxPooledProcesses,
        logger,
      });

      activePool = pool;
      activeRuntime = runtime;

      const codexSpawnHandler = createCodexSpawnInterceptor({ pool, cfg, logger });
      const restorers = [];
      const wrappedProviders = new WeakSet();

      // 1. Hot-switch model/effort without restarting the same CLI process.
      if (cfg.hotSwitchModel) {
        const restoreSelect = tryPatchMethod(
          runtime,
          "select",
          (origSelect) =>
            async function patchedSelect(agent, harness, mode, ...rest) {
              let preserve;
              try {
                const before = await this.state?.read?.(agent.session);
                const prevHarness = before?.selected?.harness;
                const prevMode = before?.selected?.mode;
                const targetMode = mode ?? prevMode;
                const sameHarness = prevHarness === harness;
                const sameMode = prevMode === targetMode;
                const isKeepaliveTarget =
                  harness === "codex" || ACP_HARNESS_IDS.has(harness);
                if (
                  sameHarness &&
                  sameMode &&
                  isKeepaliveTarget &&
                  enabledSet.has(harness)
                ) {
                  preserve = {
                    harness,
                    sessionId: String(agent.session.id),
                  };
                }
              } catch {
                // Fall back to standard select behavior if state read fails.
              }

              if (!preserve) {
                return await origSelect.call(this, agent, harness, mode, ...rest);
              }
              return await selectStorage.run({ preserve }, () =>
                origSelect.call(this, agent, harness, mode, ...rest),
              );
            },
          logger,
        );
        if (restoreSelect) restorers.push(restoreSelect);
      }

      // 2. Wrap individual managed providers (Codex, ACP, Claude).
      const wrapProvider = (provider) => {
        if (!provider || typeof provider !== "object" || wrappedProviders.has(provider)) return;
        const harnessId = provider.info?.id;
        if (typeof harnessId !== "string" || harnessId === "") return;

        // 2a. Claude Code: already persistent natively; optionally add unified Idle TTL cleanup.
        if (harnessId === "claude") {
          if (cfg.claudeIdleTtlMs <= 0) return;
          wrappedProviders.add(provider);

          const restoreRunTurn = tryPatchMethod(
            provider,
            "runTurn",
            (origRunTurn) =>
              async function patchedClaudeRunTurn(request, ...rest) {
                if (request?.dshSessionId !== undefined) {
                  clearClaudeTimer(String(request.dshSessionId));
                }
                try {
                  return await origRunTurn.call(this, request, ...rest);
                } finally {
                  if (request?.dshSessionId !== undefined) {
                    armClaudeIdleTimer(this, request.dshSessionId, logger);
                  }
                }
              },
            logger,
          );
          if (restoreRunTurn) restorers.push(restoreRunTurn);

          const restoreClose = tryPatchMethod(
            provider,
            "closeSession",
            (origClose) =>
              async function patchedClaudeCloseSession(sessionId, ...rest) {
                clearClaudeTimer(String(sessionId));
                return await origClose.call(this, sessionId, ...rest);
              },
            logger,
          );
          if (restoreClose) restorers.push(restoreClose);

          const restoreDispose = tryPatchMethod(
            provider,
            "dispose",
            (origDispose) =>
              async function patchedClaudeDispose(...rest) {
                clearAllClaudeTimers();
                return await origDispose.call(this, ...rest);
              },
            logger,
          );
          if (restoreDispose) restorers.push(restoreDispose);
          return;
        }

        // 2b. Codex & ACP CLIs (antigravity/agy, opencode, cursor, grok, copilot)
        const isCodex = harnessId === "codex";
        const isAcp = ACP_HARNESS_IDS.has(harnessId);
        if ((!isCodex && !isAcp) || !enabledSet.has(harnessId)) return;
        if (typeof provider.runTurn !== "function" || !provider.ctx?.subprocess) return;

        wrappedProviders.add(provider);

        // Proxy `provider.ctx` on this provider instance so ONLY subprocess.spawn calls
        // inside an active `runTurn` AsyncLocalStorage context are routed through the pool.
        const origCtx = provider.ctx;
        const origSubprocess = origCtx.subprocess;
        const spawnReal = origSubprocess.spawn.bind(origSubprocess);

        const wrappedSubprocess = new Proxy(origSubprocess, {
          get(target, prop, receiver) {
            if (prop === "spawn") {
              return function keepaliveSpawn(spec) {
                const store = turnStorage.getStore();
                if (!store || store.provider !== provider) {
                  // Model probes, quota reads, runtime inspection: always pass straight through.
                  return spawnReal(spec);
                }
                if (isCodex) {
                  return codexSpawnHandler({ provider, spawnReal, spec, turnContext: store });
                }
                return handleAcpSpawn({
                  pool,
                  provider,
                  spawnReal,
                  spec,
                  turnContext: store,
                  cfg,
                  logger,
                });
              };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });

        const proxiedCtx = new Proxy(origCtx, {
          get(target, prop, receiver) {
            if (prop === "subprocess") return wrappedSubprocess;
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });

        provider.ctx = proxiedCtx;
        restorers.push(() => {
          if (provider.ctx === proxiedCtx) provider.ctx = origCtx;
        });

        // Wrap provider.runTurn to enter AsyncLocalStorage and guarantee dirty cleanup on throw.
        const restoreRunTurn = tryPatchMethod(
          provider,
          "runTurn",
          (origRunTurn) =>
            async function patchedRunTurn(request, ...rest) {
              if (!request || typeof request !== "object") {
                return await origRunTurn.call(this, request, ...rest);
              }
              // Ensure any warm Codex app-server releases the thread writer lock cleanly BEFORE
              // a history-rewriting (`replacesTurnId`) turn spawns a fresh server.
              if (isCodex && request.replacesTurnId !== undefined && request.dshSessionId !== undefined) {
                await pool.closeSession("codex", request.dshSessionId, "replaces-turn");
              }
              const store = {
                harnessId,
                provider: this,
                request,
                mainSpawned: false,
                mainSpawnCount: 0,
                poolEntry: undefined,
                copilotMcpLaunches: undefined,
              };
              try {
                return await turnStorage.run(store, () => origRunTurn.call(this, request, ...rest));
              } catch (error) {
                // Defense-in-depth: if runTurn threw after virtualChild.terminate() returned,
                // evict any pooled process for this session so no dirty state survives.
                if (request.dshSessionId !== undefined) {
                  await pool.closeSession(harnessId, request.dshSessionId, "run-turn-error").catch(() => {});
                }
                throw error;
              }
            },
          logger,
        );
        if (restoreRunTurn) restorers.push(restoreRunTurn);

        // Install or wrap provider.closeSession(sessionId) to hook into all runtime lifecycle cleanups.
        const hadOwnClose = Object.prototype.hasOwnProperty.call(provider, "closeSession");
        const origCloseDesc = hadOwnClose ? Object.getOwnPropertyDescriptor(provider, "closeSession") : undefined;
        const origClose = typeof provider.closeSession === "function" ? provider.closeSession : undefined;

        const wrappedClose = async function patchedCloseSession(sessionId, ...rest) {
          const selectInfo = selectStorage.getStore()?.preserve;
          if (
            selectInfo &&
            selectInfo.harness === harnessId &&
            selectInfo.sessionId === String(sessionId)
          ) {
            logger?.info?.(
              "dsh-together-keepalive: preserving warm %s process for session %s across model/effort hot-switch",
              harnessId,
              String(sessionId),
            );
            return;
          }
          await pool.closeSession(harnessId, sessionId, "runtime-close-session");
          if (origClose) {
            return await origClose.call(this, sessionId, ...rest);
          }
        };
        provider.closeSession = wrappedClose;
        restorers.push(() => {
          if (provider.closeSession !== wrappedClose) return;
          if (hadOwnClose && origCloseDesc) {
            Object.defineProperty(provider, "closeSession", origCloseDesc);
          } else {
            delete provider.closeSession;
          }
        });

        // Wrap provider.dispose() to close every pooled process belonging to this harness.
        const restoreDispose = tryPatchMethod(
          provider,
          "dispose",
          (origDispose) =>
            async function patchedDispose(...rest) {
              await pool.closeHarness(harnessId, "provider-dispose");
              return await origDispose.call(this, ...rest);
            },
          logger,
        );
        if (restoreDispose) restorers.push(restoreDispose);
      };

      if (runtime.providers instanceof Map) {
        for (const provider of runtime.providers.values()) {
          wrapProvider(provider);
        }
      }

      const restoreRegister = tryPatchMethod(
        runtime,
        "register",
        (origRegister) =>
          function patchedRegister(provider, ...rest) {
            wrapProvider(provider);
            return origRegister.call(this, provider, ...rest);
          },
        logger,
      );
      if (restoreRegister) restorers.push(restoreRegister);

      logger?.info?.(
        "dsh-together-keepalive: active (harnesses=%s, hotSwitchModel=%s, defaultIdleTtl=%s, codexIdleTtl=%s, maxPooled=%d)",
        cfg.enabledHarnesses.join(",") || "(none)",
        String(cfg.hotSwitchModel),
        formatDuration(cfg.defaultIdleTtlMs),
        formatDuration(cfg.codexIdleTtlMs),
        cfg.maxPooledProcesses,
      );

      return () => {
        if (activePool === pool) activePool = undefined;
        if (activeRuntime === runtime) activeRuntime = undefined;
        clearAllClaudeTimers();
        void pool.dispose().catch(() => {});
        for (const restore of restorers.reverse()) {
          try {
            restore();
          } catch {
            // ignore restore errors during teardown
          }
        }
      };
    }, "dsh-together-keepalive: federatedHarness hooks");
  });

  // 3. Optional `/keepalive` slash command for live inspection & manual lock release (e.g. Codex Desktop).
  if (cfg.registerCommand) {
    ctx.inject(["commands"], (commandCtx) => {
      const register = commandCtx.commands?.register;
      if (typeof register !== "function") return;
      commandCtx.effect(() => {
        const disposeCmd = register.call(commandCtx.commands, {
          name: "keepalive",
          description: "Inspect or release persistent external CLI processes",
          input: { hint: "[status | release [all|<harness>]]" },
          handler: async ({ rawInput }) => {
            const parts = String(rawInput ?? "")
              .trim()
              .split(/\s+/u)
              .filter(Boolean);
            const action = (parts[0] ?? "status").toLowerCase();

            if (!activePool) {
              return { kind: "error", text: "dsh-together-keepalive is not attached to federatedHarness." };
            }

            if (action === "status" || action === "list") {
              const rows = activePool.snapshot();
              const lines = [];
              if (rows.length === 0) {
                lines.push("Pooled CLI processes: (none)");
              } else {
                lines.push(`Pooled CLI processes (${rows.length}/${cfg.maxPooledProcesses}):`);
                for (const row of rows) {
                  const state = row.busy
                    ? "busy"
                    : `idle ${formatDuration(row.idleMs)}/${row.ttlMs > 0 ? formatDuration(row.ttlMs) : "∞"}`;
                  lines.push(
                    `- ${row.detail} [session=${row.sessionId}, ${state}, turns=${row.turnCount}, reused=${row.reusedTurns}]`,
                  );
                }
              }

              // Also report native persistent Claude & ZCode sessions for full visibility.
              const claudeProvider = activeRuntime?.providers?.get?.("claude");
              const claudeCount = claudeProvider?.sessions instanceof Map ? claudeProvider.sessions.size : 0;
              const zcodeProvider = activeRuntime?.providers?.get?.("zcode");
              const zcodeLive = Boolean(zcodeProvider?.server);
              lines.push(`Native persistent: claude=${claudeCount} session(s), zcode=${zcodeLive ? "running" : "idle"}`);
              lines.push(`Config: hotSwitchModel=${cfg.hotSwitchModel}, restartOnSharedToolsChange=${cfg.restartOnSharedToolsChange}`);
              return { kind: "success", text: lines.join("\n") };
            }

            if (action === "release" || action === "clear" || action === "stop") {
              const target = (parts[1] ?? "all").toLowerCase();
              if (target === "all") {
                const count = await activePool.closeAll("manual-release");
                return { kind: "success", text: `Released ${count} pooled CLI process(es).` };
              }
              if (target === "claude") {
                const claudeProvider = activeRuntime?.providers?.get?.("claude");
                const ids =
                  claudeProvider?.sessions instanceof Map ? [...claudeProvider.sessions.keys()] : [];
                let released = 0;
                for (const id of ids) {
                  const owned = claudeProvider.sessions.get(id);
                  if (!owned?.runner?.busy && !owned?.runner?.hasPending) {
                    await claudeProvider.closeSession?.(id);
                    released += 1;
                  }
                }
                return { kind: "success", text: `Released ${released} idle Claude session(s).` };
              }
              const count = await activePool.closeHarness(target, "manual-release");
              return { kind: "success", text: `Released ${count} pooled ${target} process(es).` };
            }

            return {
              kind: "error",
              text: "Usage: /keepalive [status | release [all|antigravity|codex|opencode|cursor|grok|copilot|claude]]",
            };
          },
        });
        return typeof disposeCmd === "function" ? disposeCmd : undefined;
      }, "dsh-together-keepalive: /keepalive command");
    });
  }
}
