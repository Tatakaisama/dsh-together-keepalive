import { PassThrough } from "node:stream";

function createCollectedBuffer(maxBytes = 4096) {
  let chunks = "";
  return {
    append(chunk) {
      const str = typeof chunk === "string" ? chunk : String(chunk);
      chunks = `${chunks}${str}`.slice(-maxBytes);
    },
    readFrom(offset = 0) {
      return { text: chunks.slice(offset) };
    },
  };
}

/**
 * Virtual SubprocessHandle returned to dsh-harness-together providers in place of a raw child process.
 * Matches the full interface used by CodexManagedProvider, AcpManagedProvider, and openAcpMcpHttp:
 *   stdin, stdout, stderr, collected, done, terminate(), waitForExit().
 */
export function createVirtualChild({ onTerminate, maxStderrBytes = 4096 } = {}) {
  const stdin = new PassThrough();
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  const stderrBuffer = createCollectedBuffer(maxStderrBytes);

  // Prevent unhandled stream 'error' events when either side closes abruptly.
  stdin.on("error", () => {});
  stdout.on("error", () => {});
  stderr.on("error", () => {});

  let settled = false;
  let terminatePromise;
  let exitOutcome = { exitCode: 0, signal: null };
  let resolveDone;

  const done = new Promise((resolve) => {
    resolveDone = resolve;
  });

  const finish = (outcome = { exitCode: 0, signal: null }) => {
    if (settled) return;
    settled = true;
    exitOutcome = outcome;
    try {
      stdout.end();
    } catch {}
    try {
      stderr.end();
    } catch {}
    try {
      stdin.end();
    } catch {}
    resolveDone(exitOutcome);
  };

  const pushStderr = (chunk) => {
    stderrBuffer.append(chunk);
    if (!stderr.destroyed && !stderr.writableEnded) {
      stderr.write(chunk);
    }
  };

  const terminate = () => {
    if (terminatePromise !== undefined) return;
    terminatePromise = Promise.resolve()
      .then(() => onTerminate?.())
      .then(
        (outcome) => {
          finish(outcome ?? { exitCode: 0, signal: null });
          return true;
        },
        () => {
          finish({ exitCode: 1, signal: null });
          return true;
        },
      );
  };

  const waitForExit = async () => {
    if (terminatePromise !== undefined) {
      return await terminatePromise;
    }
    await done;
    return true;
  };

  return {
    stdin,
    stdout,
    stderr,
    collected: {
      stdout: undefined,
      stderr: {
        readFrom(offset = 0) {
          return stderrBuffer.readFrom(offset);
        },
      },
    },
    done,
    terminate,
    waitForExit,
    /** Internal helpers used by the proxy driver. */
    _finish: finish,
    _pushStderr: pushStderr,
    _isSettled: () => settled,
  };
}

/**
 * Synthetic subprocess result for cached `codex --version` probes.
 */
export function createSyntheticVersionChild(versionText) {
  const text = String(versionText);
  const done = Promise.resolve({ exitCode: 0, signal: null });
  return {
    stdin: undefined,
    stdout: undefined,
    stderr: undefined,
    collected: {
      stdout: {
        readFrom(offset = 0) {
          return { text: text.slice(offset) };
        },
      },
      stderr: {
        readFrom() {
          return { text: "" };
        },
      },
    },
    done,
    terminate() {},
    async waitForExit() {
      return true;
    },
  };
}

/**
 * Lightweight no-op virtual child used when Copilot's per-turn openAcpMcpHttp()
 * is superseded by the pool's session-lived HTTP MCP bridge.
 */
export function createNoopBridgeChild() {
  const child = createVirtualChild({
    onTerminate: () => ({ exitCode: 0, signal: null }),
  });
  return child;
}
