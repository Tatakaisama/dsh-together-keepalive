/**
 * Generic process pool for warm external CLI sessions across all managed harnesses.
 *
 * Responsibilities:
 *  - Per-(harness, dshSessionId) session slot management
 *  - Fingerprint comparison (rebuilds cleanly when argv/cwd/env/rules/sharedTools change)
 *  - Per-harness idle TTL auto-eviction
 *  - Global LRU eviction when maxPooledProcesses is exceeded (never evicts busy sessions)
 *  - Dirty-state safety: any aborted/errored/unsettled turn kills and evicts the process
 */
export class PersistentProcessPool {
  constructor({
    defaultIdleTtlMs = 15 * 60_000,
    codexIdleTtlMs = 5 * 60_000,
    maxPooledProcesses = 4,
    logger,
  } = {}) {
    this.defaultIdleTtlMs = defaultIdleTtlMs;
    this.codexIdleTtlMs = codexIdleTtlMs;
    this.maxPooledProcesses = maxPooledProcesses;
    this.logger = logger;
    this.entries = new Map();
    this.disposed = false;
  }

  keyFor(harness, sessionId) {
    return `${harness}:${String(sessionId)}`;
  }

  ttlFor(harness) {
    return harness === "codex" ? this.codexIdleTtlMs : this.defaultIdleTtlMs;
  }

  get(harness, sessionId) {
    return this.entries.get(this.keyFor(harness, sessionId));
  }

  /**
   * Acquire a warm entry or spawn a fresh one if missing / dead / fingerprint changed.
   * Returns `{ entry, reused }`.
   */
  async acquire({ harness, sessionId, fingerprint, create }) {
    if (this.disposed) {
      throw new Error("dsh-together-keepalive: pool is disposed");
    }
    const key = this.keyFor(harness, sessionId);
    const existing = this.entries.get(key);

    if (existing !== undefined) {
      if (existing.busy) {
        throw new Error(`dsh-together-keepalive: ${harness} session ${sessionId} already has an active turn`);
      }
      const alive = !existing.closed && existing.driver.isAlive();
      if (alive && existing.fingerprint === fingerprint) {
        this._clearIdleTimer(existing);
        existing.busy = true;
        existing.turnCount += 1;
        existing.reusedTurns += 1;
        existing.lastUsedAt = Date.now();
        this.logger?.info?.(
          "dsh-together-keepalive: reusing warm %s process for session %s (turn #%d)",
          harness,
          String(sessionId),
          existing.turnCount,
        );
        return { entry: existing, reused: true };
      }
      const reason = !alive ? "process-exited" : "fingerprint-changed";
      this.logger?.info?.(
        "dsh-together-keepalive: rebuilding %s process for session %s (%s)",
        harness,
        String(sessionId),
        reason,
      );
      await this._closeEntry(existing, reason);
    }

    await this._enforceCapacity();

    const driver = await create();
    const now = Date.now();
    const entry = {
      key,
      harness,
      sessionId: String(sessionId),
      fingerprint,
      driver,
      busy: true,
      closed: false,
      createdAt: now,
      lastUsedAt: now,
      turnCount: 1,
      reusedTurns: 0,
      idleTimer: undefined,
      closePromise: undefined,
    };

    this.entries.set(key, entry);

    // Auto-evict if the real process dies while idle.
    driver.onUnexpectedExit?.(() => {
      if (this.entries.get(key) === entry && !entry.closed) {
        this.logger?.info?.(
          "dsh-together-keepalive: %s process for session %s exited unexpectedly; evicting from pool",
          harness,
          String(sessionId),
        );
        void this._closeEntry(entry, "unexpected-exit").catch(() => {});
      }
    });

    this.logger?.info?.(
      "dsh-together-keepalive: spawned persistent %s process for session %s",
      harness,
      String(sessionId),
    );
    return { entry, reused: false };
  }

  /**
   * Release an entry after a turn finishes.
   * Clean turns return to the warm idle pool with a per-harness idle TTL timer;
   * dirty turns are killed and evicted immediately.
   */
  async release(entry, { clean, reason = "dirty-turn" } = {}) {
    if (!entry || entry.closed) return;
    if (!clean || this.disposed || !entry.driver.isAlive()) {
      await this._closeEntry(entry, clean ? "not-alive" : reason);
      return;
    }

    entry.busy = false;
    entry.lastUsedAt = Date.now();
    this._armIdleTimer(entry);
  }

  async closeSession(harness, sessionId, reason = "close-session") {
    const entry = this.entries.get(this.keyFor(harness, sessionId));
    if (entry === undefined) return false;
    await this._closeEntry(entry, reason);
    return true;
  }

  async closeHarness(harness, reason = "close-harness") {
    const matching = [...this.entries.values()].filter((e) => e.harness === harness);
    await Promise.allSettled(matching.map((entry) => this._closeEntry(entry, reason)));
    return matching.length;
  }

  async closeAll(reason = "dispose") {
    const all = [...this.entries.values()];
    await Promise.allSettled(all.map((entry) => this._closeEntry(entry, reason)));
    return all.length;
  }

  async dispose() {
    this.disposed = true;
    await this.closeAll("plugin-disposed");
  }

  snapshot() {
    const now = Date.now();
    return [...this.entries.values()].map((entry) => ({
      harness: entry.harness,
      sessionId: entry.sessionId,
      busy: entry.busy,
      alive: !entry.closed && entry.driver.isAlive(),
      turnCount: entry.turnCount,
      reusedTurns: entry.reusedTurns,
      ageMs: now - entry.createdAt,
      idleMs: entry.busy ? 0 : now - entry.lastUsedAt,
      ttlMs: this.ttlFor(entry.harness),
      detail: entry.driver.describe?.() ?? "",
    }));
  }

  _clearIdleTimer(entry) {
    if (entry.idleTimer !== undefined) {
      clearTimeout(entry.idleTimer);
      entry.idleTimer = undefined;
    }
  }

  _armIdleTimer(entry) {
    this._clearIdleTimer(entry);
    const ttlMs = this.ttlFor(entry.harness);
    if (!Number.isFinite(ttlMs) || ttlMs <= 0) return;
    entry.idleTimer = setTimeout(() => {
      entry.idleTimer = undefined;
      if (entry.busy || entry.closed) return;
      this.logger?.info?.(
        "dsh-together-keepalive: closing idle %s process for session %s after %ds",
        entry.harness,
        entry.sessionId,
        Math.round(ttlMs / 1000),
      );
      void this._closeEntry(entry, "idle-ttl").catch(() => {});
    }, ttlMs);
    entry.idleTimer.unref?.();
  }

  async _enforceCapacity() {
    if (!Number.isFinite(this.maxPooledProcesses) || this.maxPooledProcesses <= 0) return;
    while (this.entries.size >= this.maxPooledProcesses) {
      const idleCandidates = [...this.entries.values()]
        .filter((entry) => !entry.busy && !entry.closed)
        .sort((a, b) => a.lastUsedAt - b.lastUsedAt);
      if (idleCandidates.length === 0) break;
      const oldest = idleCandidates[0];
      this.logger?.info?.(
        "dsh-together-keepalive: LRU-evicting idle %s process for session %s (pool cap=%d)",
        oldest.harness,
        oldest.sessionId,
        this.maxPooledProcesses,
      );
      await this._closeEntry(oldest, "lru-evict");
    }
  }

  async _closeEntry(entry, reason) {
    if (entry.closePromise !== undefined) return await entry.closePromise;
    entry.closed = true;
    entry.busy = false;
    this._clearIdleTimer(entry);
    if (this.entries.get(entry.key) === entry) {
      this.entries.delete(entry.key);
    }
    entry.closePromise = Promise.resolve()
      .then(() => entry.driver.close(reason))
      .catch((error) => {
        this.logger?.warn?.(
          "dsh-together-keepalive: error closing %s process (%s): %s",
          entry.harness,
          reason,
          error instanceof Error ? error.message : String(error),
        );
      });
    return await entry.closePromise;
  }
}
