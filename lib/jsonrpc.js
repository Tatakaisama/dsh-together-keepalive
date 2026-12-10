import { Buffer } from "node:buffer";

export const MAX_FRAME_BYTES = 16 * 1024 * 1024;

export function isPlainObject(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function isRpcRequest(msg) {
  return isPlainObject(msg) && typeof msg.method === "string" && msg.id !== undefined && msg.id !== null;
}

export function isRpcNotification(msg) {
  return isPlainObject(msg) && typeof msg.method === "string" && (msg.id === undefined || msg.id === null);
}

export function isRpcResponse(msg) {
  return (
    isPlainObject(msg) &&
    typeof msg.method !== "string" &&
    msg.id !== undefined &&
    msg.id !== null &&
    ("result" in msg || "error" in msg)
  );
}

export function writeJsonRpc(stream, message) {
  if (!stream || stream.destroyed || stream.writableEnded) return false;
  const line = JSON.stringify(message);
  if (Buffer.byteLength(line) > MAX_FRAME_BYTES) {
    throw new Error("dsh-together-keepalive: outgoing JSON-RPC frame exceeds size limit");
  }
  stream.write(`${line}\n`);
  return true;
}

export function canonicalJson(value) {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => (item === undefined ? "null" : canonicalJson(item))).join(",")}]`;
  }
  const keys = Object.keys(value)
    .filter((k) => value[k] !== undefined)
    .sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(",")}}`;
}

/**
 * Newline-delimited JSON-RPC 2.0 stream reader.
 * Works for both ACP (strict jsonrpc: "2.0") and Codex app-server JSONL streams.
 */
export class LineJsonRpcReader {
  constructor(stream, { onMessage, onError, onEnd, requireJsonRpc2 = false } = {}) {
    this.stream = stream;
    this.onMessage = onMessage;
    this.onError = onError;
    this.onEnd = onEnd;
    this.requireJsonRpc2 = requireJsonRpc2;
    this.tail = "";
    this.closed = false;

    stream.setEncoding("utf8");
    stream.on("data", this._onData);
    stream.once("end", this._onEnd);
    stream.on("error", this._onError);
  }

  _onData = (chunk) => {
    if (this.closed) return;
    const text = typeof chunk === "string" ? chunk : String(chunk);
    const lines = (this.tail + text).split("\n");
    this.tail = lines.pop() ?? "";

    for (const rawLine of lines) {
      if (this.closed) return;
      const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
      if (Buffer.byteLength(line) > MAX_FRAME_BYTES) {
        this._fail(new Error("dsh-together-keepalive: incoming JSON-RPC frame exceeds size limit"));
        return;
      }
      if (line.trim() === "") continue;

      let parsed;
      try {
        parsed = JSON.parse(line);
      } catch (error) {
        this._fail(new Error(`dsh-together-keepalive: non-JSON line on stdio: ${line.slice(0, 120)}`, { cause: error }));
        return;
      }

      if (!isPlainObject(parsed)) {
        this._fail(new Error("dsh-together-keepalive: non-object JSON-RPC frame"));
        return;
      }
      if (this.requireJsonRpc2 && parsed.jsonrpc !== "2.0") {
        this._fail(new Error("dsh-together-keepalive: missing jsonrpc 2.0 marker"));
        return;
      }

      try {
        this.onMessage?.(parsed);
      } catch (error) {
        this._fail(error instanceof Error ? error : new Error(String(error)));
        return;
      }
    }

    if (Buffer.byteLength(this.tail) > MAX_FRAME_BYTES) {
      this._fail(new Error("dsh-together-keepalive: buffered JSON-RPC frame exceeds size limit"));
    }
  };

  _onEnd = () => {
    if (this.closed) return;
    this.closed = true;
    this._detach();
    this.onEnd?.();
  };

  _onError = (error) => {
    this._fail(error instanceof Error ? error : new Error(String(error)));
  };

  _fail(error) {
    if (this.closed) return;
    this.closed = true;
    this._detach();
    this.onError?.(error);
  }

  _detach() {
    try {
      this.stream.off("data", this._onData);
      this.stream.off("end", this._onEnd);
      this.stream.off("error", this._onError);
    } catch {
      // ignore stream cleanup errors
    }
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this._detach();
  }
}
