import fs from "node:fs";
import path from "node:path";

function extractHandoffFromArgs(args) {
  if (!Array.isArray(args)) return undefined;
  const idx = args.indexOf("--handoff");
  if (idx === -1 || idx + 1 >= args.length) return undefined;
  const value = args[idx + 1];
  return typeof value === "string" && value !== "" ? value : undefined;
}

/**
 * Extract `--handoff` directory from Codex `-c mcp_servers.dsh_federated.args=[...]` CLI overrides.
 */
export function extractHandoffFromCodexArgv(argv) {
  if (!Array.isArray(argv)) return undefined;
  for (const item of argv) {
    if (typeof item !== "string") continue;
    const prefix = "mcp_servers.dsh_federated.args=";
    if (!item.startsWith(prefix)) continue;
    try {
      const parsed = JSON.parse(item.slice(prefix.length));
      const found = extractHandoffFromArgs(parsed);
      if (found) return found;
    } catch {
      // ignore malformed override
    }
  }
  return undefined;
}

/**
 * Extract `--handoff` directory from ACP `mcpServers` entries or `request.federatedMcp`.
 */
export function extractHandoffFromRequest(request, mcpServers, codexArgv) {
  if (Array.isArray(mcpServers)) {
    for (const entry of mcpServers) {
      if (entry && typeof entry === "object" && Array.isArray(entry.args)) {
        const found = extractHandoffFromArgs(entry.args);
        if (found) return found;
      }
    }
  }
  if (Array.isArray(codexArgv)) {
    const found = extractHandoffFromCodexArgv(codexArgv);
    if (found) return found;
  }
  return extractHandoffFromArgs(request?.federatedMcp?.args);
}

/**
 * Read the authoritative post-trim shared-tools signature.
 * Prefers `<handoffDir>/shared-tools.json` on disk (already filtered by companion plugins like
 * `dsh-together-trim`, making keepalive independent of plugin load order), falling back to
 * `request.sharedToolsSignature` when no manifest file is present on disk.
 */
export function readSharedToolsSignature({ request, mcpServers, codexArgv, enabled = true }) {
  if (!enabled) return "";
  const handoffDir = extractHandoffFromRequest(request, mcpServers, codexArgv);
  if (handoffDir) {
    try {
      const raw = fs.readFileSync(path.join(handoffDir, "shared-tools.json"), "utf8");
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed?.tools)) {
        return parsed.tools
          .map((entry) => {
            const name = typeof entry?.dshTool === "string" && entry.dshTool !== "" ? entry.dshTool : entry?.name;
            return typeof name === "string" ? name.trim() : "";
          })
          .filter(Boolean)
          .sort()
          .join(",");
      }
    } catch {
      // Missing or unreadable manifest: fall back cleanly to request.sharedToolsSignature.
    }
  }
  return typeof request?.sharedToolsSignature === "string" ? request.sharedToolsSignature : "";
}
