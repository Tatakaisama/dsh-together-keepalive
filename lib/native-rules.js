import crypto from "node:crypto";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";

const RULES_DIR_PREFIX = "dsh-acp-rules-";
const POOL_RULES_PREFIX = "dsh-keepalive-rules-";
const RULES_PLACEHOLDER = "<DSH_KEEPALIVE_RULES_DIR>";

const COPILOT_DIRS_KEY = "COPILOT_CUSTOM_INSTRUCTIONS_DIRS";
const OPENCODE_CONFIG_KEY = "OPENCODE_CONFIG";
const OPENCODE_CONTENT_KEY = "OPENCODE_CONFIG_CONTENT";

function findEnvKey(env, target) {
  if (!env || typeof env !== "object") return undefined;
  if (process.platform !== "win32") {
    return Object.hasOwn(env, target) ? target : undefined;
  }
  const upper = target.toUpperCase();
  return Object.keys(env).findLast((k) => k.toUpperCase() === upper);
}

function setEnvValue(env, target, value) {
  const next = { ...(env ?? {}) };
  if (process.platform === "win32") {
    const upper = target.toUpperCase();
    for (const k of Object.keys(next)) {
      if (k.toUpperCase() === upper) delete next[k];
    }
  }
  next[target] = value;
  return next;
}

function isManagedRulesDir(dirPath) {
  if (typeof dirPath !== "string" || dirPath.trim() === "") return false;
  return path.basename(dirPath).startsWith(RULES_DIR_PREFIX);
}

function readFilesRecursiveSync(rootDir, relBase = "") {
  const files = [];
  let entries;
  try {
    entries = fs.readdirSync(path.join(rootDir, relBase), { withFileTypes: true });
  } catch {
    return files;
  }
  entries.sort((a, b) => a.name.localeCompare(b.name));
  for (const entry of entries) {
    const relPath = relBase === "" ? entry.name : path.join(relBase, entry.name);
    const absPath = path.join(rootDir, relPath);
    if (entry.isDirectory()) {
      files.push(...readFilesRecursiveSync(rootDir, relPath));
    } else if (entry.isFile()) {
      files.push({ relPath, content: fs.readFileSync(absPath, "utf8") });
    }
  }
  return files;
}

function hashRulesFiles(files) {
  const hash = crypto.createHash("sha256");
  for (const file of files) {
    hash.update(file.relPath.replace(/\\/g, "/"));
    hash.update("\0");
    hash.update(file.content);
    hash.update("\0");
  }
  return hash.digest("hex");
}

function materializeFilesSync(files, rewriteContent) {
  const poolRoot = fs.mkdtempSync(path.join(os.tmpdir(), POOL_RULES_PREFIX));
  try {
    for (const file of files) {
      const target = path.join(poolRoot, file.relPath);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      const text = rewriteContent ? rewriteContent(file.relPath, file.content, poolRoot) : file.content;
      fs.writeFileSync(target, text, { mode: 0o600, encoding: "utf8" });
    }
    return {
      poolRoot,
      cleanup: () => fsp.rm(poolRoot, { recursive: true, force: true }).catch(() => {}),
    };
  } catch (error) {
    try {
      fs.rmSync(poolRoot, { recursive: true, force: true });
    } catch {}
    throw error;
  }
}

/**
 * Inspect `spawn(spec)` for per-turn `dsh-acp-rules-*` temporary directories created by
 * `prepareAcpRules()` (for antigravity, cursor, copilot, opencode).
 *
 * Returns:
 *  - `normalizedArgv`, `normalizedEnv`: random temp path replaced by a stable placeholder
 *  - `rulesHash`: SHA-256 of the actual instruction file contents (empty string when none)
 *  - `materialize()`: creates a pool-owned copy of the rules dir with rewritten argv/env + async `cleanup()`
 */
export function extractAcpRulesSpec(productId, argv, env) {
  const safeArgv = Array.isArray(argv) ? [...argv] : [];
  const safeEnv = env && typeof env === "object" ? { ...env } : undefined;

  // 1. Antigravity (--add-dir <dsh-acp-rules-*>) & Cursor (--plugin-dir <dsh-acp-rules-*>)
  if (productId === "antigravity" || productId === "cursor") {
    const flag = productId === "antigravity" ? "--add-dir" : "--plugin-dir";
    for (let i = 0; i < safeArgv.length - 1; i++) {
      if (safeArgv[i] === flag && isManagedRulesDir(safeArgv[i + 1])) {
        const sourceDir = safeArgv[i + 1];
        const files = readFilesRecursiveSync(sourceDir);
        const rulesHash = hashRulesFiles(files);
        const normalizedArgv = [...safeArgv];
        normalizedArgv[i + 1] = RULES_PLACEHOLDER;
        return {
          hasRules: true,
          rulesHash,
          normalizedArgv,
          normalizedEnv: safeEnv,
          materialize() {
            const { poolRoot, cleanup } = materializeFilesSync(files);
            const nextArgv = [...safeArgv];
            nextArgv[i + 1] = poolRoot;
            return { argv: nextArgv, env: safeEnv, cleanup };
          },
        };
      }
    }
  }

  // 2. Copilot (COPILOT_CUSTOM_INSTRUCTIONS_DIRS=...<dsh-acp-rules-*>)
  if (productId === "copilot" && safeEnv) {
    const key = findEnvKey(safeEnv, COPILOT_DIRS_KEY);
    const rawDirs = key !== undefined ? safeEnv[key] : undefined;
    if (typeof rawDirs === "string" && rawDirs !== "") {
      const parts = rawDirs.split(",");
      const idx = parts.findLastIndex((part) => isManagedRulesDir(part));
      if (idx >= 0) {
        const sourceDir = parts[idx];
        const files = readFilesRecursiveSync(sourceDir);
        const rulesHash = hashRulesFiles(files);
        const normParts = [...parts];
        normParts[idx] = RULES_PLACEHOLDER;
        const normalizedEnv = setEnvValue(safeEnv, COPILOT_DIRS_KEY, normParts.join(","));
        return {
          hasRules: true,
          rulesHash,
          normalizedArgv: safeArgv,
          normalizedEnv,
          materialize() {
            const { poolRoot, cleanup } = materializeFilesSync(files);
            const nextParts = [...parts];
            nextParts[idx] = poolRoot;
            return {
              argv: safeArgv,
              env: setEnvValue(safeEnv, COPILOT_DIRS_KEY, nextParts.join(",")),
              cleanup,
            };
          },
        };
      }
    }
  }

  // 3. OpenCode (OPENCODE_CONFIG_CONTENT or OPENCODE_CONFIG pointing into dsh-acp-rules-*)
  if (productId === "opencode" && safeEnv) {
    const contentKey = findEnvKey(safeEnv, OPENCODE_CONTENT_KEY);
    const rawContent = contentKey !== undefined ? safeEnv[contentKey] : undefined;
    if (typeof rawContent === "string") {
      try {
        const parsed = JSON.parse(rawContent);
        const firstInstruction = Array.isArray(parsed?.instructions) ? parsed.instructions[0] : undefined;
        if (typeof firstInstruction === "string" && isManagedRulesDir(path.dirname(firstInstruction))) {
          const sourceDir = path.dirname(firstInstruction);
          const instructionRel = path.basename(firstInstruction);
          const files = readFilesRecursiveSync(sourceDir);
          const rulesHash = hashRulesFiles(files);
          const normalizedEnv = setEnvValue(
            safeEnv,
            OPENCODE_CONTENT_KEY,
            JSON.stringify({ ...parsed, instructions: [path.join(RULES_PLACEHOLDER, instructionRel)] }),
          );
          return {
            hasRules: true,
            rulesHash,
            normalizedArgv: safeArgv,
            normalizedEnv,
            materialize() {
              const { poolRoot, cleanup } = materializeFilesSync(files);
              const nextEnv = setEnvValue(
                safeEnv,
                OPENCODE_CONTENT_KEY,
                JSON.stringify({ ...parsed, instructions: [path.join(poolRoot, instructionRel)] }),
              );
              return { argv: safeArgv, env: nextEnv, cleanup };
            },
          };
        }
      } catch {
        // Not a JSON config generated by prepareAcpRules.
      }
    }

    const configKey = findEnvKey(safeEnv, OPENCODE_CONFIG_KEY);
    const rawConfigPath = configKey !== undefined ? safeEnv[configKey] : undefined;
    if (typeof rawConfigPath === "string" && isManagedRulesDir(path.dirname(rawConfigPath))) {
      const sourceDir = path.dirname(rawConfigPath);
      const configName = path.basename(rawConfigPath);
      const files = readFilesRecursiveSync(sourceDir);
      // Normalize opencode.json content before hashing so random temp dir doesn't change the hash
      // (parse JSON so Windows escaped backslashes are normalized accurately).
      const normalizedFiles = files.map((file) => {
        if (file.relPath !== configName) return file;
        try {
          const parsed = JSON.parse(file.content);
          if (Array.isArray(parsed?.instructions)) {
            parsed.instructions = parsed.instructions.map((item) =>
              typeof item === "string" && path.dirname(item) === sourceDir
                ? path.posix.join(RULES_PLACEHOLDER, path.basename(item))
                : item,
            );
            return { relPath: file.relPath, content: JSON.stringify(parsed) };
          }
        } catch {}
        return { relPath: file.relPath, content: file.content.replaceAll(sourceDir, RULES_PLACEHOLDER) };
      });
      const rulesHash = hashRulesFiles(normalizedFiles);
      const normalizedEnv = setEnvValue(safeEnv, OPENCODE_CONFIG_KEY, path.join(RULES_PLACEHOLDER, configName));
      return {
        hasRules: true,
        rulesHash,
        normalizedArgv: safeArgv,
        normalizedEnv,
        materialize() {
          const { poolRoot, cleanup } = materializeFilesSync(files, (relPath, content, root) => {
            if (relPath !== configName) return content;
            try {
              const parsed = JSON.parse(content);
              if (Array.isArray(parsed?.instructions)) {
                parsed.instructions = parsed.instructions.map((item) =>
                  typeof item === "string" && path.dirname(item) === sourceDir
                    ? path.join(root, path.basename(item))
                    : item,
                );
                return JSON.stringify(parsed);
              }
            } catch {}
            return content.replaceAll(sourceDir, root);
          });
          return {
            argv: safeArgv,
            env: setEnvValue(safeEnv, OPENCODE_CONFIG_KEY, path.join(poolRoot, configName)),
            cleanup,
          };
        },
      };
    }
  }

  return {
    hasRules: false,
    rulesHash: "",
    normalizedArgv: safeArgv,
    normalizedEnv: safeEnv,
    materialize() {
      return { argv: safeArgv, env: safeEnv, cleanup: async () => {} };
    },
  };
}
