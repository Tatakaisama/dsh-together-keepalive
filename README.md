# dsh-together-keepalive

面向 `dsh-harness-together`（支持 `v0.1.9+`）的**零侵入本地 Cordis 伴生插件**，让外部 CLI 在同一会话的连续多轮问答之间**持续运行、复用进程与连接**，不再每轮问答冷启动、答完即杀进程。

支持并覆盖 `dsh-harness-together` 的**全部 8 个 CLI**，重点优化 **Antigravity (`agy`)** 与 **Codex (`codex`)**，并支持**同 CLI 内热切模型/推理强度不重启进程**。

---

## 工作原理：协议感知虚拟子进程代理池

不修改 `node_modules/dsh-harness-together`，也不复制其内部的协议投影/审批/回滚代码，而是在 `ctx.inject(["federatedHarness"])` 挂载后，为目标 Provider 实例的 `provider.ctx.subprocess.spawn` 套一层作用域代理（仅在 `runTurn` 的 `AsyncLocalStorage` 上下文内生效，`listModels` / `inspectRuntime` / 配额探测完全不受影响）：

```text
DSH Runtime ──► provider.runTurn (完整运行 dsh-harness-together 原生逻辑)
                      │
                      ▼
        provider.ctx.subprocess.spawn (VirtualChild + JSON-RPC 代理池)
                      │  • 第 1 轮：启动真实 CLI，缓存握手与会话态
                      │  • 回合结束：虚拟 terminate() 仅解绑流，真实进程进入空闲池
                      │  • 第 2 轮+：命中指纹直接复用，跳过冷启动与重复握手
                      ▼
          真实常驻子进程 (agy acp / codex app-server / copilot / opencode / cursor / grok)
```

---

## 全 CLI 覆盖策略

| CLI | 机制 | 收益与专项处理 |
| --- | --- | --- |
| **Antigravity (`agy`)** | ACP 代理池 | 复用 `agy acp` 进程；短路 `initialize` / `session/load`；同步 `session/set_config_option` / `set_mode`；池级托管 `--add-dir` 规则目录；支持热切模型与 effort |
| **Codex (`codex`)** | Codex 代理池 | 复用 `codex app-server`；缓存 `codex --version`；剥离单轮 `signal`；**重放 `mcpServer/startupStatus/updated` 就绪事件避免第 2 轮卡 10 秒**；短路 `thread/resume`；支持热切 effort/model；较短默认 TTL（5 分钟）避让 Codex Desktop 写锁 |
| **Copilot (`copilot`)** | ACP 代理池 + 池级 HTTP MCP 桥 | 除 ACP 复用外，接管 `openAcpMcpHttp` 维护会话级 loopback HTTP MCP 桥，避免第 2 轮调工具 `ECONNREFUSED` 且不重复起 `federated-mcp` |
| **OpenCode (`opencode`)** | ACP 代理池 | 复用 `opencode acp` 与 `OPENCODE_CONFIG*` 规则目录，保留 `elicitation/create` 表单交互 |
| **Cursor (`agent`)** | ACP 代理池 | 复用 `agent acp` 与 `--plugin-dir` 插件目录；切带/不带参数后缀的模型导致 `initialize` 能力变化时自动安全重建 |
| **Grok (`grok`)** | ACP 代理池 | 复用 `grok agent stdio`；即使 CLI 未声明 `session/load`，在热进程存活期间仍可无缝延续同一内存会话 |
| **Claude Code (`claude`)** | 原生常驻 + 统一空闲回收 | 原生已按会话常驻；插件补充统一的 `claudeIdleTtlMs` 空闲清理（**绝不清理**运行中或存在未完成后台任务的会话） |
| **ZCode (`zcode`)** | 原生全局常驻 | 保持原生全局 `app-server` 守护进程不变，纳入 `/keepalive status` 统一查看 |

---

## 核心特性与安全兜底

1. **热切模型/推理强度不重启（`hotSwitchModel: true`）**：
   - 在同一个 CLI 且同一模式（如同为 `default`）下通过 UI 或 `/harness` 切换模型或 effort 时，保留常驻进程不杀；
   - 下一轮直接通过 ACP `session/set_config_option` / `session/set_model` 或 Codex `turn/start`（effort）/ `thread/resume`（model）热生效；
   - **自愈兜底**：如果某版本 CLI 在热进程上拒绝热切配置（且尚未发出本轮 prompt），代理会在本轮内透明重启进程、重放握手与会话加载后再重试一次，对用户完全无感。
2. **严格「脏状态即销毁」原则**：
   - 只有本轮正常完成、未 abort、无报错、无在途未结清请求且真实子进程仍存活时，才归还常驻池；
   - 发生中止、异常、超时、流断连或 Codex 历史回滚（`replacesTurnId`）时立即销毁旧进程，绝不复用异常状态。
3. **自动接入 DSH 全量清理链**：
   - 挂接 `provider.closeSession(sessionId)` 和 `provider.dispose()`：切 Harness、切 `default`/`plan` 模式、改权限/沙箱、销毁会话、关闭 DSH 时自动清理对应进程、池级临时规则目录与 HTTP MCP 桥。
4. **与 `dsh-together-trim` 无缝协同**：
   - 与 `dsh-together-trim` 的加载顺序完全无关（直接从实际 `spawn` 参数、MCP 参数及磁盘 `shared-tools.json` 采集最终指纹）；
   - 配合 `dsh-together-trim` 的 `stripUnifiedPrompt: true` 可同时消除第 1→2 轮因 `unifiedPrompt` 变化导致的重启。
5. **运维命令 `/keepalive`**：
   - `/keepalive` 或 `/keepalive status`：查看当前所有常驻 CLI 进程、复用次数、空闲时间与上限；
   - `/keepalive release [all|codex|antigravity|opencode|cursor|grok|copilot|claude]`：立即手动释放指定或全部常驻进程（例如想立刻切到 Codex Desktop 编辑同一线程时执行 `/keepalive release codex`）。

---

## 安装与配置步骤

### 1. 安装到 DSH Profile

将整个 `dsh-together-keepalive` 目录放到本地插件目录（如 `~/.dsh/local-plugins/dsh-together-keepalive`），然后在 DSH profile 目录（如 `~/.dsh/profiles/desktop`）执行：

```bash
pnpm add file:../../local-plugins/dsh-together-keepalive
```

### 2. 在 profile 的 `package.json` 中启用为 bundle

编辑 `~/.dsh/profiles/desktop/package.json`，将 `"dsh-together-keepalive"` 追加到 `dsh.profile.bundles` 中（放在 `"dsh-harness-together"` 之后；若同时使用 `dsh-together-trim`，两者顺序任意）：

```json
"bundles": [
  "...",
  "dsh-harness-together",
  "dsh-together-trim",
  "dsh-together-keepalive"
]
```

### 3. 按需微调配置（`cordis.patch.yml`）

```yaml
- id: dsh-together-keepalive
  name: dsh-together-keepalive
  config:
    enabledHarnesses:
      - antigravity
      - codex
      - opencode
      - cursor
      - grok
      - copilot
    defaultIdleTtlMs: 900000      # ACP 默认空闲 15 分钟自动释放（0 = 不超时）
    codexIdleTtlMs: 300000        # Codex 默认空闲 5 分钟自动释放
    claudeIdleTtlMs: 900000       # Claude 空闲 15 分钟自动释放（0 = 不干预原生）
    maxPooledProcesses: 4         # 池内最大常驻进程数（超出按 LRU 淘汰最久未用的空闲进程）
    hotSwitchModel: true          # 同 CLI 同模式下热切模型/effort 不重启进程
    restartOnSharedToolsChange: true
    cacheCodexVersion: true
    registerCommand: true
```

---

## 本地自动化测试

```bash
cd dsh-together-keepalive
npm test
```

测试套件通过真实的 Node 子进程（Mock ACP CLI、Mock Codex `app-server` CLI、Mock MCP Server）端到端验证：
- Antigravity (`agy`) 多轮进程复用、规则目录托管与内容变更重建、`session/set_config_option` 热切模型与 effort、热切失败自愈重连、无 `session/load` 能力 CLI 内存续聊、abort 脏态销毁；
- Codex 多轮进程复用、`--version` 缓存、`mcpServer/startupStatus/updated` 就绪事件 0ms 重放、热切 effort / model 与自愈回退、`replacesTurnId` 安全释放锁、单轮 abort 清理；
- Copilot 池级常驻 HTTP MCP 桥跨轮工具调用（POST `/mcp` + Bearer 鉴权）；
- 池容量 LRU 淘汰、Idle TTL 自动回收、Claude TTL 不杀后台任务、`/keepalive status|release` 命令、与 `dsh-together-trim` 协同与卸载恢复。
