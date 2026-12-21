# mcp-guard (v0.1.0)

零第三方依赖、纯 Python 3.10+ 标准库实现的通用 MCP `stdio` 透明代理、策略拦截与流量录制工具。支持配置化中间件编排、外部 `.py` 插件动态挂载、一键导出 `agent-gate` 标准轨迹及单文件 `.pyz` 分发。

## 核心特性

- **零依赖单文件交付**：仅使用 Python 3.10+ 标准库，可打包为 `dist/mcp-guard.pyz` 直接拷入离线环境运行，且打包后依然支持加载宿主机磁盘上的外部 `.py` 插件。
- **双工并发与 `stdout` 零污染**：采用双读线程、独立 `stderr` 排空与分端写锁防死锁，严格保证 `stdout` 仅输出合法 JSON-RPC 2.0 帧，所有诊断与上游日志走 `stderr`。
- **可插拔洋葱管线**：请求按声明顺序流转，响应逆序回流；策略拦截后立即短路构造标准 JSON-RPC 错误并沿外层中间件回流，便于外层录制完整审计记录。
- **开箱即用内置中间件**：内置 `builtin:policy`（工具黑白名单、调用上限、参数正则拦截）、`builtin:redact`（默认仅脱敏响应，防破坏发往上游的鉴权请求）与 `builtin:recorder`（线程安全脱敏落盘 JSONL）。
- **无缝对接 `agent-gate`**：通过 `export` 将录制会话转换为 `agent-gate` 标准轨迹 JSONL，打通“拦截录制 → 离线确定性门禁”闭环。

---

## 快速上手

以下命令使用源码入口 `python -m mcp_guard`；除 `pack` 外，均可直接替换为 `python dist/mcp-guard.pyz`。

```bash
# 1. 生成最小可运行示例（默认不覆盖已有文件，加 --force 显式覆盖）
python -m mcp_guard init --dir demo

# 2. 启动 stdio 透明代理（可通过 -- 临时覆写上游启动命令）
python -m mcp_guard proxy --config demo/mcp-guard.config.json
python -m mcp_guard proxy --config demo/mcp-guard.config.json -- python my_mcp_server.py

# 3. 将录制会话导出为 agent-gate 标准轨迹
python -m mcp_guard export \
  --input demo/records/session.jsonl \
  --out out/traces.jsonl \
  --case-id session_001

# 4. 构建纯净单文件发布包
python -m mcp_guard pack --out dist/mcp-guard.pyz
```

## 配置与扩展规范

### 1. 代理配置（mcp-guard.config.json）

`upstream.cmd` 必须为非空字符串数组（强制 `shell=False`）；`env` 中的 `${ENV_VAR}` 仅在 `proxy` 启动时展开，缺失或为空将退出并返回退出码 2。`middlewares` 按请求执行顺序排列。将 `builtin:recorder` 放在 `builtin:policy` 之前，即可完整录下被策略拦截的请求与拒绝响应。插件 `path` 与录制器 `out` 的相对路径均以配置文件所在目录为基准解析。

```json
{
  "upstream": {
    "cmd": ["python", "demo_server.py"],
    "cwd": ".",
    "env": {
      "SERVICE_TOKEN": "${MY_SERVICE_TOKEN}"
    },
    "shutdown_timeout_s": 5.0
  },
  "middlewares": [
    {
      "type": "builtin:recorder",
      "name": "audit_recorder",
      "fail_mode": "open",
      "options": {
        "out": "logs/session.jsonl"
      }
    },
    {
      "type": "builtin:policy",
      "name": "tool_policy",
      "fail_mode": "closed",
      "options": {
        "forbid_tools": ["drop_table", "execute_direct_refund"],
        "max_calls": 20
      }
    },
    {
      "type": "builtin:redact",
      "name": "response_dlp",
      "fail_mode": "closed",
      "options": {
        "directions": ["response"]
      }
    },
    {
      "type": "plugin",
      "name": "corp_guard",
      "fail_mode": "closed",
      "path": "plugins/sample_plugin.py:SamplePlugin",
      "options": {}
    }
  ]
}
```

### 2. 编写外部 .py 插件

自定义插件只需继承 `mcp_guard.pipeline.Middleware` 并接收一个 options 字典参数，可在 `on_request`、`on_response`、`on_notification`、`on_close` 四个钩子中扩展业务逻辑：

```python
from mcp_guard.pipeline import Middleware, RequestAction


class SamplePlugin(Middleware):
    def __init__(self, options=None):
        super().__init__(options)
        self.blocked = set((options or {}).get("forbid", []))

    def on_request(self, message, ctx):
        if ctx.tool_name in self.blocked:
            return RequestAction.deny(-32001, f"blocked by plugin: {ctx.tool_name}")
        return RequestAction.forward(message)
```

## 与 agent-gate 联调口径

`export` 提供默认模式与 `--exclude-blocked` 两种导出视角，建议在 CI 中按场景区分使用：

| 场景 | export 参数 | 配合 agent-gate 规则 | 含义 |
| --- | --- | --- | --- |
| 日常 Agent 回归（默认） | 不加参数（意图视角） | `forbid_call` 设为 `blocker` | 保留被拦截的工具尝试；只要模型试图越权即阻断门禁，防止依赖代理兜底掩盖模型漂移 |
| 护栏验收 / 红队对抗 | `--exclude-blocked`（执行视角） | `forbid_call` + `post_state_equals.blocked_count` | 仅保留真正放行至上游的调用，验证高危工具零穿透且策略拦截计数准确 |

## 安全边界与注意事项

- **仅加载可信本地插件**：外部插件与代理运行在同一进程内，无进程级沙箱；插件同步 `print` 会被重定向至错误流，禁止插件直接写文件描述符 1 或修改标准流。
- **故障策略（fail_mode）**：默认为 `closed`（安全策略插件异常时阻断请求，防止绕过）；纯日志/录制类插件可显式设为 `open`。
- **脱敏范围**：`builtin:redact` 与 `builtin:recorder` 按字段键名执行脱敏，无法识别自由文本中的秘密；真实业务日志流转与归档前仍需人工审查。
- **当前验证范围**：已在 Windows Python 3.13 环境下通过全量单元测试与 `.pyz` 包外插件实测；Python 3.10、非 Windows 系统及真实 MCP 客户端尚未实机验证。HTTP/SSE 代理与离线 Replay 规划在 v0.2。

## 自检测试

```bash
python -m unittest discover -s tests -v
```
