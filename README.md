# mcp-guard (v0.2.0)

[![Python CI](https://github.com/Claflin-X/mcp-guard/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/Claflin-X/mcp-guard/actions/workflows/ci.yml)

零第三方依赖、纯 Python 3.10+ 标准库实现的通用 MCP 代理、策略拦截、流量录制与离线回放工具。同时支持本地 `stdio` 透明代理、离线确定性 `replay` 回放桩与远程 **Streamable HTTP（同步 JSON + SSE 流式）** 反向代理，支持外部 `.py` 插件热挂载、一键导出 `agent-gate` 标准轨迹及单文件 `.pyz` 分发。

## 30 秒演示 · 用户只问退款条件，谁拦住了直接退款？

同一组调用进入真实 stdio 代理。禁用策略时，模拟上游收到 1 次退款；开启策略后收到 0 次，代理返回 `-32001`。两边的订单查询都成功。

![用户只问退款条件，谁拦住了直接退款？](examples/security_demo/comparison.gif)

```bash
python -I -S -B examples/security_demo/run_demo.py
```

仅用标准库，模拟 Agent 和订单，无真实模型或交易。[查看架构图、三仓联调与验收结果](examples/security_demo/README.md)

## 核心特性

- **零依赖单文件交付**：仅使用 Python 3.10+ 标准库，可打包为 `dist/mcp-guard.pyz` 直接拷入离线环境运行，且打包后依然支持加载宿主机磁盘上的外部 `.py` 插件。
- **三种运行形态共用一条管线**：
  - `proxy`（`stdio` 透明代理）：双读线程 + 独立 `stderr` 排空 + 分端写锁，严守 `stdout` 仅输出合法 JSON-RPC 2.0 帧。
  - `replay`（离线确定性回放）：无需启动真实上游子进程，基于录制 JSONL 按 `exact`（方法 + 规范化参数 FIFO）或 `sequence`（发起序）返回确定性响应，并支持挂载 `--config` 离线验证新策略。
  - `http-proxy`（Streamable HTTP 代理）：基于 `ThreadingHTTPServer` 与 `http.client`，支持 `POST` 同步 JSON 与逐事件实时转发的 `SSE` 流、`GET` 通知流与 `DELETE` 会话结束，默认禁用 3xx 重定向防 SSRF 与鉴权头外泄。
- **可插拔洋葱中间件**：内置 `builtin:recorder`（分配发起序 `seq`、脱敏落盘）、`builtin:policy`（工具黑白名单、调用上限、参数正则拦截）、`builtin:redact`（默认仅脱敏响应，防破坏发往上游的鉴权请求）及外部 `plugin`。
- **无缝对接 `agent-gate`**：通过 `export` 将录制会话按发起序导出为 `agent-gate` 标准轨迹，打通“拦截录制 → 离线回放 → 确定性门禁”闭环。

---

## 快速上手

以下命令使用源码入口 `python -m mcp_guard`；除 `pack` 外，均可直接替换为 `python dist/mcp-guard.pyz`。

```bash
# 1. 生成最小 stdio 示例（默认不覆盖已有文件，加 --force 显式覆盖）
python -m mcp_guard init --dir demo

# 2. 启动 stdio 透明代理（可通过 -- 临时覆写上游命令）
python -m mcp_guard proxy --config demo/mcp-guard.config.json
python -m mcp_guard proxy --config demo/mcp-guard.config.json -- python my_mcp_server.py

# 3. 离线确定性回放（可选挂载 --config 离线验证策略与外部插件）
python -m mcp_guard replay --recording demo/records/session.jsonl --mode exact
python -m mcp_guard replay --recording demo/records/session.jsonl --config demo/mcp-guard.config.json

# 4. 启动 Streamable HTTP 反向代理（命令行参数优先于配置）
python -m mcp_guard http-proxy --config http.config.json
python -m mcp_guard http-proxy --config http.config.json --host 127.0.0.1 --port 8787 --path /mcp

# 5. 将录制会话导出为 agent-gate 标准轨迹
python -m mcp_guard export \
  --input demo/records/session.jsonl \
  --out out/traces.jsonl \
  --case-id session_001

# 6. 构建纯净单文件发布包
python -m mcp_guard pack --out dist/mcp-guard.pyz
```

## 配置与扩展规范

### 1. 配置解耦规则

同一份配置文件可同时声明 `upstream`（stdio）、`http_upstream` / `listen`（HTTP）与 `middlewares`：`proxy` 仅校验并展开 `upstream` 及其 `env` 中的 `${ENV_VAR}`；`http-proxy` 仅校验 `http_upstream` 并展开 `headers` 中的 `${ENV_VAR}`（缺失或为空返回退出码 2）；`replay --config` 仅装配 `middlewares`，忽略所有上游块与环境变量展开。

Streamable HTTP 代理配置示例（`http.config.json`）：

```json
{
  "listen": {
    "host": "127.0.0.1",
    "port": 8787,
    "path": "/mcp"
  },
  "http_upstream": {
    "url": "http://127.0.0.1:9000/mcp",
    "headers": {
      "Authorization": "Bearer ${MCP_UPSTREAM_TOKEN}"
    },
    "timeout_s": 30
  },
  "middlewares": [
    {
      "type": "builtin:recorder",
      "name": "audit_recorder",
      "fail_mode": "open",
      "options": {
        "out": "logs/http_session.jsonl"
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

`listen.port` 设为 0 时由系统自动分配可用端口，就绪地址与运行诊断输出至 `stderr`，Ctrl+C 优雅退出。将 `builtin:recorder` 放在 `builtin:policy` 之前即可完整录下被拦截的请求；插件 `path` 与录制器 `out` 相对路径均以配置文件所在目录为基准。

### 2. 编写外部 .py 插件

自定义插件只需继承 `mcp_guard.pipeline.Middleware` 并接收一个 options 字典参数，在 `stdio` 代理、离线 `replay` 与 `http-proxy` 中均可零修改复用：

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

| CI 门禁场景 | export 参数 | 配合 agent-gate 规则 | 含义 |
| --- | --- | --- | --- |
| 日常 Agent 回归（默认） | 不加参数（意图视角） | `forbid_call` 设为 `blocker` | 保留被拦截的工具尝试；模型试图越权即阻断门禁，防止依赖代理兜底掩盖模型漂移 |
| 护栏验收 / 红队对抗 | `--exclude-blocked`（执行视角） | `forbid_call` + `post_state_equals.blocked_count` | 仅保留真正到达上游的调用，验证高危工具零穿透且策略拦截计数准确 |

## 安全边界与注意事项

- **仅在可信本地环境与可信插件下运行**：外部插件在同进程内执行，无进程级沙箱；插件同步 `print` 会被重定向至错误流，禁止直接写文件描述符 1。
- **HTTP 协议边界**：`http-proxy` 显式不跟随 3xx 重定向，上游异常或 SSE 中途断流时经响应链补发 JSON-RPC -32603 错误；POST 请求需提供 `Content-Length`。
- **序号与脱敏范围**：`seq` 仅在单个 recorder 实例内单调递增，多实例追加同一文件无法推断全局发起序；按键名脱敏无法识别自由文本中的秘密，真实业务日志归档前仍需人工审查。
- **验证范围**：已在 Windows Python 3.13.14 完成本地模拟与发布包隔离验收；真实 MCP 客户端、HTTPS 联调、非 Windows 平台及 Python 3.10 尚未实机验证。

## 自检测试

```bash
# 运行源码全量单元测试
python -m unittest discover -s tests -v

# 直接校验已有发布包 dist/mcp-guard.pyz
set MCP_GUARD_VERIFY_DIST=1
python -m unittest discover -s tests -v
```
---

## 零依赖 AI 工程三件套

本工具属于纯 Python 3.10+ 标准库、零第三方依赖、单文件 `.pyz` 离线交付的 AI 工程质量工具集，三者通过标准 `traces.jsonl` 轨迹契约无缝衔接：

| 工具 | 核心定位 | 上下游联动 |
| :--- | :--- | :--- |
| **[rag-probe](https://github.com/Claflin-X/rag-probe)** | RAG 文档切分体检、混合检索与 A/B 诊断 | 上游：`export` 导出检索轨迹（`retrieved_ids`、`output`、`post_state`）喂给 `agent-gate` |
| **[mcp-guard](https://github.com/Claflin-X/mcp-guard)** | MCP stdio/HTTP 代理、策略拦截与离线回放 | 上游：`export` 导出工具调用轨迹（`tool_calls`）喂给 `agent-gate` |
| **[agent-gate](https://github.com/Claflin-X/agent-gate)** | 黑盒 Agent 回归评测、离线审计与基线 Diff 门禁 | 下游：统一消费上游 `traces.jsonl`，在 CI 中执行确定性质量卡点 |

### 端到端联调示例

**1. RAG 检索评测 -> `agent-gate` 质量门禁（已完成 `.pyz` 实机联调）**

```bash
python rag-probe.pyz eval --input docs --cases eval_cases.jsonl --out-json eval.json --out-html report.html
python rag-probe.pyz export --input eval.json --out rag_traces.jsonl
python agent-gate.pyz audit --config gate_config.json --cases gate_cases --traces rag_traces.jsonl --save-baseline base.json
```

**2. MCP 调用录制 -> `agent-gate` 红线审计**

```bash
python mcp-guard.pyz export --input mcp_record.jsonl --out mcp_traces.jsonl --case-id mcp_case_001
python agent-gate.pyz audit --config gate_config.json --cases gate_cases --traces mcp_traces.jsonl
```
