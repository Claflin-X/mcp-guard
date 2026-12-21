# mcp-guard v0.1
Python 3.10+；运行、测试与打包均仅使用标准库。仅加载可信本地插件。
- 初始化：`python -m mcp_guard init --dir PATH`；默认不覆盖，`--force` 允许覆盖示例文件。
- 代理：`python -m mcp_guard proxy --config PATH [-- cmd arg ...]`；stdout 仅供 JSON-RPC 帧，诊断走 stderr。
- 导出：`python -m mcp_guard export --input RECORD.jsonl --out TRACES.jsonl --case-id ID [--exclude-blocked]`。
- 打包：`python -m mcp_guard pack --out dist/mcp-guard.pyz`；可用 `python dist/mcp-guard.pyz` 替代模块入口。
- 配置 `upstream.cmd` 为非空字符串数组；可选 `cwd`、`env`、`shutdown_timeout_s`。env 中 `${ENV_VAR}` 启动时展开。
- `middlewares` 按请求顺序排列；支持 `builtin:policy`、`builtin:redact`、`builtin:recorder` 和 `plugin`。
- 插件项示例：`{"type":"plugin","path":"plugins/sample_plugin.py:SamplePlugin","options":{}}`；相对路径以配置目录为基准。
- 插件继承 `mcp_guard.pipeline.Middleware`，构造参数为 options 字典；`fail_mode` 默认为 `closed`。
- 默认响应脱敏；recorder 的 `out` 相对配置目录，录制快照与在线消息分离。按键名脱敏不能识别自由文本中的秘密。
- recorder 放在 policy 之前可记录策略拒绝；导出默认包含被拒绝的工具尝试。
- 三个核心文件 `protocol.py`、`pipeline.py`、`stdio_proxy.py` 为第一轮冻结基线。
- 测试：`python -m unittest discover -s tests -v`；已在 Windows 指定 Python 解释器验证。
- 未验证其他平台、Python 版本或真实 MCP 客户端；HTTP/SSE、Replay 不在 v0.1 范围。
