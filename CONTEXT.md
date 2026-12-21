# mcp-guard v0.2.0
Python 3.10+，仅标准库。下列命令前加 `python -m mcp_guard` 或 `python dist/mcp-guard.pyz`。
- `init --dir PATH [--force]` 生成 stdio 示例，默认不覆盖。
- `proxy --config PATH [-- cmd arg ...]` 使用 upstream 或命令行指定的子进程。
- `replay --recording LOG [--mode exact|sequence] [--config PATH] [--include-blocked]` 纯离线，仅装配中间件。
- exact 按方法和规范化参数 FIFO 匹配，sequence 按发起序消费，默认跳过拦截。
- `http-proxy --config PATH [--host HOST] [--port PORT] [--path PATH] [--upstream-url URL]` 命令行优先。
- HTTP 最小配置示例 `{"http_upstream":{"url":"http://127.0.0.1:9000/mcp"},"listen":{"port":0}}`。
- listen 默认 127.0.0.1:8787/mcp，端口 0 自动分配。就绪地址和诊断写 stderr，Ctrl+C 退出。
- http_upstream.timeout_s 默认 30 秒。headers 的 `${ENV_VAR}` 仅 HTTP 启动时展开，缺失或空值退出 2。
- POST 需 Content-Length，支持单条 JSON-RPC、同步 JSON 与 SSE；GET 通知流，DELETE 结束会话。
- 不跟随跳转。上游异常返回安全错误，未完成请求经响应链补 -32603。仅在可信本地环境使用。
- `export --input LOG --out TRACES --case-id ID [--exclude-blocked]` 导出 agent-gate 轨迹。
- `pack [--out dist/mcp-guard.pyz]` 重建发布包。
- middlewares 支持 builtin:recorder、builtin:policy、builtin:redact 和可信磁盘插件 file.py:Class，路径相对配置目录。
- recorder 放在 policy 前可记录拒绝。按键名脱敏无法识别任意自由文本秘密。
- 同一 recorder 按发起序分配 seq，按完成序落盘。排序用有效正整数 seq 或行号，同值按行号；跨实例无全局序。
- proxy/replay 的 stdout 仅输出协议帧。protocol.py、pipeline.py、stdio_proxy.py 冻结于 v0.1.0。
- `python -m unittest discover -s tests -v`。设置 MCP_GUARD_VERIFY_DIST=1 可直接校验已有发布包。
- Windows Python 3.13.14 已做本机模拟验收；真实 MCP 客户端、HTTPS 联调、其他平台与 Python 版本未验证。
