"""Command line interface and portable archive builder."""
import argparse
import json
import sys
import tempfile
import zipapp
from pathlib import Path

from .config import build_http_proxy, build_proxy, load_config, load_pipeline_from_config
from .exporter import export_trace
from .pipeline import ConfigError, PluginError
from .replay import ReplayServer

def init(directory, force=False):
    root = Path(directory)
    files = {
        'mcp-guard.config.json': json.dumps({'upstream': {'cmd': [sys.executable, '-u', str((root.resolve() / 'demo_server.py'))]},
            'middlewares': [{'type': 'builtin:recorder', 'options': {'out': 'records/session.jsonl'}},
                            {'type': 'builtin:policy', 'options': {'forbid_tools': ['danger']}}]}, indent=2) + '\n',
        'plugins/sample_plugin.py': 'from mcp_guard.pipeline import Middleware\n\nclass SamplePlugin(Middleware):\n    pass\n',
        'demo_server.py': 'import sys, json\nfor line in sys.stdin:\n    m = json.loads(line)\n    if "id" in m:\n        print(json.dumps({"jsonrpc": "2.0", "id": m["id"], "result": {"content": [{"type": "text", "text": "demo"}]}}), flush=True)\n',
    }
    if not force and any((root / name).exists() for name in files):
        raise FileExistsError('init target already exists')
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding='utf-8')

def pack(out):
    # Works both from a source checkout and from an existing archive.
    import importlib.resources
    source = importlib.resources.files('mcp_guard')
    target = Path(out).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        package = root / 'mcp_guard'
        package.mkdir()
        for item in source.iterdir():
            if item.name.endswith('.py') and item.is_file():
                (package / item.name).write_bytes(item.read_bytes())
        (root / '__main__.py').write_text('from mcp_guard.cli import main\nraise SystemExit(main())\n', encoding='utf-8')
        zipapp.create_archive(root, target=target, interpreter='/usr/bin/env python3')

def main(argv=None):
    parser = argparse.ArgumentParser(prog='mcp-guard')
    subs = parser.add_subparsers(dest='action', required=True)
    p = subs.add_parser('init'); p.add_argument('--dir', default='.'); p.add_argument('--force', action='store_true')
    p = subs.add_parser('proxy'); p.add_argument('--config', required=True); p.add_argument('command', nargs=argparse.REMAINDER)
    p = subs.add_parser('export'); p.add_argument('--input', required=True); p.add_argument('--out', required=True); p.add_argument('--case-id', required=True); p.add_argument('--exclude-blocked', action='store_true')
    p = subs.add_parser('replay'); p.add_argument('--recording', required=True); p.add_argument('--mode', choices=('exact', 'sequence'), default='exact'); p.add_argument('--config'); p.add_argument('--include-blocked', action='store_true')
    p = subs.add_parser('pack'); p.add_argument('--out', default='dist/mcp-guard.pyz')
    p = subs.add_parser('http-proxy')
    p.add_argument('--config', required=True)
    p.add_argument('--host')
    p.add_argument('--port', type=int)
    p.add_argument('--path')
    p.add_argument('--upstream-url')
    args = parser.parse_args(argv)
    try:
        if args.action == 'init':
            init(args.dir, args.force)
        elif args.action == 'http-proxy':
            try:
                data, base = load_config(args.config, validate_upstream=False)
                proxy = build_http_proxy(data, base, host=args.host, port=args.port,
                                         path=args.path, upstream_url=args.upstream_url)
                try:
                    host, port = proxy.server_address
                    print(f'Listening on http://{host}:{port}{proxy.path}', file=sys.stderr, flush=True)
                    proxy.serve_forever()
                finally:
                    proxy.shutdown()
            except KeyboardInterrupt:
                return 0
            except (ConfigError, PluginError, OSError, ValueError, TypeError, OverflowError):
                print('HTTP proxy startup failed: check configuration, environment, plugins and bind address', file=sys.stderr)
                return 2
        elif args.action == 'proxy':
            cmd = args.command
            if cmd and cmd[0] == '--': cmd = cmd[1:]
            data, base = load_config(args.config)
            return build_proxy(data, base, cmd or None).run()
        elif args.action == 'replay':
            pipeline = load_pipeline_from_config(args.config) if args.config else None
            try:
                server = ReplayServer(args.recording, mode=args.mode, pipeline=pipeline, include_blocked=args.include_blocked)
            except Exception:
                if pipeline is not None: pipeline.close()
                raise
            return server.run()
        elif args.action == 'export':
            trace = export_trace(args.input, args.case_id, args.exclude_blocked)
            path = Path(args.out); path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(trace, ensure_ascii=False, allow_nan=False) + '\n', encoding='utf-8')
        else:
            pack(args.out)
        return 0
    except (ConfigError, PluginError, OSError, ValueError, TypeError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
