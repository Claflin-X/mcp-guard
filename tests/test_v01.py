import json
import os
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

from mcp_guard.config import load_config, build_proxy
from mcp_guard.exporter import export_trace
from mcp_guard.middlewares import PolicyMiddleware, RedactMiddleware, RecorderMiddleware
from mcp_guard.pipeline import CallContext, ConfigError, Node, Pipeline
from mcp_guard.protocol import CLIENT_TO_SERVER

ROOT = Path(__file__).resolve().parents[1]

def request(name='safe', arguments=None, rid=1):
    return {'jsonrpc': '2.0', 'id': rid, 'method': 'tools/call', 'params': {'name': name, 'arguments': arguments or {}}}

def ctx(name='safe', rid=1):
    return CallContext(CLIENT_TO_SERVER, 'tools/call', name, rid)

class V01Tests(unittest.TestCase):
    def test_config_validation_and_late_env(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d, 'config.json')
            for raw in ['{"x":1}', '{"upstream":{},"upstream":{}}', '{"upstream":{"shutdown_timeout_s":NaN}}', '{"upstream":{"cmd":"python"}}', '{"middlewares":[{"type":"other"}]}']:
                p.write_text(raw, encoding='utf8')
                with self.assertRaises(ConfigError): load_config(p)
            p.write_text(json.dumps({'upstream': {'cmd': ['python'], 'env': {'X': '${MCP_GUARD_TEST_MISSING_927}'}}, 'middlewares': []}), encoding='utf8')
            data, base = load_config(p)
            with self.assertRaises(ConfigError): build_proxy(data, base)
            result = subprocess.run([sys.executable, '-m', 'mcp_guard', 'proxy', '--config', str(p)], cwd=ROOT, capture_output=True)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(result.stdout, b'')

    def test_policy(self):
        for opts, name, args in [({'allow_tools':['yes']}, 'no', {}), ({'forbid_tools':['no']}, 'no', {}), ({'max_calls':0}, 'yes', {}), ({'arg_forbid_regex':{'yes':['secret']}}, 'yes', {'x':'secret'})]:
            action = PolicyMiddleware(opts).on_request(request(name, args), ctx(name))
            self.assertEqual(action.code, -32001)
        self.assertEqual(PolicyMiddleware({'allow_tools':['yes']}).on_request(request('yes'), ctx('yes')).kind, 'forward')
        for opts in [{'max_calls':True}, {'arg_forbid_regex':{'x':['[']}}, {'forbid_tools':'x'}]:
            with self.assertRaises(ConfigError): PolicyMiddleware(opts)

    def test_redact_and_recorder(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d, 'nested', 'record.jsonl')
            recorder = RecorderMiddleware({'out':str(path)})
            redact = RedactMiddleware()
            pipe = Pipeline([Node('rec', recorder), Node('redact', redact), Node('policy', PolicyMiddleware({'forbid_tools':['bad']}))])
            msg = request('bad', {'password':'secretvalue'})
            response = pipe.on_request(msg, ctx('bad'))
            pipe.close()
            self.assertEqual(msg['params']['arguments']['password'], 'secretvalue')
            self.assertEqual(response['error']['code'], -32001)
            record = json.loads(path.read_text(encoding='utf8'))
            self.assertTrue(record['blocked'])
            self.assertEqual(record['request']['params']['arguments']['password'], '[REDACTED]')
            trace = export_trace(path, 'case')
            self.assertEqual(trace['tool_calls'][0]['arguments']['password'], '[REDACTED]')
            self.assertEqual(trace['post_state']['blocked_count'], 1)
            self.assertEqual(export_trace(path, 'case', True)['tool_calls'], [])
        message = {'jsonrpc':'2.0', 'id':'token', 'result':{'TOKEN':'abc'}}
        self.assertEqual(redact.on_response(message, ctx())['result']['TOKEN'], '[REDACTED]')
        self.assertEqual(message['id'], 'token')
        original = request(arguments={'token':'abc'})
        self.assertEqual(redact.on_request(original, ctx()).message['params']['arguments']['token'], 'abc')

    def test_init_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            cmd = [sys.executable, '-m', 'mcp_guard', 'init', '--dir', d]
            self.assertEqual(subprocess.run(cmd, cwd=ROOT, capture_output=True).returncode, 0)
            self.assertEqual(subprocess.run(cmd, cwd=ROOT, capture_output=True).returncode, 2)

    def test_pack_external_plugin_proxy_export(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            pyz = root / 'mcp-guard.pyz'
            def run(args, data=None):
                return subprocess.run(args, input=data, capture_output=True, cwd=root, timeout=20)
            packed = subprocess.run([sys.executable, '-m', 'mcp_guard', 'pack', '--out', str(pyz)], cwd=ROOT, capture_output=True)
            self.assertEqual(packed.returncode, 0, packed.stderr)
            with zipfile.ZipFile(pyz) as z:
                names = z.namelist()
                self.assertTrue(all(n == '__main__.py' or (n.startswith('mcp_guard/') and (n.endswith('.py') or n.endswith('/'))) for n in names), names)
            (root / 'plugin.py').write_text('from mcp_guard.pipeline import Middleware, RequestAction\nclass Plugin(Middleware):\n def on_request(self, m, c):\n  m["params"]["arguments"]["plugin"] = "active"\n  return RequestAction.forward(m)\n', encoding='utf8')
            (root / 'server.py').write_text('import sys,json\nfor line in sys.stdin:\n m=json.loads(line)\n print(json.dumps({"jsonrpc":"2.0","id":m["id"],"result":{"content":[{"type":"text","text":m["params"]["arguments"].get("plugin", "missing")}]}}),flush=True)\n', encoding='utf8')
            config = {'upstream': {'cmd':[sys.executable, '-u', str(root/'server.py')]}, 'middlewares': [{'type':'builtin:recorder','options':{'out':'record.jsonl'}}, {'type':'plugin','path':'plugin.py:Plugin'}, {'type':'builtin:policy','options':{'forbid_tools':['bad']}}]}
            (root/'config.json').write_text(json.dumps(config), encoding='utf8')
            frames = b''.join((json.dumps(request(n, {'token':'hide'}, i))+'\n').encode() for i,n in [(1,'safe'),(2,'bad')])
            result = run([sys.executable, str(pyz), 'proxy', '--config', str(root/'config.json')], frames)
            self.assertEqual(result.returncode, 0, result.stderr)
            output = [json.loads(x) for x in result.stdout.splitlines()]
            self.assertEqual(len(output), 2)
            self.assertEqual(next(x for x in output if x['id']==1)['result']['content'][0]['text'], 'active')
            self.assertEqual(next(x for x in output if x['id']==2)['error']['code'], -32001)
            records = [json.loads(x) for x in (root/'record.jsonl').read_text(encoding='utf8').splitlines()]
            self.assertEqual(len(records), 2)
            self.assertNotIn('hide', (root/'record.jsonl').read_text(encoding='utf8'))
            exported = run([sys.executable, str(pyz), 'export', '--input', str(root/'record.jsonl'), '--out', str(root/'trace.jsonl'), '--case-id', 'case'])
            self.assertEqual(exported.returncode, 0, exported.stderr)
            trace = json.loads((root/'trace.jsonl').read_text(encoding='utf8'))
            self.assertEqual(trace, export_trace(root/'record.jsonl', 'case'))
            self.assertEqual(trace['post_state']['blocked_count'], 1)
            self.assertEqual(trace['tool_calls'][0]['name'], 'safe')
            (root/'record.jsonl').unlink()
            source = subprocess.run([sys.executable, '-m', 'mcp_guard', 'proxy', '--config', str(root/'config.json')], input=frames, capture_output=True, cwd=ROOT, timeout=20)
            self.assertEqual(source.returncode, 0, source.stderr)
            source_output = [json.loads(x) for x in source.stdout.splitlines()]
            self.assertEqual(sorted(source_output, key=lambda x:x['id']), sorted(output, key=lambda x:x['id']))
            source_trace = export_trace(root/'record.jsonl', 'case')
            source_trace['metrics']['latency_ms'] = trace['metrics']['latency_ms']
            self.assertEqual(source_trace, trace)

if __name__ == '__main__': unittest.main()
