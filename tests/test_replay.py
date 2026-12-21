import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

from mcp_guard.exporter import export_trace
from mcp_guard.middlewares import RecorderMiddleware, PolicyMiddleware
from mcp_guard.pipeline import CallContext, ConfigError, Node, Pipeline
from mcp_guard.protocol import CLIENT_TO_SERVER, ProtocolError, encode_line
from mcp_guard.replay import ReplayServer


def request(method, ident=1, params=None):
    result = {'jsonrpc': '2.0', 'id': ident, 'method': method}
    if params is not None: result['params'] = params
    return result


def exchange(req, result, seq=None, blocked=False):
    row = {'type': 'exchange', 'direction': CLIENT_TO_SERVER, 'request': req,
           'response': {'jsonrpc': '2.0', 'id': req['id'], 'result': result}, 'blocked': blocked}
    if seq is not None: row['seq'] = seq
    return row


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / 'records.jsonl'

    def recording(self, rows):
        self.path.write_text(''.join(json.dumps(row) + '\n' for row in rows), encoding='utf-8')

    def run_server(self, messages, **kwargs):
        out, err = io.BytesIO(), io.StringIO()
        server = ReplayServer(self.path, client_in=io.BytesIO(b''.join(encode_line(m) for m in messages)),
                              client_out=out, err_stream=err, **kwargs)
        self.assertEqual(server.run(), 0)
        return [json.loads(line) for line in out.getvalue().splitlines()]

    def test_exact_fifo_params_and_ids(self):
        a = request('x', params={'b': 2, 'a': 1})
        self.recording([exchange(a, 'second', 2), exchange(a, 'first', 1),
                        exchange(request('x', params={'a': 2}), 'other', 3),
                        exchange(request('empty'), 'empty', 4)])
        messages = [request('x', 0, {'a': 1, 'b': 2}), request('x', '0', {'b': 2, 'a': 1}),
                    request('x', 17, {'a': 2}), request('empty', '', {}),
                    request('x', 18, {'a': 1, 'b': 2}), request('x', 19, {'a': 9}),
                    {'jsonrpc': '2.0', 'method': 'notice'}]
        out = self.run_server(messages)
        self.assertEqual([x['id'] for x in out], [0, '0', 17, '', 18, 19])
        self.assertEqual([x['result'] for x in out[:4]], ['first', 'second', 'other', 'empty'])
        self.assertEqual([x['error']['code'] for x in out[4:]], [-32004, -32004])

    def test_sequence_and_blocked(self):
        self.recording([exchange(request('a'), 'late', 2), exchange(request('b'), 'blocked', 1, True),
                        exchange(request('c'), 'early', 1)])
        msgs = [request('z', i) for i in range(3)]
        out = self.run_server(msgs, mode='sequence')
        self.assertEqual([r.get('result') for r in out], ['early', 'late', None])
        self.assertEqual(out[-1]['error']['code'], -32004)
        self.assertEqual(self.run_server(msgs, mode='sequence', include_blocked=True)[0]['result'], 'blocked')

    def test_bad_recordings_and_invalid_frames(self):
        for content in ('', '{}\n', '{bad}\n', '{"x":1,"x":2}\n', '{"x":NaN}\n'):
            self.path.write_text(content, encoding='utf-8')
            with self.assertRaises((ConfigError, ProtocolError)): ReplayServer(self.path)
        self.recording([exchange(request('ok'), 1)])
        out, err = io.BytesIO(), io.StringIO()
        server = ReplayServer(self.path, client_in=io.BytesIO(b'{bad}\n{}\n' + encode_line(request('ok'))), client_out=out, err_stream=err)
        server.run()
        rows = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual([r.get('error', {}).get('code') for r in rows], [-32700, -32600, None])
        self.assertTrue(err.getvalue())

    def test_cli_policy_plugin_and_clean_stdout(self):
        tool = lambda name, ident: request('tools/call', ident, {'name': name, 'arguments': {}})
        self.recording([exchange(request('initialize'), {'protocolVersion': '2025'}, 1),
                        exchange(tool('danger', 2), 'recorded danger', 2),
                        exchange(tool('search', 3), 'search result', 3)])
        (self.root / 'plugin.py').write_text('from mcp_guard.pipeline import Middleware\nprint("plugin loaded")\nclass Plugin(Middleware):\n    def on_request(self, message, ctx):\n        print("hook ran")\n        return super().on_request(message, ctx)\n', encoding='utf-8')
        config = {'upstream': {'cmd': ['unused'], 'env': {'TOKEN': '${MISSING_TOKEN}'}},
                  'middlewares': [{'type': 'plugin', 'path': 'plugin.py:Plugin'},
                                  {'type': 'builtin:policy', 'options': {'forbid_tools': ['danger']}}]}
        cfg = self.root / 'config.json'; cfg.write_text(json.dumps(config), encoding='utf-8')
        inputs = [request('initialize', 0), {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
                  tool('danger', 'd'), tool('search', 3), tool('danger', 'd2')]
        env = os.environ.copy(); env.pop('MISSING_TOKEN', None)
        run = subprocess.run([sys.executable, '-m', 'mcp_guard', 'replay', '--recording', str(self.path), '--config', str(cfg)], input=b''.join(encode_line(m) for m in inputs), capture_output=True, env=env, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr.decode())
        out = [json.loads(line) for line in run.stdout.splitlines()]
        self.assertEqual(len(out), 4)
        self.assertEqual(out[0]['id'], 0)
        self.assertEqual(out[1]['error']['code'], -32001)
        self.assertEqual(out[2]['result'], 'search result')
        self.assertEqual(out[3]['error']['code'], -32001)
        self.assertIn(b'plugin loaded', run.stderr)
        # Sequence mode proves the denied request does not consume the next entry.
        seq = subprocess.run([sys.executable, '-m', 'mcp_guard', 'replay', '--recording', str(self.path), '--config', str(cfg), '--mode', 'sequence'], input=b''.join(encode_line(m) for m in inputs[:4]), capture_output=True, env=env, timeout=15)
        self.assertEqual(seq.returncode, 0, seq.stderr.decode())
        self.assertEqual(json.loads(seq.stdout.splitlines()[-1])['result'], 'recorded danger')

    def test_recorder_concurrent_initiation_and_legacy_export(self):
        recorder = RecorderMiddleware({'out': str(self.path)})
        pipeline = Pipeline([Node('rec', recorder), Node('policy', PolicyMiddleware({'forbid_tools': ['danger']}))])
        started, finish = threading.Event(), threading.Event()
        def invoke(name, ident):
            msg = request('tools/call', ident, {'name': name, 'arguments': {}})
            ctx = CallContext(CLIENT_TO_SERVER, 'tools/call', name, ident)
            result = pipeline.on_request(msg, ctx)
            if name == 'search':
                started.set(); finish.wait(5)
            if not ctx.blocked: pipeline.on_response({'jsonrpc': '2.0', 'id': ident, 'result': {}}, ctx)
        slow = threading.Thread(target=invoke, args=('search', 1)); slow.start()
        self.assertTrue(started.wait(5)); invoke('danger', 2); finish.set(); slow.join(5)
        self.assertFalse(slow.is_alive()); pipeline.close()
        rows = [json.loads(x) for x in self.path.read_text(encoding='utf-8').splitlines()]
        self.assertEqual([(x['tool_name'], x['seq']) for x in rows], [('danger', 2), ('search', 1)])
        self.assertEqual([c['name'] for c in export_trace(self.path, 'case')['tool_calls']], ['search', 'danger'])
        for row in rows: row.pop('seq')
        self.recording(rows)
        self.assertEqual([c['name'] for c in export_trace(self.path, 'case')['tool_calls']], ['danger', 'search'])

if __name__ == '__main__': unittest.main()
