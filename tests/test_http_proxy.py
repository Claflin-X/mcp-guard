import http.client
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
import zipfile
from contextlib import redirect_stderr
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from mcp_guard.cli import main
from mcp_guard.config import build_http_proxy, load_pipeline_from_config
from mcp_guard.exporter import export_trace
from mcp_guard.pipeline import ConfigError

ROOT = Path(__file__).resolve().parents[1]
TOKEN = 'only-a-test-credential'
PLUGIN = """from mcp_guard.pipeline import Middleware, RequestAction
class Hook(Middleware):
    def on_request(self, m, ctx):
        m['params']['arguments'] = {'plugin': True}
        return RequestAction.forward(m)
    def on_notification(self, m, ctx):
        if m['method'] != 'drop':
            m['via'] = ctx.direction
            return m
    def on_response(self, m, ctx):
        if ctx.tool_name == 'fail':
            raise RuntimeError('closed')
        m['hook'] = True
        return m
"""


def frame(name, rid=1):
    return json.dumps(dict(jsonrpc='2.0', method='tools/call', id=rid,
                           params=dict(name=name)), indent=2).encode()


class Remote(BaseHTTPRequestHandler):
    def handle_call(self):
        msg = json.loads(self.rfile.read(int(self.headers.get('Content-Length', 0)))) if self.command == 'POST' else {}
        self.server.calls.append((self.command, self.headers, msg))
        name = msg.get('params', {}).get('name', self.command)
        auth = self.headers.get('Authorization', '')
        if name in ('redirect', 'error'):
            self.send_response_only(302 if name == 'redirect' else 500, auth)
            self.send_header('Location', self.server.url + '/other')
            self.send_header('X-Error', auth)
            self.end_headers()
            self.wfile.write(auth.encode())
            return
        if name in ('DELETE', 'POST'):
            self.send_response_only(204 if name == 'DELETE' else 202)
            self.end_headers()
            return
        stream = name in ('slow', 'GET', 'broken', 'timeout', 'idle', 'sse-echo')
        self.send_response_only(200)
        self.send_header('Content-Type', 'text/event-stream' if stream else 'application/json')
        self.send_header('Mcp-Session-Id', 'returned')
        self.send_header('Connection', 'X-Hop')
        self.send_header('X-Hop', 'private')
        self.send_header('X-Echo', auth)
        self.end_headers()
        result = dict(jsonrpc='2.0', id=msg.get('id'), result=auth if 'echo' in name else msg['params'] if msg else {})
        raw = json.dumps(result).encode()
        if not stream:
            self.wfile.write(raw)
            return
        self.wfile.write(b'event: message\r\nid: first\r\nretry: 30\r\ndata: {"jsonrpc":"2.0",\r\ndata: "method":"progress"}\r\n\r\n')
        self.wfile.flush()
        if name in ('GET', 'broken'):
            return
        if name in ('idle', 'timeout'):
            self.connection.settimeout(4)
            try:
                self.connection.recv(1)
            finally:
                self.server.eof.set()
            return
        if name == 'slow' and not self.server.release.wait(6):
            return
        self.wfile.write(b'data: ' + raw + b'\n\n')

    do_POST = do_DELETE = do_GET = handle_call


class HttpTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / 'hook.py').write_text(PLUGIN, encoding='utf8')
        self.log = self.root / 'log'
        self.config = self.root / 'config.json'
        remote = self.remote = ThreadingHTTPServer(('127.0.0.1', 0), Remote)
        remote.url = 'http://%s:%d/service' % remote.server_address
        remote.calls = []
        remote.release = threading.Event()
        remote.eof = threading.Event()
        thread = threading.Thread(target=remote.serve_forever, args=(0.03,))
        thread.start()
        self.addCleanup(remote.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(remote.shutdown)
        self.data = dict(listen=dict(port=0), http_upstream=dict(url=remote.url, timeout_s=3,
                         headers={'Authorization': 'Bearer $' + '{MCP_GUARD_TEST_KEY}'}),
                         middlewares=[dict(type='builtin:recorder', options=dict(out='log')),
                                      dict(type='builtin:policy', options=dict(forbid_tools=['danger'])),
                                      dict(type='plugin', path='hook.py:Hook')])
        self.config.write_text(json.dumps(self.data), encoding='utf8')

    def start(self):
        with patch.dict(os.environ, MCP_GUARD_TEST_KEY=TOKEN):
            self.proxy = build_http_proxy(self.data, self.root)
        self.address = self.proxy.start()
        self.addCleanup(self.proxy.shutdown)
        self.addCleanup(self.remote.release.set)

    def call(self, body=None, method='POST', path='/mcp', port=None):
        client = http.client.HTTPConnection('127.0.0.1', port or self.address[1], timeout=3)
        self.addCleanup(client.close)
        client.request(method, path, body, {'Mcp-Session-Id': 'original', 'MCP-Protocol-Version': 'test',
            'Connection': 'X-Remove', 'X-Remove': 'private', 'Last-Event-ID': 'last',
            'Accept': 'text/event-stream, application/json'})
        r = client.getresponse()
        self.addCleanup(r.close)
        return r

    def test_sync_and_session(self):
        self.start()
        r = self.call(frame('ok'))
        self.assertEqual(r.status, 200)
        self.assertEqual(r.headers['Mcp-Session-Id'], 'returned')
        self.assertIsNone(r.headers['X-Hop'])
        self.assertIsNone(r.headers['X-Echo'])
        self.assertTrue(json.load(r)['result']['arguments']['plugin'])
        self.assertEqual(self.call(method='DELETE').status, 204)
        self.assertEqual(self.remote.calls[-1][0], 'DELETE')
        for _, headers, _ in self.remote.calls:
            self.assertEqual(headers['Mcp-Session-Id'], 'original')
            self.assertEqual(headers['MCP-Protocol-Version'], 'test')
            self.assertEqual(headers['Last-Event-ID'], 'last')
            self.assertEqual(headers['Authorization'], 'Bearer ' + TOKEN)
            self.assertIsNone(headers['X-Remove'])
        self.assertEqual(self.call(path='/other').status, 404)

    def test_invalid_and_notifications(self):
        self.start()
        for raw, code in [(b'\xff', -32700), (b'{"a":1,"a":2}', -32700), (b'NaN', -32700),
                          (b'Infinity', -32700), (b'[]', -32600), (b'{}', -32600)]:
            r = self.call(raw)
            self.assertEqual(r.status, 400)
            self.assertEqual(json.load(r)['error']['code'], code)
        self.assertEqual(self.call(b'{"jsonrpc":"2.0","method":"drop"}').status, 202)
        self.assertFalse(self.remote.calls)
        self.assertEqual(self.call(b'{"jsonrpc":"2.0","method":"pass"}').status, 202)
        self.assertEqual(self.remote.calls[-1][2]['via'], 'client_to_server')
        self.assertIn(b'server_to_client', self.call(method='GET').read())

    def test_concurrent_stream_policy_and_export(self):
        self.start()
        r = self.call(frame('slow'))
        self.assertEqual(r.headers.get_content_type(), 'text/event-stream')
        self.assertEqual([r.readline() for _ in range(3)], [b'event: message\n', b'id: first\n', b'retry: 30\n'])
        self.assertEqual(json.loads(r.readline()[6:])['via'], 'server_to_client')
        self.assertEqual(r.readline(), b'\n')
        fast = self.call(frame('danger', 2))
        self.assertEqual(fast.status, 200)
        self.assertEqual(json.load(fast)['error']['code'], -32001)
        self.assertEqual(len(self.remote.calls), 1)
        self.remote.release.set()
        final = json.loads(r.read()[6:])
        self.assertEqual(final['id'], 1)
        self.assertTrue(final['hook'])
        self.proxy.shutdown()
        self.assertFalse(self.proxy._active)
        self.assertFalse(self.proxy._thread.is_alive())
        rows = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertEqual([(x['seq'], x['req_id'], x['blocked']) for x in rows if x['type'] == 'exchange'],
                         [(2, 2, True), (1, 1, False)])
        t = export_trace(self.log, 'mixed')
        self.assertEqual(set(t), {'case_id','tool_calls','retrieved_ids','output','post_state','metrics'})
        self.assertEqual(t['tool_calls'], [dict(name='slow', arguments={}), dict(name='danger', arguments={})])
        self.assertEqual(t['post_state'], dict(total_exchanges=2, blocked_count=1, blocked_tools=['danger'], error_count=1))
        self.assertEqual(t['metrics']['steps'], 2)
        self.assertGreater(t['metrics']['latency_ms'], 0)

    def test_stream_failure(self):
        self.data['http_upstream']['timeout_s'] = 0.4
        self.start()
        for name in ('broken', 'timeout', 'sse-echo'):
            body = self.call(frame(name)).read()
            self.assertNotIn(TOKEN.encode(), body)
            self.assertEqual(json.loads(body.split(b'data: ')[-1])['error']['code'], -32603)
        self.assertNotIn(TOKEN, self.log.read_text())
        rows = [json.loads(x) for x in self.log.read_text().splitlines()]
        self.assertEqual([x['response']['error']['code'] for x in rows if 'response' in x], [-32603]*3)

    def test_disconnect(self):
        self.start()
        r = self.call(frame('idle'))
        r.readline()
        r.close()
        self.assertTrue(self.remote.eof.wait(2))

    def test_shutdown_in_flight(self):
        self.start()
        r = self.call(frame('idle'))
        self.assertTrue(r.readline())
        self.proxy.shutdown()
        self.assertTrue(self.remote.eof.wait(2))
        self.assertFalse(self.proxy._active)
        self.assertTrue(self.proxy.pipeline.nodes[0].middleware.file.closed)
        row = json.loads(self.log.read_text().splitlines()[-1])
        self.assertEqual(row['response']['error']['code'], -32603)

    def test_security(self):
        errors = io.StringIO()
        with redirect_stderr(errors):
            self.start()
            for i, name in enumerate(('redirect', 'error', 'echo', 'fail'), 1):
                r = self.call(frame(name))
                self.assertEqual(len(self.remote.calls), i)
                self.assertNotIn(TOKEN, str(r.headers) + r.reason)
                body = r.read()
                self.assertNotIn(TOKEN.encode(), body)
                self.assertEqual(json.loads(body)['error']['code'], -32603)
        self.assertNotIn(TOKEN, errors.getvalue() + self.log.read_text())

    def test_configuration(self):
        with patch.dict(os.environ), redirect_stderr(io.StringIO()):
            for value in (None, ''):
                if value is None:
                    os.environ.pop('MCP_GUARD_TEST_KEY', None)
                else:
                    os.environ['MCP_GUARD_TEST_KEY'] = value
                self.assertEqual(main(['http-proxy','--config',str(self.config)]), 2)
                load_pipeline_from_config(self.config).close()
        for url in ('ftp://host', 'http://', 'http://bad host', 'http://user@host', 'http://host:90000'):
            with self.assertRaises(ConfigError):
                build_http_proxy(dict(http_upstream=dict(url=url)), self.root)
        for listen in (dict(port=True), dict(port=-1), dict(port=65536), dict(path='mcp')):
            with self.assertRaises(ConfigError):
                build_http_proxy(dict(http_upstream=dict(url=self.remote.url), listen=listen), self.root)
        with patch.dict(os.environ, MCP_GUARD_TEST_KEY=TOKEN), redirect_stderr(io.StringIO()):
            args = ['http-proxy','--config',str(self.config)]
            with patch('mcp_guard.http_proxy.HttpProxy.service_actions', side_effect=KeyboardInterrupt):
                self.assertEqual(main(args), 0)
            with patch('mcp_guard.http_proxy.HttpProxy.serve_forever', side_effect=AssertionError):
                self.assertEqual(main(args + ['--port', str(self.remote.server_port)]), 2)

    def test_isolated_release(self):
        archive = self.root / 'dist/mcp-guard.pyz'
        archive.parent.mkdir()
        if os.environ.get('MCP_GUARD_VERIFY_DIST') == '1':
            shutil.copyfile(ROOT / 'dist/mcp-guard.pyz', archive)
        else:
            subprocess.run([sys.executable, '-m', 'mcp_guard', 'pack', '--out', str(archive)],
                           cwd=ROOT, check=True, timeout=10)
        sources = list((ROOT / 'mcp_guard').glob('*.py'))
        with zipfile.ZipFile(archive) as z:
            expected = {'mcp_guard/' + p.name for p in sources} | {'__main__.py'}
            self.assertEqual(sorted(x for x in z.namelist() if x != 'mcp_guard/'), sorted(expected))
            for p in sources:
                self.assertEqual(z.read('mcp_guard/' + p.name), p.read_bytes())
        results = []
        for zipped in (False, True):
            cwd = self.root / ('zip' if zipped else 'source')
            cwd.mkdir()
            shutil.copyfile(self.root / 'hook.py', cwd / 'hook.py')
            if zipped:
                cmd = [sys.executable, '-I', '-S', str(archive)]
            else:
                (cwd / 'mcp_guard').mkdir()
                for p in sources:
                    shutil.copyfile(p, cwd / 'mcp_guard' / p.name)
                cmd = [sys.executable, '-E', '-S', '-m', 'mcp_guard']

            def run(*args, body=b'', code=0):
                proc = subprocess.run(cmd + list(args), cwd=cwd, input=body, capture_output=True,
                                      timeout=10, env=dict(os.environ, MCP_GUARD_TEST_KEY=''))
                self.assertEqual(proc.returncode, code, proc.stderr)
                if not body:
                    self.assertEqual(proc.stdout, b'')
                return proc.stdout

            run('init', '--dir', '.')
            cfg = 'test.json'
            self.data['upstream'] = dict(cmd=[sys.executable, '-u', str(cwd / 'demo_server.py')])
            (cwd / cfg).write_text(json.dumps(self.data), encoding='utf8')
            run('http-proxy', '--config', cfg, code=2)
            request = frame('ok').replace(b'\n', b'') + b'\n'
            out = run('proxy', '--config', cfg, body=request)
            self.assertTrue(json.loads(out)['hook'])
            self.assertEqual(len(out.splitlines()), 1)
            self.assertEqual(run('replay', '--recording', 'log', body=request), out)
            run('export', '--input', 'log', '--out', 'trace', '--case-id', 'release')
            trace = json.loads((cwd / 'trace').read_text())
            self.assertEqual(trace['output'], 'demo')
            trace['metrics'].pop('latency_ms')
            # An independent recorder for HTTP, so launch sequences don't overlap.
            # Trigger a real KeyboardInterrupt in the subprocess after delivery.
            with (cwd / 'hook.py').open('a', encoding='utf8') as plugin:
                plugin.write("""
class StopAfterReply(Hook):
    def on_response(self, m, ctx):
        import threading, _thread
        threading.Timer(0.3, _thread.interrupt_main).start()
        return super().on_response(m, ctx)
""")
            http_config = deepcopy(self.data)
            http_config['middlewares'][-1]['path'] = 'hook.py:StopAfterReply'
            http_config['middlewares'][0]['options']['out'] = 'http-log'
            (cwd / cfg).write_text(json.dumps(http_config), encoding='utf8')
            args = ['http-proxy', '--config', cfg, '--host', '127.0.0.1', '--port', '0',
                    '--path', '/custom', '--upstream-url', self.remote.url]
            with subprocess.Popen(cmd + args, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  env=dict(os.environ, MCP_GUARD_TEST_KEY=TOKEN)) as proc:
                timer = threading.Timer(10, proc.kill)
                timer.start()
                try:
                    ready = proc.stderr.readline()
                    self.assertRegex(ready, rb'Listening on http://127\.0\.0\.1:\d+/custom')
                    port = int(ready.split(b':')[-1].split(b'/')[0])
                    reply = json.load(self.call(frame('ok'), path='/custom', port=port))
                    self.assertTrue(reply['hook'])
                    self.assertTrue(reply['result']['arguments']['plugin'])
                    self.assertEqual(proc.wait(timeout=5), 0)
                finally:
                    timer.cancel()
                    if proc.poll() is None:
                        proc.terminate()
                    stdout, stderr = proc.communicate(timeout=5)
                self.assertEqual(stdout, b'')
                self.assertNotIn(TOKEN.encode(), ready + stderr)
            run('export', '--input', 'http-log', '--out', 'http-trace', '--case-id', 'http')
            self.assertEqual(json.loads((cwd / 'http-trace').read_text())['metrics']['steps'], 1)
            results.append((out, trace, reply))
        self.assertEqual(*results)
