import io
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

from mcp_guard.pipeline import Middleware, Node, Pipeline, RequestAction, load_plugin
from mcp_guard.protocol import CLIENT_TO_SERVER, SERVER_TO_CLIENT, decode_line, encode_line
from mcp_guard.stdio_proxy import StdioProxy

SERVER = r"""
import sys, json, time, os, threading
mode = sys.argv[1]
fast_done = threading.Event()
jobs = []

def respond(rid):
    if rid == 1:
        fast_done.wait(2)
        time.sleep(0.08)
        send(id=1, result="slow")
    else:
        send(id=2, result="fast")
        fast_done.set()

def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)

for raw in sys.stdin.buffer:
    msg = json.loads(raw)
    print("seen", json.dumps(msg), file=sys.stderr, flush=True)
    rid = msg.get("id")
    if mode == "hang":
        time.sleep(30)
    if mode == "crash":
        if rid == 2:
            os._exit(7)
        continue
    if mode == "reverse":
        if "method" in msg:
            send(method="notifications/message")
            send(method="ping", id=0)
        else:
            send(id=0, result=msg["result"])
        continue
    if mode == "noise":
        sys.stderr.write("log" * 100000 + "\n")
        sys.stderr.flush()
    if mode == "junk":
        print("debug junk")
        print("{}")
    if mode == "slow":
        job = threading.Thread(target=respond, args=(rid,))
        jobs.append(job)
        job.start()
    elif "id" in msg:
        send(id=rid, result=msg["method"])
for job in jobs:
    job.join()
print("normal EOF", file=sys.stderr)
"""


def request(rid, name):
    return dict(jsonrpc="2.0", method="tools/call", id=rid, params={"name": name})


class Audit(Middleware):
    def __init__(self):
        super().__init__()
        self.responses = []
        self.closed = False

    def on_request(self, msg, ctx):
        ctx.meta["original"] = ctx.tool_name
        return RequestAction.forward(msg)

    def on_response(self, msg, ctx):
        self.responses.append(ctx)
        return msg

    def on_close(self):
        self.closed = True


class BridgeTests(unittest.TestCase):
    def bridge(self, mode, frames, plugin=None, live=False):
        self.audit = Audit()
        nodes = [Node("audit", self.audit)]
        if plugin:
            nodes.append(Node("external", plugin))
        raw = b"".join(m if isinstance(m, bytes) else encode_line(m) for m in frames)
        output = io.BytesIO()
        source = io.BytesIO(raw)
        if live:
            read_fd, write_fd = os.pipe()
            source = os.fdopen(read_fd, "rb")
            writer = os.fdopen(write_fd, "wb", buffering=0)
            self.addCleanup(source.close)
            self.addCleanup(writer.close)
            writer.write(raw)
            if mode == "reverse":
                class Client(io.BytesIO):
                    def write(self, data):
                        if decode_line(data).get("method") == "ping":
                            writer.write(encode_line(dict(jsonrpc="2.0", id=0, result="pong")))
                            writer.close()
                        return super().write(data)
                output = Client()
        errors = io.StringIO()
        proxy = StdioProxy([sys.executable, "-u", "-c", SERVER, mode], Pipeline(nodes),
                           client_in=source, client_out=output, err_stream=errors,
                           shutdown_timeout_s=0.3 if mode == "hang" else 4)
        codes = []
        thread = threading.Thread(target=lambda: codes.append(proxy.run()), daemon=True)
        thread.start()
        thread.join(8)
        if thread.is_alive():
            if live:
                writer.close()
            proxy.process.kill()
            thread.join(2)
            self.fail("proxy did not stop")
        self.assertTrue(self.audit.closed)
        self.assertFalse(any(t.name.startswith("mcp-") for t in threading.enumerate()))
        self.assertIsNotNone(proxy.process.poll())
        self.assertEqual(codes, [proxy.process.returncode])
        self.logs = errors.getvalue()
        if mode not in ("hang", "crash"):
            self.assertEqual(codes, [0], self.logs[-500:])
            self.assertIn("normal EOF", self.logs)
        self.seen = [json.loads(s[5:]) for s in self.logs.splitlines() if s.startswith("seen ")]
        return [json.loads(line) for line in output.getvalue().splitlines()]

    def test_handshake_and_eof(self):
        frames = [dict(jsonrpc="2.0", id=0, method="initialize"),
                  dict(jsonrpc="2.0", method="notifications/initialized"),
                  dict(jsonrpc="2.0", id="", method="tools/list"), request(2, "echo")]
        out = self.bridge("echo", frames)
        self.assertEqual(self.seen, frames)
        self.assertEqual(out, [dict(jsonrpc="2.0", id=f["id"], result=f["method"])
                               for f in frames if "id" in f])

    def test_out_of_order(self):
        out = self.bridge("slow", [request(1, "A"), request(2, "B")])
        self.assertEqual([m["id"] for m in out], [2, 1])
        fast, slow = self.audit.responses
        self.assertEqual([(c.req_id, c.tool_name, c.meta["original"]) for c in (fast, slow)],
                         [(2, "B", "B"), (1, "A", "A")])
        self.assertGreaterEqual(fast.latency_ms, 0)
        self.assertGreater(slow.latency_ms, fast.latency_ms + 40)

    def test_external_deny(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "plugin.py")
            path.write_text("from mcp_guard.pipeline import Middleware, RequestAction\n"
                            "class Guard(Middleware):\n"
                            "    def on_request(self, msg, ctx):\n"
                            "        print('plugin debug')\n"
                            "        if ctx.tool_name == 'danger': return RequestAction.deny(-32001, 'no')\n"
                            "        return RequestAction.forward(msg)\n", encoding="utf8")
            out = self.bridge("echo", [request(0, "danger"), request(1, "safe")],
                              load_plugin(str(path) + ":Guard"))
        self.assertEqual(self.seen, [request(1, "safe")])
        self.assertIn("plugin debug", self.logs)
        self.assertEqual((out[0]["id"], out[0]["error"]["code"]), (0, -32001))
        self.assertTrue(self.audit.responses[0].blocked)

    def test_reverse_with_same_id(self):
        out = self.bridge("reverse", [request(0, "echo")], live=True)
        self.assertEqual(out[0]["method"], "notifications/message")
        self.assertEqual(out[1]["method"], "ping")
        self.assertEqual(out[2]["result"], "pong")
        self.assertEqual([c.direction for c in self.audit.responses],
                         [SERVER_TO_CLIENT, CLIENT_TO_SERVER])

    def test_noise(self):
        out = self.bridge("noise", [request(0, "x")])
        self.assertEqual(out, [dict(jsonrpc="2.0", id=0, result="tools/call")])
        # Proxy diagnostics can interleave with chunks of child stderr.
        # Test malformed stdout separately so the payload can be checked exactly.
        self.assertEqual(self.logs.splitlines()[1], "log" * 100000)

    def test_discard_invalid_server_frames(self):
        out = self.bridge("junk", [request(0, "x")])
        self.assertEqual(out, [dict(jsonrpc="2.0", id=0, result="tools/call")])
        self.assertEqual(self.logs.count("discarded frame"), 2)

    def test_invalid_client(self):
        out = self.bridge("echo", [b"bad\n", b"{}\n", request(1, "ok")])
        self.assertEqual([(m["id"], m["error"]["code"]) for m in out[:2]],
                         [(None, -32700), (None, -32600)])
        self.assertEqual(out[2]["id"], 1)

    def test_crash_without_client_eof(self):
        out = self.bridge("crash", [request(1, "a"), request(2, "b")], live=True)
        self.assertEqual([(m["id"], m["error"]["code"]) for m in out],
                         [(1, -32603), (2, -32603)])

    def test_shutdown_timeout(self):
        out = self.bridge("hang", [request(1, "a")])
        self.assertEqual(out[0]["error"]["code"], -32603)

    def test_start_failure(self):
        audit = Audit()
        p = Pipeline([Node("audit", audit)])
        for cmd in ("python", [], [""], [1]):
            with self.assertRaises(ValueError):
                StdioProxy(cmd, p)
        with self.assertRaises(FileNotFoundError):
            StdioProxy(["./missing-mcp-guard-test-executable"], p,
                       client_in=io.BytesIO(), client_out=io.BytesIO()).run()
        self.assertTrue(audit.closed)
