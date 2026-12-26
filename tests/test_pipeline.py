import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mcp_guard.pipeline import (
    CallContext, ConfigError, Middleware, Node, Pipeline, PluginError,
    RequestAction, load_plugin,
)
from mcp_guard.protocol import CLIENT_TO_SERVER

NOTE = dict(jsonrpc="2.0", method="x")
REQ = dict(NOTE, id=0)
RES = dict(jsonrpc="2.0", id=0, result={"secret": True})


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.ctx = CallContext(CLIENT_TO_SERVER, "x", req_id=0)
        self.err = io.StringIO()

    def test_short_request_latency(self):
        from mcp_guard.protocol import Pending

        with patch("time.perf_counter", side_effect=[10, 10.00025, 11, 11.0005]):
            direct = CallContext(CLIENT_TO_SERVER, "x", req_id=0)
            Pipeline().on_response(RES, direct)
            pending = Pending(0, "x", None)
            stdio = CallContext(CLIENT_TO_SERVER, started_at=pending.started_at)
            Pipeline().on_response(RES, stdio)
        self.assertAlmostEqual(direct.latency_ms, 0.25)
        self.assertAlmostEqual(stdio.latency_ms, 0.5)

    def test_order_and_unwind(self):
        events = []

        class Layer(Middleware):
            def on_request(self, msg, ctx):
                events.append(self.options)
                if self.options == "deny":
                    return RequestAction.deny(-1, "blocked", False)
                return RequestAction.forward(msg)

            def on_response(self, msg, ctx):
                events.append((self.options, ctx.blocked))
                return msg

            def on_close(self):
                events.append(self.options)
                if self.options == "b":
                    raise RuntimeError("cleanup")

        def pipe(names):
            return Pipeline([Node(n, Layer(n)) for n in names], err_stream=self.err)

        p = pipe("abc")
        self.assertEqual(p.on_request(REQ, self.ctx), REQ)
        self.assertEqual(p.on_response(RES, self.ctx), RES)
        self.assertEqual(events, ["a", "b", "c", ("c", False), ("b", False), ("a", False)])
        events.clear()
        p.close()
        self.assertEqual(events, list("cba"))
        self.assertIn("cleanup", self.err.getvalue())
        events.clear()
        result = pipe(["a", "b", "deny", "d"]).on_request(REQ, self.ctx)
        self.assertEqual(events, ["a", "b", "deny", ("b", True), ("a", True)])
        self.assertIs(result["error"]["data"], False)

    def test_failure_modes(self):
        class Broken(Middleware):
            def fail(self, msg, ctx):
                msg.clear()
                raise RuntimeError("private")

            on_notification = on_request = on_response = fail

        for mode in ("open", "closed"):
            p = Pipeline([Node("broken", Broken(), mode)], err_stream=self.err)
            for kind, msg in [("request", REQ), ("response", RES), ("notification", NOTE)]:
                out = getattr(p, "on_" + kind)(msg, self.ctx)
                if mode == "open":
                    self.assertEqual(out, msg)
                elif kind == "notification":
                    self.assertIsNone(out)
                else:
                    self.assertEqual(out["error"]["code"], -32603)
                    self.assertNotIn("private", str(out))
                    self.assertNotIn("result", out)
        self.assertIn("private", self.err.getvalue())
        with self.assertRaises(ConfigError):
            Node("x", Broken(), "unknown")

    def test_rewrite_drop_and_closed_unwind(self):
        observed = []

        class Outer(Middleware):
            def on_request(self, msg, ctx):
                msg["method"] = "rewritten"
                return RequestAction.forward(msg)

            def on_response(self, msg, ctx):
                observed.append((ctx.blocked, msg["error"]["code"]))
                return msg

            def on_notification(self, msg, ctx):
                return None

        class Inner(Middleware):
            def on_request(self, msg, ctx):
                observed.append(msg["method"])
                raise RuntimeError("private")

            def on_notification(self, msg, ctx):
                observed.append("unexpected")
                return msg

        pipe = Pipeline([Node("outer", Outer()), Node("inner", Inner())], err_stream=self.err)
        self.assertIsNone(pipe.on_notification(NOTE, self.ctx))
        self.assertEqual(pipe.on_request(REQ, self.ctx)["id"], 0)
        self.assertEqual(observed, ["rewritten", (True, -32603)])
        self.assertEqual(REQ["method"], "x")

    def test_drive_letter(self):
        filename = r"C:\plugins\auth.py"
        with patch.object(Path, "is_file", autospec=True, return_value=False) as probe:
            with self.assertRaises(PluginError) as failure:
                load_plugin(filename + ":AuthMiddleware")
            probe.assert_called_once_with(Path(filename))
            self.assertIn("AuthMiddleware", str(failure.exception))

    def test_disk(self):
        with tempfile.TemporaryDirectory() as tmp:
            modules = []
            for folder in ("one", "two"):
                path = Path(tmp, folder, "plugin.py")
                path.parent.mkdir()
                path.write_text("from mcp_guard.pipeline import Middleware\n"
                                "class Bad: pass\n"
                                "class Crash(Middleware):\n"
                                "    def __init__(self, options): raise ValueError()\n"
                                f"class Good(Middleware): tag = '{folder}'\n", encoding="utf8")
                obj = load_plugin(str(path) + ":Good", {"v": 42})
                self.assertEqual(obj.options["v"], 42)
                modules.append(obj.__module__)
                self.assertEqual(load_plugin("plugin.py:Good", base_dir=path.parent).tag, folder)
            self.assertNotEqual(*modules)
            self.assertEqual([sys.modules[m].Good.tag for m in modules], ["one", "two"])
            path.with_suffix(".txt").write_text(path.read_text())
            for spec in ("plugin.py", "plugin.py:", "plugin.py:Missing", "missing.py:Good",
                         "plugin.txt:Good", "plugin.py:Bad", "plugin.py:Middleware", "plugin.py:Crash"):
                with self.assertRaises(PluginError):
                    load_plugin(spec, base_dir=path.parent)
