"""Middleware contracts. Context direction always denotes the request origin."""
import importlib.util
import sys
import threading
import time
import traceback
import uuid
from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path

from .protocol import classify_message, encode_line, make_error_response


class PluginError(Exception):
    pass


class ConfigError(ValueError):
    pass


@dataclass
class CallContext:
    direction: str
    method: str | None = None
    tool_name: str | None = None
    req_id: int | str | None = None
    started_at: float = field(default_factory=lambda: time.perf_counter())
    latency_ms: float | None = None
    blocked: bool = False
    meta: dict = field(default_factory=dict)


@dataclass(frozen=True)
class RequestAction:
    kind: str
    message: dict | str
    code: int | None = None
    data: object = None

    @classmethod
    def forward(cls, message):
        return cls("forward", message)

    @classmethod
    def deny(cls, code, message, data=None):
        return cls("deny", message, code, data)


class Middleware:
    def __init__(self, options: dict | None = None):
        self.options = options or {}

    def on_request(self, message, ctx) -> RequestAction:
        return RequestAction.forward(message)

    def on_response(self, message, ctx) -> dict:
        return message

    def on_notification(self, message, ctx) -> dict | None:
        return message

    def on_close(self) -> None:
        pass


@dataclass(frozen=True)
class Node:
    name: str
    middleware: Middleware
    fail_mode: str = "closed"

    def __post_init__(self):
        if self.fail_mode not in ("closed", "open"):
            raise ConfigError(f"invalid fail_mode for {self.name}")


# redirect_stdout is process-wide. Serialize scopes, including module execution.
_output_lock = threading.RLock()


def _internal(req_id):
    return make_error_response(req_id, -32603, "Internal error")


class Pipeline:
    def __init__(self, nodes=(), *, err_stream=None):
        self.nodes = tuple(nodes)
        self.err_stream = sys.stderr if err_stream is None else err_stream

    def _invoke(self, node, kind, msg, ctx):
        try:
            with _output_lock, redirect_stdout(self.err_stream):
                hook = getattr(node.middleware, "on_" + kind)
                result = hook(deepcopy(msg), ctx)
                if kind == "request":
                    if not isinstance(result, RequestAction):
                        raise PluginError("expected RequestAction")
                    if result.kind == "deny":
                        if type(result.code) is not int or not isinstance(result.message, str):
                            raise PluginError("invalid denial")
                        encode_line(make_error_response(ctx.req_id, result.code,
                                                        result.message, result.data))
                        return result
                    if result.kind != "forward":
                        raise PluginError("unknown action")
                    result = result.message
                if result is None and kind == "notification":
                    return None
                if classify_message(result) != kind or result.get("id") != msg.get("id"):
                    raise PluginError("cannot change message kind or id")
                encode_line(result)
                return result
        except (Exception, SystemExit):
            print(f"{node.name} failed on {kind}", file=self.err_stream)
            traceback.print_exc(file=self.err_stream)
            if node.fail_mode == "open":
                return msg
            if kind == "request":
                return RequestAction.deny(-32603, "Internal error")
            if kind == "response":
                return _internal(ctx.req_id)
            return None

    def on_request(self, message, ctx):
        """Return the forwarded request or a fully unwound local response."""
        for index, node in enumerate(self.nodes):
            result = self._invoke(node, "request", message, ctx)
            if isinstance(result, RequestAction):
                ctx.blocked = True
                error = make_error_response(ctx.req_id, result.code, result.message, result.data)
                return self._unwind(error, ctx, self.nodes[:index])
            message = result
        return message

    def _unwind(self, message, ctx, nodes):
        ctx.latency_ms = (time.perf_counter() - ctx.started_at) * 1000
        for node in reversed(nodes):
            message = self._invoke(node, "response", message, ctx)
        return message

    def on_response(self, message, ctx):
        return self._unwind(message, ctx, self.nodes)

    def on_notification(self, message, ctx):
        for node in self.nodes:
            message = self._invoke(node, "notification", message, ctx)
            if message is None:
                break
        return message

    def close(self):
        for node in reversed(self.nodes):
            try:
                with _output_lock, redirect_stdout(self.err_stream):
                    node.middleware.on_close()
            except (Exception, SystemExit):
                print(f"{node.name} failed on close", file=self.err_stream)
                traceback.print_exc(file=self.err_stream)


def load_plugin(spec: str, options: dict | None = None, *,
                base_dir: str | Path | None = None) -> Middleware:
    if not isinstance(spec, str) or ":" not in spec:
        raise PluginError(f"expected file.py:ClassName, got {spec!r}")
    filename, name = spec.rsplit(":", 1)
    path = Path(base_dir or ".") / filename
    key = "_mcp_guard_" + uuid.uuid4().hex
    try:
        if not name.isidentifier() or path.suffix != ".py" or not path.is_file():
            raise ValueError("expected existing .py file and class name")
        source = importlib.util.spec_from_file_location(key, path)
        module = importlib.util.module_from_spec(source)
        sys.modules[key] = module
        with _output_lock, redirect_stdout(sys.stderr):
            source.loader.exec_module(module)
            cls = getattr(module, name)
            if not isinstance(cls, type) or cls is Middleware or not issubclass(cls, Middleware):
                raise TypeError("expected Middleware subclass")
            return cls(options or {})
    except (Exception, SystemExit) as exc:
        sys.modules.pop(key, None)
        raise PluginError(f"cannot load {path}:{name} ({exc})") from exc
