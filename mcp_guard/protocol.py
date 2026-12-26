"""Strict newline-delimited JSON-RPC and bidirectional request tracking."""
import json
import math
import threading
import time
from dataclasses import dataclass, field

CLIENT_TO_SERVER = "client_to_server"
SERVER_TO_CLIENT = "server_to_client"


class ProtocolError(ValueError):
    pass


class ParseError(ProtocolError):
    pass


def classify_message(msg):
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
        raise ProtocolError("expected JSON-RPC 2.0 object")
    if "id" in msg and type(msg["id"]) not in (str, int):
        raise ProtocolError("invalid id")
    if "method" in msg:
        if not isinstance(msg["method"], str) or not msg["method"]:
            raise ProtocolError("invalid method")
        if "result" in msg or "error" in msg:
            raise ProtocolError("mixed request and response")
        return "request" if "id" in msg else "notification"
    if "id" in msg and ("result" in msg) != ("error" in msg):
        return "response"
    raise ProtocolError("invalid response")


def _object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ParseError("duplicate key")
        obj[key] = value
    return obj


def _finite(token):
    value = float(token)
    if not math.isfinite(value):
        raise ParseError("non-finite number")
    return value


def decode_line(raw):
    try:
        text = raw if isinstance(raw, str) else raw.decode("utf-8")
        msg = json.loads(text, object_pairs_hook=_object, parse_constant=_finite,
                         parse_float=_finite)
    except (ValueError, RecursionError) as exc:
        raise ParseError("invalid JSON or UTF-8") from exc
    classify_message(msg)
    # Escaped lone surrogates are accepted by json.loads but cannot be relayed.
    encode_line(msg)
    return msg


def encode_line(msg):
    if not isinstance(msg, dict):
        raise ProtocolError("expected object")
    try:
        raw = json.dumps(msg, ensure_ascii=False, separators=(",", ":"),
                         allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, RecursionError) as exc:
        raise ProtocolError("unencodable frame") from exc
    if b"\r" in raw or b"\n" in raw:
        raise ProtocolError("embedded line break")
    return raw + b"\n"


def make_error_response(req_id, code, message, data=None):
    error = {"code": code, "message": message}
    if data is not None:
        error["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": error}


def tool_name(msg):
    params = msg.get("params")
    if msg.get("method") == "tools/call" and isinstance(params, dict):
        if isinstance(params.get("name"), str):
            return params["name"]
    return None


@dataclass
class Pending:
    req_id: int | str
    method: str
    tool_name: str | None
    started_at: float = field(default_factory=lambda: time.perf_counter())
    meta: dict = field(default_factory=dict)


class InFlightTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._calls = {}

    def register(self, direction, msg):
        if classify_message(msg) != "request":
            raise ProtocolError("expected request")
        call = Pending(msg["id"], msg["method"], tool_name(msg))
        key = direction, type(call.req_id), call.req_id
        with self._lock:
            if key in self._calls:
                raise ProtocolError("duplicate outstanding id")
            self._calls[key] = call
        return call

    def pop(self, direction, req_id):
        with self._lock:
            return self._calls.pop((direction, type(req_id), req_id), None)

    def pop_all(self, direction):
        with self._lock:
            keys = [k for k in self._calls if k[0] == direction]
            return [self._calls.pop(k) for k in keys]
