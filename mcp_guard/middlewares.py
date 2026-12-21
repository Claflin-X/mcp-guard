"""Built-in policy, redaction and recording middleware."""
import json
import re
import threading
import time
from pathlib import Path

from .pipeline import ConfigError, Middleware, RequestAction
from .protocol import CLIENT_TO_SERVER

DEFAULT_KEYS = ['password', 'secret', 'token', 'api_key', 'authorization']

def _keys(value):
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ConfigError('keys must be an array of strings')
    return {x.casefold() for x in value}

def _redact(value, keys, truncate=None):
    if isinstance(value, dict):
        return {k: '[REDACTED]' if k.casefold() in keys else _redact(v, keys, truncate) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact(v, keys, truncate) for v in value]
    if isinstance(value, str) and truncate is not None and len(value) > truncate:
        return value[:truncate] + '...'
    return value

def _options(options, allowed):
    if not isinstance(options, dict) or set(options) - allowed:
        raise ConfigError('invalid middleware options')

def _strings(value):
    yield json.dumps(value, ensure_ascii=False)
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)

class PolicyMiddleware(Middleware):
    def __init__(self, options=None):
        options = {} if options is None else options
        _options(options, {'allow_tools', 'forbid_tools', 'max_calls', 'arg_forbid_regex'})
        super().__init__(options)
        for field in ('allow_tools', 'forbid_tools'):
            if field in options:
                _keys(options[field])
        self.allow = set(options['allow_tools']) if 'allow_tools' in options else None
        self.forbid = set(options.get('forbid_tools', []))
        self.limit = options.get('max_calls')
        if self.limit is not None and (type(self.limit) is not int or self.limit < 0):
            raise ConfigError('max_calls must be a nonnegative integer')
        patterns = options.get('arg_forbid_regex', {})
        if not isinstance(patterns, dict):
            raise ConfigError('arg_forbid_regex must be an object')
        self.patterns = {}
        try:
            for name, items in patterns.items():
                if not isinstance(name, str) or not isinstance(items, list) or not all(isinstance(x, str) for x in items):
                    raise ConfigError('invalid arg_forbid_regex')
                self.patterns[name] = [re.compile(x) for x in items]
        except re.error as exc:
            raise ConfigError('invalid regular expression') from exc
        self.count = 0
        self.lock = threading.Lock()

    def on_request(self, message, ctx):
        if ctx.direction != CLIENT_TO_SERVER or ctx.method != 'tools/call':
            return RequestAction.forward(message)
        params = message.get('params')
        name = params.get('name') if isinstance(params, dict) else None
        args = params.get('arguments', {}) if isinstance(params, dict) else None
        with self.lock:
            self.count += 1
            count = self.count
        reason = None
        if not isinstance(name, str) or not name or not isinstance(args, dict):
            reason = 'invalid parameters'
        elif self.allow is not None and name not in self.allow:
            reason = 'not allowed'
        elif name in self.forbid:
            reason = 'forbidden'
        elif self.limit is not None and count > self.limit:
            reason = 'max calls exceeded'
        elif any(p.search(text) for p in self.patterns.get(name, []) for text in _strings(args)):
            reason = 'forbidden arguments'
        if reason:
            return RequestAction.deny(-32001, 'policy denied: ' + reason, {'tool': name, 'reason': reason})
        return RequestAction.forward(message)

class RedactMiddleware(Middleware):
    def __init__(self, options=None):
        options = {} if options is None else options
        _options(options, {'keys', 'directions'})
        super().__init__(options)
        self.keys = _keys(options.get('keys', DEFAULT_KEYS))
        self.directions = options.get('directions', ['response'])
        if not isinstance(self.directions, list) or any(x not in ('request', 'response') for x in self.directions):
            raise ConfigError('invalid directions')

    def clean(self, message):
        for key in ('params', 'result'):
            if key in message:
                message[key] = _redact(message[key], self.keys)
        if isinstance(message.get('error'), dict) and 'data' in message['error']:
            message['error']['data'] = _redact(message['error']['data'], self.keys)
        return message

    def on_request(self, message, ctx):
        return RequestAction.forward(self.clean(message) if 'request' in self.directions else message)

    def on_response(self, message, ctx):
        return self.clean(message) if 'response' in self.directions else message

    def on_notification(self, message, ctx):
        direction = 'request' if ctx.direction == CLIENT_TO_SERVER else 'response'
        return self.clean(message) if direction in self.directions else message

class RecorderMiddleware(Middleware):
    def __init__(self, options=None):
        options = {} if options is None else options
        _options(options, {'out', 'redact_keys', 'truncate'})
        super().__init__(options)
        out = options.get('out')
        if not isinstance(out, str) or not out:
            raise ConfigError('recorder out must be a nonempty path')
        self.keys = _keys(options.get('redact_keys', DEFAULT_KEYS))
        self.truncate = options.get('truncate', 4000)
        if type(self.truncate) is not int or self.truncate < 0:
            raise ConfigError('truncate must be a nonnegative integer')
        path = Path(out)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.file = path.open('a', encoding='utf-8')
        self.lock = threading.Lock()
        self.meta_key = 'recorder:' + str(id(self))
        self.seq = 0

    def snapshot(self, message):
        return _redact(message, self.keys, self.truncate)

    def write(self, record):
        with self.lock:
            self.file.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + '\n')
            self.file.flush()

    def on_request(self, message, ctx):
        with self.lock:
            self.seq += 1
            seq = self.seq
        ctx.meta[self.meta_key] = (time.time(), self.snapshot(message), seq)
        return RequestAction.forward(message)

    def on_response(self, message, ctx):
        ts, request, seq = ctx.meta.get(self.meta_key, (time.time(), None, None))
        self.write(dict(type='exchange', seq=seq, ts=ts, direction=ctx.direction, req_id=ctx.req_id,
                        method=ctx.method, tool_name=ctx.tool_name, blocked=ctx.blocked,
                        latency_ms=ctx.latency_ms, request=request, response=self.snapshot(message)))
        return message

    def on_notification(self, message, ctx):
        self.write(dict(type='notification', ts=time.time(), direction=ctx.direction, method=ctx.method, message=self.snapshot(message)))
        return message

    def on_close(self):
        with self.lock:
            self.file.close()
