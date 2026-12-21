"""Offline, deterministic playback of recorded client exchanges."""
import json
import sys
from collections import defaultdict, deque
from copy import deepcopy
from pathlib import Path

from .pipeline import CallContext, ConfigError
from .protocol import (CLIENT_TO_SERVER, ParseError, ProtocolError, _finite, _object,
                       classify_message, decode_line, encode_line, make_error_response,
                       tool_name)


def _key(message):
    params = message.get('params')
    return message['method'], json.dumps({} if params is None else params,
                                         sort_keys=True, ensure_ascii=True,
                                         separators=(',', ':'), allow_nan=False)


def _load(path, include_blocked):
    rows = []
    try:
        with Path(path).open('r', encoding='utf-8') as stream:
            for number, line in enumerate(stream, 1):
                try:
                    record = json.loads(line, object_pairs_hook=_object,
                                        parse_float=_finite, parse_constant=_finite)
                    if not isinstance(record, dict):
                        raise ValueError('record must be an object')
                    # Check the entire record for values that cannot be transmitted.
                    encode_line(record)
                except (ValueError, TypeError, RecursionError) as exc:
                    raise ProtocolError(f'invalid recording at line {number}: {exc}') from exc
                if (record.get('type') != 'exchange' or
                    record.get('direction') != CLIENT_TO_SERVER or
                    (record.get('blocked') is True and not include_blocked)):
                    continue
                try:
                    req, resp = record['request'], record['response']
                    if classify_message(req) != 'request' or classify_message(resp) != 'response':
                        continue
                    encode_line(req); encode_line(resp)
                    _key(req)
                except (KeyError, ValueError, TypeError, RecursionError):
                    continue
                seq = record.get('seq')
                order = seq if type(seq) is int and seq > 0 else number
                rows.append((order, number, req, resp))
    except (OSError, UnicodeError) as exc:
        raise ConfigError(f'cannot load recording: {exc}') from exc
    if not rows:
        raise ConfigError('recording has no replayable exchanges')
    return sorted(rows, key=lambda row: (row[0], row[1]))


class ReplayServer:
    def __init__(self, recording_path, *, mode='exact', pipeline=None,
                 include_blocked=False, client_in=None, client_out=None, err_stream=None):
        if mode not in ('exact', 'sequence'):
            raise ConfigError('invalid replay mode')
        self.mode = mode
        self.pipeline = pipeline
        self.client_in = sys.stdin.buffer if client_in is None else client_in
        self.client_out = sys.stdout.buffer if client_out is None else client_out
        self.err = sys.stderr if err_stream is None else err_stream
        if pipeline is not None and err_stream is not None:
            pipeline.err_stream = err_stream
        self.sequence = deque()
        self.exact = defaultdict(deque)
        for _, _, req, resp in _load(recording_path, include_blocked):
            self.sequence.append(resp)
            self.exact[_key(req)].append(resp)

    def _write(self, message):
        self.client_out.write(encode_line(message))
        self.client_out.flush()

    def run(self):
        try:
            for raw in self.client_in:
                try:
                    message = decode_line(raw)
                    kind = classify_message(message)
                    if kind == 'response':
                        raise ProtocolError('unexpected client response')
                except ProtocolError as exc:
                    print(f'client_to_server: discarded frame ({exc})', file=self.err)
                    code, text = (-32700, 'Parse error') if isinstance(exc, ParseError) else (-32600, 'Invalid Request')
                    self._write(make_error_response(None, code, text))
                    continue
                ctx = CallContext(CLIENT_TO_SERVER, message['method'], tool_name(message), message.get('id'))
                if kind == 'notification':
                    if self.pipeline is not None:
                        self.pipeline.on_notification(message, ctx)
                    continue
                if self.pipeline is not None:
                    message = self.pipeline.on_request(message, ctx)
                    if ctx.blocked:
                        self._write(message)
                        continue
                queue = self.sequence if self.mode == 'sequence' else self.exact[_key(message)]
                if queue:
                    response = deepcopy(queue.popleft())
                    response['id'] = ctx.req_id
                else:
                    response = make_error_response(ctx.req_id, -32004,
                        f'replay miss: {ctx.method}' + (f' ({ctx.tool_name})' if ctx.tool_name is not None else ''))
                if self.pipeline is not None:
                    response = self.pipeline.on_response(response, ctx)
                self._write(response)
            return 0
        finally:
            if self.pipeline is not None:
                self.pipeline.close()
