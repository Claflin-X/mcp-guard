"""One downstream exchange per connection, including close-delimited SSE."""
import http.client
import select
import socket
import threading
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .pipeline import CallContext
from .protocol import (CLIENT_TO_SERVER, SERVER_TO_CLIENT, ParseError, ProtocolError,
                       classify_message, decode_line, encode_line, make_error_response,
                       tool_name)

_HOP = {'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
        'proxy-connection', 'te', 'trailer', 'trailers', 'transfer-encoding',
        'upgrade', 'host', 'content-length'}


def _headers(source):
    items = [(k.lower(), v) for k, v in source.items()]
    excluded = _HOP.union(token.strip().lower() for k, v in items
                          if k == 'connection' for token in v.split(','))
    return {k: v for k, v in items if k not in excluded and '\r' not in v and '\n' not in v}


def _events(stream):
    fields, data = [], []
    for raw in stream:
        line = raw.decode('utf-8').rstrip('\r\n')
        if not line:
            if fields or data:
                yield fields, '\n'.join(data)
            fields, data = [], []
        elif line.partition(':')[0] == 'data':
            data.append(line.partition(':')[2].removeprefix(' '))
        elif line.partition(':')[0] in ('event', 'id', 'retry', ''):
            fields.append(line)


def _interrupt(sock):
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


class HttpProxy(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self):
        # Windows SO_REUSEADDR can steal traffic from a live listener.
        if hasattr(socket, 'SO_EXCLUSIVEADDRUSE'):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            self.allow_reuse_address = False
            try:
                super().server_bind()
            finally:
                self.allow_reuse_address = True
        else:
            super().server_bind()

    def __init__(self, address, path, target, headers, timeout, secrets, pipeline):
        self.path, self.target = path, target
        self.headers, self.timeout_s = headers, timeout
        self.secrets, self.pipeline = secrets, pipeline
        self._workers = threading.Condition()
        self._active = {}
        self._thread = None
        self._owned_thread = None
        self._closed = threading.Event()
        self._stopping = False
        super().__init__(address, _Handler)

    def start(self):
        if self._thread or self._closed.is_set():
            raise RuntimeError('proxy already started or closed')
        self._owned_thread = self._thread = threading.Thread(target=self.serve_forever, daemon=True)
        self._thread.start()
        return self.server_address

    def process_request(self, request, client_address):
        with self._workers:
            self._active[request] = None
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._finished(request)
            raise

    def _finished(self, request):
        with self._workers:
            self._active.pop(request, None)
            self._workers.notify_all()

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._finished(request)

    def track(self, client, upstream):
        with self._workers:
            if self._stopping:
                raise ConnectionAbortedError
            self._active[client] = upstream

    def service_actions(self):
        # Cancel even an idle SSE read when its downstream disappears.
        with self._workers:
            for client, upstream in self._active.items():
                if upstream is not None:
                    try:
                        if select.select([client], [], [], 0)[0] and not client.recv(1, socket.MSG_PEEK):
                            _interrupt(upstream)
                    except (OSError, ValueError):
                        _interrupt(upstream)

    def serve_forever(self, poll_interval=0.05):
        self._thread = threading.current_thread()
        try:
            super().serve_forever(poll_interval)
        finally:
            self._close()

    def _close(self):
        try:
            self.server_close()
            with self._workers:
                self._stopping = True
                for client, upstream in self._active.items():
                    _interrupt(client)
                    _interrupt(upstream)
                self._workers.wait_for(lambda: not self._active)
        finally:
            try:
                self.pipeline.close()
            finally:
                self._closed.set()

    def shutdown(self):
        thread = self._thread
        if not self._closed.is_set():
            if thread is None:
                self._close()
            elif thread is not threading.current_thread():
                super().shutdown()
                self._closed.wait()
        if self._owned_thread and self._owned_thread is not threading.current_thread():
            self._owned_thread.join()

    def contains_secret(self, value):
        if not self.secrets:
            return False
        if isinstance(value, dict):
            return self.contains_secret(list(value)) or self.contains_secret(list(value.values()))
        if isinstance(value, list):
            return any(self.contains_secret(item) for item in value)
        return any(secret in str(value) for secret in self.secrets)


class _Handler(BaseHTTPRequestHandler):
    # Close delimiting avoids buffering streams to compute a Content-Length.
    protocol_version = 'HTTP/1.1'
    pending = None
    streaming = False

    def log_message(self, *args):
        pass  # Never log request targets or arbitrary peer strings.

    def _begin(self, status, headers, mime=None, size=None):
        self.close_connection = True
        self.send_response_only(status)
        for name, value in headers.items():
            if (name not in ('content-type', 'content-encoding')
                    and not self.server.contains_secret([name, value])):
                self.send_header(name, value)
        if mime:
            self.send_header('Content-Type', mime)
        if size is not None:
            self.send_header('Content-Length', str(size))
        self.send_header('Connection', 'close')
        self.end_headers()

    def _reply(self, status, message=None, headers=None):
        body = encode_line(message) if message is not None else b''
        self._begin(status, headers or {}, 'application/json' if body else None, len(body))
        if body:
            self.wfile.write(body)

    def _event(self, fields, message):
        for field in fields:
            self.wfile.write(field.encode() + b'\n')
        if message is not None:
            self.wfile.write(b'data: ' + encode_line(message))
        self.wfile.write(b'\n')
        self.wfile.flush()

    def _complete(self, msg):
        ctx, self.pending = self.pending, None
        return self.server.pipeline.on_response(msg, ctx)

    def _handle(self):
        self.close_connection = True
        if self.path.partition('?')[0] != self.server.path:
            return self._reply(404)
        body = None
        if self.command == 'POST':
            try:
                lengths = self.headers.get_all('Content-Length', [])
                if ('Transfer-Encoding' in self.headers or len(lengths) != 1
                        or not lengths[0].isascii() or not lengths[0].isdigit()):
                    raise ParseError
                # Don't allocate a peer-declared length before any data arrives.
                try:
                    remaining = int(lengths[0])
                except ValueError:
                    raise ParseError from None
                raw = bytearray()
                while remaining:
                    chunk = self.rfile.read(min(remaining, 65536))
                    if not chunk:
                        raise ParseError
                    raw.extend(chunk)
                    remaining -= len(chunk)
                msg = decode_line(raw)
                kind = classify_message(msg)
                if kind == 'response' or self.server.contains_secret(msg):
                    raise ProtocolError
            except ParseError:
                return self._reply(400, make_error_response(None, -32700, 'Parse error'))
            except ProtocolError:
                return self._reply(400, make_error_response(None, -32600, 'Invalid Request'))
            ctx = CallContext(CLIENT_TO_SERVER, msg['method'], tool_name(msg), msg.get('id'))
            if kind == 'notification':
                msg = self.server.pipeline.on_notification(msg, ctx)
                if msg is None:
                    return self._reply(202)
            else:
                msg = self.server.pipeline.on_request(msg, ctx)
                if ctx.blocked:
                    return self._reply(200, msg)
                self.pending = ctx
            body = encode_line(msg)
        try:
            self._forward(body)
        except (OSError, http.client.HTTPException, ValueError, OverflowError, RecursionError):
            if self.pending:
                error = self._complete(make_error_response(self.pending.req_id, -32603, 'Upstream failure'))
                if self.streaming:
                    self._event([], error)
                else:
                    self._reply(502, error)
            elif not self.streaming:
                self._reply(502)

    def _dispatch(self):
        try:
            self._handle()
        except OSError:
            self.close_connection = True

    do_POST = do_GET = do_DELETE = _dispatch

    def _forward(self, body):
        s = self.server
        target = s.target
        uri = target.path or '/'
        if target.query:
            uri += '?' + target.query
        headers = _headers(self.headers)
        headers.update(_headers(s.headers))
        headers['accept-encoding'] = 'identity'
        if body is not None:
            headers['content-type'] = 'application/json'
        cls = http.client.HTTPSConnection if target.scheme == 'https' else http.client.HTTPConnection
        with closing(cls(target.hostname, target.port, timeout=s.timeout_s)) as conn:
            conn.connect()
            # Keep the socket reference even when getresponse detaches a close-delimited body.
            s.track(self.connection, conn.sock)
            conn.request(self.command, uri, body, headers)
            with closing(conn.getresponse()) as response:
                status = response.status
                outgoing = _headers(response.headers)
                if self.command == 'DELETE':
                    return self._reply(status, headers=outgoing if 200 <= status < 300 else {})
                if not 200 <= status < 300:
                    raise ProtocolError
                if self.command == 'POST' and not self.pending:
                    return self._reply(status, headers=outgoing)
                mime = response.headers.get_content_type()
                if mime == 'text/event-stream':
                    self.streaming = True
                    self._begin(status, outgoing, mime)
                    return self._stream(response)
                if not self.pending or mime != 'application/json':
                    raise ProtocolError
                msg = decode_line(response.read())
                if (classify_message(msg) != 'response' or msg['id'] != self.pending.req_id
                        or s.contains_secret(msg)):
                    raise ProtocolError
                self._reply(status, self._complete(msg), outgoing)

    def _stream(self, response):
        for fields, data in _events(response):
            if self.server.contains_secret(fields):
                raise ProtocolError
            if not data:
                self._event(fields, None)
                continue
            msg = decode_line(data)
            if self.server.contains_secret(msg):
                raise ProtocolError
            kind = classify_message(msg)
            if kind == 'notification':
                ctx = CallContext(SERVER_TO_CLIENT, msg['method'], tool_name(msg))
                msg = self.server.pipeline.on_notification(msg, ctx)
                if msg is not None:
                    self._event(fields, msg)
            elif kind == 'response' and self.pending and msg['id'] == self.pending.req_id:
                self._event(fields, self._complete(msg))
                return
        if self.pending:
            raise ProtocolError('missing final response')
