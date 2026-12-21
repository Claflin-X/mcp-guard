"""One bridge per process. Client streams are binary, diagnostics are text."""
import codecs
import io
import os
import subprocess
import sys
import threading
import traceback

from .pipeline import CallContext
from .protocol import (
    CLIENT_TO_SERVER as C2S, SERVER_TO_CLIENT as S2C, InFlightTracker,
    ParseError, ProtocolError, classify_message, decode_line, encode_line,
    make_error_response, tool_name,
)


def _pipe_reader(fd):
    """Return a cancellable read operation. None means no bytes ready yet."""
    if os.name != "nt":
        import select

        def read():
            if select.select([fd], [], [], 0.03)[0]:
                return os.read(fd, 65536)
    else:
        import ctypes
        import msvcrt
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = wintypes.HANDLE(msvcrt.get_osfhandle(fd))
        available = wintypes.DWORD()

        def read():
            if not kernel.PeekNamedPipe(handle, None, 0, None,
                                        ctypes.byref(available), None):
                if ctypes.get_last_error() in (109, 232, 233):
                    return b""
                raise ctypes.WinError(ctypes.get_last_error())
            if available.value:
                return os.read(fd, min(65536, available.value))
    return read


def _lines(stream, stop):
    import stat
    try:
        fd = stream.fileno()
    except (AttributeError, io.UnsupportedOperation):
        fd = None
    if fd is None or not stat.S_ISFIFO(os.fstat(fd).st_mode):
        while not stop.is_set():
            line = stream.readline()
            if not line:
                break
            yield line
        return

    read = _pipe_reader(fd)
    buf = bytearray()
    while not stop.is_set():
        chunk = read()
        if chunk is None:
            stop.wait(0.01)
        elif not chunk:
            if buf:
                yield bytes(buf)
            return
        else:
            *lines, tail = chunk.split(b"\n")
            for line in lines:
                if stop.is_set():
                    return
                buf.extend(line)
                yield bytes(buf)
                buf.clear()
            buf.extend(tail)


def _context(direction, call):
    return CallContext(direction, call.method, call.tool_name, call.req_id,
                       call.started_at, meta=call.meta)


class StdioProxy:
    def __init__(self, cmd, pipeline, *, cwd=None, env=None, shutdown_timeout_s=5.0,
                 client_in=None, client_out=None, err_stream=None):
        if not isinstance(cmd, list) or not cmd or not all(
                isinstance(arg, str) and arg for arg in cmd):
            raise ValueError("cmd must be a nonempty list of nonempty strings")
        self.cmd = cmd.copy()
        self.pipeline = pipeline
        self.cwd, self.env = cwd, env
        self.timeout = shutdown_timeout_s
        self.client_in = sys.stdin.buffer if client_in is None else client_in
        self.client_out = sys.stdout.buffer if client_out is None else client_out
        self.err = sys.stderr if err_stream is None else err_stream
        if err_stream is not None:
            pipeline.err_stream = err_stream
        self.tracker = InFlightTracker()
        self._locks = {C2S: threading.Lock(), S2C: threading.Lock()}
        self._stop = threading.Event()
        self._finished = threading.Event()

    def _write(self, direction, msg):
        data = encode_line(msg)
        dest = self.process.stdin if direction == C2S else self.client_out
        with self._locks[direction]:
            dest.write(data)
            dest.flush()

    def _route(self, direction, raw):
        reverse = S2C if direction == C2S else C2S
        try:
            msg = decode_line(raw)
            kind = classify_message(msg)
            if kind == "request":
                call = self.tracker.register(direction, msg)
                ctx = _context(direction, call)
                msg = self.pipeline.on_request(msg, ctx)
                call.meta = ctx.meta
                if ctx.blocked:
                    self.tracker.pop(direction, call.req_id)
                    direction = reverse
            elif kind == "response":
                call = self.tracker.pop(reverse, msg["id"])
                if call is None:
                    print(f"{direction}: unmatched response", file=self.err)
                    return
                msg = self.pipeline.on_response(msg, _context(reverse, call))
            else:
                ctx = CallContext(direction, msg["method"], tool_name(msg))
                msg = self.pipeline.on_notification(msg, ctx)
        except ProtocolError as exc:
            print(f"{direction}: discarded frame ({exc})", file=self.err)
            if direction == C2S:
                error = (-32700, "Parse error") if isinstance(exc, ParseError) else (
                    -32600, "Invalid Request")
                self._write(S2C, make_error_response(None, *error))
            return
        if msg is not None:
            self._write(direction, msg)

    def _pump(self, direction):
        try:
            lines = (_lines(self.client_in, self._stop) if direction == C2S
                     else self.process.stdout)
            for raw in lines:
                self._route(direction, raw)
        except Exception:
            traceback.print_exc(file=self.err)
        finally:
            self._finished.set()
            if direction == C2S:
                with self._locks[C2S]:
                    try:
                        self.process.stdin.close()
                    except OSError:
                        pass

    def _drain(self):
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        while True:
            chunk = self.process.stderr.read1(16384)
            try:
                self.err.write(decoder.decode(chunk, final=not chunk))
                self.err.flush()
            except (OSError, ValueError, UnicodeError):
                pass  # Continue draining even if diagnostics are unavailable.
            if not chunk:
                return

    def _wait(self):
        for action in (self.process.terminate, self.process.kill):
            try:
                return self.process.wait(timeout=self.timeout)
            except subprocess.TimeoutExpired:
                action()
        return self.process.wait()

    def run(self):
        workers = []
        try:
            self.process = subprocess.Popen(
                self.cmd, cwd=self.cwd, env=self.env, shell=False,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                for name, target, args in (("stderr", self._drain, ()),
                                           ("server", self._pump, (S2C,)),
                                           ("client", self._pump, (C2S,))):
                    worker = threading.Thread(name="mcp-" + name, target=target, args=args)
                    worker.start()
                    workers.append(worker)
                self._finished.wait()
                return self._wait()
            finally:
                self._stop.set()
                if self.process.poll() is None:
                    self.process.kill()
                self.process.wait()
                for worker in workers:
                    worker.join()
                self.process.stdout.close()
                self.process.stderr.close()
                if not self.process.stdin.closed:
                    self.process.stdin.close()
                self.tracker.pop_all(S2C)
                for call in self.tracker.pop_all(C2S):
                    error = make_error_response(call.req_id, -32603, "Upstream exited")
                    self._write(S2C, self.pipeline.on_response(error, _context(C2S, call)))
        finally:
            self.pipeline.close()
