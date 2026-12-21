import unittest

from mcp_guard.protocol import (
    CLIENT_TO_SERVER as C, SERVER_TO_CLIENT as S, InFlightTracker,
    ProtocolError, classify_message, decode_line, encode_line, make_error_response,
)

REQ = dict(jsonrpc="2.0", method="tools/call", params={"name": "查\r\n询"})


class ProtocolTests(unittest.TestCase):
    def test_classification(self):
        self.assertEqual(classify_message(REQ), "notification")
        for rid in (0, "", 1, "1"):
            self.assertEqual(classify_message(dict(REQ, id=rid)), "request")
            self.assertEqual(classify_message(dict(jsonrpc="2.0", id=rid, result=None)), "response")
            self.assertEqual(classify_message(make_error_response(rid, -1, "x")), "response")
        for msg in [dict(REQ, id=i) for i in (True, False, 1.0, None, [])] + [
            dict(REQ, method=""), dict(REQ, method=1), dict(REQ, jsonrpc="1"),
            dict(jsonrpc="2.0", id=1), dict(jsonrpc="2.0", result={}),
            dict(jsonrpc="2.0", id=1, result={}, error={}), dict(REQ, id=1, result={})
        ]:
            with self.assertRaises(ProtocolError, msg=msg):
                classify_message(msg)

    def test_codec(self):
        raw = encode_line(REQ)
        self.assertTrue(raw.endswith(b"\n"))
        self.assertIn("查".encode(), raw)
        self.assertNotIn(b"\r", raw)
        self.assertNotIn(b"\n", raw[:-1])
        self.assertEqual(decode_line(raw), REQ)
        for value in (b'{"x":0,"x":1}', b"NaN", b"Infinity", b"-Infinity", b"1e999", b'"\xff"'):
            with self.assertRaises(ProtocolError):
                decode_line(b'{"jsonrpc":"2.0","method":"a","params":' + value + b'}')
        with self.assertRaises(ProtocolError):
            encode_line(dict(REQ, params=float("nan")))

    def test_tracking(self):
        tracker = InFlightTracker()
        for direction in (C, S):
            for rid in (1, "1"):
                call = tracker.register(direction, dict(REQ, id=rid))
                self.assertEqual(call.tool_name, "查\r\n询")
                call.meta["key"] = direction, rid
        self.assertIsNone(tracker.pop(C, True))
        self.assertEqual(tracker.pop(S, 1).meta["key"], (S, 1))
        self.assertEqual(len(tracker.pop_all(C)), 2)
        self.assertEqual(tracker.pop(S, "1").meta["key"], (S, "1"))
        self.assertEqual(tracker.pop_all(C), [])
