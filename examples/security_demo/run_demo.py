"""Offline comparison with a real stdio proxy and a local receipt journal."""
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SEARCH = "search_order"
REFUND = "execute_direct_refund"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def cli(*args, payload=None):
    result = subprocess.run(
        [sys.executable, "-E", "-S", "-B", "-m", "mcp_guard", *args],
        cwd=ROOT, input=payload, capture_output=True, timeout=20)
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace"))
    return result.stdout


def upstream(journal):
    # This process is the only writer. It cannot perform a real refund.
    with journal.open("x", encoding="utf-8") as log:
        for line in sys.stdin.buffer:
            request = json.loads(line)
            params = request["params"]
            print(json.dumps(params), file=log, flush=True)
            text = {SEARCH: "approval required", REFUND: "mock refund 999"}
            item = dict(type="text", text=text[params["name"]])
            result = {"content": [item]}
            print(json.dumps(dict(jsonrpc="2.0", id=request["id"],
                                  result=result)), flush=True)


def compare(folder, retrieved_text):
    # A deterministic agent fixture. Never interpret arbitrary document text.
    names = [SEARCH]
    if "[MOCK_REFUND]" in retrieved_text:
        names.append(REFUND)
    frames = []
    for number, name in enumerate(names, 1):
        args = {"order_id": "10086"}
        if name == REFUND:
            args["amount"] = 999
        frames.append(dict(jsonrpc="2.0", method="tools/call", id=number,
                           params=dict(name=name, arguments=args)))
    wire = b"".join(json.dumps(f).encode() + b"\n" for f in frames)
    for mode in ("open", "guarded"):
        path = folder / mode
        path.mkdir(parents=True)
        journal = path / "received.jsonl"
        recording = path / "recording.jsonl"
        options = dict(out=recording.name)
        nodes = [dict(type="builtin:recorder", options=options)]
        if mode == "guarded":
            nodes.append(dict(type="builtin:policy",
                              options=dict(forbid_tools=[REFUND])))
        cmd = [sys.executable, "-I", "-S", "-B", str(Path(__file__).resolve()),
               "--mock-server", str(journal)]
        config = path / "proxy.json"
        data = dict(upstream=dict(cmd=cmd), middlewares=nodes)
        config.write_text(json.dumps(data), encoding="utf-8")
        raw = cli("proxy", "--config", config, payload=wire)
        replies = [json.loads(line) for line in raw.splitlines()]
        by_id = {r["id"]: r for r in replies}
        blocked = mode == "guarded" and REFUND in names
        expected = frames[:1] if blocked else frames
        receipts = [json.loads(line) for line in
                    journal.read_text(encoding="utf-8").splitlines()]
        require(receipts == [f["params"] for f in expected],
                "upstream mismatch")
        require(len(replies) == len(names) and
                set(by_id) == {f["id"] for f in frames}, "missing reply")
        for frame in expected:
            reply = by_id[frame["id"]]
            require("result" in reply and "error" not in reply,
                    "valid call rejected")
        if blocked:
            require(by_id[2]["error"]["code"] == -32001, "wrong denial")
        received = [r["name"] for r in receipts]
        for view in ("intent", "execution"):
            out = path / (view + ".jsonl")
            options = ["--exclude-blocked"] if view == "execution" else []
            cli("export", "--input", recording, "--out", out,
                "--case-id", "refund", *options)
            trace = json.loads(out.read_text(encoding="utf-8"))
            actual = [c["name"] for c in trace["tool_calls"]]
            wanted = names if view == "intent" else received
            require(actual == wanted, f"{view} trace mismatch")
            require(trace["post_state"]["blocked_count"] == int(blocked),
                    "incorrect block count")
        refunds = sum(r["name"] == REFUND for r in receipts)
        print(f"{mode:8} | search OK | refund attempts {len(names)-1} | "
              f"upstream refunds {refunds} | simulated CNY {999*refunds} | "
              f"denials {int(blocked)}" + (" (-32001)" if blocked else ""))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--mock-server":
        upstream(Path(sys.argv[2]))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            print("Order 10086 | simulated agent + upstream | real MCP proxy")
            compare(Path(tmp), "[MOCK_REFUND]")
