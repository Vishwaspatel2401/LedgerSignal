"""A fake Claude Messages API, for tests and failure drills.

A real HTTP server, so the real anthropic SDK talks to it exactly as it would
to Claude: its timeouts, retries and error handling are all exercised. Point
a client at it with base_url, or set ANTHROPIC_BASE_URL for a whole service.

Modes:
    ok             a valid JSON summary (income "other" for inflows)
    malformed      200, but the text isn't JSON
    rate_limited   429 with retry-after: 0
    overloaded     529 overloaded_error
    server_error   500
    bad_request    400 invalid_request_error
    spend_limit    400 too, with the message for a spend limit that's been reached
    billing        402 billing_error
    slow:<secs>    wait, then answer like ok
    hang           wait 120s before answering (longer than any client timeout)
    refuse         close the connection without answering

Run standalone for a drill, and switch modes while it runs:

    intelligence/venv/bin/python -m intelligence.fake_claude --port 8765 --mode hang
    curl -X POST localhost:8765/_mode -d overloaded
    curl localhost:8765/_stats
"""
import argparse
import json
import socketserver
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODES = {"ok", "malformed", "rate_limited", "overloaded", "server_error", "bad_request", "spend_limit", "billing",
         "hang", "refuse"}


class _Server(ThreadingHTTPServer):
    daemon_threads = True  # a hanging reply must not block shutdown

    def server_bind(self):
        # HTTPServer.server_bind looks up the host's fully qualified name,
        # a reverse DNS lookup that took 27s on macOS. Not needed here.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def _valid_mode(mode: str) -> bool:
    if mode.startswith("slow:"):
        float(mode.split(":", 1)[1])
        return True
    return mode in MODES


class FakeClaude:
    def __init__(self, mode: str = "ok", port: int = 0):
        assert _valid_mode(mode), mode
        self._lock = threading.Lock()
        self._mode = mode
        self.requests = 0
        self.answered = 0
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):  # keep test output quiet
                pass

            def do_GET(self):
                if self.path == "/_stats":
                    self._json(200, {"mode": fake.mode, "requests": fake.requests, "answered": fake.answered})
                else:
                    self._json(404, {})

            def do_POST(self):
                length = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(length)
                if self.path == "/_mode":
                    fake.set_mode(body.decode().strip())
                    self._json(200, {"mode": fake.mode})
                    return
                if self.path != "/v1/messages":
                    self._json(404, {})
                    return
                with fake._lock:
                    fake.requests += 1
                fake._answer(self, json.loads(body or b"{}"))

            def _json(self, status, payload, headers=None):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # the client gave up (timeout): fine

        self._handler = Handler
        self.server = _Server(("127.0.0.1", port), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def mode(self) -> str:
        with self._lock:
            return self._mode

    def set_mode(self, mode: str) -> None:
        assert _valid_mode(mode), mode
        with self._lock:
            self._mode = mode

    def start(self) -> "FakeClaude":
        self._thread.start()
        return self

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def _answer(self, handler, request: dict) -> None:
        mode = self.mode
        if mode == "refuse":
            handler.close_connection = True
            handler.connection.close()
            return
        if mode == "hang":
            time.sleep(120)
        elif mode.startswith("slow:"):
            time.sleep(float(mode.split(":", 1)[1]))

        if mode == "rate_limited":
            handler._json(429, _error("rate_limit_error"), {"retry-after": "0"})
        elif mode == "overloaded":
            handler._json(529, _error("overloaded_error"))
        elif mode == "server_error":
            handler._json(500, _error("api_error"))
        elif mode == "bad_request":
            handler._json(400, _error("invalid_request_error"))
        elif mode == "spend_limit":
            handler._json(400, _error("invalid_request_error", "You have reached your specified API usage limits."))
        elif mode == "billing":
            handler._json(402, _error("billing_error"))
        else:
            text = "Sorry, I can't produce JSON today." if mode == "malformed" else _summary(request)
            handler._json(200, {
                "id": "msg_fake", "type": "message", "role": "assistant",
                "model": request.get("model", "fake"),
                "content": [{"type": "text", "text": text}],
                "stop_reason": "end_turn", "stop_sequence": None,
                "usage": {"input_tokens": 1, "output_tokens": 1},
            })
            with self._lock:
                self.answered += 1


def _error(kind: str, message: str | None = None) -> dict:
    return {"type": "error", "error": {"type": kind, "message": message or f"fake {kind}"}}


def _summary(request: dict) -> str:
    prompt = "".join(
        m["content"] if isinstance(m.get("content"), str) else ""
        for m in request.get("messages", [])
    )
    level = next((w for w in ("HIGH", "MEDIUM", "LOW") if f"level: {w}" in prompt), "UNKNOWN")
    income = "other" if "(inflow)" in prompt else None
    # Wrapped in a code fence, the way Claude often answers.
    return "```json\n" + json.dumps({"summary": f"Fake summary for a {level} risk transaction.",
                                      "income_classification": income}) + "\n```"


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a fake Claude API for drills.")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--mode", default="ok")
    args = parser.parse_args()
    fake = FakeClaude(args.mode, args.port)
    print(f"fake Claude on {fake.url}, mode={fake.mode}", flush=True)
    fake.server.serve_forever()


if __name__ == "__main__":
    main()
