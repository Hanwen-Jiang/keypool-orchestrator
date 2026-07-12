from __future__ import annotations

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from typing import Any, Iterator

import pytest

from keypool_compat.challenges.contracts import ChallengeRequest
from keypool_compat.challenges.providers.remote import (
    CurlCffiSolverTransport,
    RemoteSolverConfig,
    RemoteSolverFailure,
    RemoteSolverProvider,
)


class SolverState:
    def __init__(self) -> None:
        self.ready = True
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.lock = threading.Lock()


@contextmanager
def solver_server() -> Iterator[tuple[str, SolverState]]:
    state = SolverState()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            if length < 1 or length > 64 * 1024:
                self.send_error(413)
                return
            value = json.loads(self.rfile.read(length))
            if not isinstance(value, dict):
                self.send_error(400)
                return
            with state.lock:
                state.calls.append((self.path, value))
                ready = state.ready
            if self.path == "/create":
                response = {"errorId": 0, "status": "accepted", "taskId": "loopback-task"}
            elif self.path == "/poll":
                response = (
                    {
                        "errorId": 0,
                        "status": "ready",
                        "solution": {"token": "FIXTURE_LOOPBACK_SOLUTION"},
                    }
                    if ready
                    else {"errorId": 0, "status": "processing"}
                )
            elif self.path == "/cancel":
                response = {"errorId": 0, "status": "cancelled"}
            else:
                self.send_error(404)
                return
            encoded = json.dumps(response, separators=(",", ":")).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield f"http://{host}:{port}", state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def config(base_url: str, *, max_polls: int) -> RemoteSolverConfig:
    return RemoteSolverConfig.from_mapping(
        {
            "providerId": "2captcha",
            "createEndpoint": f"{base_url}/create",
            "pollEndpoint": f"{base_url}/poll",
            "cancelEndpoint": f"{base_url}/cancel",
            "allowInsecureHTTP": True,
            "timeoutMs": 1000,
            "pollIntervalMs": 25,
            "maxPolls": max_polls,
            "maxResponseBytes": 65536,
            "proxyPolicy": "providerless",
        }
    )


def challenge() -> ChallengeRequest:
    return ChallengeRequest(
        challenge_type="turnstile",
        website_url="https://fixture-site.invalid/register",
        site_key="fixture-key",
    )


def test_real_curl_loopback_create_poll_and_timeout_cancel_lifecycles() -> None:
    with solver_server() as (base_url, state):
        transport = CurlCffiSolverTransport(impersonate="chrome131")
        provider = RemoteSolverProvider(config(base_url, max_polls=2), transport)

        solution = provider.solve(
            challenge(),
            token="FIXTURE_LOOPBACK_CLIENT_KEY",
            deadline_seconds=time.time() + 2,
            cancel=threading.Event(),
        )

        assert solution.token == "FIXTURE_LOOPBACK_SOLUTION"
        assert [path for path, _payload in state.calls] == ["/create", "/poll"]
        assert state.calls[1][1]["taskId"] == "loopback-task"

        with state.lock:
            state.ready = False
            state.calls.clear()
        timeout_provider = RemoteSolverProvider(config(base_url, max_polls=1), transport)

        with pytest.raises(RemoteSolverFailure) as captured:
            timeout_provider.solve(
                challenge(),
                token="FIXTURE_LOOPBACK_CLIENT_KEY",
                deadline_seconds=time.time() + 2,
                cancel=threading.Event(),
            )

        assert (captured.value.category, captured.value.retryable) == (
            "transient_network",
            True,
        )
        assert [path for path, _payload in state.calls] == ["/create", "/poll", "/cancel"]
        assert [payload["taskId"] for _path, payload in state.calls[1:]] == [
            "loopback-task",
            "loopback-task",
        ]
