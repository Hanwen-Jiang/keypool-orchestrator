from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import sys
import threading
import time
from typing import Any, TextIO

from .challenges.task import execute_challenge
from .mail.task import execute_mail_otp
from .manifest import PROTOCOL, health_details, manifest
from .protocol import LineCodec, Redactor
from .runtime.readiness import CompatibilityReadiness, evaluate_live_readiness
from .sites.task import execute_family, execute_inspection


TASK_HANDLERS = {
    "mail.otp.poll": execute_mail_otp,
    "challenge.solve": execute_challenge,
    "site.inspect": execute_inspection,
    "site.family.execute": execute_family,
}


@dataclass
class Attempt:
    cancel: threading.Event
    thread: threading.Thread | None = None


class WorkerServer:
    def __init__(
        self,
        input_stream: TextIO,
        output_stream: TextIO,
        error_stream: TextIO,
        *,
        readiness: CompatibilityReadiness | None = None,
    ) -> None:
        self._codec = LineCodec(input_stream, output_stream)
        self._error = error_stream
        self._readiness = readiness or evaluate_live_readiness()
        self._manifest = manifest(self._readiness)
        self._initialized = False
        self._active: dict[str, Attempt] = {}
        self._lock = threading.Lock()

    def run(self) -> None:
        for message in self._codec.messages():
            if "id" not in message or not message.get("method"):
                raise ValueError("worker received a non-request JSON-RPC message")
            self._handle(message)
        with self._lock:
            attempts = list(self._active.values())
        for attempt in attempts:
            attempt.cancel.set()
        for attempt in attempts:
            if attempt.thread is not None:
                attempt.thread.join(timeout=2)

    def _handle(self, message: dict[str, Any]) -> None:
        method = message["method"]
        if method == "initialize":
            self._initialize(message)
            return
        if not self._initialized:
            self._rpc_error(message["id"], -32002, "initialize required")
            return
        if method == "health":
            self._reply(
                message["id"],
                {
                    "status": "healthy",
                    "checkedAt": utc_now(),
                    "details": health_details(self._readiness),
                },
            )
        elif method == "capabilities":
            self._reply(
                message["id"],
                {
                    "capabilities": self._manifest["capabilities"],
                    "taskSchemas": self._manifest["taskSchemas"],
                },
            )
        elif method == "execute":
            self._accept(message)
        elif method == "cancel":
            self._cancel(message)
        else:
            self._rpc_error(message["id"], -32601, "method not found")

    def _initialize(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        versions = params.get("protocolVersions") if isinstance(params, dict) else None
        if not isinstance(versions, list) or PROTOCOL not in versions:
            self._rpc_error(message["id"], -32001, "incompatible protocol")
            return
        self._initialized = True
        self._reply(message["id"], {"protocolVersion": PROTOCOL, "manifest": self._manifest})

    def _accept(self, message: dict[str, Any]) -> None:
        request = message.get("params")
        if not valid_job_request(request):
            self._rpc_error(message["id"], -32005, "invalid job request")
            return
        assert isinstance(request, dict)
        if request["taskType"] != "hello.echo" and request["taskType"] not in TASK_HANDLERS:
            self._rpc_error(message["id"], -32004, "unsupported task type")
            return
        mode_error = validate_request_mode(request, self._manifest)
        if mode_error is not None:
            code, summary = mode_error
            self._rpc_error(message["id"], code, summary)
            return
        attempt_id = request["attemptId"]
        with self._lock:
            if attempt_id in self._active:
                duplicate = True
                attempt = None
            else:
                duplicate = False
                attempt = Attempt(cancel=threading.Event())
                self._active[attempt_id] = attempt
        if duplicate or attempt is None:
            self._rpc_error(message["id"], -32003, "duplicate active attempt")
            return

        self._reply(message["id"], {"accepted": True})
        thread = threading.Thread(
            target=self._execute_task_safely,
            args=(request, attempt),
            daemon=True,
            name=f"task-{attempt_id}",
        )
        attempt.thread = thread
        thread.start()

    def _cancel(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        attempt_id = params.get("attemptId") if isinstance(params, dict) else None
        if not isinstance(attempt_id, str) or not attempt_id:
            self._rpc_error(message["id"], -32602, "invalid cancel params")
            return
        with self._lock:
            attempt = self._active.get(attempt_id)
        self._reply(message["id"], {"accepted": attempt is not None})
        if attempt is not None:
            attempt.cancel.set()

    def _execute_task_safely(self, request: dict[str, Any], attempt: Attempt) -> None:
        try:
            if request["taskType"] == "hello.echo":
                self._execute_hello(request, attempt)
            else:
                self._execute_handler(request, attempt)
        except Exception:
            self._error.write("compatibility-python attempt output failed\n")
            self._error.flush()

    def _execute_handler(self, request: dict[str, Any], attempt: Attempt) -> None:
        redactor = Redactor(request["transientSecrets"])
        self._notify(
            "event",
            {
                "schemaVersion": "v1",
                "jobId": request["jobId"],
                "attemptId": request["attemptId"],
                "sequence": 1,
                "stage": f"{request['taskType']}.running",
                "timestamp": utc_now(),
                "severity": "info",
                "message": f"{request['config']['mode']} task started",
                "artifacts": [],
            },
        )
        try:
            handler = TASK_HANDLERS[request["taskType"]]
            result = handler(request, attempt.cancel)
            if not valid_task_result(result, request):
                result = failed_task_result(
                    request, "fatal", "worker task returned an invalid result"
                )
        except Exception as exc:
            result = failed_task_result(
                request,
                "fatal",
                redactor.string(str(exc))[:2048] or "worker task failed",
            )
        with self._lock:
            if self._active.get(request["attemptId"]) is attempt:
                del self._active[request["attemptId"]]
        self._notify("result", redactor.document(result))

    def _execute_hello(self, request: dict[str, Any], attempt: Attempt) -> None:
        redactor = Redactor(request["transientSecrets"])
        self._notify(
            "event",
            {
                "schemaVersion": "v1",
                "jobId": request["jobId"],
                "attemptId": request["attemptId"],
                "sequence": 1,
                "stage": "hello.running",
                "timestamp": utc_now(),
                "severity": "info",
                "message": f"{request['config']['mode']} task started",
                "artifacts": [],
            },
        )

        delay_seconds = positive_number(request["config"].get("delayMs")) / 1000
        deadline_seconds = max(0.0, parse_deadline(request["deadline"]) - time.time())
        wait_seconds = min(delay_seconds, deadline_seconds)
        cancelled = attempt.cancel.wait(wait_seconds)
        completed = not cancelled and delay_seconds <= deadline_seconds
        status = "succeeded" if completed else "cancelled"
        with self._lock:
            if self._active.get(request["attemptId"]) is attempt:
                del self._active[request["attemptId"]]

        message_value = request["config"].get("message", "")
        if not isinstance(message_value, str):
            message_value = ""
        self._notify(
            "result",
            {
                "schemaVersion": "v1",
                "jobId": request["jobId"],
                "attemptId": request["attemptId"],
                "status": status,
                "outputs": [
                    {"kind": "hello", "message": redactor.string(message_value)}
                ],
                "resourceUpdates": [],
                "diagnostics": {
                    "summary": (
                        "fixture task completed" if completed else "fixture task cancelled"
                    ),
                    "artifactRefs": [],
                },
                "retry": {"recommended": False},
            },
        )

    def _reply(self, request_id: Any, result: dict[str, Any]) -> None:
        self._codec.write({"jsonrpc": "2.0", "id": request_id, "result": result})

    def _rpc_error(self, request_id: Any, code: int, message: str) -> None:
        self._codec.write(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": code, "message": message},
            }
        )

    def _notify(self, method: str, params: dict[str, Any]) -> None:
        self._codec.write({"jsonrpc": "2.0", "method": method, "params": params})


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_deadline(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def positive_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return float(value) if value > 0 else 0.0


def valid_job_request(request: Any) -> bool:
    if not isinstance(request, dict):
        return False
    try:
        deadline = parse_deadline(request["deadline"])
    except (KeyError, TypeError, ValueError):
        return False
    return bool(
        request.get("schemaVersion") == "v1"
        and request.get("protocolVersion") == PROTOCOL
        and isinstance(request.get("jobId"), str)
        and request["jobId"]
        and isinstance(request.get("attemptId"), str)
        and request["attemptId"]
        and isinstance(request.get("taskType"), str)
        and deadline > time.time()
        and isinstance(request.get("runDirectory"), str)
        and request["runDirectory"]
        and isinstance(request.get("config"), dict)
        and request["config"].get("mode") in {"fixture", "live"}
        and isinstance(request.get("transientSecrets"), dict)
        and isinstance(request.get("leases"), list)
    )


def validate_request_mode(
    request: dict[str, Any],
    worker_manifest: dict[str, Any],
) -> tuple[int, str] | None:
    mode = request["config"]["mode"]
    capability = next(
        (
            item
            for item in worker_manifest["capabilities"]
            if item.get("name") == request["taskType"]
        ),
        None,
    )
    if not isinstance(capability, dict) or mode not in capability.get("modes", []):
        return -32004, "unsupported task mode"
    if mode == "live":
        if request["taskType"] not in {"mail.otp.poll", "challenge.solve"}:
            return -32004, "unsupported task mode"
        if request["taskType"] == "mail.otp.poll" and "fixture" in request["config"]:
            return -32005, "live task contains fixture-only configuration"
        if request["taskType"] == "challenge.solve" and any(
            field in request["config"] for field in ("providerId", "providerFixture")
        ):
            return -32005, "live task contains fixture-only configuration"
    elif request["taskType"] == "mail.otp.poll" and any(
        field in request["config"] for field in ("api", "imap", "pop3")
    ):
        return -32005, "fixture task contains live-only configuration"
    elif request["taskType"] == "challenge.solve" and "provider" in request["config"]:
        return -32005, "fixture task contains live-only configuration"
    return None


def valid_task_result(result: Any, request: dict[str, Any]) -> bool:
    return bool(
        isinstance(result, dict)
        and result.get("schemaVersion") == "v1"
        and result.get("jobId") == request["jobId"]
        and result.get("attemptId") == request["attemptId"]
        and result.get("status") in {"succeeded", "failed", "cancelled", "paused"}
        and isinstance(result.get("outputs"), list)
        and isinstance(result.get("resourceUpdates"), list)
        and isinstance(result.get("diagnostics"), dict)
        and isinstance(result["diagnostics"].get("artifactRefs"), list)
        and isinstance(result.get("retry"), dict)
        and isinstance(result["retry"].get("recommended"), bool)
    )


def failed_task_result(
    request: dict[str, Any], category: str, summary: str
) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "failed",
        "outputs": [],
        "resourceUpdates": [],
        "diagnostics": {"summary": summary, "artifactRefs": []},
        "retry": {"recommended": False, "category": category},
        "error": {
            "category": category,
            "message": summary,
            "retryable": False,
            "details": {},
        },
    }


def main() -> int:
    server = WorkerServer(sys.stdin, sys.stdout, sys.stderr)
    try:
        server.run()
    except Exception as exc:
        sys.stderr.write(f"compatibility-python worker stopped: {exc}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
