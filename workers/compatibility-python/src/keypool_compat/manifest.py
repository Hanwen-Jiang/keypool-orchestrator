from __future__ import annotations

from typing import Any

from . import __version__
from .runtime.readiness import CompatibilityReadiness, evaluate_live_readiness


PROTOCOL = "keypool.worker/v1"
LIVE_MAIL_TASKS = frozenset({"mail.otp.poll"})
LIVE_SOLVER_TASKS = frozenset({"challenge.solve"})


def manifest(readiness: CompatibilityReadiness | None = None) -> dict[str, Any]:
    current = readiness or evaluate_live_readiness()

    def capability(name: str) -> dict[str, Any]:
        live = (current.live_ready and name in LIVE_MAIL_TASKS) or (
            current.remote_solver_ready and name in LIVE_SOLVER_TASKS
        )
        modes = current.enabled_modes if live else ("fixture",)
        return {"name": name, "version": "v1", "modes": list(modes)}

    return {
        "schemaVersion": "v1",
        "workerId": "compatibility-python",
        "workerVersion": __version__,
        "protocolVersions": [PROTOCOL],
        "capabilities": [
            capability("hello.echo"),
            capability("mail.otp.poll"),
            capability("challenge.solve"),
            capability("site.inspect"),
            capability("site.family.execute"),
        ],
        "taskSchemas": {
            "hello.echo": {
                "request": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/hello-echo-request.json"
                ),
                "result": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/hello-echo-result.json"
                ),
            },
            "mail.otp.poll": {
                "request": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/mail-otp-poll-request.json"
                ),
                "result": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/mail-otp-poll-result.json"
                ),
            },
            "challenge.solve": {
                "request": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/challenge-solve-request.json"
                ),
                "result": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/challenge-solve-result.json"
                ),
            },
            "site.inspect": {
                "request": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/site-inspect-request.json"
                ),
                "result": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/site-inspect-result.json"
                ),
            },
            "site.family.execute": {
                "request": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/site-family-execute-request.json"
                ),
                "result": (
                    "https://schemas.keypool-orchestrator.invalid/"
                    "tasks/site-family-execute-result.json"
                ),
            },
        },
        "artifactTypes": [
            "mail-otp-secret",
            "challenge-solution-secret",
            "challenge-fields-secret",
            "site-key-secret",
        ],
        "health": {
            "summary": (
                "compatibility worker fixture and live mail modes ready"
                if current.live_ready
                else "compatibility worker fixture mode ready"
            ),
            "dependencies": ["python>=3.12"],
        },
    }


def health_details(readiness: CompatibilityReadiness) -> dict[str, Any]:
    return {
        "enabledModes": list(readiness.enabled_modes),
        "mailTransports": list(readiness.mail_transports),
        "mailReadiness": readiness.reason,
    }
