from __future__ import annotations

from typing import Any

from . import __version__


PROTOCOL = "keypool.worker/v1"


def manifest() -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "workerId": "compatibility-python",
        "workerVersion": __version__,
        "protocolVersions": [PROTOCOL],
        "capabilities": [
            {"name": "hello.echo", "version": "v1", "modes": ["fixture"]},
            {"name": "mail.otp.poll", "version": "v1", "modes": ["fixture"]},
            {"name": "challenge.solve", "version": "v1", "modes": ["fixture"]},
            {"name": "site.inspect", "version": "v1", "modes": ["fixture"]},
            {"name": "site.family.execute", "version": "v1", "modes": ["fixture"]},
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
            "summary": "fixture-backed compatibility worker ready",
            "dependencies": ["python>=3.12"],
        },
    }
