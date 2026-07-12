from __future__ import annotations

from datetime import datetime, timezone
from typing import Any


def succeeded(
    request: dict[str, Any],
    *,
    outputs: list[dict[str, Any]],
    summary: str,
    resource_updates: list[dict[str, Any]] | None = None,
    artifact_refs: list[str] | None = None,
    fields: dict[str, Any] | None = None,
) -> dict[str, Any]:
    diagnostics: dict[str, Any] = {
        "summary": summary,
        "artifactRefs": artifact_refs or [],
    }
    if fields:
        diagnostics["fields"] = fields
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "succeeded",
        "outputs": outputs,
        "resourceUpdates": resource_updates or [],
        "diagnostics": diagnostics,
        "retry": {"recommended": False},
    }


def failed(
    request: dict[str, Any],
    category: str,
    summary: str,
    field: str,
    *,
    resume_checkpoint: str = "",
    retryable: bool = False,
) -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "jobId": request.get("jobId", "unknown"),
        "attemptId": request.get("attemptId", "unknown"),
        "status": "failed",
        "outputs": [],
        "resourceUpdates": [],
        "diagnostics": {"summary": summary, "artifactRefs": []},
        "retry": {
            "recommended": retryable,
            "category": category,
            **({"resumeCheckpoint": resume_checkpoint} if resume_checkpoint else {}),
        },
        "error": {
            "category": category,
            "message": summary,
            "retryable": retryable,
            "details": {"field": field},
        },
    }


def cancelled(request: dict[str, Any], summary: str = "task cancelled") -> dict[str, Any]:
    return {
        "schemaVersion": "v1",
        "jobId": request["jobId"],
        "attemptId": request["attemptId"],
        "status": "cancelled",
        "outputs": [],
        "resourceUpdates": [],
        "diagnostics": {"summary": summary, "artifactRefs": []},
        "retry": {"recommended": False},
    }


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
