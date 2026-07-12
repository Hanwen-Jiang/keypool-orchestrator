from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from keypool_compat.manifest import health_details, manifest
from keypool_compat.runtime.readiness import evaluate_live_readiness


def test_default_readiness_is_fixture_only_without_dependency_probes() -> None:
    probes: list[str] = []

    readiness = evaluate_live_readiness(
        env={},
        module_available=lambda name: probes.append(name) or True,
    )

    assert readiness.live_ready is False
    assert readiness.reason == "disabled"
    assert readiness.enabled_modes == ("fixture",)
    assert readiness.mail_transports == ()
    assert readiness.remote_solver_ready is False
    assert probes == []


def test_exact_enablement_snapshots_available_mail_transports() -> None:
    available = {"curl_cffi.requests", "imaplib", "poplib"}

    readiness = evaluate_live_readiness(
        env={"KEYPOOL_ENABLE_LIVE_WORKERS": "1"},
        module_available=lambda name: name in available,
    )

    assert readiness.live_ready is True
    assert readiness.reason == "ready"
    assert readiness.enabled_modes == ("fixture", "live")
    assert readiness.mail_transports == ("mail-api", "imap", "pop3")
    assert readiness.remote_solver_ready is True
    with pytest.raises(FrozenInstanceError):
        readiness.reason = "changed"  # type: ignore[misc]


def test_partial_and_missing_transport_readiness_are_closed() -> None:
    partial = evaluate_live_readiness(
        env={"KEYPOOL_ENABLE_LIVE_WORKERS": "1"},
        module_available=lambda name: name in {"imaplib", "poplib"},
    )
    missing = evaluate_live_readiness(
        env={"KEYPOOL_ENABLE_LIVE_WORKERS": "1"},
        module_available=lambda _name: False,
    )

    assert partial.live_ready is True
    assert partial.mail_transports == ("imap", "pop3")
    assert partial.remote_solver_ready is False
    assert missing.live_ready is False
    assert missing.reason == "mail_transport_unavailable"
    assert missing.enabled_modes == ("fixture",)


def test_remote_challenge_live_mode_requires_exact_enablement_and_curl_dependency() -> None:
    readiness = evaluate_live_readiness(
        env={"KEYPOOL_ENABLE_LIVE_WORKERS": "1"},
        module_available=lambda name: name == "curl_cffi.requests",
    )

    document = manifest(readiness)
    modes = {item["name"]: item["modes"] for item in document["capabilities"]}

    assert readiness.remote_solver_ready is True
    assert modes["challenge.solve"] == ["fixture", "live"]


def test_manifest_and_health_share_the_same_readiness_snapshot() -> None:
    readiness = evaluate_live_readiness(
        env={"KEYPOOL_ENABLE_LIVE_WORKERS": "1"},
        module_available=lambda name: name in {"imaplib", "poplib"},
    )

    document = manifest(readiness)
    modes = {item["name"]: item["modes"] for item in document["capabilities"]}

    assert modes["mail.otp.poll"] == ["fixture", "live"]
    assert modes["hello.echo"] == ["fixture"]
    assert modes["challenge.solve"] == ["fixture"]
    assert modes["site.inspect"] == ["fixture"]
    assert modes["site.family.execute"] == ["fixture"]
    assert health_details(readiness) == {
        "enabledModes": ["fixture", "live"],
        "mailTransports": ["imap", "pop3"],
        "mailReadiness": "ready",
    }
