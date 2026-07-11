from __future__ import annotations

from contextlib import contextmanager
from email.message import EmailMessage
import hashlib
import importlib
import os
from pathlib import Path
import shutil
import sys
import threading
from types import ModuleType, SimpleNamespace
from typing import Any, Iterator

import pytest


SOURCE_HASHES = {
    "email_pool.py": "a4b49f5db60e37a4c57fa8d8900f28013cc5523fb519a199e35611efdd331323",
    "mail_api_pool.py": "c968bf0d30a66c0a5b1878e935396278c443d35440c39eb297d87b9ae4b9a5a4",
    "mail_match.py": "dd95cda4faaffb2360764d6bfccc91cab6f87da9a6cc0dda00bc5ad788867b77",
    "code_extractor.py": "c7059c792a3252115289d260e4adc11d494e5e3a2df1e42d0ab5aee727220f98",
}
FIXTURE_OTP_VALUE = "F1X2T3"


def source_root() -> Path:
    configured = os.environ.get("SUB2API_SCRIPTS_SOURCE", "").strip()
    if not configured:
        raise RuntimeError("SUB2API_SCRIPTS_SOURCE is required for optional characterization")
    root = Path(configured).resolve(strict=True)
    if not root.is_dir():
        raise RuntimeError("SUB2API_SCRIPTS_SOURCE is not a directory")
    return root


def verify_snapshot(root: Path) -> dict[str, str]:
    verified: dict[str, str] = {}
    for relative_path, expected in SOURCE_HASHES.items():
        candidate = (root / relative_path).resolve(strict=True)
        if root != candidate and root not in candidate.parents:
            raise RuntimeError(f"source path escapes configured root: {relative_path}")
        actual = hashlib.sha256(candidate.read_bytes()).hexdigest()
        if actual != expected:
            raise RuntimeError(
                f"source hash mismatch for {relative_path}: expected={expected} actual={actual}"
            )
        verified[relative_path] = actual
    return verified


@contextmanager
def loaded_source_modules() -> Iterator[dict[str, ModuleType]]:
    root = source_root()
    verify_snapshot(root)
    module_names = ("email_pool", "code_extractor", "mail_match", "mail_api_pool")
    managed_names = (*module_names, "curl_cffi")
    previous = {name: sys.modules.get(name) for name in managed_names}
    original_path = list(sys.path)
    curl_stub = ModuleType("curl_cffi")
    curl_stub.requests = SimpleNamespace(post=lambda **_request: None)  # type: ignore[attr-defined]
    sys.modules["curl_cffi"] = curl_stub
    sys.path.insert(0, str(root))
    try:
        modules = {name: importlib.import_module(name) for name in module_names}
        modules["mail_match"]._load_aliases = lambda: {}
        yield modules
    finally:
        sys.path[:] = original_path
        for name, module in previous.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def source_message(*, subject: str, body: str) -> EmailMessage:
    message = EmailMessage()
    message["From"] = "Fixture Sender <fixture.sender@gmail.com>"
    message["Subject"] = subject
    message["Date"] = "Sat, 11 Jul 2026 23:00:10 +0000"
    message.set_content(body)
    return message


def api_message(message_id: int, site_name: str, value: str) -> dict[str, Any]:
    return {
        "mail_id": message_id,
        "sender": "Fixture Sender <robot@notify.invalid>",
        "subject": f"{site_name} verification",
        "content": f"Your verification code is: {value} FIXTURE",
        "time": "2026-07-11 23:00:10",
    }


def test_source_snapshot_matches_audit_and_refuses_drift(tmp_path: Path) -> None:
    root = source_root()
    assert verify_snapshot(root) == SOURCE_HASHES
    for name in SOURCE_HASHES:
        shutil.copyfile(root / name, tmp_path / name)
    with (tmp_path / "code_extractor.py").open("a", encoding="utf-8") as handle:
        handle.write("\n# fixture drift\n")
    with pytest.raises(RuntimeError, match="source hash mismatch for code_extractor.py"):
        verify_snapshot(tmp_path)


def test_source_site_correlation_and_code_precedence() -> None:
    with loaded_source_modules() as modules:
        mail_match = modules["mail_match"]
        subject = "AlphaOne verification"
        body = "Address hint 123456. Your verification code is: F1X2T3 FIXTURE"
        assert mail_match.email_matches_site(
            subject, body, "AlphaOne", "https://alpha.invalid"
        )
        assert not mail_match.email_matches_site(
            subject, body, "BetaTwo", "https://beta.invalid"
        )
        assert mail_match.extract_code(subject, body, "fixture.user@recipient.invalid") == FIXTURE_OTP_VALUE


def test_source_shared_sender_requires_subject_term_and_ignores_html_tags() -> None:
    with loaded_source_modules() as modules:
        pool = object.__new__(modules["email_pool"].EmailAccountPool)
        generic = source_message(
            subject="Generic verification",
            body="Alpha Fixture Your verification code is: F1X2T3 FIXTURE",
        )
        code, _metadata, reason = pool._extract_code_from_message(
            generic,
            {"gmail.com"},
            None,
            ("alpha fixture",),
            email="fixture.user@recipient.invalid",
        )
        assert code is None
        assert reason == "subject_mismatch"

        matching = source_message(
            subject="Alpha Fixture verification",
            body="<code>button</code> Your verification code is: F1X2T3 FIXTURE",
        )
        code, _metadata, reason = pool._extract_code_from_message(
            matching,
            {"gmail.com"},
            None,
            ("alpha fixture",),
            email="fixture.user@recipient.invalid",
        )
        assert code == FIXTURE_OTP_VALUE
        assert reason == "ok"


def test_source_api_snapshot_claim_and_resend(monkeypatch: pytest.MonkeyPatch) -> None:
    with loaded_source_modules() as modules:
        mail_api = modules["mail_api_pool"]
        pool = object.__new__(mail_api.MailApiPool)
        pool.poll_interval = 1.0
        pool._claimed = set()
        pool._claim_lock = threading.Lock()
        current = [api_message(10, "Alpha Fixture", "O1L2D3")]
        pool._fetch = lambda _address: list(current)
        seen = pool.snapshot(
            "fixture.user@recipient.invalid",
            site_name="Alpha Fixture",
            site_url="https://alpha.invalid",
        )
        current.append(api_message(11, "Alpha Fixture", FIXTURE_OTP_VALUE))
        code = pool.poll_code(
            "fixture.user@recipient.invalid",
            poll_interval=0.001,
            requested_after_ts=1.0,
            site_name="Alpha Fixture",
            site_url="https://alpha.invalid",
            seen_mail_ids=seen,
            wait_schedule=[0.01],
        )
        assert code == FIXTURE_OTP_VALUE
        assert ("fixture.user@recipient.invalid", 11) in pool._claimed

        class FakeTime:
            value = 0.0

            @classmethod
            def time(cls) -> float:
                return cls.value

            @classmethod
            def sleep(cls, seconds: float) -> None:
                cls.value += seconds

        current.clear()
        pool._claimed.clear()
        resend_calls: list[str] = []

        def resend() -> None:
            resend_calls.append("resend")
            current.append(api_message(12, "Alpha Fixture", FIXTURE_OTP_VALUE))

        monkeypatch.setattr(mail_api, "time", FakeTime)
        code = pool.poll_code(
            "fixture.user@recipient.invalid",
            poll_interval=1.0,
            requested_after_ts=1.0,
            site_name="Alpha Fixture",
            site_url="https://alpha.invalid",
            seen_mail_ids=set(),
            resend_fn=resend,
            wait_schedule=[2.0, 2.0],
        )
        assert code == FIXTURE_OTP_VALUE
        assert resend_calls == ["resend"]
