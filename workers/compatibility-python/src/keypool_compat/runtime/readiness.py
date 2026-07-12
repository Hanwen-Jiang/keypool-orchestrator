from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
import importlib.util
import os


LIVE_WORKER_ENVIRONMENT = "KEYPOOL_ENABLE_LIVE_WORKERS"


@dataclass(frozen=True)
class CompatibilityReadiness:
    live_ready: bool
    reason: str
    enabled_modes: tuple[str, ...]
    mail_transports: tuple[str, ...]


def evaluate_live_readiness(
    *,
    env: Mapping[str, str] | None = None,
    module_available: Callable[[str], bool] | None = None,
) -> CompatibilityReadiness:
    environment = os.environ if env is None else env
    if environment.get(LIVE_WORKER_ENVIRONMENT) != "1":
        return _readiness(False, "disabled", ())

    probe = module_available or _module_available
    transports = tuple(
        transport
        for transport, module in (
            ("mail-api", "curl_cffi.requests"),
            ("imap", "imaplib"),
            ("pop3", "poplib"),
        )
        if _probe(probe, module)
    )
    if not transports:
        return _readiness(False, "mail_transport_unavailable", ())
    return _readiness(True, "ready", transports)


def _module_available(name: str) -> bool:
    return importlib.util.find_spec(name) is not None


def _probe(probe: Callable[[str], bool], name: str) -> bool:
    try:
        return probe(name) is True
    except (ImportError, ModuleNotFoundError, ValueError):
        return False


def _readiness(
    live_ready: bool,
    reason: str,
    mail_transports: tuple[str, ...],
) -> CompatibilityReadiness:
    return CompatibilityReadiness(
        live_ready=live_ready,
        reason=reason,
        enabled_modes=("fixture", "live") if live_ready else ("fixture",),
        mail_transports=mail_transports,
    )
