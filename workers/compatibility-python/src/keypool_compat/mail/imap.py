from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import imaplib
import re
from typing import Any, Mapping, Protocol

from .contracts import (
    MailCancelledError,
    MailMessage,
    MailRemoteShapeError,
    MailTransportError,
    MailboxLease,
    RawMail,
)
from .correlation import CorrelatingMailProvider, parse_raw_mail


class ImapTransport(Protocol):
    def list_messages(self, lease: MailboxLease) -> list[RawMail]: ...


@dataclass(frozen=True)
class ImapConfig:
    host: str
    port: int
    tls_mode: str
    folder: str
    timeout_seconds: float
    max_messages: int
    max_message_bytes: int

    @property
    def use_ssl(self) -> bool:
        return self.tls_mode == "implicit"

    @classmethod
    def from_live_mapping(cls, value: Mapping[str, Any]) -> ImapConfig:
        if not isinstance(value, Mapping) or set(value) != {
            "host",
            "port",
            "tlsMode",
            "folder",
            "timeoutMs",
            "maxMessages",
            "maxMessageBytes",
        }:
            raise ValueError("IMAP live configuration fields are invalid")
        host = server_host(value.get("host"), "IMAP")
        port = bounded_integer(value.get("port"), "IMAP port", 1, 65535)
        tls_mode = value.get("tlsMode")
        if tls_mode not in {"implicit", "plain"}:
            raise ValueError("IMAP TLS mode is invalid")
        folder = value.get("folder")
        if (
            not isinstance(folder, str)
            or not folder
            or len(folder.encode("utf-8")) > 255
            or any(ord(character) < 0x20 for character in folder)
        ):
            raise ValueError("IMAP folder is invalid")
        timeout_ms = bounded_integer(value.get("timeoutMs"), "IMAP timeout", 100, 60000)
        max_messages = bounded_integer(
            value.get("maxMessages"), "IMAP message count", 1, 1000
        )
        max_message_bytes = bounded_integer(
            value.get("maxMessageBytes"),
            "IMAP message bytes",
            1024,
            4 * 1024 * 1024,
        )
        return cls(
            host=host,
            port=port,
            tls_mode=str(tls_mode),
            folder=folder,
            timeout_seconds=timeout_ms / 1000,
            max_messages=max_messages,
            max_message_bytes=max_message_bytes,
        )


class StdlibImapTransport:
    def __init__(
        self,
        config: ImapConfig,
        *,
        connector: Callable[[ImapConfig], Any] | None = None,
        cancelled: Callable[[], bool] | None = None,
    ) -> None:
        if (
            not config.host
            or not 1 <= config.port <= 65535
            or config.tls_mode not in {"implicit", "plain"}
            or config.max_messages < 1
            or config.max_message_bytes < 1024
        ):
            raise ValueError("IMAP configuration is invalid")
        self._config = config
        self._connector = connector or connect_imap
        self._cancelled = cancelled or (lambda: False)

    def list_messages(self, lease: MailboxLease) -> list[RawMail]:
        if not lease.address_ref.auth_material:
            raise ValueError("IMAP attempt auth material is required")
        self._check_cancelled()
        try:
            connection = self._connector(self._config)
        except Exception as exc:
            raise MailTransportError from exc
        try:
            try:
                connection.login(lease.address_ref.address, lease.address_ref.auth_material)
            except Exception as exc:
                raise MailTransportError from exc
            self._check_cancelled()
            status, _ = connection.select(self._config.folder, readonly=True)
            if status != "OK":
                raise MailRemoteShapeError
            status, data = connection.uid("SEARCH", None, "ALL")
            if status != "OK" or not isinstance(data, list):
                raise MailRemoteShapeError
            if not data or not data[0]:
                return []
            if not isinstance(data[0], bytes):
                raise MailRemoteShapeError
            all_ids = data[0].split()
            raw_ids = all_ids[-self._config.max_messages :]
            messages: list[RawMail] = []
            seen: set[str] = set()
            for raw_id in raw_ids:
                self._check_cancelled()
                if not isinstance(raw_id, bytes):
                    raise MailRemoteShapeError
                try:
                    message_id = raw_id.decode("ascii")
                except UnicodeDecodeError as exc:
                    raise MailRemoteShapeError from exc
                if not message_id or message_id in seen:
                    raise MailRemoteShapeError
                seen.add(message_id)
                fetch_status, fetched = connection.uid(
                    "FETCH", message_id, "(BODY.PEEK[])"
                )
                if fetch_status != "OK":
                    raise MailRemoteShapeError
                content = first_imap_content(fetched)
                if content is None or len(content) > self._config.max_message_bytes:
                    raise MailRemoteShapeError
                messages.append(RawMail(message_id=message_id, content=content))
            return messages
        except (MailCancelledError, MailRemoteShapeError, MailTransportError):
            raise
        except Exception as exc:
            raise MailTransportError from exc
        finally:
            try:
                connection.logout()
            except Exception:
                pass

    def _check_cancelled(self) -> None:
        if self._cancelled():
            raise MailCancelledError("mail polling was cancelled")


class ImapMailProvider(CorrelatingMailProvider):
    def __init__(self, transport: ImapTransport, **options: Any) -> None:
        super().__init__(**options)
        self._transport = transport

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        return [parse_raw_mail(message) for message in self._transport.list_messages(lease)]


def connect_imap(config: ImapConfig) -> Any:
    connection_type = imaplib.IMAP4_SSL if config.use_ssl else imaplib.IMAP4
    return connection_type(config.host, config.port, timeout=config.timeout_seconds)


def first_imap_content(fetched: Any) -> bytes | None:
    for item in fetched or ():
        if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], bytes):
            return item[1]
        if isinstance(item, bytes) and item:
            return item
    return None


SERVER_HOST = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")


def server_host(value: Any, protocol: str) -> str:
    if (
        not isinstance(value, str)
        or not SERVER_HOST.fullmatch(value)
        or ".." in value
        or value.startswith(".")
        or value.endswith(".")
    ):
        raise ValueError(f"{protocol} host is invalid")
    return value


def bounded_integer(value: Any, field: str, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ValueError(f"{field} is invalid")
    return value
