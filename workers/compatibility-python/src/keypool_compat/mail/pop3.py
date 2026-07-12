from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import poplib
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
from .imap import bounded_integer, server_host


class Pop3Transport(Protocol):
    def list_messages(self, lease: MailboxLease) -> list[RawMail]: ...


@dataclass(frozen=True)
class Pop3Config:
    host: str
    port: int
    tls_mode: str
    timeout_seconds: float
    max_messages: int
    max_message_bytes: int

    @property
    def use_ssl(self) -> bool:
        return self.tls_mode == "implicit"

    @classmethod
    def from_live_mapping(cls, value: Mapping[str, Any]) -> Pop3Config:
        if not isinstance(value, Mapping) or set(value) != {
            "host",
            "port",
            "tlsMode",
            "timeoutMs",
            "maxMessages",
            "maxMessageBytes",
        }:
            raise ValueError("POP3 live configuration fields are invalid")
        host = server_host(value.get("host"), "POP3")
        port = bounded_integer(value.get("port"), "POP3 port", 1, 65535)
        tls_mode = value.get("tlsMode")
        if tls_mode not in {"implicit", "plain"}:
            raise ValueError("POP3 TLS mode is invalid")
        timeout_ms = bounded_integer(value.get("timeoutMs"), "POP3 timeout", 100, 60000)
        max_messages = bounded_integer(
            value.get("maxMessages"), "POP3 message count", 1, 1000
        )
        max_message_bytes = bounded_integer(
            value.get("maxMessageBytes"),
            "POP3 message bytes",
            1024,
            4 * 1024 * 1024,
        )
        return cls(
            host=host,
            port=port,
            tls_mode=str(tls_mode),
            timeout_seconds=timeout_ms / 1000,
            max_messages=max_messages,
            max_message_bytes=max_message_bytes,
        )


class StdlibPop3Transport:
    def __init__(
        self,
        config: Pop3Config,
        *,
        connector: Callable[[Pop3Config], Any] | None = None,
        cancelled: Callable[[], bool] | None = None,
    ) -> None:
        if (
            not config.host
            or not 1 <= config.port <= 65535
            or config.tls_mode not in {"implicit", "plain"}
            or config.max_messages < 1
            or config.max_message_bytes < 1024
        ):
            raise ValueError("POP3 configuration is invalid")
        self._config = config
        self._connector = connector or connect_pop3
        self._cancelled = cancelled or (lambda: False)

    def list_messages(self, lease: MailboxLease) -> list[RawMail]:
        if not lease.address_ref.auth_material:
            raise ValueError("POP3 attempt auth material is required")
        self._check_cancelled()
        try:
            connection = self._connector(self._config)
        except Exception as exc:
            raise MailTransportError from exc
        try:
            try:
                connection.user(lease.address_ref.address)
                connection.pass_(lease.address_ref.auth_material)
            except Exception as exc:
                raise MailTransportError from exc
            self._check_cancelled()
            status, lines, _size = connection.uidl()
            if not status.startswith(b"+OK") or not isinstance(lines, list):
                raise MailRemoteShapeError
            entries: list[tuple[int, str]] = []
            seen_indexes: set[int] = set()
            seen_ids: set[str] = set()
            for line in lines[-self._config.max_messages :]:
                if not isinstance(line, bytes):
                    raise MailRemoteShapeError
                try:
                    text = line.decode("ascii")
                except UnicodeDecodeError as exc:
                    raise MailRemoteShapeError from exc
                parts = text.split()
                if len(parts) != 2 or not parts[0].isdigit() or not parts[1]:
                    raise MailRemoteShapeError
                index = int(parts[0])
                message_id = parts[1]
                if index < 1 or index in seen_indexes or message_id in seen_ids:
                    raise MailRemoteShapeError
                seen_indexes.add(index)
                seen_ids.add(message_id)
                entries.append((index, message_id))
            messages: list[RawMail] = []
            for index, message_id in entries:
                self._check_cancelled()
                reply, message_lines, octets = connection.retr(index)
                if (
                    not reply.startswith(b"+OK")
                    or not isinstance(message_lines, list)
                    or isinstance(octets, bool)
                    or not isinstance(octets, int)
                    or octets > self._config.max_message_bytes
                    or any(not isinstance(line, bytes) for line in message_lines)
                ):
                    raise MailRemoteShapeError
                content = b"\r\n".join(
                    line for line in message_lines if isinstance(line, bytes)
                )
                if len(content) > self._config.max_message_bytes:
                    raise MailRemoteShapeError
                messages.append(RawMail(message_id=message_id, content=content))
            return messages
        except (MailCancelledError, MailRemoteShapeError, MailTransportError):
            raise
        except Exception as exc:
            raise MailTransportError from exc
        finally:
            try:
                connection.quit()
            except Exception:
                pass

    def _check_cancelled(self) -> None:
        if self._cancelled():
            raise MailCancelledError("mail polling was cancelled")


class Pop3MailProvider(CorrelatingMailProvider):
    def __init__(self, transport: Pop3Transport, **options: Any) -> None:
        super().__init__(**options)
        self._transport = transport

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        return [parse_raw_mail(message) for message in self._transport.list_messages(lease)]


def connect_pop3(config: Pop3Config) -> Any:
    connection_type = poplib.POP3_SSL if config.use_ssl else poplib.POP3
    return connection_type(config.host, config.port, timeout=config.timeout_seconds)
