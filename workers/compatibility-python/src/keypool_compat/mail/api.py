from __future__ import annotations

from dataclasses import dataclass
import importlib
from typing import Any, Mapping, Protocol

from .contracts import MailMessage, MailboxLease, parse_datetime
from .correlation import CorrelatingMailProvider


class ApiTransport(Protocol):
    def request(self, **request: Any) -> Mapping[str, Any]: ...


class CurlCffiTransport:
    def __init__(self, *, session: Any = None, impersonate: str = "chrome131") -> None:
        if session is None:
            try:
                curl_requests = importlib.import_module("curl_cffi.requests")
            except ImportError as exc:
                raise RuntimeError(
                    "curl_cffi is required for the live mail API transport"
                ) from exc
            session = getattr(curl_requests, "Session")()
        self._session = session
        self._impersonate = impersonate

    def request(self, **request: Any) -> Mapping[str, Any]:
        response = self._session.request(**request, impersonate=self._impersonate)
        payload = response.json()
        if not isinstance(payload, Mapping):
            raise ValueError("mail API response is not an object")
        return payload


@dataclass(frozen=True)
class ApiFields:
    message_id: str
    sender: str
    subject: str
    text_body: str
    html_body: str
    received_at: str


@dataclass(frozen=True)
class ApiMapping:
    method: str
    url: str
    headers: Mapping[str, str]
    request_body: Mapping[str, Any]
    items_path: str
    next_cursor_path: str
    cursor_request_field: str
    fields: ApiFields

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> ApiMapping:
        fields = value.get("fields")
        if not isinstance(fields, Mapping):
            raise ValueError("mail API field mapping is required")
        method = str(value.get("method") or "").upper()
        url = str(value.get("url") or "")
        if method not in {"GET", "POST"} or not url:
            raise ValueError("mail API method and URL are required")
        return cls(
            method=method,
            url=url,
            headers={str(key): str(item) for key, item in dict(value.get("headers", {})).items()},
            request_body=dict(value.get("requestBody", {})),
            items_path=str(value.get("itemsPath") or ""),
            next_cursor_path=str(value.get("nextCursorPath") or ""),
            cursor_request_field=str(value.get("cursorRequestField") or ""),
            fields=ApiFields(
                message_id=str(fields.get("messageId") or ""),
                sender=str(fields.get("sender") or ""),
                subject=str(fields.get("subject") or ""),
                text_body=str(fields.get("textBody") or ""),
                html_body=str(fields.get("htmlBody") or ""),
                received_at=str(fields.get("receivedAt") or ""),
            ),
        )


class ApiMailProvider(CorrelatingMailProvider):
    def __init__(self, transport: ApiTransport, mapping: ApiMapping, **options: Any) -> None:
        super().__init__(**options)
        self._transport = transport
        self._mapping = mapping

    def _messages(self, lease: MailboxLease) -> list[MailMessage]:
        messages: list[MailMessage] = []
        request_body = render_template(self._mapping.request_body, lease.address_ref.address)
        seen_cursors: set[str] = set()
        cursor = ""
        while True:
            page_body = dict(request_body)
            if cursor and self._mapping.cursor_request_field:
                set_path(page_body, self._mapping.cursor_request_field, cursor)
            response = self._transport.request(
                method=self._mapping.method,
                url=self._mapping.url,
                headers=dict(self._mapping.headers),
                json=page_body,
                timeout=15.0,
            )
            items = read_path(response, self._mapping.items_path)
            for item in items if isinstance(items, list) else ():
                if not isinstance(item, Mapping):
                    continue
                fields = self._mapping.fields
                message_id = str(read_path(item, fields.message_id) or "")
                received_at = str(read_path(item, fields.received_at) or "")
                if not message_id or not received_at:
                    continue
                messages.append(
                    MailMessage(
                        message_id=message_id,
                        sender=str(read_path(item, fields.sender) or ""),
                        subject=str(read_path(item, fields.subject) or ""),
                        text_body=str(read_path(item, fields.text_body) or ""),
                        html_body=str(read_path(item, fields.html_body) or ""),
                        received_at=parse_datetime(received_at),
                    )
                )
            cursor = str(read_path(response, self._mapping.next_cursor_path) or "")
            if not cursor or cursor in seen_cursors or not self._mapping.cursor_request_field:
                break
            seen_cursors.add(cursor)
        return messages


def read_path(value: Any, path: str) -> Any:
    current = value
    for segment in path.split(".") if path else ():
        if not isinstance(current, Mapping) or segment not in current:
            return None
        current = current[segment]
    return current


def render_template(value: Any, address: str) -> Any:
    if isinstance(value, str):
        return value.replace("{address}", address)
    if isinstance(value, list):
        return [render_template(item, address) for item in value]
    if isinstance(value, Mapping):
        return {str(key): render_template(item, address) for key, item in value.items()}
    return value


def set_path(value: dict[str, Any], path: str, item: Any) -> None:
    segments = [segment for segment in path.split(".") if segment]
    if not segments:
        return
    current = value
    for segment in segments[:-1]:
        child = current.get(segment)
        if not isinstance(child, dict):
            child = {}
            current[segment] = child
        current = child
    current[segments[-1]] = item
