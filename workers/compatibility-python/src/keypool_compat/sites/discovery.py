from __future__ import annotations

import hashlib
from html.parser import HTMLParser
import json
from typing import Any, Mapping
from urllib.parse import urlparse

from .contracts import EvidenceRecord, SiteInspection


ENDPOINT_NAMES = {
    "/api/status": "status",
    "/api/verification": "sendCode",
    "/api/user/register": "register",
    "/api/user/login": "login",
    "/api/token": "createKey",
    "/api/token/": "createKey",
    "/api/user/captcha/action": "challengeCreate",
    "/api/user/captcha/action/ver": "challengeVerify",
    "/groups/available": "listGroups",
    "/keys": "createKey",
    "/api/auth/email-verification-code": "sendCode",
}
TURNSTILE_ENABLE_FIELDS = ("turnstile_enabled", "turnstile_check")
TURNSTILE_KEY_FIELDS = ("turnstile_site_key", "turnstile_key")


def inspect_site(document: Mapping[str, Any]) -> SiteInspection:
    site_origin = valid_origin(str(document.get("origin") or ""))
    api_origin = valid_origin(str(document.get("apiOrigin") or site_origin))
    settings = unwrap_settings(document.get("publicSettings"))
    observed = normalized_endpoints(document.get("observedEndpoints"))
    paths = {endpoint["path"] for endpoint in observed}
    panel_family = classify_panel_family(paths)
    endpoints: dict[str, Mapping[str, str]] = {}
    for endpoint in observed:
        name = ENDPOINT_NAMES.get(endpoint["path"])
        if name and name not in endpoints:
            endpoints[name] = endpoint

    registration_available = as_bool(
        settings.get("registration_enabled", settings.get("registrationAvailable", False))
    )
    github_oauth = as_bool(settings.get("github_oauth", settings.get("githubOAuth", False)))
    otp_required = as_bool(
        settings.get("email_verification", settings.get("emailVerification", False))
    )
    auth_methods: list[str] = []
    if github_oauth:
        auth_methods.append("github-oauth")
    auth_methods.append("password")
    if otp_required:
        auth_methods.append("email-otp")

    turnstile_enabled = as_bool(first_value(settings, TURNSTILE_ENABLE_FIELDS, False))
    turnstile_key = str(first_value(settings, TURNSTILE_KEY_FIELDS, "") or "")
    site_key_source = "public-settings"
    public_has_signal = any(
        field in settings for field in (*TURNSTILE_ENABLE_FIELDS, *TURNSTILE_KEY_FIELDS)
    )
    if not turnstile_key and (not public_has_signal or turnstile_enabled):
        runtime_enabled, runtime_key, runtime_source = runtime_turnstile(document)
        if runtime_key or runtime_enabled:
            turnstile_enabled = turnstile_enabled or runtime_enabled
            turnstile_key = runtime_key
            site_key_source = runtime_source
    challenges: tuple[Mapping[str, Any], ...] = ()
    if turnstile_enabled or turnstile_key:
        challenges = (
            {
                "type": "turnstile",
                "required": turnstile_enabled,
                "siteKey": turnstile_key,
                "siteKeySource": site_key_source,
            },
        )

    evidence = (
        evidence_record("public-settings", stable_text(document.get("publicSettings"))),
        evidence_record("served-html", str(document.get("html") or "")),
        evidence_record("served-javascript", str(document.get("javascript") or "")),
        evidence_record("api-text", str(document.get("apiText") or "")),
    )
    return SiteInspection(
        origins={"site": site_origin, "api": api_origin},
        panel_family=panel_family,
        registration_available=registration_available,
        auth_methods=tuple(auth_methods),
        otp_required=otp_required,
        otp_stage="register" if otp_required else "none",
        challenges=challenges,
        endpoints=endpoints,
        evidence=evidence,
    )


def valid_origin(value: str) -> str:
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username:
        raise ValueError("site discovery origin is invalid")
    return value.rstrip("/")


def unwrap_settings(value: Any) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        return {}
    data = value.get("data")
    return data if isinstance(data, Mapping) else value


def first_value(settings: Mapping[str, Any], names: tuple[str, ...], default: Any) -> Any:
    for name in names:
        if name in settings:
            return settings[name]
    return default


def runtime_turnstile(document: Mapping[str, Any]) -> tuple[bool, str, str]:
    html = str(document.get("html") or "")[:1_048_576]
    parser = RuntimeHTMLParser()
    parser.feed(html)
    for script in parser.scripts:
        candidate = app_config_turnstile(script, "served-html:app-config")
        if candidate is not None:
            return candidate
    if parser.site_keys:
        return True, parser.site_keys[0], "served-html:data-sitekey"

    javascript = str(document.get("javascript") or "")[:1_048_576]
    candidate = app_config_turnstile(javascript, "served-javascript:app-config")
    return candidate or (False, "", "")


def app_config_turnstile(text: str, source: str) -> tuple[bool, str, str] | None:
    marker = "window.__APP_CONFIG__"
    offset = 0
    decoder = json.JSONDecoder()
    while True:
        marker_index = text.find(marker, offset)
        if marker_index < 0:
            return None
        object_index = text.find("{", marker_index + len(marker))
        if object_index < 0:
            return None
        try:
            value, _ = decoder.raw_decode(text, object_index)
        except json.JSONDecodeError:
            offset = object_index + 1
            continue
        if isinstance(value, Mapping):
            enabled = as_bool(first_value(value, TURNSTILE_ENABLE_FIELDS, False))
            key = str(first_value(value, TURNSTILE_KEY_FIELDS, "") or "")
            if enabled or key:
                return enabled, key, source
        offset = object_index + 1


class RuntimeHTMLParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.scripts: list[str] = []
        self.site_keys: list[str] = []
        self._script_parts: list[str] | None = None

    def handle_starttag(
        self, tag: str, attrs: list[tuple[str, str | None]]
    ) -> None:
        attributes = {name.lower(): value or "" for name, value in attrs}
        if tag.lower() == "script":
            self._script_parts = []
        site_key = attributes.get("data-sitekey", "").strip()
        if site_key:
            self.site_keys.append(site_key)

    def handle_data(self, data: str) -> None:
        if self._script_parts is not None:
            self._script_parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "script" and self._script_parts is not None:
            self.scripts.append("".join(self._script_parts))
            self._script_parts = None


def normalized_endpoints(value: Any) -> list[dict[str, str]]:
    if not isinstance(value, list):
        return []
    endpoints: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, Mapping):
            continue
        method = str(item.get("method") or "").upper()
        path = str(item.get("path") or "")
        if method in {"GET", "POST", "PUT", "PATCH", "DELETE"} and path.startswith("/"):
            endpoints.append({"method": method, "path": path})
    return endpoints


def classify_panel_family(paths: set[str]) -> str:
    if {"/groups/available", "/keys"}.issubset(paths):
        return "ttflows"
    if "/api/user/captcha/action" in paths:
        return "voapi"
    if "/api/auth/email-verification-code" in paths:
        return "tokaify"
    if {"/api/user/register", "/api/token"}.issubset(paths):
        return "new-api"
    if "/api/user/register" in paths and "/api/token/" in paths:
        return "sevnx"
    return "custom"


def as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    return str(value).strip().lower() in {"1", "true", "yes", "on", "enabled"}


def stable_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def evidence_record(source: str, text: str) -> EvidenceRecord:
    bounded = text[:8192]
    return EvidenceRecord(
        source=source,
        text=bounded,
        sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
    )
