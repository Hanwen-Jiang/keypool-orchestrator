from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import subprocess
from typing import Any, Mapping


HMAC_DOMAIN_SEPARATOR = b"new-api-" + b"captcha-aes-v1"


def normalize_points(points: Any) -> str:
    if isinstance(points, str):
        value = points.strip()
        if not value:
            raise ValueError("GoCaptcha points are empty")
        return value
    normalized: list[str] = []
    for point in points or ():
        if isinstance(point, Mapping):
            x, y = point.get("x"), point.get("y")
        elif isinstance(point, (list, tuple)) and len(point) == 2:
            x, y = point
        else:
            raise ValueError("GoCaptcha point is invalid")
        if x is None or y is None:
            raise ValueError("GoCaptcha point is invalid")
        normalized.append(f"{int(round(float(x)))},{int(round(float(y)))}")
    if not normalized:
        raise ValueError("GoCaptcha points are empty")
    return ";".join(normalized)


def encrypt_go_captcha_payload(
    captcha_key: str,
    points: Any,
    *,
    iv: bytes | None = None,
) -> str:
    if not captcha_key:
        raise ValueError("GoCaptcha key is required")
    initialization_vector = iv if iv is not None else secrets.token_bytes(16)
    if len(initialization_vector) != 16:
        raise ValueError("GoCaptcha initialization vector must be 16 bytes")
    aes_key = hmac.new(
        HMAC_DOMAIN_SEPARATOR,
        captcha_key.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    process = subprocess.run(
        [
            "openssl",
            "enc",
            "-aes-256-cbc",
            "-K",
            aes_key.hex(),
            "-iv",
            initialization_vector.hex(),
        ],
        input=normalize_points(points).encode("utf-8"),
        capture_output=True,
        check=True,
    )
    return base64.b64encode(initialization_vector + process.stdout).decode("ascii")
