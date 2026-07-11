from __future__ import annotations

import json
import threading
from typing import Any, Iterable, TextIO


MAX_FRAME_BYTES = 4 * 1024 * 1024
REDACTED = "[REDACTED]"


class LineCodec:
    def __init__(self, input_stream: TextIO, output_stream: TextIO) -> None:
        self._input = input_stream
        self._output = output_stream
        self._write_lock = threading.Lock()

    def messages(self) -> Iterable[dict[str, Any]]:
        for raw_line in self._input:
            line = raw_line.rstrip("\r\n")
            if not line:
                raise ValueError("empty JSON-RPC frame")
            if len(line.encode("utf-8")) > MAX_FRAME_BYTES:
                raise ValueError(f"JSON-RPC frame exceeds {MAX_FRAME_BYTES} bytes")
            try:
                message = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"decode JSON-RPC frame: {exc.msg}") from exc
            if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
                version = message.get("jsonrpc") if isinstance(message, dict) else None
                raise ValueError(f"unsupported jsonrpc version {version!r}")
            yield message

    def write(self, message: dict[str, Any]) -> None:
        if message.get("jsonrpc") != "2.0":
            raise ValueError(f"unsupported jsonrpc version {message.get('jsonrpc')!r}")
        frame = json.dumps(message, ensure_ascii=True, separators=(",", ":"))
        if len(frame.encode("utf-8")) > MAX_FRAME_BYTES:
            raise ValueError(f"JSON-RPC frame exceeds {MAX_FRAME_BYTES} bytes")
        with self._write_lock:
            self._output.write(frame + "\n")
            self._output.flush()


class Redactor:
    def __init__(self, secret_map: dict[str, Any]) -> None:
        self._secrets = sorted(
            {
                value
                for value in secret_map.values()
                if isinstance(value, str) and value
            },
            key=lambda value: (-len(value), value),
        )

    def string(self, value: str) -> str:
        redacted = value
        for secret in self._secrets:
            redacted = redacted.replace(secret, REDACTED)
        return redacted

    def document(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.string(value)
        if isinstance(value, list):
            return [self.document(item) for item in value]
        if isinstance(value, dict):
            return {key: self.document(item) for key, item in value.items()}
        return value
