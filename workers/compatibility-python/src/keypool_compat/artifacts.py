from __future__ import annotations

import os
from pathlib import Path
import re


SAFE_ARTIFACT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def write_secret_artifact(run_directory: str, artifact_id: str, value: str) -> tuple[str, str]:
    if not run_directory or not SAFE_ARTIFACT.fullmatch(artifact_id) or not value:
        raise ValueError("secret artifact input is invalid")
    root = Path(run_directory).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.chmod(0o700)
    artifact_directory = root / "artifacts"
    if artifact_directory.is_symlink():
        raise ValueError("artifact directory cannot be a symlink")
    artifact_directory.mkdir(mode=0o700, exist_ok=True)
    artifact_directory.chmod(0o700)
    if artifact_directory.resolve() != artifact_directory:
        raise ValueError("artifact directory escapes the run directory")
    target = artifact_directory / f"{artifact_id}.secret"
    if not target.resolve(strict=False).is_relative_to(root):
        raise ValueError("artifact path escapes the run directory")
    temporary = artifact_directory / f".{artifact_id}.{os.getpid()}.tmp"
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", closefd=True) as handle:
            handle.write(value + "\n")
        os.link(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    target.chmod(0o600)
    artifact_ref = f"artifacts/{artifact_id}.secret"
    return artifact_ref, target.as_uri()
