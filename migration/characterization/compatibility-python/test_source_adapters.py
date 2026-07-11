from __future__ import annotations

import ast
import hashlib
import importlib.util
import os
from pathlib import Path
import random
import shutil
import sys
from types import ModuleType
from typing import Any

import pytest


SOURCE_HASHES = {
    "batch_register.py": "05b518b7f8497fc21eaa2b5f0f3343e304326203012fbec0a7d5290f046f3979",
    "go_captcha.py": "b96a96f0477bb86ce5410d55d5229169d17317f90eec8aa29d6c618e56a143f0",
    "turnstile_discovery.py": "52bf3463a9c96ac1140661d6e72116ff0acf092b56ea191dfed73917bf16e7fa",
    "register_apiporter_eirouter.py": (
        "d2399e3055031db6082eb28df858a82fd9924245628c7a4182257cd2f6887ad5"
    ),
    "import_upstream_keys.py": "d9e483e4ecd4ecd4b7402e90fad4cda1de845f586999d4c9517281d39e424854",
    "random_single_mail_register_scheduler.py": (
        "2ccdc610674fb68fe94e1ae9859b7b7757069c6ff13330e2cf8de9e32227814c"
    ),
}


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


def load_source_module(relative_path: str, module_name: str) -> ModuleType:
    path = source_root() / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load source module: {relative_path}")
    module = importlib.util.module_from_spec(spec)
    previous = sys.modules.get(module_name)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        if previous is None:
            sys.modules.pop(module_name, None)
        else:
            sys.modules[module_name] = previous
    return module


def load_pure_functions(relative_path: str, names: set[str]) -> dict[str, Any]:
    path = source_root() / relative_path
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    selected = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names
    ]
    found = {node.name for node in selected}
    if found != names:
        raise RuntimeError(f"source function inventory changed: expected={names} found={found}")
    module = ast.Module(
        body=[
            ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0),
            ast.ImportFrom(module="typing", names=[ast.alias(name="Any")], level=0),
            *selected,
        ],
        type_ignores=[],
    )
    namespace: dict[str, Any] = {"hashlib": hashlib, "random": random}
    exec(compile(ast.fix_missing_locations(module), str(path), "exec"), namespace)
    return namespace


def test_source_adapter_snapshot_matches_audit_and_refuses_drift(tmp_path: Path) -> None:
    root = source_root()
    assert verify_snapshot(root) == SOURCE_HASHES
    for name in SOURCE_HASHES:
        shutil.copyfile(root / name, tmp_path / name)
    with (tmp_path / "turnstile_discovery.py").open("a", encoding="utf-8") as handle:
        handle.write("\n# fixture drift\n")
    with pytest.raises(RuntimeError, match="source hash mismatch for turnstile_discovery.py"):
        verify_snapshot(tmp_path)


def test_source_gocaptcha_crypto_and_coordinate_vector() -> None:
    module = load_source_module("go_captcha.py", "keypool_source_go_captcha")

    points = [(12, 34), (56, 78)]
    assert module.normalize_points(points) == "12,34;56,78"
    assert module.encrypt_go_captcha_payload(
        "captcha-key-123", points, iv=bytes(range(16))
    ) == "AAECAwQFBgcICQoLDA0OD6fDnJBJEWR/pL7CB0gMonw="


def test_source_turnstile_payload_and_html_fallback() -> None:
    module = load_source_module("turnstile_discovery.py", "keypool_source_turnstile")

    payload = module.parse_turnstile_payload(
        {"turnstile_enabled": True, "turnstile_site_key": "0x4AAAAAAFIXTURESourceKey"},
        source="fixture-public-settings",
    )
    assert payload.need_turnstile is True
    assert payload.site_key == "0x4AAAAAAFIXTURESourceKey"

    html = (
        '<script>window.__APP_CONFIG__={"turnstile_enabled":true,'
        '"turnstile_site_key":"0x4AAAAAAFIXTUREHtmlKey"};</script>'
    )
    fallback = module.parse_turnstile_html(html, page_path="/register")
    assert fallback.need_turnstile is True
    assert fallback.site_key == "0x4AAAAAAFIXTUREHtmlKey"


def test_source_panel_response_and_group_selection_contracts() -> None:
    batch = load_pure_functions(
        "batch_register.py",
        {
            "normalize_api_key",
            "parse_sub2api_key_data",
            "_score_new_api_group_name",
            "choose_premium_new_api_gpt_group",
        },
    )
    parsed = batch["parse_sub2api_key_data"](
        {"code": 0, "data": {"id": 17, "api_key": "FIXTURE_KEY_VALUE"}},
        fallback_group_id=3,
        fallback_name="fixture-key",
    )
    assert parsed == {
        "id": 17,
        "api_key": "FIXTURE_KEY_VALUE",
        "key": "sk-FIXTURE_KEY_VALUE",
        "group_id": 3,
        "name": "fixture-key",
    }
    assert batch["choose_premium_new_api_gpt_group"](
        ["default", "image", "OpenAI Pro", "OpenAI Low"]
    ) == "OpenAI Pro"

    ttflows = load_pure_functions(
        "register_apiporter_eirouter.py",
        {
            "_ttflows_group_rate",
            "_match_ttflows_group_override",
            "_ttflows_platform_candidates",
            "choose_ttflows_group",
        },
    )
    groups = [
        {"id": 1, "name": "OpenAI Low", "platform": "openai", "rate_multiplier": 1},
        {"id": 2, "name": "OpenAI Mid", "platform": "openai", "rate_multiplier": 2},
        {"id": 3, "name": "OpenAI High", "platform": "openai", "rate_multiplier": 3},
    ]
    assert ttflows["choose_ttflows_group"](groups)["id"] == 2
    assert ttflows["choose_ttflows_group"](groups, group_override="openai high")["id"] == 3


def test_source_importer_hashes_and_deduplicates_keys() -> None:
    source = load_pure_functions(
        "import_upstream_keys.py",
        {"_sha256", "deduplicate_keys"},
    )
    records = [
        {"key": "FIXTURE_SOURCE_IMPORT_KEY", "site": "fixture.invalid"},
        {"key": "FIXTURE_SOURCE_IMPORT_KEY", "site": "fixture.invalid"},
        {"key": ""},
    ]

    unique, duplicate_count = source["deduplicate_keys"](records, set())

    expected = hashlib.sha256(b"FIXTURE_SOURCE_IMPORT_KEY").hexdigest()
    assert duplicate_count == 1
    assert len(unique) == 1
    assert unique[0]["_sha256"] == expected
    remote_unique, remote_duplicate_count = source["deduplicate_keys"](
        [{"key": "FIXTURE_SOURCE_IMPORT_KEY"}], {expected}
    )
    assert remote_unique == []
    assert remote_duplicate_count == 1


def test_source_random_window_is_seeded_and_bounded() -> None:
    source = load_pure_functions(
        "random_single_mail_register_scheduler.py",
        {"compute_sleep_seconds"},
    )

    first = source["compute_sleep_seconds"](
        min_hours=1,
        max_hours=2,
        seed="fixture-seed",
    )
    second = source["compute_sleep_seconds"](
        min_hours=1,
        max_hours=2,
        seed="fixture-seed",
    )

    assert first == second == 4526
    assert 3600 <= first <= 7200
