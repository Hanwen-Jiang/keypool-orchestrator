from __future__ import annotations

import base64
from io import BytesIO
import json
from pathlib import Path

from PIL import Image, ImageDraw
import pytest

from keypool_compat.challenges.contracts import ChallengeFailure, ChallengeRequest
from keypool_compat.challenges.gocaptcha import encrypt_go_captcha_payload, normalize_points
from keypool_compat.challenges.hcaptcha import build_hcaptcha_task
from keypool_compat.challenges.tencent import build_tencent_task, parse_tencent_solution
from keypool_compat.challenges.turnstile import build_turnstile_task
from keypool_compat.challenges.voapi_slide import locate_slide_x


FIXTURE_PATH = (
    Path(__file__).resolve().parents[4]
    / "testdata"
    / "fixtures"
    / "challenges"
    / "challenge-shapes.json"
)


def fixture() -> dict[str, object]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def test_turnstile_and_hcaptcha_payloads_preserve_proxy_policy() -> None:
    data = fixture()
    turnstile = data["turnstile"]
    turnstile_call = build_turnstile_task(
        ChallengeRequest(
            challenge_type="turnstile",
            website_url=turnstile["websiteURL"],
            site_key=turnstile["siteKey"],
            proxy_url="http://proxy.fixture.invalid:8080",
        ),
        task_type=turnstile["taskType"],
        use_proxy=True,
    )
    assert turnstile_call.task == {
        "type": "TurnstileTaskProxyless",
        "websiteURL": "https://fixture-site.invalid/email-verify",
        "websiteKey": "0x4AAAAAAFIXTURETurnstileKey",
    }
    assert turnstile_call.proxies == {
        "http": "http://proxy.fixture.invalid:8080",
        "https": "http://proxy.fixture.invalid:8080",
    }

    hcaptcha = data["hcaptcha"]
    hcaptcha_call = build_hcaptcha_task(
        ChallengeRequest(
            challenge_type="hcaptcha",
            website_url=hcaptcha["websiteURL"],
            site_key=hcaptcha["siteKey"],
            metadata={"rqdata": hcaptcha["rqdata"]},
        ),
        task_type=hcaptcha["taskType"],
        use_proxy=False,
    )
    assert hcaptcha_call.task["rqdata"] == "FIXTURE_RQDATA"
    assert hcaptcha_call.proxies == {}


def test_missing_site_key_is_resumable_manual_required() -> None:
    with pytest.raises(ChallengeFailure) as captured:
        build_turnstile_task(
            ChallengeRequest(
                challenge_type="turnstile",
                website_url="https://fixture-site.invalid/register",
            ),
            task_type="TurnstileTaskProxyless",
            use_proxy=False,
        )

    assert captured.value.category == "manual_required"
    assert captured.value.resume_checkpoint == "challenge.turnstile.site_key"


def test_tencent_solution_uses_frontend_field_names() -> None:
    data = fixture()["tencent"]
    task = build_tencent_task(data["websiteURL"], data["appId"])
    solution = parse_tencent_solution(data["solution"], data["appId"])

    assert task == {
        "type": "TencentTaskProxyless",
        "websiteURL": "https://fixture-site.invalid/register",
        "appId": "197704874",
    }
    assert solution == {
        "tencent_captcha_ticket": "FIXTURE_TICKET",
        "tencent_captcha_randstr": "FIXTURE_RANDSTR",
        "tencent_captcha_app_id": "197704874",
    }


def test_gocaptcha_coordinates_and_frontend_crypto_vector() -> None:
    data = fixture()["gocaptcha"]

    assert normalize_points(data["points"]) == "12,34;56,78"
    assert encrypt_go_captcha_payload(
        data["captchaKey"],
        data["points"],
        iv=bytes.fromhex(data["ivHex"]),
    ) == data["encrypted"]


def test_voapi_slide_prefers_dark_cutout_near_thumb_y() -> None:
    width, height = 320, 240
    thumb_width, thumb_height = 60, 60
    target_x, target_y = 214, 82
    polygon = [(30, 5), (55, 24), (47, 55), (13, 55), (5, 24)]
    background = Image.new("RGB", (width, height))
    pixels = background.load()
    for y in range(height):
        for x in range(width):
            pixels[x, y] = (80 + x // 4, 130 + y // 5, 170 + (x + y) % 40)
    draw = ImageDraw.Draw(background, "RGBA")
    for offset_x, offset_y in [(40, 30), (120, 140)]:
        draw.polygon(
            [(offset_x + x, offset_y + y) for x, y in polygon],
            fill=(180, 210, 230, 180),
        )
    draw.polygon(
        [(target_x + x, target_y + y) for x, y in polygon],
        fill=(30, 45, 50, 220),
    )
    thumb = Image.new("RGBA", (thumb_width, thumb_height), (0, 0, 0, 0))
    ImageDraw.Draw(thumb, "RGBA").polygon(polygon, fill=(180, 210, 230, 230))

    detected = locate_slide_x(
        image_data_url=image_data_url(background),
        thumb_data_url=image_data_url(thumb),
        thumb_y=target_y,
    )

    assert abs(detected - target_x) <= 3


def image_data_url(image: Image.Image) -> str:
    output = BytesIO()
    image.save(output, format="PNG")
    return "data:image/png;base64," + base64.b64encode(output.getvalue()).decode("ascii")
