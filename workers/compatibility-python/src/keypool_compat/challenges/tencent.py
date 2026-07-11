from __future__ import annotations

import json
from typing import Any, Mapping


def build_tencent_task(website_url: str, app_id: str) -> dict[str, str]:
    if not website_url or not app_id:
        raise ValueError("Tencent website URL and app ID are required")
    return {
        "type": "TencentTaskProxyless",
        "websiteURL": website_url,
        "appId": app_id,
    }


def parse_tencent_solution(solution: Any, fallback_app_id: str) -> dict[str, str]:
    if isinstance(solution, str):
        text = solution.strip()
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            separator = "|" if "|" in text else "," if "," in text else ""
            parts = text.split(separator) if separator else []
            solution = {
                "ticket": parts[0].strip() if parts else "",
                "randstr": parts[1].strip() if len(parts) > 1 else "",
            }
        else:
            solution = parsed
    if not isinstance(solution, Mapping):
        raise ValueError("Tencent solver response is invalid")
    ticket = str(solution.get("ticket") or solution.get("Ticket") or "").strip()
    randstr = str(
        solution.get("randstr") or solution.get("randStr") or solution.get("rand_str") or ""
    ).strip()
    app_id = str(
        solution.get("appId")
        or solution.get("appid")
        or solution.get("app_id")
        or fallback_app_id
    ).strip()
    if not ticket or not randstr:
        raise ValueError("Tencent solver response has no ticket or randstr")
    return {
        "tencent_captcha_ticket": ticket,
        "tencent_captcha_randstr": randstr,
        "tencent_captcha_app_id": app_id,
    }
