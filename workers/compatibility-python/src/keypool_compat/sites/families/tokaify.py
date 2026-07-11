from __future__ import annotations

from typing import Mapping

from ..contracts import SiteAdapterFailure
from .base import SuccessEnvelopeFamily, unsupported


class TokaifyAdapter(SuccessEnvelopeFamily):
    family = "tokaify"

    def send_otp(self, address: str, challenge_fields: Mapping[str, str]) -> bool:
        response = self.raw_response("sendOtp")
        if not isinstance(response, Mapping):
            raise unsupported("sendOtp response is not a verified Tokaify envelope")
        if str(response.get("code") or "").upper() == "HCAPTCHA_REQUIRED":
            raise SiteAdapterFailure(
                "manual_required",
                "Tokaify requires hCaptcha completion",
                checkpoint="challenge.hcaptcha",
            )
        return super().send_otp(address, challenge_fields)
