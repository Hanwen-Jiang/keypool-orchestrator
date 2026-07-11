from __future__ import annotations

from .contracts import ChallengeFailure, ChallengeRequest, SolverTaskCall


def build_turnstile_task(
    request: ChallengeRequest,
    *,
    task_type: str,
    use_proxy: bool,
) -> SolverTaskCall:
    if request.challenge_type != "turnstile":
        raise ValueError("Turnstile task received a different challenge type")
    if not request.site_key:
        raise ChallengeFailure(
            "manual_required",
            "Turnstile site key is required",
            resume_checkpoint="challenge.turnstile.site_key",
        )
    if not task_type:
        raise ValueError("Turnstile solver task type is required")
    proxies = (
        {"http": request.proxy_url, "https": request.proxy_url}
        if use_proxy and request.proxy_url
        else {}
    )
    return SolverTaskCall(
        task={
            "type": task_type,
            "websiteURL": request.website_url,
            "websiteKey": request.site_key,
        },
        proxies=proxies,
    )
