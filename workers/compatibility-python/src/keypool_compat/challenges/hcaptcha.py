from __future__ import annotations

from .contracts import ChallengeFailure, ChallengeRequest, SolverTaskCall


def build_hcaptcha_task(
    request: ChallengeRequest,
    *,
    task_type: str,
    use_proxy: bool,
) -> SolverTaskCall:
    if request.challenge_type != "hcaptcha":
        raise ValueError("hCaptcha task received a different challenge type")
    if not request.site_key:
        raise ChallengeFailure(
            "manual_required",
            "hCaptcha site key is required",
            resume_checkpoint="challenge.hcaptcha.site_key",
        )
    task = {
        "type": task_type,
        "websiteURL": request.website_url,
        "websiteKey": request.site_key,
    }
    rqdata = str(request.metadata.get("rqdata") or "")
    if rqdata:
        task["rqdata"] = rqdata
    proxies = (
        {"http": request.proxy_url, "https": request.proxy_url}
        if use_proxy and request.proxy_url
        else {}
    )
    return SolverTaskCall(task=task, proxies=proxies)
