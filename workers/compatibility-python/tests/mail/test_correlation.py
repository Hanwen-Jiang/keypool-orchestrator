from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

from keypool_compat.mail.contracts import MailMessage, SiteContext, parse_datetime
from keypool_compat.mail.correlation import ClaimRegistry, correlated_otp, extract_otp


FIXTURE_OTP_VALUE = "F1X2T3"


def site_context(**overrides: object) -> SiteContext:
    values = {
        "siteId": "alpha-fixture",
        "name": "Alpha Fixture",
        "baseURL": "https://alpha.invalid",
        "senderDomains": ["gmail.com"],
        "subjectTerms": ["alpha fixture"],
        "requestedAfter": "2026-07-11T23:00:00Z",
    }
    values.update(overrides)
    return SiteContext.from_mapping(values)


def message(*, subject: str, sender: str, body: str, received_at: str) -> MailMessage:
    return MailMessage(
        message_id="message-fixture",
        sender=sender,
        subject=subject,
        text_body=body,
        html_body="",
        received_at=parse_datetime(received_at),
    )


def test_shared_sender_requires_site_term_in_subject() -> None:
    body = "Alpha Fixture Your verification code is: F1X2T3 FIXTURE"
    wrong_subject = message(
        subject="Generic verification",
        sender="Fixture Sender <fixture.sender@gmail.com>",
        body=body,
        received_at="2026-07-11T23:00:10Z",
    )
    matching_subject = message(
        subject="Alpha Fixture verification",
        sender="Fixture Sender <fixture.sender@gmail.com>",
        body=body,
        received_at="2026-07-11T23:00:10Z",
    )

    assert correlated_otp(wrong_subject, "fixture.user@recipient.invalid", site_context()) is None
    assert (
        correlated_otp(matching_subject, "fixture.user@recipient.invalid", site_context())
        == FIXTURE_OTP_VALUE
    )


def test_wrong_site_and_old_messages_are_rejected_but_clock_skew_is_allowed() -> None:
    context = site_context(senderDomains=["notify.invalid"])
    wrong_site = message(
        subject="Beta Fixture verification",
        sender="Fixture Sender <robot@notify.invalid>",
        body="Your verification code is: W1R2G3 FIXTURE",
        received_at="2026-07-11T23:00:10Z",
    )
    too_old = message(
        subject="Alpha Fixture verification",
        sender="Fixture Sender <robot@notify.invalid>",
        body="Your verification code is: S1T2L3 FIXTURE",
        received_at="2026-07-11T22:57:59Z",
    )
    delayed = message(
        subject="Alpha Fixture verification",
        sender="Fixture Sender <robot@notify.invalid>",
        body="Your verification code is: F1X2T3 FIXTURE",
        received_at="2026-07-11T22:59:00Z",
    )

    assert correlated_otp(wrong_site, "fixture.user@recipient.invalid", context) is None
    assert correlated_otp(too_old, "fixture.user@recipient.invalid", context) is None
    assert (
        correlated_otp(delayed, "fixture.user@recipient.invalid", context)
        == FIXTURE_OTP_VALUE
    )


def test_alphanumeric_code_wins_and_html_tag_names_are_not_codes() -> None:
    assert (
        extract_otp(
            "Alpha Fixture verification",
            "Your verification code is: F1X2T3 FIXTURE",
            "",
        )
        == FIXTURE_OTP_VALUE
    )
    assert extract_otp("Alpha Fixture verification", "", "<code>button</code>") is None


def test_claim_registry_allows_one_concurrent_claim_and_rejects_reuse() -> None:
    claims = ClaimRegistry()
    with ThreadPoolExecutor(max_workers=16) as executor:
        outcomes = list(
            executor.map(
                lambda _index: claims.claim("mailbox-fixture", "message-new"),
                range(32),
            )
        )

    assert outcomes.count(True) == 1
    assert outcomes.count(False) == 31
    assert claims.claim("mailbox-fixture", "message-new") is False
