"""One test per code validate() can return, plus boundaries and rule order."""

from datetime import timedelta

import pytest

from config.settings import Settings
from ledger.codes import RejectionCode as C
from ledger.rules import parse_timestamp, validate
from tests.unit.helpers import DROP, NOW, SETTINGS, body


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def code_of(raw, now=NOW, settings=SETTINGS):
    r = validate(raw, now, settings)
    return r.code


def test_valid_body_passes():
    r = validate(body(), NOW, SETTINGS)
    assert r.ok and r.code is None and r.field is None


def test_memo_is_optional():
    assert validate(body(memo=DROP), NOW, SETTINGS).ok


@pytest.mark.parametrize(
    "raw, code, field",
    [
        ([1, 2], C.MESSAGE_NOT_JSON, None),
        ("text", C.MESSAGE_NOT_JSON, None),
        (body(amount_minor=DROP), C.SCHEMA_REQUIRED_FIELD_MISSING, "amount_minor"),
        (body(currency=None), C.SCHEMA_REQUIRED_FIELD_MISSING, "currency"),
        (body(extra=1), C.SCHEMA_UNKNOWN_FIELD, "extra"),
        (body(transaction_id="txn_x"), C.SCHEMA_UNKNOWN_FIELD, "transaction_id"),
        (body(amount_minor="100"), C.FORMAT_INVALID_TYPE, "amount_minor"),
        (body(amount_minor=100.0), C.FORMAT_INVALID_TYPE, "amount_minor"),
        (body(amount_minor=True), C.FORMAT_INVALID_TYPE, "amount_minor"),
        (body(source_account=123), C.FORMAT_INVALID_TYPE, "source_account"),
        (body(created_at=1700000000), C.FORMAT_INVALID_TYPE, "created_at"),
        (body(txn_type="REFUND"), C.FORMAT_INVALID_TYPE, "txn_type"),
        (body(memo=5), C.FORMAT_INVALID_TYPE, "memo"),
        (body(memo="x" * 141), C.FORMAT_INVALID_TYPE, "memo"),
        (body(idempotency_key="bad key!"), C.FORMAT_INVALID_IDEMPOTENCY_KEY, "idempotency_key"),
        (body(source_account="ACC-1"), C.FORMAT_INVALID_ACCOUNT_ID, "source_account"),
        (body(dest_account="acc-000002"), C.FORMAT_INVALID_ACCOUNT_ID, "dest_account"),
        (body(currency="USD"), C.FORMAT_INVALID_CURRENCY, "currency"),
        (body(created_at="2026-12-21 12:00:00"), C.FORMAT_INVALID_TIMESTAMP, "created_at"),
        (body(created_at="2026-12-21T12:00:00+00:00"), C.FORMAT_INVALID_TIMESTAMP, "created_at"),
        (body(created_at="2026-02-30T12:00:00Z"), C.FORMAT_INVALID_TIMESTAMP, "created_at"),
        (body(amount_minor=0), C.BUSINESS_AMOUNT_NOT_POSITIVE, "amount_minor"),
        (body(amount_minor=10_000_001), C.BUSINESS_AMOUNT_ABOVE_LIMIT, "amount_minor"),
        (body(dest_account="ACC-000001"), C.BUSINESS_SAME_ACCOUNT, "dest_account"),
        (
            body(created_at=iso(NOW + timedelta(minutes=10))),
            C.BUSINESS_TIMESTAMP_IN_FUTURE,
            "created_at",
        ),
        (
            body(created_at=iso(NOW - timedelta(hours=25))),
            C.BUSINESS_TIMESTAMP_TOO_OLD,
            "created_at",
        ),
    ],
)
def test_each_code(raw, code, field):
    r = validate(raw, NOW, SETTINGS)
    assert not r.ok
    assert r.code == code
    assert r.field == field
    assert r.detail


@pytest.mark.parametrize(
    "amount, code",
    [
        (-1, C.BUSINESS_AMOUNT_NOT_POSITIVE),
        (0, C.BUSINESS_AMOUNT_NOT_POSITIVE),
        (1, None),
        (10_000_000, None),
        (10_000_001, C.BUSINESS_AMOUNT_ABOVE_LIMIT),
    ],
)
def test_amount_boundaries(amount, code):
    assert code_of(body(amount_minor=amount)) == code


def test_max_amount_comes_from_settings():
    small = Settings(max_amount_minor=500)
    assert code_of(body(amount_minor=500), settings=small) is None
    assert code_of(body(amount_minor=501), settings=small) == C.BUSINESS_AMOUNT_ABOVE_LIMIT


@pytest.mark.parametrize(
    "length, code",
    [
        (7, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
        (8, None),
        (64, None),
        (65, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ],
)
def test_key_length_boundaries(length, code):
    assert code_of(body(idempotency_key="k" * length)) == code


@pytest.mark.parametrize(
    "delta, code",
    [
        (timedelta(minutes=5), None),
        (timedelta(minutes=5, seconds=1), C.BUSINESS_TIMESTAMP_IN_FUTURE),
        (-timedelta(hours=24), None),
        (-timedelta(hours=24, seconds=1), C.BUSINESS_TIMESTAMP_TOO_OLD),
    ],
)
def test_timestamp_boundaries(delta, code):
    assert code_of(body(created_at=iso(NOW + delta))) == code


def test_fractional_seconds_accepted():
    assert code_of(body(created_at="2026-12-21T11:59:59.123456Z")) is None


def test_two_missing_fields_reports_first_in_rule_order():
    r = validate(body(created_at=DROP, source_account=DROP), NOW, SETTINGS)
    assert r.code == C.SCHEMA_REQUIRED_FIELD_MISSING and r.field == "source_account"


def test_missing_beats_unknown_and_type():
    r = validate(body(amount_minor="x", extra=1, currency=DROP), NOW, SETTINGS)
    assert r.code == C.SCHEMA_REQUIRED_FIELD_MISSING and r.field == "currency"


def test_two_unknown_fields_reports_alphabetical_first():
    r = validate(body(zzz=1, aaa=2), NOW, SETTINGS)
    assert r.field == "aaa"


def test_format_checked_before_business():
    # bad currency AND amount 0: the format rule comes first
    assert code_of(body(currency="inr", amount_minor=0)) == C.FORMAT_INVALID_CURRENCY


def test_deterministic_same_input_same_result():
    raw = body(amount_minor=0)
    results = {validate(raw, NOW, SETTINGS) for _ in range(20)}
    assert len(results) == 1


def test_naive_now_rejected():
    with pytest.raises(ValueError):
        validate(body(), NOW.replace(tzinfo=None), SETTINGS)


def test_validate_does_not_mutate_input():
    raw = body()
    copy = dict(raw)
    validate(raw, NOW, SETTINGS)
    assert raw == copy


def test_parse_timestamp():
    assert parse_timestamp("2026-12-21T12:00:00Z") == NOW
    assert parse_timestamp("nope") is None
