"""Edge inputs with their expected codes. Every case is validated twice: same result."""

from datetime import timedelta

import pytest

from ledger.codes import RejectionCode as C
from ledger.rules import validate
from tests.unit.helpers import NOW, SETTINGS, body


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


CASES = [
    # amount
    ("amount 0", {"amount_minor": 0}, C.BUSINESS_AMOUNT_NOT_POSITIVE),
    ("amount -1", {"amount_minor": -1}, C.BUSINESS_AMOUNT_NOT_POSITIVE),
    ("amount 1", {"amount_minor": 1}, None),
    ("amount MAX", {"amount_minor": SETTINGS.max_amount_minor}, None),
    (
        "amount MAX+1",
        {"amount_minor": SETTINGS.max_amount_minor + 1},
        C.BUSINESS_AMOUNT_ABOVE_LIMIT,
    ),
    ("amount string", {"amount_minor": "100"}, C.FORMAT_INVALID_TYPE),
    ("amount float", {"amount_minor": 100.0}, C.FORMAT_INVALID_TYPE),
    ("amount bool", {"amount_minor": True}, C.FORMAT_INVALID_TYPE),
    ("amount huge int", {"amount_minor": 10**30}, C.BUSINESS_AMOUNT_ABOVE_LIMIT),
    # idempotency key
    ("key len 7", {"idempotency_key": "a" * 7}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key len 8", {"idempotency_key": "a" * 8}, None),
    ("key len 64", {"idempotency_key": "a" * 64}, None),
    ("key len 65", {"idempotency_key": "a" * 65}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key with space", {"idempotency_key": "abc defgh"}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key with dot", {"idempotency_key": "abc.defgh"}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key unicode", {"idempotency_key": "abcdéfgh"}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key newline", {"idempotency_key": "abcdefgh\n"}, C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("key _ and -", {"idempotency_key": "A_b-9_z-"}, None),
    # account ids
    ("ACC 5 digits", {"source_account": "ACC-00001"}, C.FORMAT_INVALID_ACCOUNT_ID),
    ("ACC 7 digits", {"source_account": "ACC-0000001"}, C.FORMAT_INVALID_ACCOUNT_ID),
    ("acc lowercase", {"dest_account": "acc-000002"}, C.FORMAT_INVALID_ACCOUNT_ID),
    ("ACC arabic digits", {"dest_account": "ACC-٠٠٠٠٠٢"}, C.FORMAT_INVALID_ACCOUNT_ID),
    ("ACC trailing space", {"dest_account": "ACC-000002 "}, C.FORMAT_INVALID_ACCOUNT_ID),
    # currency
    ("currency inr", {"currency": "inr"}, C.FORMAT_INVALID_CURRENCY),
    ("currency empty", {"currency": ""}, C.FORMAT_INVALID_CURRENCY),
    # timestamps at the exact limits
    ("ts +5m", {"created_at": iso(NOW + timedelta(minutes=5))}, None),
    (
        "ts +5m1s",
        {"created_at": iso(NOW + timedelta(minutes=5, seconds=1))},
        C.BUSINESS_TIMESTAMP_IN_FUTURE,
    ),
    ("ts -24h", {"created_at": iso(NOW - timedelta(hours=24))}, None),
    (
        "ts -24h1s",
        {"created_at": iso(NOW - timedelta(hours=24, seconds=1))},
        C.BUSINESS_TIMESTAMP_TOO_OLD,
    ),
    ("ts no Z", {"created_at": "2026-12-21T12:00:00"}, C.FORMAT_INVALID_TIMESTAMP),
    ("ts lowercase z", {"created_at": "2026-12-21T12:00:00z"}, C.FORMAT_INVALID_TIMESTAMP),
    ("ts date only", {"created_at": "2026-12-21"}, C.FORMAT_INVALID_TIMESTAMP),
    ("ts hour 24", {"created_at": "2026-12-21T24:00:00Z"}, C.FORMAT_INVALID_TIMESTAMP),
    # memo
    ("memo 140", {"memo": "m" * 140}, None),
    ("memo 141", {"memo": "m" * 141}, C.FORMAT_INVALID_TYPE),
    ("memo empty", {"memo": ""}, None),
]


@pytest.mark.parametrize("label, overrides, expected", CASES, ids=[c[0] for c in CASES])
def test_boundary(label, overrides, expected):
    raw = body(**overrides)
    first = validate(raw, NOW, SETTINGS)
    second = validate(raw, NOW, SETTINGS)
    assert first == second
    assert first.code == expected
    assert first.ok is (expected is None)
