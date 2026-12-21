"""Deterministic validation: pure function, no AWS, no randomness.

Rules run in a fixed order and stop at the first failure, so the same input
and the same `now` always give the same result and the same reason code.

Order:
  1. required fields present        -> SCHEMA_REQUIRED_FIELD_MISSING
  2. no unknown fields              -> SCHEMA_UNKNOWN_FIELD
  3. types (bool is not int, float amount rejected, txn_type == TRANSFER,
     memo is a string of at most 140 chars) -> FORMAT_INVALID_TYPE
  4. idempotency key format         -> FORMAT_INVALID_IDEMPOTENCY_KEY
  5. account id format (source, then dest) -> FORMAT_INVALID_ACCOUNT_ID
  6. currency == "INR"              -> FORMAT_INVALID_CURRENCY
  7. timestamp format               -> FORMAT_INVALID_TIMESTAMP
  8. amount > 0                     -> BUSINESS_AMOUNT_NOT_POSITIVE
  9. amount <= MAX_AMOUNT_MINOR     -> BUSINESS_AMOUNT_ABOVE_LIMIT
 10. source != dest                 -> BUSINESS_SAME_ACCOUNT
 11. not more than 5 min in future  -> BUSINESS_TIMESTAMP_IN_FUTURE
 12. not older than 24 h            -> BUSINESS_TIMESTAMP_TOO_OLD
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

from config.settings import Settings
from ledger.codes import RejectionCode as C
from ledger.models import ALLOWED_FIELDS, MEMO_MAX, REQUIRED_FIELDS, ValidationResult

IDEMPOTENCY_KEY_RE = re.compile(r"[A-Za-z0-9_-]{8,64}")
ACCOUNT_ID_RE = re.compile(r"ACC-[0-9]{6}")
TIMESTAMP_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z")
STRING_FIELDS = ("idempotency_key", "source_account", "dest_account", "currency", "txn_type")
MAX_FUTURE = timedelta(minutes=5)
MAX_AGE = timedelta(hours=24)


def parse_timestamp(value: str) -> datetime | None:
    """Parse 'YYYY-MM-DDTHH:MM:SS[.ffffff]Z' into an aware UTC datetime, or None."""
    if not TIMESTAMP_RE.fullmatch(value):
        return None
    try:
        return datetime.fromisoformat(value[:-1]).replace(tzinfo=UTC)
    except ValueError:
        return None


def validate(raw: Any, now: datetime, settings: Settings) -> ValidationResult:
    fail = ValidationResult.fail
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware (UTC)")
    if not isinstance(raw, dict):
        return fail(C.MESSAGE_NOT_JSON, None, "body must be a JSON object")

    # 1. required fields, in fixed order
    for name in REQUIRED_FIELDS:
        if name not in raw or raw[name] is None:
            return fail(C.SCHEMA_REQUIRED_FIELD_MISSING, name, f"{name} is required")

    # 2. unknown fields (sorted, so the reported field is deterministic)
    unknown = sorted(k for k in raw if k not in ALLOWED_FIELDS)
    if unknown:
        return fail(C.SCHEMA_UNKNOWN_FIELD, unknown[0], f"{unknown[0]} is not allowed")

    # 3. types
    for name in STRING_FIELDS:
        if not isinstance(raw[name], str):
            return fail(C.FORMAT_INVALID_TYPE, name, f"{name} must be a string")
    amount = raw["amount_minor"]
    if isinstance(amount, bool) or not isinstance(amount, int):
        return fail(C.FORMAT_INVALID_TYPE, "amount_minor", "amount_minor must be an integer")
    if not isinstance(raw["created_at"], str):
        return fail(C.FORMAT_INVALID_TYPE, "created_at", "created_at must be a string")
    if raw["txn_type"] != "TRANSFER":
        return fail(C.FORMAT_INVALID_TYPE, "txn_type", "txn_type must be TRANSFER")
    memo = raw.get("memo")
    if memo is not None:
        if not isinstance(memo, str):
            return fail(C.FORMAT_INVALID_TYPE, "memo", "memo must be a string")
        if len(memo) > MEMO_MAX:
            return fail(C.FORMAT_INVALID_TYPE, "memo", f"memo longer than {MEMO_MAX}")

    # 4. idempotency key
    if not IDEMPOTENCY_KEY_RE.fullmatch(raw["idempotency_key"]):
        return fail(C.FORMAT_INVALID_IDEMPOTENCY_KEY, "idempotency_key", "bad idempotency key")

    # 5. account ids
    for name in ("source_account", "dest_account"):
        if not ACCOUNT_ID_RE.fullmatch(raw[name]):
            return fail(C.FORMAT_INVALID_ACCOUNT_ID, name, f"{name} must match ACC-NNNNNN")

    # 6. currency (exact, case-sensitive)
    if raw["currency"] != "INR":
        return fail(C.FORMAT_INVALID_CURRENCY, "currency", "currency must be INR")

    # 7. timestamp format
    created = parse_timestamp(raw["created_at"])
    if created is None:
        return fail(C.FORMAT_INVALID_TIMESTAMP, "created_at", "created_at is not ISO-8601 UTC Z")

    # 8-9. amount range
    if amount <= 0:
        return fail(C.BUSINESS_AMOUNT_NOT_POSITIVE, "amount_minor", "amount must be > 0")
    if amount > settings.max_amount_minor:
        return fail(
            C.BUSINESS_AMOUNT_ABOVE_LIMIT,
            "amount_minor",
            f"amount must be <= {settings.max_amount_minor}",
        )

    # 10. same account
    if raw["source_account"] == raw["dest_account"]:
        return fail(C.BUSINESS_SAME_ACCOUNT, "dest_account", "source equals destination")

    # 11-12. time window
    if created - now > MAX_FUTURE:
        return fail(C.BUSINESS_TIMESTAMP_IN_FUTURE, "created_at", "more than 5 min in future")
    if now - created > MAX_AGE:
        return fail(C.BUSINESS_TIMESTAMP_TOO_OLD, "created_at", "older than 24 hours")

    return ValidationResult.success()
