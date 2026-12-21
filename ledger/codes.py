"""Standard rejection (reason) codes. Every rejection uses exactly one of these."""

from __future__ import annotations

from enum import StrEnum


class RejectionCode(StrEnum):
    MESSAGE_NOT_JSON = "MESSAGE_NOT_JSON"
    SCHEMA_REQUIRED_FIELD_MISSING = "SCHEMA_REQUIRED_FIELD_MISSING"
    SCHEMA_UNKNOWN_FIELD = "SCHEMA_UNKNOWN_FIELD"
    FORMAT_INVALID_TYPE = "FORMAT_INVALID_TYPE"
    FORMAT_INVALID_IDEMPOTENCY_KEY = "FORMAT_INVALID_IDEMPOTENCY_KEY"
    FORMAT_INVALID_ACCOUNT_ID = "FORMAT_INVALID_ACCOUNT_ID"
    FORMAT_INVALID_CURRENCY = "FORMAT_INVALID_CURRENCY"
    FORMAT_INVALID_TIMESTAMP = "FORMAT_INVALID_TIMESTAMP"
    BUSINESS_AMOUNT_NOT_POSITIVE = "BUSINESS_AMOUNT_NOT_POSITIVE"
    BUSINESS_AMOUNT_ABOVE_LIMIT = "BUSINESS_AMOUNT_ABOVE_LIMIT"
    BUSINESS_SAME_ACCOUNT = "BUSINESS_SAME_ACCOUNT"
    BUSINESS_TIMESTAMP_IN_FUTURE = "BUSINESS_TIMESTAMP_IN_FUTURE"
    BUSINESS_TIMESTAMP_TOO_OLD = "BUSINESS_TIMESTAMP_TOO_OLD"
    ACCOUNT_NOT_FOUND = "ACCOUNT_NOT_FOUND"
    ACCOUNT_NOT_ACTIVE = "ACCOUNT_NOT_ACTIVE"
    INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"
    IDEMPOTENCY_KEY_CONFLICT = "IDEMPOTENCY_KEY_CONFLICT"
    CONCURRENT_UPDATE_RETRY_EXHAUSTED = "CONCURRENT_UPDATE_RETRY_EXHAUSTED"

    @property
    def message(self) -> str:
        return MESSAGES[self]


MESSAGES: dict[RejectionCode, str] = {
    RejectionCode.MESSAGE_NOT_JSON: "Message body is not a JSON object.",
    RejectionCode.SCHEMA_REQUIRED_FIELD_MISSING: "A required field is missing.",
    RejectionCode.SCHEMA_UNKNOWN_FIELD: "The message has a field that is not allowed.",
    RejectionCode.FORMAT_INVALID_TYPE: "A field has the wrong type or value.",
    RejectionCode.FORMAT_INVALID_IDEMPOTENCY_KEY: "Idempotency key: 8-64 of A-Z a-z 0-9 _ -.",
    RejectionCode.FORMAT_INVALID_ACCOUNT_ID: "Account id must look like ACC-123456.",
    RejectionCode.FORMAT_INVALID_CURRENCY: "Only INR is supported.",
    RejectionCode.FORMAT_INVALID_TIMESTAMP: "created_at must be ISO-8601 UTC ending in Z.",
    RejectionCode.BUSINESS_AMOUNT_NOT_POSITIVE: "Amount must be greater than zero.",
    RejectionCode.BUSINESS_AMOUNT_ABOVE_LIMIT: "Amount is above the per-transfer limit.",
    RejectionCode.BUSINESS_SAME_ACCOUNT: "Source and destination accounts are the same.",
    RejectionCode.BUSINESS_TIMESTAMP_IN_FUTURE: "created_at is more than 5 minutes in the future.",
    RejectionCode.BUSINESS_TIMESTAMP_TOO_OLD: "created_at is older than 24 hours.",
    RejectionCode.ACCOUNT_NOT_FOUND: "Account does not exist.",
    RejectionCode.ACCOUNT_NOT_ACTIVE: "Account is not ACTIVE.",
    RejectionCode.INSUFFICIENT_FUNDS: "Source account balance is too low.",
    RejectionCode.IDEMPOTENCY_KEY_CONFLICT: "Key already used with a different payload.",
    RejectionCode.CONCURRENT_UPDATE_RETRY_EXHAUSTED: "Account kept changing; retries ran out.",
}
