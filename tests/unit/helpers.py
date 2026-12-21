"""Shared test data."""

from __future__ import annotations

from datetime import UTC, datetime

from config.settings import Settings

NOW = datetime(2026, 12, 21, 12, 0, 0, tzinfo=UTC)
NOW_ISO = "2026-12-21T12:00:00Z"
SETTINGS = Settings()


def body(**overrides):
    b = {
        "idempotency_key": "key-0001-abcdef",
        "source_account": "ACC-000001",
        "dest_account": "ACC-000002",
        "amount_minor": 10_000,
        "currency": "INR",
        "txn_type": "TRANSFER",
        "created_at": NOW_ISO,
        "memo": "lunch",
    }
    b.update(overrides)
    return {k: v for k, v in b.items() if v is not _DROP}


class _Drop:
    pass


_DROP = _Drop()
DROP = _DROP
