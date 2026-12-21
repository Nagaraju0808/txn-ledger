"""Canonical transaction model."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any

from ledger.codes import RejectionCode

REQUIRED_FIELDS: tuple[str, ...] = (
    "idempotency_key",
    "source_account",
    "dest_account",
    "amount_minor",
    "currency",
    "txn_type",
    "created_at",
)
OPTIONAL_FIELDS: tuple[str, ...] = ("memo",)
ALLOWED_FIELDS: frozenset[str] = frozenset(REQUIRED_FIELDS + OPTIONAL_FIELDS)
MEMO_MAX = 140


def make_transaction_id(idempotency_key: str) -> str:
    """Server-side id: 'txn_' + first 24 hex chars of sha256(idempotency_key)."""
    return "txn_" + hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:24]


@dataclass(frozen=True)
class TransactionRequest:
    idempotency_key: str
    source_account: str
    dest_account: str
    amount_minor: int  # integer paise, never float
    currency: str
    txn_type: str
    created_at: str
    memo: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TransactionRequest:
        """Build from an already-validated dict."""
        return cls(**{k: raw[k] for k in REQUIRED_FIELDS}, memo=raw.get("memo"))

    @property
    def transaction_id(self) -> str:
        return make_transaction_id(self.idempotency_key)

    def business_fields(self) -> dict[str, Any]:
        """Fields that define the transfer (memo excluded)."""
        return {k: getattr(self, k) for k in REQUIRED_FIELDS}


@dataclass(frozen=True)
class ValidationResult:
    ok: bool
    code: RejectionCode | None = None
    field: str | None = None
    detail: str | None = None

    @classmethod
    def success(cls) -> ValidationResult:
        return cls(ok=True)

    @classmethod
    def fail(cls, code: RejectionCode, field: str | None, detail: str) -> ValidationResult:
        return cls(ok=False, code=code, field=field, detail=detail)


COMMITTED = "COMMITTED"
REPLAYED = "REPLAYED"
REJECTED = "REJECTED"


@dataclass(frozen=True)
class Outcome:
    """Final result of processing one submission."""

    status: str  # COMMITTED | REPLAYED | REJECTED
    transaction_id: str | None = None
    code: RejectionCode | None = None
    field: str | None = None
    detail: str | None = None
