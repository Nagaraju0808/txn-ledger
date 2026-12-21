"""Process one submission end to end: parse -> validate -> idempotency -> commit.

Every rejection is stored in TxnRejections (once per submission_id), so calling
this twice with the same submission_id (an SQS redelivery) gives the same answer
and writes nothing new to the ledger. A small receipt per submission_id (first
outcome wins) is kept in TxnSubmissions so the web app can show what happened
to each message.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from config.settings import Settings
from ledger.canonical import payload_hash
from ledger.codes import RejectionCode as C
from ledger.models import REJECTED, REPLAYED, Outcome, TransactionRequest
from ledger.repository import LedgerRepository
from ledger.rules import validate

log = logging.getLogger(__name__)


class LedgerService:
    def __init__(
        self,
        repo: LedgerRepository,
        settings: Settings,
        detector=None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ):
        self.repo = repo
        self.s = settings
        self.detector = detector
        self.clock = clock

    def process_submission(
        self, submission_id: str, raw_body: str, now: datetime | None = None
    ) -> Outcome:
        now = now or self.clock()
        outcome, request, source = self._process(submission_id, raw_body, now)
        try:
            self.repo.record_receipt(submission_id, outcome, now)
        except Exception:  # a lookup aid for the web app; never changes the result
            log.exception("could not store the receipt for %s", submission_id)
        if self.detector is not None:
            try:
                self.detector.observe(outcome, request, source, now)
            except Exception:  # alerts must never change the transaction result
                log.exception("anomaly detector failed")
        return outcome

    def _process(
        self, submission_id: str, raw_body: str, now: datetime
    ) -> tuple[Outcome, TransactionRequest | None, str | None]:
        # SQS redelivery of a message we already rejected: same answer, no new write.
        stored = self.repo.get_rejection(submission_id)
        if stored is not None:
            return (
                Outcome(
                    REJECTED,
                    stored.get("transaction_id"),
                    C(stored["code"]),
                    stored.get("field"),
                    stored.get("detail"),
                ),
                None,
                None,  # already counted the first time; do not count a redelivery again
            )

        raw: Any
        try:
            raw = json.loads(raw_body)
        except (ValueError, TypeError):
            return (
                self._reject(
                    submission_id,
                    raw_body,
                    None,
                    C.MESSAGE_NOT_JSON,
                    None,
                    "body is not valid JSON",
                    now,
                ),
                None,
                None,
            )

        result = validate(raw, now, self.s)
        if not result.ok:
            return (
                self._reject(
                    submission_id, raw_body, raw, result.code, result.field, result.detail, now
                ),
                None,
                _source(raw),
            )

        request = TransactionRequest.from_dict(raw)
        p_hash = payload_hash(request.business_fields())

        existing = self.repo.get_idempotency(request.idempotency_key)
        if existing is not None:
            if existing.get("payload_hash") == p_hash:
                return (
                    Outcome(REPLAYED, existing["transaction_id"]),
                    request,
                    request.source_account,
                )
            return (
                self._reject(
                    submission_id,
                    raw_body,
                    raw,
                    C.IDEMPOTENCY_KEY_CONFLICT,
                    "idempotency_key",
                    "same key, different payload",
                    now,
                    existing.get("transaction_id"),
                ),
                request,
                request.source_account,
            )

        outcome = self.repo.commit_transfer(request, p_hash, now)
        if outcome.status == REJECTED:
            self.repo.record_rejection(
                submission_id,
                raw_body,
                outcome.code,
                outcome.field,
                outcome.detail,
                now,
                source_account=request.source_account,
                transaction_id=outcome.transaction_id,
            )
        return outcome, request, request.source_account

    def _reject(
        self,
        submission_id: str,
        raw_body: str,
        raw: Any,
        code: C,
        field: str | None,
        detail: str | None,
        now: datetime,
        transaction_id: str | None = None,
    ) -> Outcome:
        self.repo.record_rejection(
            submission_id,
            raw_body if isinstance(raw_body, str) else str(raw_body),
            code,
            field,
            detail,
            now,
            source_account=_source(raw),
            transaction_id=transaction_id,
        )
        return Outcome(REJECTED, transaction_id, code, field, detail)


def _source(raw: Any) -> str | None:
    """The source account of a (possibly invalid) body, if it is a string."""
    source = raw.get("source_account") if isinstance(raw, dict) else None
    return source if isinstance(source, str) else None
