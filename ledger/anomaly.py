"""Risky-pattern detection with SNS alerts.

Rules:
  HIGH_VALUE       committed amount >= HIGH_VALUE_MINOR
  VELOCITY         more than 5 committed transfers from one source in 60 s
  REPLAY_STORM     3 or more REPLAYED results for one idempotency key in 10 min
  REJECTION_BURST  5 or more rejections for one source account in 60 s

Windows are in-memory deques per key, driven by the injected clock / `now`.
NOTE: this is per worker process. A multi-worker version would keep these
counters in DynamoDB (for example an atomic ADD on a per-minute counter item
with a TTL) so all workers share one view.

At most one alert per (rule, account) every 5 minutes. HIGH_VALUE and VELOCITY
also append a FLAGGED event to the transaction (even when the alert itself is
suppressed, because the flag is about the transaction, not the e-mail).
SNS or flagging errors are logged and never change the transaction outcome.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from config.settings import Settings
from ledger.models import COMMITTED, REJECTED, REPLAYED, Outcome, TransactionRequest

log = logging.getLogger(__name__)

HIGH_VALUE = "HIGH_VALUE"
VELOCITY = "VELOCITY"
REPLAY_STORM = "REPLAY_STORM"
REJECTION_BURST = "REJECTION_BURST"

VELOCITY_WINDOW = timedelta(seconds=60)
VELOCITY_MAX = 5  # fires when the count is MORE than this
REPLAY_WINDOW = timedelta(minutes=10)
REPLAY_THRESHOLD = 3  # fires at this count or more
REJECTION_WINDOW = timedelta(seconds=60)
REJECTION_THRESHOLD = 5  # fires at this count or more
SUPPRESS_FOR = timedelta(minutes=5)

SEVERITY = {HIGH_VALUE: "HIGH", VELOCITY: "HIGH", REPLAY_STORM: "MEDIUM", REJECTION_BURST: "MEDIUM"}
FLAGGING_RULES = frozenset({HIGH_VALUE, VELOCITY})


@dataclass(frozen=True)
class Alert:
    rule: str
    account: str
    transaction_id: str | None
    amount_minor: int | None
    count: int
    window_seconds: int
    at: str
    published: bool


class SlidingWindow:
    """Timestamps per key; old ones drop off the left side."""

    def __init__(self, width: timedelta):
        self.width = width
        self._data: dict[str, deque[datetime]] = defaultdict(deque)

    def add(self, key: str, now: datetime) -> int:
        q = self._data[key]
        q.append(now)
        while q and now - q[0] > self.width:
            q.popleft()
        return len(q)


class AnomalyDetector:
    def __init__(
        self,
        sns_client,
        settings: Settings,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        repo=None,
    ):
        self.sns = sns_client
        self.s = settings
        self.clock = clock
        self.repo = repo
        self.velocity = SlidingWindow(VELOCITY_WINDOW)
        self.replays = SlidingWindow(REPLAY_WINDOW)
        self.rejections = SlidingWindow(REJECTION_WINDOW)
        self._last_alert: dict[tuple[str, str], datetime] = {}

    def observe(
        self,
        outcome: Outcome,
        request: TransactionRequest | None,
        source_account: str | None,
        now: datetime | None = None,
    ) -> list[Alert]:
        """Update the windows for one outcome and fire any rule that hits its threshold."""
        now = now or self.clock()
        fired: list[Alert] = []
        if outcome.status == COMMITTED and request is not None:
            amount = request.amount_minor
            if amount >= self.s.high_value_minor:
                fired.append(
                    self._fire(HIGH_VALUE, request.source_account, outcome, amount, 1, 0, now)
                )
            count = self.velocity.add(request.source_account, now)
            if count > VELOCITY_MAX:
                fired.append(
                    self._fire(
                        VELOCITY,
                        request.source_account,
                        outcome,
                        amount,
                        count,
                        VELOCITY_WINDOW,
                        now,
                    )
                )
        elif outcome.status == REPLAYED and request is not None:
            count = self.replays.add(request.idempotency_key, now)
            if count >= REPLAY_THRESHOLD:
                fired.append(
                    self._fire(
                        REPLAY_STORM,
                        request.source_account,
                        outcome,
                        request.amount_minor,
                        count,
                        REPLAY_WINDOW,
                        now,
                    )
                )
        elif outcome.status == REJECTED and source_account:
            count = self.rejections.add(source_account, now)
            if count >= REJECTION_THRESHOLD:
                amount = request.amount_minor if request else None
                fired.append(
                    self._fire(
                        REJECTION_BURST,
                        source_account,
                        outcome,
                        amount,
                        count,
                        REJECTION_WINDOW,
                        now,
                    )
                )
        return fired

    def _fire(
        self,
        rule: str,
        account: str,
        outcome: Outcome,
        amount: int | None,
        count: int,
        window: timedelta | int,
        now: datetime,
    ) -> Alert:
        window_seconds = int(window.total_seconds()) if isinstance(window, timedelta) else window
        if rule in FLAGGING_RULES and self.repo is not None and outcome.transaction_id:
            try:
                self.repo.flag_transaction(outcome.transaction_id, now)
            except Exception:
                log.exception("could not flag %s", outcome.transaction_id)
        at = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        published = False
        last = self._last_alert.get((rule, account))
        if last is not None and now - last < SUPPRESS_FOR:
            log.info("alert %s on %s suppressed", rule, account)
        else:
            self._last_alert[(rule, account)] = now
            published = self._publish(
                rule, account, outcome.transaction_id, amount, count, window_seconds, at
            )
        return Alert(
            rule, account, outcome.transaction_id, amount, count, window_seconds, at, published
        )

    def _publish(self, rule, account, transaction_id, amount, count, window_seconds, at) -> bool:
        if not self.s.alert_topic_arn:
            log.warning("ALERT_TOPIC_ARN not set; alert %s on %s not sent", rule, account)
            return False
        message = {
            "rule": rule,
            "account": account,
            "transaction_id": transaction_id,
            "amount_minor": amount,
            "count": count,
            "window_seconds": window_seconds,
            "at": at,
        }
        try:
            self.sns.publish(
                TopicArn=self.s.alert_topic_arn,
                Subject=f"[txn-ledger] {rule} on {account}",
                Message=json.dumps(message, sort_keys=True),
                MessageAttributes={
                    "rule": {"DataType": "String", "StringValue": rule},
                    "severity": {"DataType": "String", "StringValue": SEVERITY[rule]},
                },
            )
            return True
        except Exception:
            log.exception("SNS publish failed for %s on %s", rule, account)
            return False
