"""DynamoDB access for the ledger (low-level boto3 client).

Key guarantees:
* One TransactWriteItems per transfer: idempotency row + transaction row +
  both balance updates + 3 events. All succeed or none do.
* The idempotency row is written with attribute_not_exists(idempotency_key),
  so a key can only ever be committed once.
* Events are append-only (attribute_not_exists(event_seq)); never updated or deleted.
* The debit is conditional on balance_minor >= :amount AND version = :v.
* No float is ever written: numbers are integers sent as DynamoDB "N" strings.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from botocore.exceptions import ClientError

from config.settings import Settings
from ledger.codes import RejectionCode as C
from ledger.models import COMMITTED, REJECTED, REPLAYED, Outcome, TransactionRequest
from ledger.state_machine import InvalidTransition, State, assert_move

log = logging.getLogger(__name__)

MAX_RETRIES = 3  # retries after the first attempt, for version clashes
RAW_BODY_LIMIT = 4000
ACTOR = "worker"

# Positions of the items inside the commit transaction.
IDX_TRANSACTION, IDX_SOURCE, IDX_DEST = 1, 2, 3
# Item 0 is the idempotency row (always confirmed with a consistent read in _decide).


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def av(value: Any) -> dict:
    """Python value -> DynamoDB attribute value. Floats are refused on purpose."""
    if isinstance(value, bool):
        return {"BOOL": value}
    if isinstance(value, int):
        return {"N": str(value)}
    if isinstance(value, str):
        return {"S": value}
    raise TypeError(f"unsupported DynamoDB value type {type(value).__name__} (no floats)")


def plain(item: dict | None) -> dict | None:
    """DynamoDB item -> plain dict (N -> int)."""
    if item is None:
        return None
    out: dict[str, Any] = {}
    for k, v in item.items():
        if "S" in v:
            out[k] = v["S"]
        elif "N" in v:
            out[k] = int(v["N"])
        elif "BOOL" in v:
            out[k] = v["BOOL"]
        elif "NULL" in v:
            out[k] = None
    return out


@dataclass(frozen=True)
class Account:
    account_id: str
    balance_minor: int
    status: str
    version: int


class LedgerRepository:
    def __init__(
        self,
        dynamodb_client,
        settings: Settings,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
    ):
        self.ddb = dynamodb_client
        self.s = settings
        self.clock = clock
        self.sleep = sleep
        self.rng = rng or random.Random()

    # ------------------------------------------------------------------ reads
    def get_account(self, account_id: str) -> Account | None:
        item = self.ddb.get_item(
            TableName=self.s.table_accounts,
            Key={"account_id": {"S": account_id}},
            ConsistentRead=True,
        ).get("Item")
        return self._account(item)

    @staticmethod
    def _account(item: dict | None) -> Account | None:
        p = plain(item)
        if not p:
            return None
        return Account(p["account_id"], p["balance_minor"], p["status"], p["version"])

    def get_idempotency(self, idempotency_key: str) -> dict | None:
        item = self.ddb.get_item(
            TableName=self.s.table_idempotency,
            Key={"idempotency_key": {"S": idempotency_key}},
            ConsistentRead=True,
        ).get("Item")
        return plain(item)

    def get_transaction(self, transaction_id: str) -> dict | None:
        item = self.ddb.get_item(
            TableName=self.s.table_transactions,
            Key={"transaction_id": {"S": transaction_id}},
            ConsistentRead=True,
        ).get("Item")
        return plain(item)

    def get_rejection(self, submission_id: str) -> dict | None:
        item = self.ddb.get_item(
            TableName=self.s.table_rejections,
            Key={"submission_id": {"S": submission_id}},
            ConsistentRead=True,
        ).get("Item")
        return plain(item)

    def get_events(self, transaction_id: str) -> list[dict]:
        events: list[dict] = []
        kwargs: dict[str, Any] = {
            "TableName": self.s.table_events,
            "KeyConditionExpression": "transaction_id = :t",
            "ExpressionAttributeValues": {":t": {"S": transaction_id}},
            "ConsistentRead": True,
            "ScanIndexForward": True,
        }
        while True:
            page = self.ddb.query(**kwargs)
            events.extend(plain(i) for i in page["Items"])
            if "LastEvaluatedKey" not in page:
                return events
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def _last_event(self, transaction_id: str) -> dict | None:
        items = self.ddb.query(
            TableName=self.s.table_events,
            KeyConditionExpression="transaction_id = :t",
            ExpressionAttributeValues={":t": {"S": transaction_id}},
            ConsistentRead=True,
            ScanIndexForward=False,
            Limit=1,
        )["Items"]
        return plain(items[0]) if items else None

    # ----------------------------------------------------------------- commit
    def commit_transfer(
        self, request: TransactionRequest, payload_hash: str, now: datetime | None = None
    ) -> Outcome:
        """Write the whole transfer atomically. Returns COMMITTED, REPLAYED or REJECTED."""
        now = now or self.clock()
        txn_id = request.transaction_id
        for attempt in range(MAX_RETRIES + 1):
            src = self.get_account(request.source_account)
            dst = self.get_account(request.dest_account)
            items = self._commit_items(
                request,
                payload_hash,
                now,
                src.version if src else 0,
                dst.version if dst else 0,
            )
            try:
                self.ddb.transact_write_items(TransactItems=items)
                return Outcome(COMMITTED, txn_id)
            except ClientError as err:
                if err.response["Error"]["Code"] != "TransactionCanceledException":
                    raise
                decision = self._decide(err, request, payload_hash)
            if decision is not None:
                return decision
            # version clash or transaction conflict: back off and retry
            if attempt < MAX_RETRIES:
                self.sleep(self.rng.uniform(0.01, 0.05) * (attempt + 1))
        return Outcome(
            REJECTED,
            txn_id,
            C.CONCURRENT_UPDATE_RETRY_EXHAUSTED,
            "source_account",
            f"version clash after {MAX_RETRIES} retries",
        )

    def _commit_items(
        self,
        req: TransactionRequest,
        payload_hash: str,
        now: datetime,
        src_version: int,
        dst_version: int,
    ) -> list[dict]:
        txn_id = req.transaction_id
        at = iso(now)
        expires_at = int((now + timedelta(hours=self.s.idempotency_ttl_hours)).timestamp())
        amount = av(req.amount_minor)
        txn_item = {
            "transaction_id": av(txn_id),
            "state": av(State.COMMITTED.value),
            "idempotency_key": av(req.idempotency_key),
            "source_account": av(req.source_account),
            "dest_account": av(req.dest_account),
            "amount_minor": amount,
            "currency": av(req.currency),
            "txn_type": av(req.txn_type),
            "created_at": av(req.created_at),
            "payload_hash": av(payload_hash),
            "committed_at": av(at),
            "version": av(1),
        }
        if req.memo is not None:
            txn_item["memo"] = av(req.memo)
        all_old = {"ReturnValuesOnConditionCheckFailure": "ALL_OLD"}
        items: list[dict] = [
            {
                "Put": {
                    "TableName": self.s.table_idempotency,
                    "Item": {
                        "idempotency_key": av(req.idempotency_key),
                        "payload_hash": av(payload_hash),
                        "transaction_id": av(txn_id),
                        "status": av(COMMITTED),
                        "created_at": av(at),
                        "expires_at": av(expires_at),
                    },
                    "ConditionExpression": "attribute_not_exists(idempotency_key)",
                    **all_old,
                }
            },
            {
                "Put": {
                    "TableName": self.s.table_transactions,
                    "Item": txn_item,
                    "ConditionExpression": "attribute_not_exists(transaction_id)",
                    **all_old,
                }
            },
            {
                "Update": {
                    "TableName": self.s.table_accounts,
                    "Key": {"account_id": av(req.source_account)},
                    "UpdateExpression": "SET balance_minor = balance_minor - :amount, "
                    "version = version + :one",
                    "ConditionExpression": "attribute_exists(account_id) AND #st = :active "
                    "AND balance_minor >= :amount AND version = :v",
                    "ExpressionAttributeNames": {"#st": "status"},
                    "ExpressionAttributeValues": {
                        ":amount": amount,
                        ":one": av(1),
                        ":active": av("ACTIVE"),
                        ":v": av(src_version),
                    },
                    **all_old,
                }
            },
            {
                "Update": {
                    "TableName": self.s.table_accounts,
                    "Key": {"account_id": av(req.dest_account)},
                    "UpdateExpression": "SET balance_minor = balance_minor + :amount, "
                    "version = version + :one",
                    "ConditionExpression": "attribute_exists(account_id) AND #st = :active "
                    "AND version = :v",
                    "ExpressionAttributeNames": {"#st": "status"},
                    "ExpressionAttributeValues": {
                        ":amount": amount,
                        ":one": av(1),
                        ":active": av("ACTIVE"),
                        ":v": av(dst_version),
                    },
                    **all_old,
                }
            },
        ]
        for seq, state in enumerate((State.RECEIVED, State.VALIDATED, State.COMMITTED), 1):
            items.append({"Put": self._event_put(txn_id, seq, state, at, payload_hash)})
        return items

    def _event_put(
        self, txn_id: str, seq: int, state: State, at: str, payload_hash: str | None
    ) -> dict:
        item = {
            "transaction_id": av(txn_id),
            "event_seq": av(seq),
            "state": av(state.value),
            "at": av(at),
            "actor": av(ACTOR),
        }
        if payload_hash:
            item["payload_hash"] = av(payload_hash)
        return {
            "TableName": self.s.table_events,
            "Item": item,
            "ConditionExpression": "attribute_not_exists(event_seq)",
        }

    def _decide(
        self, err: ClientError, req: TransactionRequest, payload_hash: str
    ) -> Outcome | None:
        """Turn a cancelled transaction into an Outcome, or None to retry."""
        reasons = err.response.get("CancellationReasons") or []

        def failed(idx: int) -> bool:
            return idx < len(reasons) and reasons[idx].get("Code") == "ConditionalCheckFailed"

        # 1. The key (or its transaction) is already there: replay or conflict.
        #    Always confirmed with a consistent read, so a lost race on the same key
        #    is reported as REPLAYED and never as an account problem.
        stored = self.get_idempotency(req.idempotency_key)
        if stored is None and (failed(IDX_TRANSACTION) or not reasons):
            stored = self.get_transaction(req.transaction_id)
        if stored is not None:
            return self._replay_or_conflict(stored, req, payload_hash)

        # 2. Source account, then destination account (fixed order).
        for idx, account_id, field in (
            (IDX_SOURCE, req.source_account, "source_account"),
            (IDX_DEST, req.dest_account, "dest_account"),
        ):
            if reasons and not failed(idx):
                continue
            # ALL_OLD gives the item as it was when the check failed; else re-read it.
            old = reasons[idx].get("Item") if failed(idx) else None
            acc = self._account(old) if old else self.get_account(account_id)
            if acc is None:
                return Outcome(
                    REJECTED,
                    req.transaction_id,
                    C.ACCOUNT_NOT_FOUND,
                    field,
                    f"{account_id} does not exist",
                )
            if acc.status != "ACTIVE":
                return Outcome(
                    REJECTED,
                    req.transaction_id,
                    C.ACCOUNT_NOT_ACTIVE,
                    field,
                    f"{account_id} is {acc.status}",
                )
            if idx == IDX_SOURCE and acc.balance_minor < req.amount_minor:
                return Outcome(
                    REJECTED,
                    req.transaction_id,
                    C.INSUFFICIENT_FUNDS,
                    field,
                    f"balance {acc.balance_minor} < amount {req.amount_minor}",
                )
        # Only a version clash (or a TransactionConflict) is left: retry.
        return None

    @staticmethod
    def _replay_or_conflict(stored: dict, req: TransactionRequest, payload_hash: str) -> Outcome:
        if stored.get("payload_hash") == payload_hash:
            return Outcome(REPLAYED, stored.get("transaction_id", req.transaction_id))
        return Outcome(
            REJECTED,
            stored.get("transaction_id", req.transaction_id),
            C.IDEMPOTENCY_KEY_CONFLICT,
            "idempotency_key",
            "same key, different payload",
        )

    # -------------------------------------------------------------- rejections
    def record_rejection(
        self,
        submission_id: str,
        raw: str,
        code: C,
        field: str | None,
        detail: str | None,
        now: datetime | None = None,
        source_account: str | None = None,
        transaction_id: str | None = None,
    ) -> bool:
        """Store a rejection once per submission. Returns False if it was already stored."""
        now = now or self.clock()
        item = {
            "submission_id": av(submission_id),
            "code": av(code.value),
            "message": av(code.message),
            "raw_body": av(raw[:RAW_BODY_LIMIT]),
            "rejected_at": av(iso(now)),
        }
        for name, value in (
            ("field", field),
            ("detail", detail),
            ("source_account", source_account),
            ("transaction_id", transaction_id),
        ):
            if value:
                item[name] = av(value)
        try:
            self.ddb.put_item(
                TableName=self.s.table_rejections,
                Item=item,
                ConditionExpression="attribute_not_exists(submission_id)",
            )
            return True
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise

    def record_receipt(
        self, submission_id: str, outcome: Outcome, now: datetime | None = None
    ) -> bool:
        """Remember what happened to one queue message (COMMITTED / REPLAYED / REJECTED).

        This is a lookup aid for the web app, not part of the ledger: it never changes a
        balance or an event. The first outcome wins (attribute_not_exists), so an SQS
        redelivery of a committed message, which is processed as a REPLAY, does not
        overwrite it. Rows expire after RECEIPT_TTL_DAYS. Returns False if one existed.
        """
        now = now or self.clock()
        expires = int((now + timedelta(days=self.s.receipt_ttl_days)).timestamp())
        item = {
            "submission_id": av(submission_id),
            "status": av(outcome.status),
            "processed_at": av(iso(now)),
            "expires_at": av(expires),
        }
        for name, value in (
            ("transaction_id", outcome.transaction_id),
            ("code", outcome.code.value if outcome.code else None),
            ("field", outcome.field),
            ("detail", outcome.detail),
        ):
            if value:
                item[name] = av(value)
        try:
            self.ddb.put_item(
                TableName=self.s.table_submissions,
                Item=item,
                ConditionExpression="attribute_not_exists(submission_id)",
            )
            return True
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise

    def get_receipt(self, submission_id: str) -> dict | None:
        item = self.ddb.get_item(
            TableName=self.s.table_submissions,
            Key={"submission_id": {"S": submission_id}},
            ConsistentRead=True,
        ).get("Item")
        return plain(item)

    # ------------------------------------------------------------------ events
    def append_event(
        self, transaction_id: str, state: State | str, now: datetime | None = None
    ) -> int:
        """Append the next event after the last one. Returns its event_seq."""
        state = State(state)
        now = now or self.clock()
        for _ in range(5):
            last = self._last_event(transaction_id)
            assert_move(last["state"] if last else None, state)
            seq = (last["event_seq"] + 1) if last else 1
            try:
                self.ddb.put_item(**self._event_put(transaction_id, seq, state, iso(now), None))
                return seq
            except ClientError as err:
                if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
        raise RuntimeError(f"could not append event to {transaction_id}")

    def flag_transaction(self, transaction_id: str, now: datetime | None = None) -> int:
        """COMMITTED -> FLAGGED: append the event and set the row state, atomically."""
        now = now or self.clock()
        last = self._last_event(transaction_id)
        current = last["state"] if last else None
        if current == State.FLAGGED:
            return last["event_seq"]
        assert_move(current, State.FLAGGED)
        seq = last["event_seq"] + 1
        try:
            self.ddb.transact_write_items(
                TransactItems=[
                    {"Put": self._event_put(transaction_id, seq, State.FLAGGED, iso(now), None)},
                    {
                        "Update": {
                            "TableName": self.s.table_transactions,
                            "Key": {"transaction_id": av(transaction_id)},
                            "UpdateExpression": "SET #st = :flagged, version = version + :one",
                            "ConditionExpression": "#st = :committed",
                            "ExpressionAttributeNames": {"#st": "state"},
                            "ExpressionAttributeValues": {
                                ":flagged": av(State.FLAGGED.value),
                                ":committed": av(State.COMMITTED.value),
                                ":one": av(1),
                            },
                        }
                    },
                ]
            )
        except ClientError as err:
            if err.response["Error"]["Code"] == "TransactionCanceledException":
                raise InvalidTransition(f"could not flag {transaction_id}") from err
            raise
        return seq
