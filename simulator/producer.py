"""Send demo submissions to the SQS queue.

python -m simulator.producer normal 20
python -m simulator.producer invalid
python -m simulator.producer replay 5
python -m simulator.producer conflict
python -m simulator.producer burst 8
python -m simulator.producer race 20
python -m simulator.producer overdraw 5
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import uuid
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import boto3

from config.settings import Settings, get_settings
from ledger.codes import RejectionCode as C


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_key(prefix: str = "sim") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:20]}"


def transfer(
    now: datetime,
    source: str = "ACC-000001",
    dest: str = "ACC-000002",
    amount: int = 1_000,
    key: str | None = None,
    memo: str | None = "simulator",
) -> dict:
    body = {
        "idempotency_key": key or new_key(),
        "source_account": source,
        "dest_account": dest,
        "amount_minor": amount,
        "currency": "INR",
        "txn_type": "TRANSFER",
        "created_at": iso(now),
    }
    if memo is not None:
        body["memo"] = memo
    return body


def invalid_messages(now: datetime, settings: Settings) -> list[tuple[C, str]]:
    """One raw body per validation code (what each is expected to be rejected with)."""

    def t(**kw) -> str:
        b = transfer(now)
        b.update(kw)
        return json.dumps({k: v for k, v in b.items() if v is not ...})

    return [
        (C.MESSAGE_NOT_JSON, "this is not json"),
        (C.SCHEMA_REQUIRED_FIELD_MISSING, t(amount_minor=...)),
        (C.SCHEMA_UNKNOWN_FIELD, t(transaction_id="txn_client_sent")),
        (C.FORMAT_INVALID_TYPE, t(amount_minor=100.0)),
        (C.FORMAT_INVALID_IDEMPOTENCY_KEY, t(idempotency_key="short")),
        (C.FORMAT_INVALID_ACCOUNT_ID, t(source_account="ACC-1")),
        (C.FORMAT_INVALID_CURRENCY, t(currency="inr")),
        (C.FORMAT_INVALID_TIMESTAMP, t(created_at="21/12/2026 10:00")),
        (C.BUSINESS_AMOUNT_NOT_POSITIVE, t(amount_minor=0)),
        (C.BUSINESS_AMOUNT_ABOVE_LIMIT, t(amount_minor=settings.max_amount_minor + 1)),
        (C.BUSINESS_SAME_ACCOUNT, t(dest_account="ACC-000001")),
        (C.BUSINESS_TIMESTAMP_IN_FUTURE, t(created_at=iso(now + timedelta(hours=1)))),
        (C.BUSINESS_TIMESTAMP_TOO_OLD, t(created_at=iso(now - timedelta(days=2)))),
    ]


def build(mode: str, n: int, now: datetime, settings: Settings, rng: random.Random) -> list[str]:
    """Return the message bodies for a mode (sending is separate)."""
    if mode == "normal":
        out = []
        for _ in range(n):
            src, dst = rng.sample(("ACC-000001", "ACC-000002"), 2)
            out.append(json.dumps(transfer(now, src, dst, rng.randint(100, 5_000))))
        return out
    if mode == "invalid":
        return [body for _, body in invalid_messages(now, settings)]
    if mode in ("replay", "race"):
        return [json.dumps(transfer(now, amount=1_234))] * n
    if mode == "conflict":
        key = new_key("conflict")
        return [
            json.dumps(transfer(now, amount=1_000, key=key)),
            json.dumps(transfer(now, amount=2_000, key=key)),
        ]
    if mode == "burst":
        return [json.dumps(transfer(now, amount=100)) for _ in range(n)]
    if mode == "overdraw":
        return [json.dumps(transfer(now, "ACC-000002", "ACC-000003", 200_000)) for _ in range(n)]
    raise ValueError(f"unknown mode {mode}")


PARALLEL_MODES = frozenset({"race", "overdraw"})


def send_all(send: Callable[[str], str], bodies: list[str], parallel: bool) -> list[str]:
    if not parallel:
        return [send(b) for b in bodies]
    barrier = threading.Barrier(len(bodies))

    def go(b: str) -> str:
        barrier.wait()  # all threads send at the same moment
        return send(b)

    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        return list(pool.map(go, bodies))


def main(argv: list[str] | None = None, sqs_client=None, now: datetime | None = None) -> int:
    p = argparse.ArgumentParser(description="txn-ledger simulator")
    p.add_argument(
        "mode", choices=["normal", "invalid", "replay", "conflict", "burst", "race", "overdraw"]
    )
    p.add_argument("n", nargs="?", type=int, default=5)
    args = p.parse_args(argv)
    settings = get_settings()
    if not settings.queue_url:
        print("QUEUE_URL is not set (see .env.example)", file=sys.stderr)
        return 2
    sqs = sqs_client or boto3.client("sqs", region_name=settings.aws_region)
    bodies = build(args.mode, args.n, now or datetime.now(UTC), settings, random.Random())

    def send(body: str) -> str:
        return sqs.send_message(QueueUrl=settings.queue_url, MessageBody=body)["MessageId"]

    ids = send_all(send, bodies, args.mode in PARALLEL_MODES)
    distinct = Counter(bodies)
    print(f"mode={args.mode} sent={len(ids)} distinct_bodies={len(distinct)}")
    for mid in ids:
        print(f"  {mid}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
