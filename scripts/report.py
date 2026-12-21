"""Ledger health report: states, rejection codes, money conservation, event gaps.

python scripts/report.py
"""

from __future__ import annotations

import sys
from collections import Counter, defaultdict
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import boto3

from config.settings import Settings, get_settings
from ledger.demo import SEEDED_TOTAL
from ledger.repository import plain


def scan_all(ddb, table: str, projection: str | None = None, names: dict | None = None):
    kwargs = {"TableName": table, "ConsistentRead": True}
    if projection:
        kwargs["ProjectionExpression"] = projection
    if names:
        kwargs["ExpressionAttributeNames"] = names
    while True:
        page = ddb.scan(**kwargs)
        for item in page["Items"]:
            yield plain(item)
        if "LastEvaluatedKey" not in page:
            return
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def build_report(ddb, s: Settings, expected_total: int = SEEDED_TOTAL) -> dict:
    states = Counter(t["state"] for t in scan_all(ddb, s.table_transactions, "#s", {"#s": "state"}))
    codes = Counter(r["code"] for r in scan_all(ddb, s.table_rejections, "code"))
    total = sum(a["balance_minor"] for a in scan_all(ddb, s.table_accounts, "balance_minor"))
    negative = [a["account_id"] for a in scan_all(ddb, s.table_accounts) if a["balance_minor"] < 0]
    keys = sum(1 for _ in scan_all(ddb, s.table_idempotency, "idempotency_key"))
    seqs: dict[str, list[int]] = defaultdict(list)
    for e in scan_all(ddb, s.table_events, "transaction_id, event_seq"):
        seqs[e["transaction_id"]].append(e["event_seq"])
    gaps = sorted(t for t, v in seqs.items() if sorted(v) != list(range(1, len(v) + 1)))
    return {
        "transactions_by_state": dict(sorted(states.items())),
        "rejections_by_code": dict(sorted(codes.items())),
        "balance_total": total,
        "expected_total": expected_total,
        "money_conserved": total == expected_total,
        "negative_balances": negative,
        "idempotency_keys": keys,
        "transactions_with_event_gaps": gaps,
    }


def main(ddb=None) -> int:
    s = get_settings()
    ddb = ddb or boto3.client("dynamodb", region_name=s.aws_region)
    r = build_report(ddb, s)
    print("Transactions by state:", r["transactions_by_state"] or "{}")
    print("Rejections by code:   ", r["rejections_by_code"] or "{}")
    print(
        f"Balance total:         {r['balance_total']} (expected {r['expected_total']}) "
        f"{'OK' if r['money_conserved'] else 'MISMATCH'}"
    )
    print("Negative balances:    ", r["negative_balances"] or "none")
    print("Idempotency keys:     ", r["idempotency_keys"])
    print("Event gaps:           ", r["transactions_with_event_gaps"] or "none")
    healthy = (
        r["money_conserved"]
        and not r["negative_balances"]
        and not r["transactions_with_event_gaps"]
    )
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
