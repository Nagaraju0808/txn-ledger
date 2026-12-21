"""Send a mix through the real queue, drain it with the worker, check the results in DynamoDB.

The checks look at this run's own keys and message ids, so they still pass if the
EC2 worker is running and picks up some of the messages itself.
"""

import json
import time
from datetime import UTC, datetime

import pytest

from simulator.producer import transfer
from tests.integration.conftest import get_balance
from worker.consumer import Consumer

pytestmark = pytest.mark.integration


def test_end_to_end_sqs(service, session, settings, make_accounts, ddb, run_id):
    src, dst = make_accounts([100_000, 0])
    now = datetime.now(UTC)
    sqs = session.client("sqs", region_name=settings.aws_region)
    ok1 = json.dumps(transfer(now, src, dst, 10_000, key=f"{run_id}-ok1"))
    ok2 = json.dumps(transfer(now, src, dst, 20_000, key=f"{run_id}-ok2"))
    broke = json.dumps(transfer(now, src, dst, 999_999, key=f"{run_id}-big"))
    sent = {}
    for name, raw in [
        ("ok1", ok1),
        ("ok1_dup", ok1),
        ("ok2", ok2),
        ("bad", "not json"),
        ("zero", json.dumps(transfer(now, src, dst, 0, key=f"{run_id}-zero"))),
        ("broke", broke),
    ]:
        sent[name] = sqs.send_message(QueueUrl=settings.queue_url, MessageBody=raw)["MessageId"]

    consumer = Consumer(sqs, service, settings.queue_url, emit=lambda _l: None, wait_seconds=2)
    deadline = time.time() + 120
    while time.time() < deadline:
        if get_balance(ddb, settings, dst) == 30_000 and all(
            _rejection(ddb, settings, sent[k]) for k in ("bad", "zero", "broke")
        ):
            break
        consumer.run(once=True)

    assert get_balance(ddb, settings, src) == 70_000
    assert get_balance(ddb, settings, dst) == 30_000
    assert _rejection(ddb, settings, sent["bad"])["code"]["S"] == "MESSAGE_NOT_JSON"
    assert _rejection(ddb, settings, sent["zero"])["code"]["S"] == "BUSINESS_AMOUNT_NOT_POSITIVE"
    assert _rejection(ddb, settings, sent["broke"])["code"]["S"] == "INSUFFICIENT_FUNDS"
    assert _rejection(ddb, settings, sent["ok1_dup"]) is None  # a replay is not a rejection


def _rejection(ddb, settings, message_id):
    return ddb.get_item(
        TableName=settings.table_rejections,
        Key={"submission_id": {"S": message_id}},
        ConsistentRead=True,
    ).get("Item")
