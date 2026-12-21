import json
import random

import boto3
import pytest

from config.settings import get_settings
from ledger.codes import RejectionCode as C
from ledger.rules import validate
from simulator import producer
from tests.unit.conftest import REGION
from tests.unit.helpers import NOW, SETTINGS


def test_invalid_mode_covers_every_validation_code():
    msgs = producer.invalid_messages(NOW, SETTINGS)
    for code, raw in msgs:
        try:
            parsed = json.loads(raw)
        except ValueError:
            assert code == C.MESSAGE_NOT_JSON
            continue
        assert validate(parsed, NOW, SETTINGS).code == code
    assert len({c for c, _ in msgs}) == 13


@pytest.mark.parametrize(
    "mode,n,count,distinct",
    [
        ("normal", 4, 4, 4),
        ("replay", 5, 5, 1),
        ("race", 7, 7, 1),
        ("conflict", 1, 2, 2),
        ("burst", 6, 6, 6),
        ("overdraw", 3, 3, 3),
        ("invalid", 0, 13, 13),
    ],
)
def test_build_modes(mode, n, count, distinct):
    bodies = producer.build(mode, n, NOW, SETTINGS, random.Random(1))
    assert len(bodies) == count and len(set(bodies)) == distinct


def test_build_valid_modes_pass_validation():
    for mode in ("normal", "replay", "burst", "overdraw", "conflict"):
        for b in producer.build(mode, 3, NOW, SETTINGS, random.Random(1)):
            assert validate(json.loads(b), NOW, SETTINGS).ok


def test_conflict_shares_key():
    a, b = (json.loads(x) for x in producer.build("conflict", 1, NOW, SETTINGS, random.Random()))
    assert a["idempotency_key"] == b["idempotency_key"] and a["amount_minor"] != b["amount_minor"]


def test_unknown_mode():
    with pytest.raises(ValueError):
        producer.build("nope", 1, NOW, SETTINGS, random.Random())


def test_send_all_parallel_uses_barrier():
    sent = []
    ids = producer.send_all(lambda b: sent.append(b) or f"id-{b}", ["a", "b", "c"], True)
    assert sorted(ids) == ["id-a", "id-b", "id-c"] and len(sent) == 3


def test_main_sends_to_queue(mocked, monkeypatch, capsys):
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.create_queue(QueueName="txn-submissions")["QueueUrl"]
    monkeypatch.setenv("QUEUE_URL", url)
    get_settings.cache_clear()
    try:
        assert producer.main(["race", "4"], sqs_client=sqs, now=NOW) == 0
    finally:
        get_settings.cache_clear()
    a = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
    assert a["Attributes"]["ApproximateNumberOfMessages"] == "4"
    assert "mode=race sent=4 distinct_bodies=1" in capsys.readouterr().out


def test_main_without_queue_url(monkeypatch):
    monkeypatch.setenv("QUEUE_URL", "")
    get_settings.cache_clear()
    try:
        assert producer.main(["normal", "1"]) == 2
    finally:
        get_settings.cache_clear()
