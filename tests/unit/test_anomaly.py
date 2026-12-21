"""Anomaly rules with moto SNS; an SQS queue subscribed to the topic lets us read alerts."""

import dataclasses
import json
from datetime import timedelta

import boto3
import pytest

from ledger.anomaly import AnomalyDetector, SlidingWindow
from ledger.models import REJECTED, Outcome
from ledger.service import LedgerService
from tests.unit.conftest import REGION, balance
from tests.unit.helpers import NOW, SETTINGS, body


@pytest.fixture
def alerts(mocked):
    sns = boto3.client("sns", region_name=REGION)
    sqs = boto3.client("sqs", region_name=REGION)
    topic = sns.create_topic(Name="txn-anomaly-alerts")["TopicArn"]
    url = sqs.create_queue(QueueName="alerts-reader")["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)

    def read():
        out = []
        while True:
            msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])
            if not msgs:
                return out
            for m in msgs:
                out.append(json.loads(m["Body"]))
                sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])

    return sns, topic, read


@pytest.fixture
def svc(repo, alerts, clock):
    sns, topic, _ = alerts
    settings = dataclasses.replace(SETTINGS, alert_topic_arn=topic, high_value_minor=50_000)
    detector = AnomalyDetector(sns, settings, clock, repo)
    return LedgerService(repo, settings, detector, clock)


def send(svc, i, at=NOW, **kw):
    b = body(idempotency_key=f"key-{i:08d}", amount_minor=kw.pop("amount_minor", 100), **kw)
    return svc.process_submission(f"sub-{i}-{at.timestamp()}", json.dumps(b), at)


def rules(messages):
    return [json.loads(m["Message"])["rule"] for m in messages]


def test_high_value_fires_at_threshold_and_flags(svc, repo, alerts):
    _, _, read = alerts
    below = send(svc, 1, amount_minor=49_999)
    assert rules(read()) == []
    out = send(svc, 2, amount_minor=50_000)
    msgs = read()
    assert rules(msgs) == ["HIGH_VALUE"]
    m = msgs[0]
    assert m["Subject"] == "[txn-ledger] HIGH_VALUE on ACC-000001"
    payload = json.loads(m["Message"])
    assert payload["transaction_id"] == out.transaction_id and payload["amount_minor"] == 50_000
    assert set(payload) == {
        "rule",
        "account",
        "transaction_id",
        "amount_minor",
        "count",
        "window_seconds",
        "at",
    }
    assert m["MessageAttributes"]["severity"]["Value"] == "HIGH"
    assert m["MessageAttributes"]["rule"]["Value"] == "HIGH_VALUE"
    events = repo.get_events(out.transaction_id)
    assert [e["state"] for e in events] == ["RECEIVED", "VALIDATED", "COMMITTED", "FLAGGED"]
    assert events[3]["event_seq"] == 4
    assert repo.get_transaction(out.transaction_id)["state"] == "FLAGGED"
    assert len(repo.get_events(below.transaction_id)) == 3


def test_velocity_fires_on_sixth_not_fifth(svc, repo, alerts):
    _, _, read = alerts
    outs = [send(svc, i, at=NOW + timedelta(seconds=i)) for i in range(5)]
    assert rules(read()) == []
    sixth = send(svc, 5, at=NOW + timedelta(seconds=5))
    assert rules(read()) == ["VELOCITY"]
    assert repo.get_events(sixth.transaction_id)[-1]["state"] == "FLAGGED"
    assert all(len(repo.get_events(o.transaction_id)) == 3 for o in outs)


def test_velocity_window_slides(svc, alerts):
    _, _, read = alerts
    for i in range(5):
        send(svc, i, at=NOW + timedelta(seconds=i))
    send(svc, 5, at=NOW + timedelta(seconds=61))  # first one has left the 60 s window
    assert rules(read()) == []


def test_replay_storm_fires_on_third_replay(svc, alerts):
    _, _, read = alerts
    b = json.dumps(body(idempotency_key="replay-key-1"))
    svc.process_submission("r-0", b, NOW)  # commit
    svc.process_submission("r-1", b, NOW)
    svc.process_submission("r-2", b, NOW)
    assert rules(read()) == []
    svc.process_submission("r-3", b, NOW)
    msgs = read()
    assert rules(msgs) == ["REPLAY_STORM"]
    assert json.loads(msgs[0]["Message"])["count"] == 3
    assert msgs[0]["MessageAttributes"]["severity"]["Value"] == "MEDIUM"


def test_rejection_burst_fires_on_fifth(svc, alerts):
    _, _, read = alerts
    for i in range(4):
        send(svc, i, amount_minor=0)
    assert rules(read()) == []
    send(svc, 4, amount_minor=0)
    assert rules(read()) == ["REJECTION_BURST"]


def test_suppression_one_alert_per_rule_account_per_5_min(svc, alerts):
    _, _, read = alerts
    send(svc, 1, amount_minor=60_000)
    send(svc, 2, amount_minor=60_000, at=NOW + timedelta(minutes=4, seconds=59))
    assert rules(read()) == ["HIGH_VALUE"]
    send(svc, 3, amount_minor=60_000, at=NOW + timedelta(minutes=5))
    assert rules(read()) == ["HIGH_VALUE"]


def test_suppressed_alert_still_flags(svc, repo, alerts):
    send(svc, 1, amount_minor=60_000)
    out = send(svc, 2, amount_minor=60_000, at=NOW + timedelta(seconds=10))
    assert repo.get_transaction(out.transaction_id)["state"] == "FLAGGED"


def test_sns_error_does_not_change_outcome(repo, clock, mocked):
    class BrokenSNS:
        def publish(self, **_):
            raise RuntimeError("SNS down")

    settings = dataclasses.replace(
        SETTINGS, alert_topic_arn="arn:aws:sns:x:1:t", high_value_minor=50_000
    )
    svc = LedgerService(repo, settings, AnomalyDetector(BrokenSNS(), settings, clock, repo), clock)
    out = send(svc, 1, amount_minor=60_000)
    assert out.status == "COMMITTED"
    assert balance(repo, "ACC-000001") == 940_000


def test_detector_crash_does_not_change_outcome(repo, clock):
    class Boom:
        def observe(self, *a):
            raise RuntimeError("bug")

    svc = LedgerService(repo, SETTINGS, Boom(), clock)
    assert send(svc, 1).status == "COMMITTED"


def test_no_topic_configured_logs_only(clock):
    d = AnomalyDetector(None, SETTINGS, clock)
    for _i in range(5):
        fired = d.observe(Outcome(REJECTED, None), None, "ACC-000001", NOW)
    assert fired[0].rule == "REJECTION_BURST" and fired[0].published is False


def test_rejection_without_source_not_counted(clock):
    d = AnomalyDetector(None, SETTINGS, clock)
    for _ in range(10):
        assert d.observe(Outcome(REJECTED, None), None, None) == []


def test_sliding_window_inclusive_edge():
    w = SlidingWindow(timedelta(seconds=60))
    w.add("a", NOW)
    assert w.add("a", NOW + timedelta(seconds=60)) == 2
    assert w.add("a", NOW + timedelta(seconds=61)) == 2


def test_flag_failure_is_logged_and_alert_still_sent(alerts, clock, caplog):
    sns, topic, read = alerts

    class BrokenRepo:
        def flag_transaction(self, *a):
            raise RuntimeError("DynamoDB down")

    settings = dataclasses.replace(SETTINGS, alert_topic_arn=topic, high_value_minor=10)
    d = AnomalyDetector(sns, settings, clock, BrokenRepo())
    from ledger.models import COMMITTED, TransactionRequest

    req = TransactionRequest.from_dict(body(amount_minor=100))
    fired = d.observe(Outcome(COMMITTED, "txn_x"), req, req.source_account, NOW)
    assert fired[0].rule == "HIGH_VALUE" and fired[0].published
    assert rules(read()) == ["HIGH_VALUE"]
    assert "could not flag txn_x" in caplog.text
