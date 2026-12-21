"""Worker against moto SQS + DynamoDB."""

import json

import boto3
import pytest

from tests.unit.conftest import REGION, balance
from tests.unit.helpers import body
from worker.consumer import Consumer, build_service


@pytest.fixture
def queue(mocked):
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.create_queue(QueueName="txn-submissions")["QueueUrl"]
    return sqs, url


@pytest.fixture
def consumer(queue, service, clock):
    sqs, url = queue
    lines = []
    c = Consumer(sqs, service, url, clock, emit=lines.append, wait_seconds=0)
    c.lines = lines
    return c


def counts(sqs, url):
    a = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"]), int(a["ApproximateNumberOfMessagesNotVisible"])


def test_valid_message_committed_and_deleted(consumer, queue, repo):
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=json.dumps(body()))
    [rec] = consumer.poll_once()
    assert rec["status"] == "COMMITTED" and rec["deleted"] is True
    assert counts(sqs, url) == (0, 0)
    assert balance(repo, "ACC-000001") == 990_000
    line = json.loads(consumer.lines[0])
    assert {"message_id", "status", "code", "transaction_id", "ms"} <= set(line)
    assert line["receive_count"] == 1


def test_invalid_message_rejected_stored_and_deleted(consumer, queue, repo):
    sqs, url = queue
    mid = sqs.send_message(QueueUrl=url, MessageBody="not json")["MessageId"]
    [rec] = consumer.poll_once()
    assert rec["status"] == "REJECTED" and rec["code"] == "MESSAGE_NOT_JSON"
    assert repo.get_rejection(mid)["code"] == "MESSAGE_NOT_JSON"
    assert counts(sqs, url) == (0, 0)


def test_duplicate_message_replayed(consumer, queue, repo):
    sqs, url = queue
    for _ in range(2):
        sqs.send_message(QueueUrl=url, MessageBody=json.dumps(body()))
    recs = consumer.poll_once() + consumer.poll_once()
    assert sorted(r["status"] for r in recs) == ["COMMITTED", "REPLAYED"]
    assert balance(repo, "ACC-000001") == 990_000
    assert counts(sqs, url) == (0, 0)


def test_unexpected_error_keeps_message(queue, clock):
    sqs, url = queue

    class Broken:
        def process_submission(self, *a):
            raise RuntimeError("DynamoDB throttled")

    lines = []
    c = Consumer(sqs, Broken(), url, clock, emit=lines.append, wait_seconds=0)
    sqs.send_message(QueueUrl=url, MessageBody=json.dumps(body()))
    [rec] = c.poll_once()
    assert rec["status"] == "ERROR" and rec["deleted"] is False
    assert counts(sqs, url) == (0, 1)  # still in the queue, just invisible for now
    assert "DynamoDB throttled" in json.loads(lines[0])["error"]


def test_run_once_and_max_messages(consumer, queue):
    sqs, url = queue
    for i in range(5):
        sqs.send_message(
            QueueUrl=url, MessageBody=json.dumps(body(idempotency_key=f"key-run-{i:04d}"))
        )
    assert consumer.run(max_messages=3) == 3
    assert consumer.run(once=True) == 2
    assert consumer.run(once=True) == 0


def test_stop_request_ends_loop(consumer, queue):
    consumer.request_stop()
    assert consumer.run() == 0


def test_signal_handlers_installed(consumer):
    import signal

    old = signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)
    try:
        consumer.install_signal_handlers()
        assert signal.getsignal(signal.SIGTERM) == consumer.request_stop
    finally:
        signal.signal(signal.SIGTERM, old[0])
        signal.signal(signal.SIGINT, old[1])


def test_missing_queue_url(service):
    with pytest.raises(ValueError):
        Consumer(None, service, "")


def test_build_service_wires_clients(ddb):
    from tests.unit.helpers import SETTINGS

    svc = build_service(SETTINGS)
    assert svc.repo.get_account("ACC-000001").balance_minor == 1_000_000
    assert svc.detector is not None


def test_main_runs_once(queue, ddb, monkeypatch, capsys):
    from config.settings import get_settings
    from worker import consumer as mod

    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=json.dumps(body()))
    monkeypatch.setenv("QUEUE_URL", url)
    monkeypatch.setattr(mod.Consumer, "install_signal_handlers", lambda self: None)
    get_settings.cache_clear()
    try:
        assert mod.main(["--once"]) == 0
    finally:
        get_settings.cache_clear()
    line = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert line["status"] == "COMMITTED"


def test_default_emit_flushes_each_line(monkeypatch):
    from worker import consumer as mod

    calls = []
    monkeypatch.setattr("builtins.print", lambda *a, **kw: calls.append((a, kw)))
    mod.emit_line('{"a":1}')
    assert calls == [(('{"a":1}',), {"flush": True})]
    assert Consumer.__init__.__defaults__[1] is mod.emit_line
