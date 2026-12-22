import dataclasses
import json

import boto3

from config.settings import get_settings
from ledger.demo import SEEDED_TOTAL
from scripts import check_aws, report, seed_accounts
from tests.unit.conftest import REGION, balance
from tests.unit.helpers import NOW, SETTINGS, body


def test_seed_without_reset_keeps_balances(ddb, repo, service):
    service.process_submission("s1", json.dumps(body()), NOW)
    lines = seed_accounts.seed(ddb, SETTINGS.table_accounts, reset=False)
    assert all(line.endswith("exists") for line in lines)
    assert balance(repo, "ACC-000001") == 990_000
    seed_accounts.seed(ddb, SETTINGS.table_accounts, reset=True)
    assert balance(repo, "ACC-000001") == 1_000_000
    assert repo.get_account("ACC-000001").version == 0


def test_seed_creates_missing(mocked):
    from tests.unit.conftest import create_tables

    ddb = boto3.client("dynamodb", region_name=REGION)
    create_tables(ddb)
    assert seed_accounts.main([], ddb=ddb) == 0
    assert len(ddb.scan(TableName="TxnAccounts")["Items"]) == 4


def test_report_after_activity(ddb, service):
    service.process_submission("s1", json.dumps(body()), NOW)
    service.process_submission("s2", json.dumps(body()), NOW)
    service.process_submission("s3", "bad", NOW)
    r = report.build_report(ddb, SETTINGS)
    assert r["transactions_by_state"] == {"COMMITTED": 1}
    assert r["rejections_by_code"] == {"MESSAGE_NOT_JSON": 1}
    assert r["balance_total"] == SEEDED_TOTAL and r["money_conserved"]
    assert r["idempotency_keys"] == 1
    assert r["transactions_with_event_gaps"] == [] and r["negative_balances"] == []
    assert report.main(ddb=ddb) == 0


def test_report_detects_event_gap(ddb, service, repo):
    out = service.process_submission("s1", json.dumps(body()), NOW)
    ddb.delete_item(
        TableName="TxnEvents",
        Key={"transaction_id": {"S": out.transaction_id}, "event_seq": {"N": "2"}},
    )
    r = report.build_report(ddb, SETTINGS)
    assert r["transactions_with_event_gaps"] == [out.transaction_id]
    assert report.main(ddb=ddb) == 1


def test_check_aws_all_ok(ddb):
    sqs = boto3.client("sqs", region_name=REGION)
    sns = boto3.client("sns", region_name=REGION)
    dlq = sqs.create_queue(QueueName="txn-submissions-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    q = sqs.create_queue(
        QueueName="txn-submissions",
        Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"})
        },
    )["QueueUrl"]
    topic = sns.create_topic(Name="txn-anomaly-alerts")["TopicArn"]
    for table in ("TxnIdempotency", "TxnSubmissions"):
        ddb.update_time_to_live(
            TableName=table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": "expires_at"},
        )
    s = dataclasses.replace(SETTINGS, queue_url=q, dlq_url=dlq, alert_topic_arn=topic)
    results = check_aws.run_checks(s)
    assert len(results) == 12
    assert all(ok for ok, _ in results), results


def test_check_aws_reports_fail(mocked, monkeypatch, capsys):
    monkeypatch.setenv("QUEUE_URL", "")
    get_settings.cache_clear()
    try:
        assert check_aws.main() == 1
    finally:
        get_settings.cache_clear()
    out = capsys.readouterr().out
    assert "OK   STS GetCallerIdentity" in out and "FAIL DynamoDB TxnAccounts" in out
