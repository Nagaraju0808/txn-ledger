"""Check that the real AWS resources exist and look right. Read-only. Prints OK/FAIL.

python scripts/check_aws.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import boto3

from config.settings import Settings, get_settings


def run_checks(settings: Settings, session=None) -> list[tuple[bool, str]]:
    session = session or boto3.session.Session(region_name=settings.aws_region)
    r = settings.aws_region
    ddb = session.client("dynamodb", region_name=r)
    sqs = session.client("sqs", region_name=r)
    sns = session.client("sns", region_name=r)
    sts = session.client("sts", region_name=r)
    results: list[tuple[bool, str]] = []

    def check(label: str, fn) -> None:
        try:
            ok, info = fn()
        except Exception as err:  # report and keep going
            ok, info = False, f"{type(err).__name__}: {err}"
        results.append((ok, f"{label}: {info}"))

    def identity():
        ident = sts.get_caller_identity()
        return True, f"account {ident['Account']} region {r}"

    check("STS GetCallerIdentity", identity)
    for table in (
        settings.table_accounts,
        settings.table_transactions,
        settings.table_idempotency,
        settings.table_events,
        settings.table_rejections,
        settings.table_submissions,
    ):

        def desc(t=table):
            status = ddb.describe_table(TableName=t)["Table"]["TableStatus"]
            return status == "ACTIVE", status

        check(f"DynamoDB {table}", desc)

    for table in (settings.table_idempotency, settings.table_submissions):

        def ttl(t=table):
            d = ddb.describe_time_to_live(TableName=t)["TimeToLiveDescription"]
            ok = (
                d.get("TimeToLiveStatus") in ("ENABLED", "ENABLING")
                and d.get("AttributeName") == "expires_at"
            )
            return ok, f"{d.get('TimeToLiveStatus')} {d.get('AttributeName', '')}".strip()

        check(f"TTL {table}", ttl)

    for label, url in (("SQS queue", settings.queue_url), ("SQS DLQ", settings.dlq_url)):

        def q(u=url, is_main=(label == "SQS queue")):
            if not u:
                return False, "URL not set in .env"
            a = sqs.get_queue_attributes(QueueUrl=u, AttributeNames=["All"])["Attributes"]
            if is_main:
                redrive = json.loads(a.get("RedrivePolicy", "{}"))
                ok = int(redrive.get("maxReceiveCount", 0)) == 3
                return ok, f"redrive {redrive} visibility {a.get('VisibilityTimeout')}"
            return True, f"retention {a.get('MessageRetentionPeriod')}"

        check(label, q)

    def topic():
        if not settings.alert_topic_arn:
            return False, "ALERT_TOPIC_ARN not set in .env"
        a = sns.get_topic_attributes(TopicArn=settings.alert_topic_arn)["Attributes"]
        return True, (
            f"confirmed {a.get('SubscriptionsConfirmed')} pending {a.get('SubscriptionsPending')}"
        )

    check("SNS topic", topic)
    return results


def main() -> int:
    results = run_checks(get_settings())
    for ok, line in results:
        print(f"{'OK  ' if ok else 'FAIL'} {line}")
    return 0 if all(ok for ok, _ in results) else 1


if __name__ == "__main__":
    sys.exit(main())
