"""Integration tests touch REAL AWS (values from .env). Skipped unless RUN_INTEGRATION=1.

Each test makes its own accounts with random ids (ACC-9xxxxx), checks they did not
exist, and deletes the accounts at the end. Transaction rows and events are kept
(the ledger is append-only); idempotency rows expire through the TTL.
"""

from __future__ import annotations

import os
import random
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

from config.settings import get_settings
from ledger.demo import account_item
from worker.consumer import build_service


def pytest_collection_modifyitems(config, items):
    if os.environ.get("RUN_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="set RUN_INTEGRATION=1 to run tests against real AWS")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def settings():
    return get_settings()


@pytest.fixture(scope="session")
def session(settings):
    return boto3.session.Session(region_name=settings.aws_region)


@pytest.fixture(scope="session")
def ddb(session, settings):
    return session.client("dynamodb", region_name=settings.aws_region)


@pytest.fixture
def service(settings, session):
    return build_service(settings, session)


@pytest.fixture
def run_id():
    return "it-" + uuid.uuid4().hex[:10]


@pytest.fixture
def make_accounts(ddb, settings):
    """make_accounts([balance, ...]) -> list of new account ids; deleted after the test."""
    created: list[str] = []

    def make(balances, status="ACTIVE"):
        ids = []
        for bal in balances:
            for _ in range(20):
                acc = f"ACC-9{random.randint(0, 99999):05d}"
                try:
                    ddb.put_item(
                        TableName=settings.table_accounts,
                        Item=account_item(acc, bal, status),
                        ConditionExpression="attribute_not_exists(account_id)",
                    )
                    break
                except ClientError as err:
                    if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
                        raise
            else:
                raise RuntimeError("could not find a free test account id")
            created.append(acc)
            ids.append(acc)
        return ids

    yield make
    for acc in created:
        ddb.delete_item(TableName=settings.table_accounts, Key={"account_id": {"S": acc}})


def get_balance(ddb, settings, acc):
    item = ddb.get_item(
        TableName=settings.table_accounts, Key={"account_id": {"S": acc}}, ConsistentRead=True
    )["Item"]
    return int(item["balance_minor"]["N"])
