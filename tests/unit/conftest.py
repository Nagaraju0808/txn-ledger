"""moto fixtures: the 5 tables, demo accounts and a fixed clock. No real AWS."""

from __future__ import annotations

import random

import boto3
import pytest
from moto import mock_aws

from ledger.demo import seed_accounts
from ledger.repository import LedgerRepository
from ledger.service import LedgerService
from scripts.provision_aws import TABLES
from tests.unit.helpers import NOW, SETTINGS

REGION = "ap-southeast-2"


@pytest.fixture(autouse=True)
def fake_aws_env(monkeypatch):
    for k, v in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_SESSION_TOKEN": "testing",
        "AWS_DEFAULT_REGION": REGION,
    }.items():
        monkeypatch.setenv(k, v)


def create_tables(ddb) -> None:
    for name, keys in TABLES.items():
        ddb.create_table(
            TableName=name,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=[{"AttributeName": k, "AttributeType": t} for k, t, _ in keys],
            KeySchema=[{"AttributeName": k, "KeyType": kt} for k, _, kt in keys],
        )


@pytest.fixture
def mocked():
    with mock_aws():
        yield


@pytest.fixture
def ddb(mocked):
    client = boto3.client("dynamodb", region_name=REGION)
    create_tables(client)
    seed_accounts(client, SETTINGS.table_accounts)
    return client


@pytest.fixture
def clock():
    return lambda: NOW


@pytest.fixture
def repo(ddb, clock):
    return LedgerRepository(ddb, SETTINGS, clock, sleep=lambda _s: None, rng=random.Random(7))


@pytest.fixture
def service(repo, clock):
    return LedgerService(repo, SETTINGS, clock=clock)


def balance(repo, account_id):
    acc = repo.get_account(account_id)
    return acc.balance_minor if acc else None


class LockedClient:
    """Makes each boto3 call atomic (like real DynamoDB), because moto is not thread-safe.

    Threads still interleave *between* calls (read account -> transact write), which is
    the window where real races happen.
    """

    def __init__(self, client):
        import threading

        self._client = client
        self._lock = threading.Lock()

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if not callable(attr):
            return attr

        def locked(*args, **kwargs):
            with self._lock:
                return attr(*args, **kwargs)

        return locked


@pytest.fixture
def threaded_service(ddb, clock):
    repo = LedgerRepository(LockedClient(ddb), SETTINGS, clock, rng=random.Random(3))
    return LedgerService(repo, SETTINGS, clock=clock), repo
