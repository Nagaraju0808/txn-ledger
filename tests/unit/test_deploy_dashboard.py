"""deploy_dashboard.py against moto: idempotent, read-only policy, password handling."""

import boto3
import pytest

from config.settings import Settings
from scripts import deploy_dashboard as dd
from tests.unit.conftest import REGION


@pytest.fixture
def run(mocked):
    settings = Settings(queue_url="https://sqs.example/q", dlq_url="https://sqs.example/dlq")

    def go(*args):
        return dd.main(
            ["--region", REGION, *args], session=boto3.session.Session(), settings=settings
        )

    return go


def test_deploy_twice_is_idempotent(run, capsys):
    assert run() == 0
    first = capsys.readouterr().out
    assert "Password:" in first and "Lambda txn-ledger-dashboard: created" in first
    lam = boto3.client("lambda", region_name=REGION)
    cfg = lam.get_function_configuration(FunctionName=dd.FUNCTION_NAME)
    env = cfg["Environment"]["Variables"]
    assert (
        env["QUEUE_URL"] == "https://sqs.example/q" and len(env["DASHBOARD_PASSWORD_SHA256"]) == 64
    )
    assert cfg["Handler"] == "dashboard.app.handler" and cfg["Runtime"] == "python3.12"
    url = lam.get_function_url_config(FunctionName=dd.FUNCTION_NAME)["FunctionUrl"]

    assert run() == 0
    second = capsys.readouterr().out
    assert "Password:" not in second  # the existing password is kept
    assert "exists" in second
    assert lam.get_function_url_config(FunctionName=dd.FUNCTION_NAME)["FunctionUrl"] == url
    assert (
        lam.get_function_configuration(FunctionName=dd.FUNCTION_NAME)["Environment"]["Variables"][
            "DASHBOARD_PASSWORD_SHA256"
        ]
        == env["DASHBOARD_PASSWORD_SHA256"]
    )
    assert len(lam.list_functions()["Functions"]) == 1


def test_new_password_changes_hash(run, capsys):
    run()
    lam = boto3.client("lambda", region_name=REGION)
    old = lam.get_function_configuration(FunctionName=dd.FUNCTION_NAME)["Environment"]["Variables"][
        "DASHBOARD_PASSWORD_SHA256"
    ]
    run("--new-password")
    assert "Password:" in capsys.readouterr().out
    new = lam.get_function_configuration(FunctionName=dd.FUNCTION_NAME)["Environment"]["Variables"][
        "DASHBOARD_PASSWORD_SHA256"
    ]
    assert new != old


def test_delete(run):
    run()
    assert run("--delete") == 0
    assert boto3.client("lambda", region_name=REGION).list_functions()["Functions"] == []
    iam = boto3.client("iam", region_name=REGION)
    assert not [r for r in iam.list_roles()["Roles"] if r["RoleName"] == dd.ROLE_NAME]


def test_policy_is_read_only():
    doc = dd.dashboard_policy("123456789012", REGION)
    actions = [a for s in doc["Statement"] for a in s["Action"]]
    data_actions = [a for a in actions if not a.startswith("logs:")]
    assert all(a.split(":")[1].startswith(("Scan", "Query", "Get")) for a in data_actions)
    resources = [r for s in doc["Statement"] for r in s["Resource"]]
    assert all("123456789012" in r and REGION in r for r in resources)


def test_password_hash():
    assert dd.password_hash("x") == (
        "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
    )
