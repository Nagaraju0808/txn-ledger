"""provision_aws.py against moto: run twice, every resource exists once; dry-run creates nothing."""

import json

import boto3
import pytest
from moto import mock_aws

from scripts import provision_aws as pa

REGION = "ap-southeast-2"


@pytest.fixture
def mocked_env(monkeypatch, tmp_path):
    for k, v in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_SESSION_TOKEN": "testing",
        "AWS_DEFAULT_REGION": REGION,
    }.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.chdir(tmp_path)
    with mock_aws():
        ec2 = boto3.client("ec2", region_name=REGION)
        ec2.create_managed_prefix_list(
            PrefixListName=f"com.amazonaws.{REGION}.ec2-instance-connect",
            MaxEntries=2,
            AddressFamily="IPv4",
            Entries=[{"Cidr": "13.239.158.0/29"}],
        )
        any_ami = ec2.describe_images()["Images"][0]["ImageId"]
        monkeypatch.setattr(pa.Provisioner, "find_ubuntu_ami", lambda self: any_ami)
        yield tmp_path


def counts():
    ddb = boto3.client("dynamodb", region_name=REGION)
    sqs = boto3.client("sqs", region_name=REGION)
    sns = boto3.client("sns", region_name=REGION)
    iam = boto3.client("iam", region_name=REGION)
    ec2 = boto3.client("ec2", region_name=REGION)
    topics = [
        t for t in sns.list_topics()["Topics"] if t["TopicArn"].endswith(":txn-anomaly-alerts")
    ]
    instances = [
        i
        for r in ec2.describe_instances(
            Filters=[
                {"Name": "tag:Name", "Values": ["txn-ledger-dev"]},
                {"Name": "instance-state-name", "Values": ["pending", "running"]},
            ]
        )["Reservations"]
        for i in r["Instances"]
    ]
    return {
        "tables": sorted(ddb.list_tables()["TableNames"]),
        "queues": len(sqs.list_queues(QueueNamePrefix="txn-submissions").get("QueueUrls", [])),
        "topics": len(topics),
        "subs": sum(
            len(sns.list_subscriptions_by_topic(TopicArn=t["TopicArn"])["Subscriptions"])
            for t in topics
        ),
        "policies": len(
            [
                p
                for p in iam.list_policies(Scope="Local")["Policies"]
                if p["PolicyName"] == "TxnLedgerAppPolicy"
            ]
        ),
        "roles": len([r for r in iam.list_roles()["Roles"] if r["RoleName"] == "TxnLedgerEC2Role"]),
        "profiles": len(iam.list_instance_profiles()["InstanceProfiles"]),
        "sgs": len(
            ec2.describe_security_groups(
                Filters=[{"Name": "group-name", "Values": ["txn-ledger-sg"]}]
            )["SecurityGroups"]
        ),
        "instances": len(instances),
    }


EXPECTED = {
    "tables": sorted(pa.TABLES),
    "queues": 2,
    "topics": 1,
    "subs": 1,
    "policies": 1,
    "roles": 1,
    "profiles": 1,
    "sgs": 1,
    "instances": 1,
}


def test_run_twice_creates_each_resource_once(mocked_env, capsys):
    assert pa.main(["--email", "alerts@example.com", "--region", REGION]) == 0
    assert counts() == EXPECTED
    first = capsys.readouterr().out
    assert "created" in first
    assert "Open your inbox and click Confirm subscription" in first

    assert pa.main(["--email", "alerts@example.com", "--region", REGION]) == 0
    assert counts() == EXPECTED
    second = capsys.readouterr().out
    assert "created" not in second
    assert second.count("exists") >= 12


def test_queue_settings_ttl_and_ssh_rule(mocked_env):
    pa.main(["--email", "alerts@example.com", "--region", REGION])
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.get_queue_url(QueueName="txn-submissions")["QueueUrl"]
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    assert attrs["VisibilityTimeout"] == "60"
    assert attrs["ReceiveMessageWaitTimeSeconds"] == "20"
    redrive = json.loads(attrs["RedrivePolicy"])
    assert redrive["deadLetterTargetArn"].endswith(":txn-submissions-dlq")
    assert int(redrive["maxReceiveCount"]) == 3
    ttl = boto3.client("dynamodb", region_name=REGION).describe_time_to_live(
        TableName="TxnIdempotency"
    )["TimeToLiveDescription"]
    assert ttl["AttributeName"] == "expires_at"
    ec2 = boto3.client("ec2", region_name=REGION)
    sg = ec2.describe_security_groups(
        Filters=[{"Name": "group-name", "Values": ["txn-ledger-sg"]}]
    )["SecurityGroups"][0]
    rules = sg["IpPermissions"]
    assert len(rules) == 1 and rules[0]["FromPort"] == 22
    assert rules[0]["PrefixListIds"] and not rules[0].get("IpRanges")


def test_output_file_written(mocked_env):
    pa.main(["--email", "alerts@example.com", "--region", REGION, "--no-ec2"])
    text = (mocked_env / "provision_output.env").read_text()
    assert f"AWS_REGION={REGION}" in text
    assert "TABLE_IDEMPOTENCY=TxnIdempotency" in text
    assert "QUEUE_URL=https://" in text
    assert "ALERT_TOPIC_ARN=arn:aws:sns:" in text


def test_no_ec2_skips_instances(mocked_env):
    pa.main(["--email", "alerts@example.com", "--region", REGION, "--no-ec2"])
    c = counts()
    assert c["instances"] == 0 and c["sgs"] == 0 and c["topics"] == 1


def test_dry_run_creates_nothing(mocked_env, capsys):
    assert pa.main(["--email", "alerts@example.com", "--region", REGION, "--dry-run"]) == 0
    c = counts()
    assert c["tables"] == [] and c["queues"] == 0 and c["topics"] == 0
    assert c["roles"] == 0 and c["instances"] == 0
    assert "Plan" in capsys.readouterr().out


def test_delete_requires_account_id(mocked_env):
    pa.main(["--email", "a@example.com", "--region", REGION, "--no-ec2"])
    assert (
        pa.main(
            ["--email", "a@example.com", "--region", REGION, "--delete"], input_fn=lambda _: "wrong"
        )
        == 1
    )
    assert counts()["topics"] == 1
    acct = boto3.client("sts", region_name=REGION).get_caller_identity()["Account"]
    assert (
        pa.main(
            ["--email", "a@example.com", "--region", REGION, "--delete"], input_fn=lambda _: acct
        )
        == 0
    )
    c = counts()
    assert c["tables"] == [] and c["topics"] == 0 and c["queues"] == 0 and c["roles"] == 0


def test_region_resolution(monkeypatch):
    monkeypatch.setenv("AWS_REGION", "ap-southeast-2")
    assert pa.resolve_region("eu-west-1") == "eu-west-1"
    assert pa.resolve_region(None) == "ap-southeast-2"


def test_missing_region_stops(monkeypatch, capsys):
    monkeypatch.setattr(pa, "resolve_region", lambda _: None)
    assert pa.main(["--email", "a@example.com"]) == 2
    assert "No AWS Region" in capsys.readouterr().err


def test_policy_is_least_privilege():
    doc = pa.app_policy_document("123456789012", REGION)
    resources = [r for s in doc["Statement"] for r in s["Resource"] if s["Sid"] != "WhoAmI"]
    assert all(REGION in r and "123456789012" in r for r in resources)
    assert not any(a.endswith("*") for s in doc["Statement"] for a in s["Action"])
