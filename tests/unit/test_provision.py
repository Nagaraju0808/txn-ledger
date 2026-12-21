"""provision_aws.py against moto: idempotent, dry-run creates nothing, delete cleans up."""

import json

import boto3
import pytest
from moto import mock_aws

from scripts import provision_aws as prov

REGION = "ap-south-1"


@pytest.fixture
def aws(monkeypatch, tmp_path):
    with mock_aws():
        # moto has no Ubuntu 24.04 image; use one of its built-in AMIs instead.
        ec2 = boto3.client("ec2", region_name=REGION)
        ami = ec2.describe_images(Owners=["amazon"])["Images"][0]["ImageId"]
        monkeypatch.setattr(prov.Provisioner, "find_ubuntu_ami", lambda self: ami)
        monkeypatch.chdir(tmp_path)
        yield boto3.session.Session(region_name=REGION)


def run(session, *extra, sleep=lambda s: None):
    return prov.main(["--email", "alerts@example.com", "--region", REGION, *extra], session=session,
                     sleep=sleep)


def counts(session):
    ddb = session.client("dynamodb")
    sqs = session.client("sqs")
    sns = session.client("sns")
    iam = session.client("iam")
    ec2 = session.client("ec2")
    topics = [t for t in sns.list_topics()["Topics"] if t["TopicArn"].endswith(prov.TOPIC_NAME)]
    subs = sns.list_subscriptions()["Subscriptions"]
    instances = [
        i
        for r in ec2.describe_instances(
            Filters=[{"Name": "tag:Name", "Values": [prov.INSTANCE_NAME]},
                     {"Name": "instance-state-name", "Values": prov.LIVE_INSTANCE_STATES}]
        )["Reservations"]
        for i in r["Instances"]
    ]
    groups = ec2.describe_security_groups(
        Filters=[{"Name": "group-name", "Values": [prov.SG_NAME]}]
    )["SecurityGroups"]
    return {
        "tables": sorted(t for t in ddb.list_tables()["TableNames"] if t.startswith("Txn")),
        "queues": sorted(u.rsplit("/", 1)[-1] for u in sqs.list_queues().get("QueueUrls", [])),
        "topics": len(topics),
        "subs": len(subs),
        "policies": len([p for p in iam.list_policies(Scope="Local")["Policies"]
                         if p["PolicyName"] == prov.POLICY_NAME]),
        "roles": len([r for r in iam.list_roles()["Roles"] if r["RoleName"] == prov.ROLE_NAME]),
        "profiles": len([p for p in iam.list_instance_profiles()["InstanceProfiles"]
                         if p["InstanceProfileName"] == prov.PROFILE_NAME]),
        "instances": len(instances),
        "groups": len(groups),
    }


EXPECTED = {
    "tables": sorted(prov.TABLES),
    "queues": ["txn-submissions", "txn-submissions-dlq"],
    "topics": 1,
    "subs": 1,
    "policies": 1,
    "roles": 1,
    "profiles": 1,
    "instances": 1,
    "groups": 1,
}


def test_run_twice_every_resource_exists_once(aws, capsys, tmp_path):
    assert run(aws) == 0
    first = capsys.readouterr().out
    assert "created" in first
    assert "Open your inbox and click Confirm subscription" in first
    assert counts(aws) == EXPECTED

    assert run(aws) == 0
    second = capsys.readouterr().out
    assert counts(aws) == EXPECTED
    for line in second.splitlines():
        assert " created" not in line, line
    assert second.count("exists") >= 12

    env = (tmp_path / "provision_output.env").read_text()
    assert "AWS_REGION=ap-south-1" in env
    assert "TABLE_IDEMPOTENCY=TxnIdempotency" in env
    assert "QUEUE_URL=http" in env or "QUEUE_URL=https" in env
    assert "ALERT_TOPIC_ARN=arn:aws:sns:ap-south-1:" in env


def test_resource_settings(aws):
    run(aws)
    ddb = aws.client("dynamodb")
    for name, spec in prov.TABLES.items():
        table = ddb.describe_table(TableName=name)["Table"]
        assert table["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST"
        assert table["KeySchema"][0] == {"AttributeName": spec["pk"][0], "KeyType": "HASH"}
    events = ddb.describe_table(TableName="TxnEvents")["Table"]
    assert events["KeySchema"][1] == {"AttributeName": "event_seq", "KeyType": "RANGE"}
    assert {"AttributeName": "event_seq", "AttributeType": "N"} in events["AttributeDefinitions"]
    ttl = ddb.describe_time_to_live(TableName="TxnIdempotency")["TimeToLiveDescription"]
    assert ttl["TimeToLiveStatus"] == "ENABLED" and ttl["AttributeName"] == "expires_at"

    sqs = aws.client("sqs")
    url = sqs.get_queue_url(QueueName="txn-submissions")["QueueUrl"]
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    assert attrs["VisibilityTimeout"] == "60"
    assert attrs["ReceiveMessageWaitTimeSeconds"] == "20"
    assert int(json.loads(attrs["RedrivePolicy"])["maxReceiveCount"]) == 3
    dlq = sqs.get_queue_url(QueueName="txn-submissions-dlq")["QueueUrl"]
    dattrs = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["All"])["Attributes"]
    assert dattrs["MessageRetentionPeriod"] == "1209600"

    iam = aws.client("iam")
    role = iam.get_role(RoleName=prov.ROLE_NAME)["Role"]
    trust = role["AssumeRolePolicyDocument"]
    trust = json.loads(trust) if isinstance(trust, str) else trust
    assert trust["Statement"][0]["Principal"]["Service"] == "ec2.amazonaws.com"
    profile = iam.get_instance_profile(InstanceProfileName=prov.PROFILE_NAME)["InstanceProfile"]
    assert [r["RoleName"] for r in profile["Roles"]] == [prov.ROLE_NAME]


def test_policy_is_least_privilege():
    doc = prov.build_policy("123456789012", REGION)
    resources = [r for s in doc["Statement"] for r in s["Resource"]]
    assert all("*" not in r.split(":")[3:5] for r in resources)  # Region + account fixed
    assert "arn:aws:sns:ap-south-1:123456789012:txn-anomaly-alerts" in resources
    actions = {a for s in doc["Statement"] for a in s["Action"]}
    assert not any(a.endswith(":*") for a in actions)
    delete = [s for s in doc["Statement"] if "dynamodb:DeleteItem" in s["Action"]]
    assert delete[0]["Resource"] == ["arn:aws:dynamodb:ap-south-1:123456789012:table/TxnAccounts"]


def test_dry_run_creates_nothing(aws, capsys, tmp_path):
    assert run(aws, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "would create" in out
    c = counts(aws)
    assert c["tables"] == [] and c["queues"] == [] and c["topics"] == 0
    assert c["roles"] == 0 and c["policies"] == 0 and c["instances"] == 0 and c["groups"] == 0
    assert not (tmp_path / "provision_output.env").exists()


def test_no_ec2_skips_instance(aws, capsys):
    assert run(aws, "--no-ec2") == 0
    c = counts(aws)
    assert c["instances"] == 0 and c["groups"] == 0
    assert "skipped (--no-ec2)" in capsys.readouterr().out


def test_missing_prefix_list_warns(aws, capsys):
    run(aws)
    assert "prefix list not found" in capsys.readouterr().out


def test_prefix_list_used_when_present(aws, monkeypatch):
    ec2 = aws.client("ec2")
    pl = ec2.create_managed_prefix_list(PrefixListName="eic", AddressFamily="IPv4", MaxEntries=5,
                                        Entries=[{"Cidr": "13.233.177.0/29"}])["PrefixList"]
    monkeypatch.setattr(prov.Provisioner, "instance_connect_prefix_list",
                        lambda self: pl["PrefixListId"])
    run(aws)
    sg = ec2.describe_security_groups(Filters=[{"Name": "group-name", "Values": [prov.SG_NAME]}])
    perms = sg["SecurityGroups"][0]["IpPermissions"]
    assert perms[0]["FromPort"] == 22
    assert perms[0]["PrefixListIds"][0]["PrefixListId"] == pl["PrefixListId"]
    assert perms[0].get("IpRanges", []) == []


def test_delete_requires_account_id(aws, capsys):
    run(aws)
    assert prov.main(["--delete", "--region", REGION], session=aws, confirm=lambda _: "nope") == 1
    assert counts(aws) == EXPECTED

    account = aws.client("sts").get_caller_identity()["Account"]
    assert prov.main(["--delete", "--region", REGION], session=aws, confirm=lambda _: account) == 0
    c = counts(aws)
    assert c["tables"] == [] and c["queues"] == [] and c["topics"] == 0
    assert c["roles"] == 0 and c["policies"] == 0 and c["profiles"] == 0
    assert c["instances"] == 0 and c["groups"] == 0


def test_region_required(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    monkeypatch.setattr(prov.boto3.session.Session, "region_name", property(lambda self: None))
    with pytest.raises(prov.ProvisionError):
        prov.resolve_region(None)
    assert prov.main(["--email", "a@example.com"]) == 2


def test_region_precedence(monkeypatch):
    monkeypatch.setenv("AWS_REGION", "eu-west-1")
    assert prov.resolve_region("us-east-1") == "us-east-1"
    assert prov.resolve_region(None) == "eu-west-1"


def test_email_required():
    with pytest.raises(SystemExit):
        prov.parse_args([])
