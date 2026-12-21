"""Create (or reuse) every AWS resource txn-ledger needs, using boto3 only.

The script is idempotent: when a resource already exists it is reused and the
line says "exists". It never makes a second copy.

Usage:
    python scripts/provision_aws.py --email you@example.com [--region ap-south-1]
                                    [--no-ec2] [--dry-run] [--delete]

Credentials come from the normal boto3 chain (environment, profile, IAM role).
Nothing is hard-coded: the account id and Region are discovered at run time.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

# ---------------------------------------------------------------- resource names
TABLES: dict[str, dict] = {
    "TxnAccounts": {"pk": ("account_id", "S")},
    "TxnTransactions": {"pk": ("transaction_id", "S")},
    "TxnIdempotency": {"pk": ("idempotency_key", "S"), "ttl": "expires_at"},
    "TxnEvents": {"pk": ("transaction_id", "S"), "sk": ("event_seq", "N")},
    "TxnRejections": {"pk": ("submission_id", "S")},
}
QUEUE_NAME = "txn-submissions"
DLQ_NAME = "txn-submissions-dlq"
TOPIC_NAME = "txn-anomaly-alerts"
POLICY_NAME = "TxnLedgerAppPolicy"
ROLE_NAME = "TxnLedgerEC2Role"
PROFILE_NAME = "TxnLedgerEC2Role"
SG_NAME = "txn-ledger-sg"
INSTANCE_NAME = "txn-ledger-dev"
INSTANCE_TYPE = "t3.micro"
UBUNTU_OWNER = "099720109477"
UBUNTU_NAME = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
OUTPUT_FILE = "provision_output.env"

USER_DATA = """#!/bin/bash
set -e
apt-get update -y
apt-get install -y git python3-pip python3-venv
"""

LIVE_INSTANCE_STATES = ["pending", "running", "stopping", "stopped"]


class ProvisionError(Exception):
    """A problem the user must fix; printed without a traceback."""


def resolve_region(cli_region: str | None) -> str:
    """--region, else AWS_REGION / AWS_DEFAULT_REGION, else the boto3 session."""
    region = (
        cli_region
        or os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or boto3.session.Session().region_name
    )
    if not region:
        raise ProvisionError(
            "No AWS Region found. Pass --region, or set AWS_REGION / AWS_DEFAULT_REGION."
        )
    return region


def _code(err: ClientError) -> str:
    return err.response.get("Error", {}).get("Code", "")


def build_policy(account: str, region: str, partition: str = "aws") -> dict:
    """Least-privilege policy for the app running on EC2."""
    table_arn = f"arn:{partition}:dynamodb:{region}:{account}:table"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "LedgerTables",
                "Effect": "Allow",
                "Action": [
                    "dynamodb:GetItem",
                    "dynamodb:PutItem",
                    "dynamodb:UpdateItem",
                    "dynamodb:ConditionCheckItem",
                    "dynamodb:Query",
                    "dynamodb:Scan",
                    "dynamodb:DescribeTable",
                    "dynamodb:DescribeTimeToLive",
                ],
                "Resource": [f"{table_arn}/Txn*", f"{table_arn}/Txn*/index/*"],
            },
            {
                # Only demo/test accounts may be removed. Events, transactions
                # and rejections can never be deleted by the app.
                "Sid": "ResetDemoAccounts",
                "Effect": "Allow",
                "Action": ["dynamodb:DeleteItem"],
                "Resource": [f"{table_arn}/TxnAccounts"],
            },
            {
                "Sid": "SubmissionQueues",
                "Effect": "Allow",
                "Action": [
                    "sqs:SendMessage",
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:ChangeMessageVisibility",
                    "sqs:GetQueueAttributes",
                    "sqs:GetQueueUrl",
                ],
                "Resource": [f"arn:{partition}:sqs:{region}:{account}:{QUEUE_NAME}*"],
            },
            {
                "Sid": "AnomalyAlerts",
                "Effect": "Allow",
                "Action": ["sns:Publish", "sns:GetTopicAttributes"],
                "Resource": [f"arn:{partition}:sns:{region}:{account}:{TOPIC_NAME}"],
            },
        ],
    }


TRUST_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "ec2.amazonaws.com"},
            "Action": "sts:AssumeRole",
        }
    ],
}


class Provisioner:
    def __init__(
        self,
        session: boto3.session.Session,
        region: str,
        *,
        dry_run: bool = False,
        out: Callable[[str], None] = print,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.region = region
        self.dry_run = dry_run
        self.out = out
        self.sleep = sleep
        self.sts = session.client("sts", region_name=region)
        self.ddb = session.client("dynamodb", region_name=region)
        self.sqs = session.client("sqs", region_name=region)
        self.sns = session.client("sns", region_name=region)
        self.iam = session.client("iam", region_name=region)
        self.ec2 = session.client("ec2", region_name=region)
        self.account = ""
        self.partition = "aws"
        self.values: dict[str, str] = {}

    # ---------------------------------------------------------------- helpers
    def line(self, kind: str, name: str, status: str) -> None:
        self.out(f"{kind:<16} {name:<40} {status}")

    def _created(self) -> str:
        return "would create" if self.dry_run else "created"

    # ---------------------------------------------------------------- 1. STS
    def identity(self) -> None:
        ident = self.sts.get_caller_identity()
        self.account = ident["Account"]
        self.partition = ident["Arn"].split(":")[1] or "aws"
        self.line("account", self.account, f"region {self.region}")

    # ---------------------------------------------------------------- 2. DynamoDB
    def table_exists(self, name: str) -> bool:
        try:
            self.ddb.describe_table(TableName=name)
            return True
        except ClientError as err:
            if _code(err) == "ResourceNotFoundException":
                return False
            raise

    def tables(self) -> None:
        created: list[str] = []
        for name, spec in TABLES.items():
            if self.table_exists(name):
                self.line("dynamodb table", name, "exists")
                continue
            self.line("dynamodb table", name, self._created())
            if self.dry_run:
                continue
            attrs = [{"AttributeName": spec["pk"][0], "AttributeType": spec["pk"][1]}]
            keys = [{"AttributeName": spec["pk"][0], "KeyType": "HASH"}]
            if "sk" in spec:
                attrs.append({"AttributeName": spec["sk"][0], "AttributeType": spec["sk"][1]})
                keys.append({"AttributeName": spec["sk"][0], "KeyType": "RANGE"})
            self.ddb.create_table(
                TableName=name,
                AttributeDefinitions=attrs,
                KeySchema=keys,
                BillingMode="PAY_PER_REQUEST",
            )
            created.append(name)
        if created:
            waiter = self.ddb.get_waiter("table_exists")
            for name in created:
                waiter.wait(TableName=name, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
                self.line("dynamodb table", name, "ACTIVE")
        for name, spec in TABLES.items():
            if "ttl" in spec:
                self._ttl(name, spec["ttl"])

    def _ttl(self, table: str, attribute: str) -> None:
        label = f"{table}.{attribute}"
        if self.dry_run and not self.table_exists(table):
            self.line("dynamodb ttl", label, "would enable")
            return
        desc = self.ddb.describe_time_to_live(TableName=table)["TimeToLiveDescription"]
        status = desc.get("TimeToLiveStatus")
        if status in ("ENABLED", "ENABLING") and desc.get("AttributeName") == attribute:
            self.line("dynamodb ttl", label, "exists")
            return
        if self.dry_run:
            self.line("dynamodb ttl", label, "would enable")
            return
        self.ddb.update_time_to_live(
            TableName=table,
            TimeToLiveSpecification={"Enabled": True, "AttributeName": attribute},
        )
        self.line("dynamodb ttl", label, "enabled")

    # ---------------------------------------------------------------- 3. SQS
    def queue_url(self, name: str) -> str | None:
        try:
            return self.sqs.get_queue_url(QueueName=name)["QueueUrl"]
        except ClientError as err:
            if _code(err) in ("AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"):
                return None
            raise

    def queues(self) -> None:
        dlq_url = self.queue_url(DLQ_NAME)
        if dlq_url:
            self.line("sqs queue", DLQ_NAME, "exists")
        else:
            self.line("sqs queue", DLQ_NAME, self._created())
            if not self.dry_run:
                dlq_url = self.sqs.create_queue(
                    QueueName=DLQ_NAME, Attributes={"MessageRetentionPeriod": "1209600"}
                )["QueueUrl"]

        url = self.queue_url(QUEUE_NAME)
        if url:
            self.line("sqs queue", QUEUE_NAME, "exists")
        else:
            self.line("sqs queue", QUEUE_NAME, self._created())
            if not self.dry_run:
                dlq_arn = self.sqs.get_queue_attributes(
                    QueueUrl=dlq_url, AttributeNames=["QueueArn"]
                )["Attributes"]["QueueArn"]
                url = self.sqs.create_queue(
                    QueueName=QUEUE_NAME,
                    Attributes={
                        "VisibilityTimeout": "60",
                        "ReceiveMessageWaitTimeSeconds": "20",
                        "RedrivePolicy": json.dumps(
                            {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"}
                        ),
                    },
                )["QueueUrl"]
        self.values["QUEUE_URL"] = url or ""
        self.values["DLQ_URL"] = dlq_url or ""

    # ---------------------------------------------------------------- 4. SNS
    def topic_arn(self) -> str | None:
        for page in self.sns.get_paginator("list_topics").paginate():
            for topic in page["Topics"]:
                if topic["TopicArn"].split(":")[-1] == TOPIC_NAME:
                    return topic["TopicArn"]
        return None

    def topic(self, email: str) -> None:
        arn = self.topic_arn()
        if arn:
            self.line("sns topic", TOPIC_NAME, "exists")
        else:
            self.line("sns topic", TOPIC_NAME, self._created())
            if not self.dry_run:
                arn = self.sns.create_topic(Name=TOPIC_NAME)["TopicArn"]
        self.values["ALERT_TOPIC_ARN"] = arn or ""

        subscribed = False
        if arn:
            for page in self.sns.get_paginator("list_subscriptions_by_topic").paginate(
                TopicArn=arn
            ):
                for sub in page["Subscriptions"]:
                    if sub["Protocol"] == "email" and sub["Endpoint"].lower() == email.lower():
                        subscribed = True
        if subscribed:
            self.line("sns subscription", email, "exists")
            return
        self.line("sns subscription", email, self._created())
        if not self.dry_run:
            self.sns.subscribe(TopicArn=arn, Protocol="email", Endpoint=email)
            self.out("Open your inbox and click Confirm subscription")

    # ---------------------------------------------------------------- 5. IAM
    def policy_arn(self) -> str:
        return f"arn:{self.partition}:iam::{self.account}:policy/{POLICY_NAME}"

    def _iam_exists(self, fn: Callable[[], object]) -> bool:
        try:
            fn()
            return True
        except ClientError as err:
            if _code(err) == "NoSuchEntity":
                return False
            raise

    def iam_resources(self) -> None:
        arn = self.policy_arn()
        if self._iam_exists(lambda: self.iam.get_policy(PolicyArn=arn)):
            self.line("iam policy", POLICY_NAME, "exists")
        else:
            self.line("iam policy", POLICY_NAME, self._created())
            if not self.dry_run:
                self.iam.create_policy(
                    PolicyName=POLICY_NAME,
                    PolicyDocument=json.dumps(build_policy(self.account, self.region, self.partition)),
                    Description="txn-ledger app: least privilege",
                )

        if self._iam_exists(lambda: self.iam.get_role(RoleName=ROLE_NAME)):
            self.line("iam role", ROLE_NAME, "exists")
        else:
            self.line("iam role", ROLE_NAME, self._created())
            if not self.dry_run:
                self.iam.create_role(
                    RoleName=ROLE_NAME,
                    AssumeRolePolicyDocument=json.dumps(TRUST_POLICY),
                    Description="txn-ledger worker on EC2",
                )

        attached = False
        if not self.dry_run or self._iam_exists(lambda: self.iam.get_role(RoleName=ROLE_NAME)):
            pols = self.iam.list_attached_role_policies(RoleName=ROLE_NAME)["AttachedPolicies"]
            attached = any(p["PolicyArn"] == arn for p in pols)
        if attached:
            self.line("iam attachment", f"{ROLE_NAME}->{POLICY_NAME}", "exists")
        else:
            self.line("iam attachment", f"{ROLE_NAME}->{POLICY_NAME}", self._created())
            if not self.dry_run:
                self._retry(lambda: self.iam.attach_role_policy(RoleName=ROLE_NAME, PolicyArn=arn))

        profile = None
        try:
            profile = self.iam.get_instance_profile(InstanceProfileName=PROFILE_NAME)[
                "InstanceProfile"
            ]
            self.line("instance profile", PROFILE_NAME, "exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            self.line("instance profile", PROFILE_NAME, self._created())
            if not self.dry_run:
                profile = self.iam.create_instance_profile(InstanceProfileName=PROFILE_NAME)[
                    "InstanceProfile"
                ]
        if profile is not None:
            if any(r["RoleName"] == ROLE_NAME for r in profile.get("Roles", [])):
                self.line("profile role", f"{PROFILE_NAME}<-{ROLE_NAME}", "exists")
            else:
                self.line("profile role", f"{PROFILE_NAME}<-{ROLE_NAME}", self._created())
                if not self.dry_run:
                    self._retry(
                        lambda: self.iam.add_role_to_instance_profile(
                            InstanceProfileName=PROFILE_NAME, RoleName=ROLE_NAME
                        )
                    )

    def _retry(self, fn: Callable[[], object], attempts: int = 8, delay: float = 5.0):
        """IAM is eventually consistent: retry briefly on propagation errors."""
        for i in range(attempts):
            try:
                return fn()
            except ClientError as err:
                retryable = _code(err) in (
                    "NoSuchEntity",
                    "InvalidParameterValue",
                    "MalformedPolicyDocument",
                )
                if not retryable or i == attempts - 1:
                    raise
                self.out(f"  waiting for IAM propagation ({_code(err)}), retry {i + 1}")
                self.sleep(delay)
        return None

    # ---------------------------------------------------------------- 6. EC2
    def find_ubuntu_ami(self) -> str:
        images = self.ec2.describe_images(
            Owners=[UBUNTU_OWNER],
            Filters=[
                {"Name": "name", "Values": [UBUNTU_NAME]},
                {"Name": "architecture", "Values": ["x86_64"]},
                {"Name": "state", "Values": ["available"]},
            ],
        )["Images"]
        if not images:
            raise ProvisionError("No Ubuntu 24.04 amd64 AMI found in this Region.")
        return max(images, key=lambda i: i["CreationDate"])["ImageId"]

    def default_vpc(self) -> str:
        vpcs = self.ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"]
        if not vpcs:
            raise ProvisionError("This Region has no default VPC. Create one or use --no-ec2.")
        return vpcs[0]["VpcId"]

    def instance_connect_prefix_list(self) -> str | None:
        name = f"com.amazonaws.{self.region}.ec2-instance-connect"
        lists = self.ec2.describe_managed_prefix_lists(
            Filters=[{"Name": "prefix-list-name", "Values": [name]}]
        )["PrefixLists"]
        return lists[0]["PrefixListId"] if lists else None

    def security_group(self, vpc_id: str) -> str | None:
        groups = self.ec2.describe_security_groups(
            Filters=[
                {"Name": "group-name", "Values": [SG_NAME]},
                {"Name": "vpc-id", "Values": [vpc_id]},
            ]
        )["SecurityGroups"]
        if groups:
            self.line("security group", SG_NAME, "exists")
            return groups[0]["GroupId"]
        self.line("security group", SG_NAME, self._created())
        prefix = self.instance_connect_prefix_list()
        if prefix is None:
            self.out(
                "WARNING: EC2 Instance Connect prefix list not found in this Region; "
                "no inbound rule added (no SSH)."
            )
        if self.dry_run:
            return None
        sg_id = self.ec2.create_security_group(
            GroupName=SG_NAME, Description="txn-ledger worker", VpcId=vpc_id
        )["GroupId"]
        if prefix:
            self.ec2.authorize_security_group_ingress(
                GroupId=sg_id,
                IpPermissions=[
                    {
                        "IpProtocol": "tcp",
                        "FromPort": 22,
                        "ToPort": 22,
                        "PrefixListIds": [
                            {"PrefixListId": prefix, "Description": "EC2 Instance Connect"}
                        ],
                    }
                ],
            )
            self.line("sg ingress", f"{SG_NAME} tcp/22", f"from {prefix}")
        return sg_id

    def find_instance(self) -> dict | None:
        reservations = self.ec2.describe_instances(
            Filters=[
                {"Name": "tag:Name", "Values": [INSTANCE_NAME]},
                {"Name": "instance-state-name", "Values": LIVE_INSTANCE_STATES},
            ]
        )["Reservations"]
        for res in reservations:
            for inst in res["Instances"]:
                return inst
        return None

    def instance(self) -> None:
        vpc_id = self.default_vpc()
        sg_id = self.security_group(vpc_id)
        existing = self.find_instance()
        if existing:
            self.line("ec2 instance", INSTANCE_NAME, "exists")
            self._print_instance(existing)
            return
        ami = self.find_ubuntu_ami()
        self.line("ec2 instance", INSTANCE_NAME, f"{self._created()} ({ami}, {INSTANCE_TYPE})")
        if self.dry_run:
            return

        def run() -> dict:
            return self.ec2.run_instances(
                ImageId=ami,
                InstanceType=INSTANCE_TYPE,
                MinCount=1,
                MaxCount=1,
                SecurityGroupIds=[sg_id],
                IamInstanceProfile={"Name": PROFILE_NAME},
                UserData=USER_DATA,
                BlockDeviceMappings=[
                    {
                        "DeviceName": "/dev/sda1",
                        "Ebs": {"VolumeSize": 20, "VolumeType": "gp3", "DeleteOnTermination": True},
                    }
                ],
                TagSpecifications=[
                    {"ResourceType": "instance", "Tags": [{"Key": "Name", "Value": INSTANCE_NAME}]}
                ],
            )["Instances"][0]

        inst = self._retry(run, attempts=10)
        waiter = self.ec2.get_waiter("instance_running")
        waiter.wait(InstanceIds=[inst["InstanceId"]], WaiterConfig={"Delay": 5, "MaxAttempts": 60})
        inst = self.ec2.describe_instances(InstanceIds=[inst["InstanceId"]])["Reservations"][0][
            "Instances"
        ][0]
        self._print_instance(inst)

    def _print_instance(self, inst: dict) -> None:
        ip = inst.get("PublicIpAddress", "(none yet)")
        self.out(f"  instance id: {inst['InstanceId']}  public ip: {ip}")

    # ---------------------------------------------------------------- 7. output
    def env_text(self) -> str:
        lines = [f"AWS_REGION={self.region}"]
        env_names = {
            "TxnAccounts": "TABLE_ACCOUNTS",
            "TxnTransactions": "TABLE_TRANSACTIONS",
            "TxnIdempotency": "TABLE_IDEMPOTENCY",
            "TxnEvents": "TABLE_EVENTS",
            "TxnRejections": "TABLE_REJECTIONS",
        }
        for table, env in env_names.items():
            lines.append(f"{env}={table}")
        for key in ("QUEUE_URL", "DLQ_URL", "ALERT_TOPIC_ARN"):
            lines.append(f"{key}={self.values.get(key, '')}")
        return "\n".join(lines) + "\n"

    def write_output(self, path: Path) -> None:
        text = self.env_text()
        self.out("\n# ---- values for your .env ----")
        self.out(text.rstrip())
        if self.dry_run:
            self.out(f"(dry run: {path} not written)")
            return
        path.write_text(text, encoding="utf-8")
        self.out(f"saved to {path}")

    # ---------------------------------------------------------------- run all
    def provision(self, email: str, with_ec2: bool, output: Path) -> None:
        if self.dry_run:
            self.out("DRY RUN: nothing will be created.")
        self.identity()
        self.tables()
        self.queues()
        self.topic(email)
        self.iam_resources()
        if with_ec2:
            self.instance()
        else:
            self.line("ec2 instance", INSTANCE_NAME, "skipped (--no-ec2)")
        self.write_output(output)

    # ---------------------------------------------------------------- delete
    def delete(self, confirm: Callable[[str], str] = input) -> bool:
        self.identity()
        typed = confirm(f"Type the account id {self.account} to delete all txn-ledger resources: ")
        if typed.strip() != self.account:
            self.out("Account id did not match. Nothing deleted.")
            return False

        inst = self.find_instance()
        if inst:
            self.ec2.terminate_instances(InstanceIds=[inst["InstanceId"]])
            self.ec2.get_waiter("instance_terminated").wait(
                InstanceIds=[inst["InstanceId"]], WaiterConfig={"Delay": 5, "MaxAttempts": 60}
            )
            self.line("ec2 instance", INSTANCE_NAME, "deleted")
        vpcs = self.ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"]
        if vpcs:
            groups = self.ec2.describe_security_groups(
                Filters=[
                    {"Name": "group-name", "Values": [SG_NAME]},
                    {"Name": "vpc-id", "Values": [vpcs[0]["VpcId"]]},
                ]
            )["SecurityGroups"]
            for g in groups:
                self.ec2.delete_security_group(GroupId=g["GroupId"])
                self.line("security group", SG_NAME, "deleted")

        try:
            prof = self.iam.get_instance_profile(InstanceProfileName=PROFILE_NAME)["InstanceProfile"]
            for r in prof.get("Roles", []):
                self.iam.remove_role_from_instance_profile(
                    InstanceProfileName=PROFILE_NAME, RoleName=r["RoleName"]
                )
            self.iam.delete_instance_profile(InstanceProfileName=PROFILE_NAME)
            self.line("instance profile", PROFILE_NAME, "deleted")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
        arn = self.policy_arn()
        try:
            self.iam.detach_role_policy(RoleName=ROLE_NAME, PolicyArn=arn)
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
        try:
            self.iam.delete_role(RoleName=ROLE_NAME)
            self.line("iam role", ROLE_NAME, "deleted")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
        try:
            for v in self.iam.list_policy_versions(PolicyArn=arn)["Versions"]:
                if not v["IsDefaultVersion"]:
                    self.iam.delete_policy_version(PolicyArn=arn, VersionId=v["VersionId"])
            self.iam.delete_policy(PolicyArn=arn)
            self.line("iam policy", POLICY_NAME, "deleted")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise

        topic = self.topic_arn()
        if topic:
            self.sns.delete_topic(TopicArn=topic)
            self.line("sns topic", TOPIC_NAME, "deleted")
        for name in (QUEUE_NAME, DLQ_NAME):
            url = self.queue_url(name)
            if url:
                self.sqs.delete_queue(QueueUrl=url)
                self.line("sqs queue", name, "deleted")
        for name in TABLES:
            if self.table_exists(name):
                self.ddb.delete_table(TableName=name)
                self.line("dynamodb table", name, "deleted")
        return True


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Provision txn-ledger AWS resources (boto3).")
    p.add_argument("--email", help="email address for anomaly alerts (required unless --delete)")
    p.add_argument("--region", help="AWS Region (default: AWS_REGION / boto3 session)")
    p.add_argument("--no-ec2", action="store_true", help="skip the EC2 security group and instance")
    p.add_argument("--dry-run", action="store_true", help="print the plan; create nothing")
    p.add_argument("--delete", action="store_true", help="remove everything this script made")
    p.add_argument("--output", default=OUTPUT_FILE, help=argparse.SUPPRESS)
    args = p.parse_args(argv)
    if not args.delete and not args.email:
        p.error("--email is required")
    return args


def main(
    argv: list[str] | None = None,
    session: boto3.session.Session | None = None,
    confirm: Callable[[str], str] = input,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    args = parse_args(argv)
    try:
        region = resolve_region(args.region)
        prov = Provisioner(session or boto3.session.Session(), region, dry_run=args.dry_run, sleep=sleep)
        if args.delete:
            return 0 if prov.delete(confirm) else 1
        prov.provision(args.email, with_ec2=not args.no_ec2, output=Path(args.output))
        return 0
    except ProvisionError as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
