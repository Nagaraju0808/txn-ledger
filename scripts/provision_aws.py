"""Create (or delete) every AWS resource txn-ledger needs, with boto3 only.

This is a backup for people who do not have the AWS MCP connector.
It is idempotent: if a resource already exists it is reused and the script
prints "exists". It never makes a second copy.

Examples:
    python scripts/provision_aws.py --email you@example.com --dry-run
    python scripts/provision_aws.py --email you@example.com --region ap-southeast-2
    python scripts/provision_aws.py --email you@example.com --no-ec2
    python scripts/provision_aws.py --email you@example.com --delete
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

TABLES: dict[str, list[tuple[str, str, str]]] = {
    "TxnAccounts": [("account_id", "S", "HASH")],
    "TxnTransactions": [("transaction_id", "S", "HASH")],
    "TxnIdempotency": [("idempotency_key", "S", "HASH")],
    "TxnEvents": [("transaction_id", "S", "HASH"), ("event_seq", "N", "RANGE")],
    "TxnRejections": [("submission_id", "S", "HASH")],
    "TxnSubmissions": [("submission_id", "S", "HASH")],
}
TABLE_ENV = {
    "TxnAccounts": "TABLE_ACCOUNTS",
    "TxnTransactions": "TABLE_TRANSACTIONS",
    "TxnIdempotency": "TABLE_IDEMPOTENCY",
    "TxnEvents": "TABLE_EVENTS",
    "TxnRejections": "TABLE_REJECTIONS",
    "TxnSubmissions": "TABLE_SUBMISSIONS",
}
TTL_ATTRIBUTE = "expires_at"
# Tables whose rows expire by themselves (DynamoDB TTL on expires_at).
TTL_TABLES = ("TxnIdempotency", "TxnSubmissions")
QUEUE_NAME = "txn-submissions"
DLQ_NAME = "txn-submissions-dlq"
TOPIC_NAME = "txn-anomaly-alerts"
POLICY_NAME = "TxnLedgerAppPolicy"
ROLE_NAME = "TxnLedgerEC2Role"
PROFILE_NAME = ROLE_NAME
SG_NAME = "txn-ledger-sg"
INSTANCE_NAME = "txn-ledger-dev"
INSTANCE_TYPE = "t3.micro"
UBUNTU_OWNER = "099720109477"
UBUNTU_NAME = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
USER_DATA = (
    "#!/bin/bash\nset -e\napt-get update -y\napt-get install -y git python3-pip python3-venv\n"
)
OUTPUT_FILE = "provision_output.env"


def say(kind: str, name: str, status: str) -> None:
    print(f"{kind:<10} {name:<28} {status}")


def resolve_region(cli_region: str | None) -> str | None:
    return (
        cli_region
        or os.environ.get("AWS_REGION")
        or os.environ.get("AWS_DEFAULT_REGION")
        or boto3.session.Session().region_name
    )


def app_policy_document(account_id: str, region: str) -> dict:
    """Least-privilege policy for the app running on EC2."""
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DynamoDBTxnTables",
                "Effect": "Allow",
                "Action": [
                    "dynamodb:GetItem",
                    "dynamodb:PutItem",
                    "dynamodb:UpdateItem",
                    "dynamodb:DeleteItem",
                    "dynamodb:Query",
                    "dynamodb:Scan",
                    "dynamodb:BatchGetItem",
                    "dynamodb:BatchWriteItem",
                    "dynamodb:ConditionCheckItem",
                    "dynamodb:DescribeTable",
                    "dynamodb:DescribeTimeToLive",
                ],
                "Resource": [f"arn:aws:dynamodb:{region}:{account_id}:table/Txn*"],
            },
            {
                "Sid": "SQSTxnQueues",
                "Effect": "Allow",
                "Action": [
                    "sqs:SendMessage",
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:ChangeMessageVisibility",
                    "sqs:GetQueueAttributes",
                    "sqs:GetQueueUrl",
                ],
                "Resource": [f"arn:aws:sqs:{region}:{account_id}:{QUEUE_NAME}*"],
            },
            {
                "Sid": "SNSAlerts",
                "Effect": "Allow",
                "Action": ["sns:Publish", "sns:GetTopicAttributes"],
                "Resource": [f"arn:aws:sns:{region}:{account_id}:{TOPIC_NAME}"],
            },
            {
                "Sid": "WhoAmI",
                "Effect": "Allow",
                "Action": ["sts:GetCallerIdentity"],
                "Resource": "*",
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


def _code(err: ClientError) -> str:
    return err.response.get("Error", {}).get("Code", "")


class Provisioner:
    def __init__(self, session: boto3.session.Session, region: str, sleep=time.sleep):
        self.region = region
        self.sleep = sleep
        self.sts = session.client("sts", region_name=region)
        self.ddb = session.client("dynamodb", region_name=region)
        self.sqs = session.client("sqs", region_name=region)
        self.sns = session.client("sns", region_name=region)
        self.iam = session.client("iam", region_name=region)
        self.ec2 = session.client("ec2", region_name=region)
        self.account_id = ""
        self.values: dict[str, str] = {}

    # ---------- 1. identity ----------
    def identity(self) -> str:
        self.account_id = self.sts.get_caller_identity()["Account"]
        say("STS", "account", f"{self.account_id} region {self.region}")
        return self.account_id

    # ---------- plan ----------
    def print_plan(self, email: str, with_ec2: bool) -> None:
        print("Plan (dry run, nothing is created):")
        for name, keys in TABLES.items():
            key_txt = ", ".join(f"{k} {t} {kt}" for k, t, kt in keys)
            say("DynamoDB", name, f"PAY_PER_REQUEST ({key_txt})")
        for name in TTL_TABLES:
            say("DynamoDB", f"{name} TTL", TTL_ATTRIBUTE)
        say("SQS", DLQ_NAME, "MessageRetentionPeriod 1209600")
        say("SQS", QUEUE_NAME, "Visibility 60, Wait 20, DLQ maxReceiveCount 3")
        say("SNS", TOPIC_NAME, f"email subscription {email}")
        say("IAM", POLICY_NAME, "least privilege")
        say("IAM", ROLE_NAME, "trusted by ec2.amazonaws.com + instance profile")
        if with_ec2:
            say("EC2", SG_NAME, "SSH only from ec2-instance-connect prefix list")
            say("EC2", INSTANCE_NAME, f"{INSTANCE_TYPE}, Ubuntu 24.04, 20 GiB gp3")
        else:
            say("EC2", "-", "skipped (--no-ec2)")

    # ---------- 2. DynamoDB ----------
    def tables(self) -> None:
        existing = set()
        for page in self.ddb.get_paginator("list_tables").paginate():
            existing.update(page["TableNames"])
        for name, keys in TABLES.items():
            if name in existing:
                say("DynamoDB", name, "exists")
            else:
                self.ddb.create_table(
                    TableName=name,
                    BillingMode="PAY_PER_REQUEST",
                    AttributeDefinitions=[
                        {"AttributeName": k, "AttributeType": t} for k, t, _ in keys
                    ],
                    KeySchema=[{"AttributeName": k, "KeyType": kt} for k, _, kt in keys],
                )
                say("DynamoDB", name, "created")
        waiter = self.ddb.get_waiter("table_exists")
        for name in TABLES:
            waiter.wait(TableName=name, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
        for name in TTL_TABLES:
            ttl = self.ddb.describe_time_to_live(TableName=name)["TimeToLiveDescription"]
            if ttl.get("TimeToLiveStatus") in ("ENABLED", "ENABLING"):
                say("DynamoDB", f"{name} TTL", "exists")
            else:
                self.ddb.update_time_to_live(
                    TableName=name,
                    TimeToLiveSpecification={"Enabled": True, "AttributeName": TTL_ATTRIBUTE},
                )
                say("DynamoDB", f"{name} TTL", f"enabled on {TTL_ATTRIBUTE}")
        for name, env in TABLE_ENV.items():
            self.values[env] = name

    # ---------- 3. SQS ----------
    def _queue_url(self, name: str) -> str | None:
        try:
            return self.sqs.get_queue_url(QueueName=name)["QueueUrl"]
        except ClientError as err:
            if "NonExistentQueue" in _code(err) or "QueueDoesNotExist" in _code(err):
                return None
            raise

    def queues(self) -> None:
        dlq_url = self._queue_url(DLQ_NAME)
        if dlq_url:
            say("SQS", DLQ_NAME, "exists")
        else:
            dlq_url = self.sqs.create_queue(
                QueueName=DLQ_NAME, Attributes={"MessageRetentionPeriod": "1209600"}
            )["QueueUrl"]
            say("SQS", DLQ_NAME, "created")
        dlq_arn = self.sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]
        url = self._queue_url(QUEUE_NAME)
        if url:
            say("SQS", QUEUE_NAME, "exists")
        else:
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
            say("SQS", QUEUE_NAME, "created")
        self.values["QUEUE_URL"] = url
        self.values["DLQ_URL"] = dlq_url

    # ---------- 4. SNS ----------
    def _find_topic(self) -> str | None:
        for page in self.sns.get_paginator("list_topics").paginate():
            for topic in page["Topics"]:
                if topic["TopicArn"].split(":")[-1] == TOPIC_NAME:
                    return topic["TopicArn"]
        return None

    def topic(self, email: str) -> None:
        arn = self._find_topic()
        if arn:
            say("SNS", TOPIC_NAME, "exists")
        else:
            arn = self.sns.create_topic(Name=TOPIC_NAME)["TopicArn"]
            say("SNS", TOPIC_NAME, "created")
        subs = self.sns.list_subscriptions_by_topic(TopicArn=arn)["Subscriptions"]
        if any(s["Protocol"] == "email" and s["Endpoint"] == email for s in subs):
            say("SNS", "email subscription", "exists")
        else:
            self.sns.subscribe(TopicArn=arn, Protocol="email", Endpoint=email)
            say("SNS", "email subscription", "created")
            print("Open your inbox and click Confirm subscription")
        self.values["ALERT_TOPIC_ARN"] = arn

    # ---------- 5. IAM ----------
    @property
    def policy_arn(self) -> str:
        return f"arn:aws:iam::{self.account_id}:policy/{POLICY_NAME}"

    def iam_setup(self) -> None:
        try:
            self.iam.get_policy(PolicyArn=self.policy_arn)
            say("IAM", POLICY_NAME, "exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            self.iam.create_policy(
                PolicyName=POLICY_NAME,
                PolicyDocument=json.dumps(app_policy_document(self.account_id, self.region)),
                Description="Least-privilege access for the txn-ledger app",
            )
            say("IAM", POLICY_NAME, "created")
        try:
            self.iam.get_role(RoleName=ROLE_NAME)
            say("IAM", ROLE_NAME, "exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            self.iam.create_role(
                RoleName=ROLE_NAME, AssumeRolePolicyDocument=json.dumps(TRUST_POLICY)
            )
            say("IAM", ROLE_NAME, "created")
        attached = self.iam.list_attached_role_policies(RoleName=ROLE_NAME)["AttachedPolicies"]
        if any(p["PolicyArn"] == self.policy_arn for p in attached):
            say("IAM", "policy attachment", "exists")
        else:
            self.iam.attach_role_policy(RoleName=ROLE_NAME, PolicyArn=self.policy_arn)
            say("IAM", "policy attachment", "created")
        try:
            profile = self.iam.get_instance_profile(InstanceProfileName=PROFILE_NAME)[
                "InstanceProfile"
            ]
            say("IAM", f"profile {PROFILE_NAME}", "exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            profile = self.iam.create_instance_profile(InstanceProfileName=PROFILE_NAME)[
                "InstanceProfile"
            ]
            say("IAM", f"profile {PROFILE_NAME}", "created")
        if any(r["RoleName"] == ROLE_NAME for r in profile.get("Roles", [])):
            say("IAM", "role in profile", "exists")
        else:
            self.iam.add_role_to_instance_profile(
                InstanceProfileName=PROFILE_NAME, RoleName=ROLE_NAME
            )
            say("IAM", "role in profile", "created")

    # ---------- 6. EC2 ----------
    def find_ubuntu_ami(self) -> str:
        images = self.ec2.describe_images(
            Owners=[UBUNTU_OWNER],
            Filters=[
                {"Name": "name", "Values": [UBUNTU_NAME]},
                {"Name": "state", "Values": ["available"]},
                {"Name": "architecture", "Values": ["x86_64"]},
            ],
        )["Images"]
        if not images:
            raise SystemExit("No Ubuntu 24.04 amd64 AMI found in this Region.")
        return max(images, key=lambda i: i["CreationDate"])["ImageId"]

    def _instance_connect_prefix_list(self) -> str | None:
        name = f"com.amazonaws.{self.region}.ec2-instance-connect"
        lists = self.ec2.describe_managed_prefix_lists(
            Filters=[{"Name": "prefix-list-name", "Values": [name]}]
        )["PrefixLists"]
        return lists[0]["PrefixListId"] if lists else None

    def _find_instance(self) -> dict | None:
        res = self.ec2.describe_instances(
            Filters=[
                {"Name": "tag:Name", "Values": [INSTANCE_NAME]},
                {
                    "Name": "instance-state-name",
                    "Values": ["pending", "running", "stopping", "stopped"],
                },
            ]
        )["Reservations"]
        instances = [i for r in res for i in r["Instances"]]
        return instances[0] if instances else None

    def _find_sg(self, vpc_id: str) -> str | None:
        groups = self.ec2.describe_security_groups(
            Filters=[
                {"Name": "group-name", "Values": [SG_NAME]},
                {"Name": "vpc-id", "Values": [vpc_id]},
            ]
        )["SecurityGroups"]
        return groups[0]["GroupId"] if groups else None

    def _default_vpc(self) -> str:
        vpcs = self.ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"]
        if not vpcs:
            raise SystemExit("No default VPC in this Region.")
        return vpcs[0]["VpcId"]

    def ec2_setup(self) -> None:
        vpc_id = self._default_vpc()
        sg_id = self._find_sg(vpc_id)
        if sg_id:
            say("EC2", SG_NAME, f"exists {sg_id}")
        else:
            sg_id = self.ec2.create_security_group(
                GroupName=SG_NAME,
                Description="txn-ledger dev: SSH only via EC2 Instance Connect",
                VpcId=vpc_id,
            )["GroupId"]
            say("EC2", SG_NAME, f"created {sg_id}")
        pl_id = self._instance_connect_prefix_list()
        if not pl_id:
            print("WARNING: no ec2-instance-connect prefix list here; no inbound rule added.")
        else:
            perms = self.ec2.describe_security_groups(GroupIds=[sg_id])["SecurityGroups"][0][
                "IpPermissions"
            ]
            has_rule = any(
                p.get("FromPort") == 22
                and any(x.get("PrefixListId") == pl_id for x in p.get("PrefixListIds", []))
                for p in perms
            )
            if has_rule:
                say("EC2", "SSH rule", "exists")
            else:
                self.ec2.authorize_security_group_ingress(
                    GroupId=sg_id,
                    IpPermissions=[
                        {
                            "IpProtocol": "tcp",
                            "FromPort": 22,
                            "ToPort": 22,
                            "PrefixListIds": [
                                {"PrefixListId": pl_id, "Description": "EC2 Instance Connect"}
                            ],
                        }
                    ],
                )
                say("EC2", "SSH rule", f"created from {pl_id}")

        inst = self._find_instance()
        if inst:
            instance_id = inst["InstanceId"]
            say("EC2", INSTANCE_NAME, f"exists {instance_id}")
        else:
            ami = self.find_ubuntu_ami()
            instance_id = self._run_instance(ami, sg_id)
            say("EC2", INSTANCE_NAME, f"created {instance_id} ({ami})")
        self.ec2.get_waiter("instance_running").wait(
            InstanceIds=[instance_id], WaiterConfig={"Delay": 5, "MaxAttempts": 60}
        )
        inst = self.ec2.describe_instances(InstanceIds=[instance_id])["Reservations"][0][
            "Instances"
        ][0]
        say("EC2", "instance id", instance_id)
        say("EC2", "public ip", inst.get("PublicIpAddress") or "(none)")

    def _run_instance(self, ami: str, sg_id: str) -> str:
        params = {
            "ImageId": ami,
            "InstanceType": INSTANCE_TYPE,
            "MinCount": 1,
            "MaxCount": 1,
            "SecurityGroupIds": [sg_id],
            "IamInstanceProfile": {"Name": PROFILE_NAME},
            "BlockDeviceMappings": [
                {
                    "DeviceName": "/dev/sda1",
                    "Ebs": {"VolumeSize": 20, "VolumeType": "gp3", "DeleteOnTermination": True},
                }
            ],
            "UserData": base64.b64encode(USER_DATA.encode()).decode(),
            "MetadataOptions": {"HttpTokens": "required"},
            "TagSpecifications": [
                {"ResourceType": "instance", "Tags": [{"Key": "Name", "Value": INSTANCE_NAME}]}
            ],
        }
        # A new instance profile can take a few seconds to become usable (IAM propagation).
        for attempt in range(8):
            try:
                return self.ec2.run_instances(**params)["Instances"][0]["InstanceId"]
            except ClientError as err:
                msg = str(err)
                if attempt < 7 and ("Instance Profile" in msg or "iamInstanceProfile" in msg):
                    self.sleep(5)
                    continue
                raise
        raise RuntimeError("unreachable")

    # ---------- 7. output ----------
    def write_output(self, path: str = OUTPUT_FILE) -> str:
        lines = [f"AWS_REGION={self.region}"]
        for env in TABLE_ENV.values():
            lines.append(f"{env}={self.values.get(env, '')}")
        for env in ("QUEUE_URL", "DLQ_URL", "ALERT_TOPIC_ARN"):
            lines.append(f"{env}={self.values.get(env, '')}")
        text = "\n".join(lines) + "\n"
        print("\n# .env values")
        print(text, end="")
        Path(path).write_text(text)
        print(f"Saved to {path} (git-ignored; do not commit it)")
        return text

    # ---------- delete ----------
    def delete_all(self) -> None:
        inst = self._find_instance()
        if inst:
            self.ec2.terminate_instances(InstanceIds=[inst["InstanceId"]])
            self.ec2.get_waiter("instance_terminated").wait(
                InstanceIds=[inst["InstanceId"]], WaiterConfig={"Delay": 5, "MaxAttempts": 60}
            )
            say("EC2", INSTANCE_NAME, "deleted")
        vpcs = self.ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"]
        if vpcs:
            sg_id = self._find_sg(vpcs[0]["VpcId"])
            if sg_id:
                self.ec2.delete_security_group(GroupId=sg_id)
                say("EC2", SG_NAME, "deleted")
        self._ignore_missing(
            lambda: self.iam.remove_role_from_instance_profile(
                InstanceProfileName=PROFILE_NAME, RoleName=ROLE_NAME
            )
        )
        if self._ignore_missing(
            lambda: self.iam.delete_instance_profile(InstanceProfileName=PROFILE_NAME)
        ):
            say("IAM", f"profile {PROFILE_NAME}", "deleted")
        self._ignore_missing(
            lambda: self.iam.detach_role_policy(RoleName=ROLE_NAME, PolicyArn=self.policy_arn)
        )
        if self._ignore_missing(lambda: self.iam.delete_role(RoleName=ROLE_NAME)):
            say("IAM", ROLE_NAME, "deleted")
        if self._ignore_missing(lambda: self.iam.delete_policy(PolicyArn=self.policy_arn)):
            say("IAM", POLICY_NAME, "deleted")
        arn = self._find_topic()
        if arn:
            self.sns.delete_topic(TopicArn=arn)
            say("SNS", TOPIC_NAME, "deleted")
        for name in (QUEUE_NAME, DLQ_NAME):
            url = self._queue_url(name)
            if url:
                self.sqs.delete_queue(QueueUrl=url)
                say("SQS", name, "deleted")
        for name in TABLES:
            if self._ignore_missing(lambda n=name: self.ddb.delete_table(TableName=n)):
                say("DynamoDB", name, "deleted")

    @staticmethod
    def _ignore_missing(fn) -> bool:
        try:
            fn()
            return True
        except ClientError as err:
            if _code(err) in ("NoSuchEntity", "ResourceNotFoundException"):
                return False
            raise


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Provision txn-ledger AWS resources (boto3).")
    p.add_argument("--email", required=True, help="email address for SNS alerts")
    p.add_argument("--region", help="AWS Region (else AWS_REGION / AWS_DEFAULT_REGION)")
    p.add_argument("--no-ec2", action="store_true", help="skip the EC2 part")
    p.add_argument("--dry-run", action="store_true", help="print the plan only")
    p.add_argument("--delete", action="store_true", help="delete everything this script made")
    return p.parse_args(argv)


def main(argv: list[str] | None = None, input_fn=input, session=None) -> int:
    args = parse_args(argv)
    region = resolve_region(args.region)
    if not region:
        print("No AWS Region set. Use --region or set AWS_REGION.", file=sys.stderr)
        return 2
    prov = Provisioner(session or boto3.session.Session(), region)
    prov.identity()
    if args.dry_run:
        prov.print_plan(args.email, with_ec2=not args.no_ec2)
        return 0
    if args.delete:
        typed = input_fn(f"Type the account id {prov.account_id} to delete everything: ")
        if typed.strip() != prov.account_id:
            print("Account id did not match. Nothing deleted.")
            return 1
        prov.delete_all()
        return 0
    prov.tables()
    prov.queues()
    prov.topic(args.email)
    prov.iam_setup()
    if args.no_ec2:
        say("EC2", "-", "skipped (--no-ec2)")
    else:
        prov.ec2_setup()
    prov.write_output()
    return 0


if __name__ == "__main__":
    sys.exit(main())
