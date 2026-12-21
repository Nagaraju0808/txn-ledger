"""Deploy (or update) the txn-ledger web app as an AWS Lambda function with a Function URL.

Idempotent: existing resources are reused and updated, never duplicated.

    python scripts/deploy_dashboard.py --region ap-southeast-2
    python scripts/deploy_dashboard.py --region ap-southeast-2 --new-password
    python scripts/deploy_dashboard.py --region ap-southeast-2 --delete

On the first run (or with --new-password) a random password is generated and printed
ONCE. Only its sha256 is stored in the function's settings. The user name is "admin".
QUEUE_URL and DLQ_URL are read from .env (config/settings.py) and passed to the function.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import secrets
import sys
import time
import zipfile
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parent.parent
FUNCTION_NAME = "txn-ledger-dashboard"
ROLE_NAME = "TxnLedgerDashboardRole"
POLICY_NAME = "TxnLedgerDashboardPolicy"
RUNTIME = "python3.12"
HANDLER = "dashboard.app.handler"
PACKAGE_FILES = (
    "dashboard/__init__.py",
    "dashboard/app.py",
    "dashboard/ui.py",
    "config/__init__.py",
    "config/settings.py",
    "ledger/__init__.py",
    "ledger/codes.py",
    "ledger/demo.py",
    "ledger/models.py",
    "ledger/repository.py",
    "ledger/state_machine.py",
    "scripts/__init__.py",
    "scripts/report.py",
    "simulator/__init__.py",
    "simulator/producer.py",
)
LAMBDA_TRUST = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "lambda.amazonaws.com"},
            "Action": "sts:AssumeRole",
        }
    ],
}


def build_zip(root: Path = ROOT) -> bytes:
    """The deployment package: only the modules the dashboard imports (boto3 is built in)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for rel in PACKAGE_FILES:
            info = zipfile.ZipInfo(rel, date_time=(2026, 1, 1, 0, 0, 0))  # reproducible zip
            info.external_attr = 0o644 << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            zf.writestr(info, (root / rel).read_bytes())
    return buf.getvalue()


def dashboard_policy(account_id: str, region: str) -> dict:
    """Read the Txn* tables and queue sizes, send to txn-submissions, write its own logs.

    The app never writes to a ledger table: it may only put messages on the main queue
    (not the dead-letter queue), like any other client.
    """
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ReadLedgerTables",
                "Effect": "Allow",
                "Action": [
                    "dynamodb:Scan",
                    "dynamodb:Query",
                    "dynamodb:GetItem",
                    "dynamodb:BatchGetItem",
                ],
                "Resource": [f"arn:aws:dynamodb:{region}:{account_id}:table/Txn*"],
            },
            {
                "Sid": "ReadQueueDepth",
                "Effect": "Allow",
                "Action": ["sqs:GetQueueAttributes"],
                "Resource": [f"arn:aws:sqs:{region}:{account_id}:txn-submissions*"],
            },
            {
                "Sid": "SendSubmissions",
                "Effect": "Allow",
                "Action": ["sqs:SendMessage"],
                "Resource": [f"arn:aws:sqs:{region}:{account_id}:txn-submissions"],
            },
            {
                "Sid": "OwnLogs",
                "Effect": "Allow",
                "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
                "Resource": [
                    f"arn:aws:logs:{region}:{account_id}:log-group:/aws/lambda/{FUNCTION_NAME}",
                    f"arn:aws:logs:{region}:{account_id}:log-group:/aws/lambda/{FUNCTION_NAME}:*",
                ],
            },
        ],
    }


def password_hash(password: str) -> str:
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


def _code(err: ClientError) -> str:
    return err.response.get("Error", {}).get("Code", "")


class DashboardDeployer:
    def __init__(self, session, region: str, sleep=time.sleep):
        self.region = region
        self.sleep = sleep
        self.iam = session.client("iam", region_name=region)
        self.lam = session.client("lambda", region_name=region)
        self.account_id = session.client("sts", region_name=region).get_caller_identity()["Account"]

    @property
    def policy_arn(self) -> str:
        return f"arn:aws:iam::{self.account_id}:policy/{POLICY_NAME}"

    def role(self) -> str:
        doc = json.dumps(dashboard_policy(self.account_id, self.region))
        try:
            self.iam.get_policy(PolicyArn=self.policy_arn)
            print(f"IAM policy {POLICY_NAME}: exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            self.iam.create_policy(PolicyName=POLICY_NAME, PolicyDocument=doc)
            print(f"IAM policy {POLICY_NAME}: created")
        try:
            arn = self.iam.get_role(RoleName=ROLE_NAME)["Role"]["Arn"]
            print(f"IAM role {ROLE_NAME}: exists")
        except ClientError as err:
            if _code(err) != "NoSuchEntity":
                raise
            arn = self.iam.create_role(
                RoleName=ROLE_NAME, AssumeRolePolicyDocument=json.dumps(LAMBDA_TRUST)
            )["Role"]["Arn"]
            print(f"IAM role {ROLE_NAME}: created")
        self.iam.attach_role_policy(RoleName=ROLE_NAME, PolicyArn=self.policy_arn)
        return arn

    def function(self, role_arn: str, env: dict[str, str], code: bytes) -> None:
        config = {
            "Role": role_arn,
            "Handler": HANDLER,
            "Runtime": RUNTIME,
            "Timeout": 20,
            "MemorySize": 256,
            "Environment": {"Variables": env},
            "Description": "txn-ledger read-only dashboard",
        }
        try:
            self.lam.get_function(FunctionName=FUNCTION_NAME)
        except ClientError as err:
            if _code(err) != "ResourceNotFoundException":
                raise
            # A brand-new role can take a few seconds before Lambda may assume it.
            for attempt in range(10):
                try:
                    self.lam.create_function(
                        FunctionName=FUNCTION_NAME, Code={"ZipFile": code}, **config
                    )
                    print(f"Lambda {FUNCTION_NAME}: created")
                    return
                except ClientError as err2:
                    if attempt < 9 and "assumed" in str(err2):
                        self.sleep(3)
                        continue
                    raise
        self.lam.update_function_code(FunctionName=FUNCTION_NAME, ZipFile=code)
        self._wait_updated()
        self.lam.update_function_configuration(FunctionName=FUNCTION_NAME, **config)
        self._wait_updated()
        print(f"Lambda {FUNCTION_NAME}: exists, code and settings updated")

    def _wait_updated(self) -> None:
        for _ in range(30):
            cfg = self.lam.get_function_configuration(FunctionName=FUNCTION_NAME)
            if cfg.get("LastUpdateStatus", "Successful") != "InProgress":
                return
            self.sleep(2)

    def url(self) -> str:
        try:
            url = self.lam.get_function_url_config(FunctionName=FUNCTION_NAME)["FunctionUrl"]
            print("Function URL: exists")
        except ClientError as err:
            if _code(err) != "ResourceNotFoundException":
                raise
            url = self.lam.create_function_url_config(FunctionName=FUNCTION_NAME, AuthType="NONE")[
                "FunctionUrl"
            ]
            print("Function URL: created")
        # Public URL; the function itself checks the password. Both permissions are
        # needed for a public Function URL, and both only apply to calls via the URL.
        for sid, action, extra in (
            ("PublicUrlInvoke", "lambda:InvokeFunctionUrl", {"FunctionUrlAuthType": "NONE"}),
            ("PublicUrlInvokeFunction", "lambda:InvokeFunction", {"InvokedViaFunctionUrl": True}),
        ):
            try:
                self.lam.add_permission(
                    FunctionName=FUNCTION_NAME,
                    StatementId=sid,
                    Action=action,
                    Principal="*",
                    **extra,
                )
            except ClientError as err:
                if _code(err) != "ResourceConflictException":  # already there
                    raise
        return url

    def current_password_hash(self) -> str | None:
        try:
            cfg = self.lam.get_function_configuration(FunctionName=FUNCTION_NAME)
        except ClientError as err:
            if _code(err) == "ResourceNotFoundException":
                return None
            raise
        return cfg.get("Environment", {}).get("Variables", {}).get("DASHBOARD_PASSWORD_SHA256")

    def delete(self) -> None:
        for fn in (
            lambda: self.lam.delete_function(FunctionName=FUNCTION_NAME),
            lambda: self.iam.detach_role_policy(RoleName=ROLE_NAME, PolicyArn=self.policy_arn),
            lambda: self.iam.delete_role(RoleName=ROLE_NAME),
            lambda: self.iam.delete_policy(PolicyArn=self.policy_arn),
        ):
            try:
                fn()
            except ClientError as err:
                if _code(err) not in ("ResourceNotFoundException", "NoSuchEntity"):
                    raise
        print("dashboard deleted")


def main(argv: list[str] | None = None, session=None, settings=None) -> int:
    p = argparse.ArgumentParser(description="Deploy the txn-ledger dashboard (Lambda)")
    p.add_argument("--region", help="AWS Region (else AWS_REGION from .env)")
    p.add_argument("--new-password", action="store_true", help="generate a new password")
    p.add_argument("--delete", action="store_true", help="remove the dashboard")
    args = p.parse_args(argv)
    if settings is None:
        from config.settings import get_settings

        settings = get_settings()
    region = args.region or settings.aws_region
    deployer = DashboardDeployer(session or boto3.session.Session(), region)
    if args.delete:
        deployer.delete()
        return 0
    existing = deployer.current_password_hash()
    new_password = None
    if args.new_password or not existing:
        new_password = secrets.token_urlsafe(18)
        existing = password_hash(new_password)
    env = {
        "DASHBOARD_USER": "admin",
        "DASHBOARD_PASSWORD_SHA256": existing,
        "QUEUE_URL": settings.queue_url,
        "DLQ_URL": settings.dlq_url,
    }
    role_arn = deployer.role()
    deployer.function(role_arn, env, build_zip())
    url = deployer.url()
    print(f"\nDashboard: {url}\nUser:      admin")
    if new_password:
        print(f"Password:  {new_password}   (shown once; only its hash is stored)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
