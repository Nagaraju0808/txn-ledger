"""Create the demo accounts. --reset puts every demo balance back to its start value.

python scripts/seed_accounts.py           (only creates accounts that are missing)
python scripts/seed_accounts.py --reset   (overwrites balances, status and version)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import boto3
from botocore.exceptions import ClientError

from config.settings import get_settings
from ledger.demo import DEMO_ACCOUNTS, account_item


def seed(ddb, table: str, reset: bool) -> list[str]:
    lines = []
    for account_id, balance, status in DEMO_ACCOUNTS:
        item = account_item(account_id, balance, status)
        if reset:
            ddb.put_item(TableName=table, Item=item)
            lines.append(f"{account_id} reset to {balance} {status}")
            continue
        try:
            ddb.put_item(
                TableName=table, Item=item, ConditionExpression="attribute_not_exists(account_id)"
            )
            lines.append(f"{account_id} created {balance} {status}")
        except ClientError as err:
            if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            lines.append(f"{account_id} exists")
    return lines


def main(argv: list[str] | None = None, ddb=None) -> int:
    p = argparse.ArgumentParser(description="Seed demo accounts")
    p.add_argument("--reset", action="store_true", help="restore the starting balances")
    args = p.parse_args(argv)
    s = get_settings()
    ddb = ddb or boto3.client("dynamodb", region_name=s.aws_region)
    for line in seed(ddb, s.table_accounts, args.reset):
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
