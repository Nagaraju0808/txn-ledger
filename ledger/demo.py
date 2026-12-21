"""Demo accounts used by tests, seed_accounts.py and the simulator."""

from __future__ import annotations

DEMO_ACCOUNTS: tuple[tuple[str, int, str], ...] = (
    ("ACC-000001", 1_000_000, "ACTIVE"),
    ("ACC-000002", 500_000, "ACTIVE"),
    ("ACC-000003", 0, "ACTIVE"),
    ("ACC-000009", 100_000, "FROZEN"),
)
SEEDED_TOTAL = sum(b for _, b, _ in DEMO_ACCOUNTS)


def account_item(account_id: str, balance_minor: int, status: str) -> dict:
    return {
        "account_id": {"S": account_id},
        "balance_minor": {"N": str(int(balance_minor))},
        "status": {"S": status},
        "currency": {"S": "INR"},
        "version": {"N": "0"},
    }


def seed_accounts(dynamodb_client, table: str, accounts=DEMO_ACCOUNTS) -> list[str]:
    """Write (or overwrite) the demo accounts with version 0."""
    for account_id, balance, status in accounts:
        dynamodb_client.put_item(TableName=table, Item=account_item(account_id, balance, status))
    return [a for a, _, _ in accounts]
