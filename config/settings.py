"""Application settings, read from environment variables (and a .env file).

No AWS calls happen here. Secrets, queue URLs and ARNs are never hard-coded.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    aws_region: str = "ap-southeast-2"
    table_accounts: str = "TxnAccounts"
    table_transactions: str = "TxnTransactions"
    table_idempotency: str = "TxnIdempotency"
    table_events: str = "TxnEvents"
    table_rejections: str = "TxnRejections"
    table_submissions: str = "TxnSubmissions"
    queue_url: str = ""
    dlq_url: str = ""
    alert_topic_arn: str = ""
    idempotency_ttl_hours: int = 24
    receipt_ttl_days: int = 7
    max_amount_minor: int = 10_000_000
    high_value_minor: int = 5_000_000

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        d = cls()

        def s(name: str, default: str) -> str:
            return env.get(name) or default

        def i(name: str, default: int) -> int:
            raw = env.get(name)
            return int(raw) if raw not in (None, "") else default

        return cls(
            aws_region=s("AWS_REGION", env.get("AWS_DEFAULT_REGION") or d.aws_region),
            table_accounts=s("TABLE_ACCOUNTS", d.table_accounts),
            table_transactions=s("TABLE_TRANSACTIONS", d.table_transactions),
            table_idempotency=s("TABLE_IDEMPOTENCY", d.table_idempotency),
            table_events=s("TABLE_EVENTS", d.table_events),
            table_rejections=s("TABLE_REJECTIONS", d.table_rejections),
            table_submissions=s("TABLE_SUBMISSIONS", d.table_submissions),
            queue_url=s("QUEUE_URL", ""),
            dlq_url=s("DLQ_URL", ""),
            alert_topic_arn=s("ALERT_TOPIC_ARN", ""),
            idempotency_ttl_hours=i("IDEMPOTENCY_TTL_HOURS", d.idempotency_ttl_hours),
            receipt_ttl_days=i("RECEIPT_TTL_DAYS", d.receipt_ttl_days),
            max_amount_minor=i("MAX_AMOUNT_MINOR", d.max_amount_minor),
            high_value_minor=i("HIGH_VALUE_MINOR", d.high_value_minor),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load .env (if present) once and build Settings from the environment."""
    # Imported here so code that only needs Settings.from_env (the Lambda dashboard,
    # whose runtime has no python-dotenv) does not need the package.
    from dotenv import load_dotenv

    load_dotenv()
    return Settings.from_env()
