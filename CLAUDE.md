# txn-ledger: Idempotent Digital Transaction Validation & State-Integrity Ledger

Educational simulation engine. Python 3.12, boto3, pytest, moto.
AWS services: EC2 (runtime), SQS, DynamoDB, SNS, IAM. Region ap-southeast-2 (Asia Pacific, Sydney). IAM is global.

## Hard rules
- NEVER use or call the AWS CLI (`aws ...`), not in code, scripts, docs or tests.
  All AWS access is through boto3 only.
- NEVER hard-code or commit AWS keys, account IDs, queue URLs or ARNs.
  Read them from environment variables via config/settings.py (.env file, python-dotenv).
- On EC2, credentials come from the IAM role. boto3 finds them by itself.
- Unit tests must run with NO AWS access: use moto (`mock_aws`).
  Integration tests that touch real AWS are marked `@pytest.mark.integration`
  and are skipped unless RUN_INTEGRATION=1.
- Run `pytest -m "not integration"` and `ruff check .` before every commit. Both must pass.
- Work on a branch, commit in small steps with clear messages, push, and open a pull request.
- Explain changes in simple, plain English in the PR description.

## AWS resource names (values come from .env)
- DynamoDB tables: TxnAccounts (pk account_id), TxnTransactions (pk transaction_id),
  TxnIdempotency (pk idempotency_key, TTL attribute expires_at),
  TxnEvents (pk transaction_id, sk event_seq Number), TxnRejections (pk submission_id)
- SQS: txn-submissions (Standard, DLQ txn-submissions-dlq, maxReceiveCount 3)
- SNS: txn-anomaly-alerts

## Design rules
- Money is stored as integer paise (amount_minor). Never use float for money.
- Validation is deterministic: same input -> same result and same reason code, always.
  Rules run in a fixed order and stop at the first failure.
- Idempotency: one row per idempotency_key, written with
  ConditionExpression attribute_not_exists(idempotency_key), inside one
  TransactWriteItems together with the transaction row, the first event row
  and the balance updates. All succeed or none do.
- Same key + same payload hash -> return the stored result (replay, no new write).
  Same key + different payload hash -> reject with IDEMPOTENCY_KEY_CONFLICT.
- Events are append-only: written with attribute_not_exists(event_seq). Never update or delete an event.
- Balance debit uses ConditionExpression balance_minor >= :amount AND version = :v.
