# txn-ledger

**Idempotent digital transaction validation and state-integrity ledger.** This is an educational
simulation of how a payment system can make sure every transfer is checked properly, applied
exactly once, and recorded in a history that cannot be changed.

Python 3.12, boto3, pytest, moto. AWS: EC2, SQS, DynamoDB, SNS, IAM. Region **ap-southeast-2** (Sydney).

## The problem

Money transfers arrive as messages, and messages are messy. They can be:

- **broken**: not JSON, a missing field, the wrong type
- **wrong for the business**: amount 0, same account on both sides, a timestamp from yesterday
- **sent twice**: a client retries, or SQS delivers the same message again
- **sent at the same moment**: two workers both try to spend the last rupee

The ledger must reject the bad ones with a clear reason, apply each good one **exactly once**,
never let a balance go negative, keep a history nobody can rewrite, and shout (SNS) when
something looks risky.

## Architecture

```mermaid
flowchart LR
    P[simulator/producer.py] -->|SendMessage| Q[(SQS txn-submissions)]
    A[web app on Lambda] -->|SendMessage| Q
    A -.->|reads| D
    Q -->|after 3 failed receives| DLQ[(SQS txn-submissions-dlq)]
    Q -->|ReceiveMessage| W[worker/consumer.py on EC2]
    W -->|validate: pure Python| W
    W -->|TransactWriteItems with conditions| D[(DynamoDB TxnAccounts, TxnTransactions, TxnIdempotency, TxnEvents, TxnRejections, TxnSubmissions)]
    W -->|Publish on risky patterns| S[SNS txn-anomaly-alerts]
    S --> E[email]
```

| Piece | File | Job |
|---|---|---|
| Settings | `config/settings.py` | Reads `.env`. No keys, URLs or ARNs in the code. |
| Model | `ledger/models.py`, `ledger/canonical.py` | The canonical request, `transaction_id`, payload hash |
| Rules | `ledger/rules.py` | Deterministic validation, no AWS |
| Codes | `ledger/codes.py` | The 18 standard rejection codes |
| States | `ledger/state_machine.py` | Allowed state moves |
| Storage | `ledger/repository.py` | DynamoDB conditional writes and transactions |
| Flow | `ledger/service.py` | parse -> validate -> idempotency -> commit |
| Alerts | `ledger/anomaly.py` | Risk rules that publish to SNS |
| Worker | `worker/consumer.py` | The SQS loop, run by systemd on EC2 |

## Validation: fixed order, first failure wins

The same input always gives the same result and the same code. Nothing is written until all checks pass.

| # | Check | Code |
|---|---|---|
| 0 | body is a JSON object | `MESSAGE_NOT_JSON` |
| 1 | required fields present; `null` counts as missing (in this order: idempotency_key, source_account, dest_account, amount_minor, currency, txn_type, created_at) | `SCHEMA_REQUIRED_FIELD_MISSING` |
| 2 | no unknown fields (the client may not send `transaction_id`) | `SCHEMA_UNKNOWN_FIELD` |
| 3 | types: strings are strings, amount is an int (not bool, not float), txn_type is `TRANSFER`, memo at most 140 chars | `FORMAT_INVALID_TYPE` |
| 4 | idempotency key: 8-64 characters from `A-Z a-z 0-9 _ -` | `FORMAT_INVALID_IDEMPOTENCY_KEY` |
| 5 | account ids look like `ACC-123456` | `FORMAT_INVALID_ACCOUNT_ID` |
| 6 | currency is exactly `INR` | `FORMAT_INVALID_CURRENCY` |
| 7 | created_at is ISO-8601 UTC ending in `Z` | `FORMAT_INVALID_TIMESTAMP` |
| 8 | amount > 0 | `BUSINESS_AMOUNT_NOT_POSITIVE` |
| 9 | amount <= MAX_AMOUNT_MINOR (default 10,000,000 paise = ₹1,00,000) | `BUSINESS_AMOUNT_ABOVE_LIMIT` |
| 10 | source != destination | `BUSINESS_SAME_ACCOUNT` |
| 11 | not more than 5 minutes in the future | `BUSINESS_TIMESTAMP_IN_FUTURE` |
| 12 | not older than 24 hours | `BUSINESS_TIMESTAMP_TOO_OLD` |

Codes decided while writing to DynamoDB:

| Code | When |
|---|---|
| `ACCOUNT_NOT_FOUND` | the source or destination account does not exist |
| `ACCOUNT_NOT_ACTIVE` | an account is not `ACTIVE` (for example `FROZEN`) |
| `INSUFFICIENT_FUNDS` | the source balance is less than the amount |
| `IDEMPOTENCY_KEY_CONFLICT` | the key was already used with a **different** payload |
| `CONCURRENT_UPDATE_RETRY_EXHAUSTED` | the account kept changing under us; 3 retries were not enough (safe to resend with the same key) |

Every rejection is saved in `TxnRejections`, keyed by the SQS message id. A short receipt
of every message's outcome (COMMITTED, REPLAYED or REJECTED; the first outcome wins) is kept
in `TxnSubmissions` for 7 days, so the web app can show what happened to each message. The
receipt is only a lookup aid: it never changes a balance or an event, and a failure to write
it never changes the result.

Money is always an integer number of **paise** (`amount_minor`). There are no floats anywhere,
and the code refuses to write a float to DynamoDB.

## State machine

```mermaid
stateDiagram-v2
    [*] --> RECEIVED
    RECEIVED --> VALIDATED
    RECEIVED --> REJECTED
    VALIDATED --> COMMITTED
    VALIDATED --> REJECTED
    COMMITTED --> FLAGGED
```

Every move is stored as a row in `TxnEvents` (`transaction_id`, `event_seq` 1, 2, 3...).
Each event is written with `attribute_not_exists(event_seq)`, so an event can never be
overwritten. The code never updates or deletes events. Any other move (for example
`COMMITTED -> RECEIVED`) raises `InvalidTransition`.

## How duplicates are stopped

1. **The server picks the transaction id.** `transaction_id = "txn_" + sha256(idempotency_key)[:24]`.
   The same key always gives the same id.
2. **The payload hash.** It is the sha256 of the canonical JSON of the business fields: keys
   sorted, no spaces, memo left out.
3. **One atomic transaction.** `TransactWriteItems` writes all of these, or none of them:
   - `TxnIdempotency` row, with condition `attribute_not_exists(idempotency_key)`
   - `TxnTransactions` row, with condition `attribute_not_exists(transaction_id)`
   - debit of the source, with condition `attribute_exists AND status = ACTIVE AND balance_minor >= :amount AND version = :v`
   - credit of the destination, with condition `attribute_exists AND status = ACTIVE AND version = :v`
   - events 1 RECEIVED, 2 VALIDATED, 3 COMMITTED, each with `attribute_not_exists(event_seq)`
4. **If DynamoDB cancels it**, the `CancellationReasons` (with `ALL_OLD`) say which condition failed:
   - The key already exists and has the same hash: **REPLAYED**. The stored result is returned and nothing new is written.
   - The key already exists with a different hash: `IDEMPOTENCY_KEY_CONFLICT`.
   - The source account failed: it is read again to tell missing, not active, too poor, or just a version clash.
   - A version clash is retried up to 3 times with a small random wait.

So if 50 workers get the same message at the same instant, DynamoDB lets exactly one transaction
in. The other 49 see the idempotency row and answer REPLAYED. The `version` check also stops two
different transfers from both spending the same balance.

## Risk alerts (SNS)

| Rule | Fires when | Also flags the txn? |
|---|---|---|
| `HIGH_VALUE` | committed amount >= HIGH_VALUE_MINOR (default 5,000,000) | yes |
| `VELOCITY` | more than 5 committed transfers from one source in 60 s | yes |
| `REPLAY_STORM` | 3 or more REPLAYED for one key in 10 min | no |
| `REJECTION_BURST` | 5 or more rejections for one source in 60 s | no |

There is at most one e-mail per (rule, account) every 5 minutes. The subject looks like
`[txn-ledger] HIGH_VALUE on ACC-000001`. The body is JSON, and the message has the attributes
`rule` and `severity`. A broken SNS call is logged and never fails a transfer. The windows live in
memory, one set per worker process; a multi-worker version would keep the counters in DynamoDB.

## Web app

`dashboard/app.py` (routing, login, AWS calls) and `dashboard/ui.py` (the pages) make a small
web app served by **AWS Lambda through a Function URL** (HTTPS). No JavaScript.

| Page | What it does |
|---|---|
| Overview | Balances, ledger health (money conserved, no negative balances, no event gaps), counts, newest transactions and rejections, queue and DLQ depth. Refreshes every 30 s. |
| Send a transfer | A simple form, or the raw JSON message for experiments. After sending, a page shows each step live: queue → worker → 12 checks → idempotency → all-or-nothing write → risk check → delete. Buttons resend the same request (REPLAYED) or reuse the key with another amount (IDEMPOTENCY_KEY_CONFLICT). |
| Scenarios | One-click demos: normal, every broken message, replay, conflict, 10-thread race, overdraw race, burst (VELOCITY alert). Shows every message's result next to what was expected. |
| Transaction | One transaction and its append-only event history. |
| How it works | The journey, the 12 checks in order, why duplicates cannot happen, the risk rules and all 18 codes. |

The app goes through the same path as every other client: it only puts messages on the queue.
The worker on EC2 does all checking and writing.

- **Login:** a sign-in page (user `admin`) sets a signed, HttpOnly, Secure, SameSite=Strict session cookie for 12 hours; "Sign out" clears it. HTTP Basic auth also works for scripts (`curl -u admin:...`). Only the sha256 of the password is stored, in the function's settings. Without it, every request is refused.
- **POSTs** (sending, scenarios) need the session cookie and a CSRF token derived from it; Basic auth can only read.
- **Least privilege:** its IAM role (`TxnLedgerDashboardRole`) may Scan, Query, GetItem and BatchGetItem on the `Txn*` tables, read queue attributes, `SendMessage` to `txn-submissions` only (not the DLQ), and write its own logs. It cannot write to any table.
- **Deploy or update** (boto3, safe to re-run). The first run prints the URL and a password once:

  ```bash
  python scripts/deploy_dashboard.py --region ap-southeast-2
  python scripts/deploy_dashboard.py --region ap-southeast-2 --new-password   # rotate
  python scripts/deploy_dashboard.py --region ap-southeast-2 --delete
  ```

## Provision the AWS resources

The resources for this project were created with the AWS MCP connector. If you don't have it,
`scripts/provision_aws.py` builds the same resources with boto3 (never the AWS CLI). It is safe to
run again: anything that already exists is reused.

```bash
python scripts/provision_aws.py --email you@example.com --region ap-southeast-2 --dry-run
python scripts/provision_aws.py --email you@example.com --region ap-southeast-2
```

It prints the `.env` values and saves them to `provision_output.env`, which git ignores. Click
**Confirm subscription** in the AWS e-mail. `--no-ec2` skips EC2. `--delete` removes everything,
after you type the account id to confirm. EC2 costs money while the instance runs (a new account's
Free Tier covers a t3.micro).

## Test

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest -m "not integration"     # no AWS needed (moto)
.venv/bin/ruff check .
RUN_INTEGRATION=1 .venv/bin/pytest -m integration   # real AWS, from .env
```

See [TESTING.md](TESTING.md) for what each test proves.

## Deploy on EC2

1. Connect with **EC2 Instance Connect** from the console. There is no key pair, and SSH is only
   open to the Instance Connect service.
2. Get the code and set it up:

   ```bash
   git clone <this repo> ~/txn-ledger && cd ~/txn-ledger
   bash scripts/ec2_setup.sh
   nano .env        # fill in QUEUE_URL, DLQ_URL, ALERT_TOPIC_ARN
   .venv/bin/python scripts/check_aws.py
   ```

   No access keys are needed: boto3 picks up the credentials of the `TxnLedgerEC2Role` instance role.
3. Run the worker as a service:

   ```bash
   sudo cp deploy/txn-worker.service /etc/systemd/system/
   sudo systemctl daemon-reload && sudo systemctl enable --now txn-worker
   journalctl -u txn-worker -f      # one JSON line per message
   ```

4. Later updates: `bash scripts/deploy_update.sh`.

## Run the demo

```bash
.venv/bin/python scripts/seed_accounts.py --reset
.venv/bin/python -m simulator.producer normal 20     # good transfers
.venv/bin/python -m simulator.producer invalid       # one message per validation code
.venv/bin/python -m simulator.producer replay 5      # same message 5 times -> 1 commit
.venv/bin/python -m simulator.producer conflict      # same key, different amount
.venv/bin/python -m simulator.producer burst 8       # VELOCITY alert
.venv/bin/python -m simulator.producer race 20       # 20 threads, same message
.venv/bin/python -m simulator.producer overdraw 5    # 5 x 200,000 from a 500,000 account
.venv/bin/python scripts/report.py                   # states, codes, money conserved?
```

`report.py` checks that the sum of all balances still equals the seeded total (1,600,000 paise),
that no balance is negative, and that every transaction's events go 1..n with no gaps.
