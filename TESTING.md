# Testing txn-ledger

There are two kinds of tests:

| Kind | Where | Touches real AWS? | Runs by default? |
|---|---|---|---|
| Unit | `tests/unit/` | **No.** Every AWS call goes to [moto](https://github.com/getmoto/moto) (`mock_aws`), a fake AWS that lives in memory. | Yes |
| Integration | `tests/integration/` | **Yes**, using the resources named in your `.env` file. | No. They are marked `@pytest.mark.integration` and skipped unless `RUN_INTEGRATION=1`. |

## Run the unit tests

```bash
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest -m "not integration"
.venv/bin/ruff check .
```

With coverage:

```bash
.venv/bin/pytest --cov=ledger --cov=worker --cov-report=term-missing
```

## Run the integration tests (real AWS)

These run on the EC2 instance (it has the IAM role) or anywhere with AWS credentials and a filled-in `.env`:

```bash
RUN_INTEGRATION=1 .venv/bin/pytest -m integration -v
```

Each integration test makes its own throw-away accounts (`ACC-9xxxxx`, checked to be unused)
and deletes them at the end. Transaction rows and events stay, because the ledger is append-only.
Idempotency rows go away by themselves after 24 hours (DynamoDB TTL).

## What each test proves

### Unit tests

| File | What it proves |
|---|---|
| `test_rules.py` | Every reason code `validate()` can return has a test. Rules run in a fixed order and stop at the first failure (two missing fields: the first one in rule order is reported). The same input always gives the same result. Boundaries: amount 0/1/MAX/MAX+1/-1, key length 7/8/64/65, timestamps at +5 min / +5 min 1 s and 24 h / 24 h 1 s. |
| `test_boundaries.py` | 36 edge inputs (string, float and bool amounts, bad key characters, `ACC-00001`, `ACC-0000001`, `inr`, timestamps exactly at the limits, memo 140/141). Each is validated twice and must give the same answer. |
| `test_models.py` | `transaction_id` comes from the key. The payload hash is the same when key order differs, ignores memo and changes with amount. Every code has a message. Settings are read from the environment. |
| `test_state_machine.py` | Only the 5 allowed moves work. Anything else (for example `COMMITTED -> RECEIVED`) raises `InvalidTransition`. |
| `test_repository.py` | A transfer moves money and writes exactly 3 events. The same key with the same body is a **replay**: no new write. The same key with a different body is a **conflict**. Also tested: insufficient funds, unknown account, frozen account, full balance leaves 0, balance + 1 fails, event 1 cannot be overwritten. Version clashes are retried, then give up with `CONCURRENT_UPDATE_RETRY_EXHAUSTED`. If the TTL already removed the idempotency row, the transaction row still blocks a duplicate. Floats are refused. |
| `test_service.py` | Parsing, validating before any write, saving rejections. Calling twice with the same SQS message id is safe. |
| `test_replay.py` | The same message 10 times gives 1 COMMITTED and 9 REPLAYED, 1 transaction row, 3 events, and money moved once. Also two thread races against moto: 20 threads with the same body commit once; 10 overdrawing threads never make a balance negative. moto is not thread-safe, so each call runs one at a time, but threads still interleave between the read and the write. |
| `test_anomaly.py` | Each SNS rule fires exactly at its threshold and not one below. Also tested: 5-minute suppression, the alert subject, body and attributes, and a flagged transaction getting event 4 `FLAGGED`. An SNS failure does not change the transaction result. |
| `test_worker.py` | Worker with moto SQS: valid messages are committed and deleted, invalid ones are rejected, stored and deleted, duplicates are replayed. On an unexpected error the message **stays** in the queue so SQS can retry it, and after 3 tries it goes to the DLQ. |
| `test_producer.py` | Simulator modes build the right messages, and the "invalid" mode really covers every validation code. |
| `test_scripts.py` | `seed_accounts.py`, `report.py` (money conservation, event gaps) and `check_aws.py`, all against moto. |
| `test_provision.py` | `provision_aws.py` run twice creates every resource exactly once. `--dry-run` creates nothing. `--delete` asks for the account id. The IAM policy is least privilege. |

### Integration tests (real DynamoDB and SQS)

| File | What it proves |
|---|---|
| `test_race_same_key.py` | 50 threads send the same body at the same moment (a `threading.Barrier` releases them together). Result: exactly 1 COMMITTED and 49 REPLAYED, and the balance moved once. Real DynamoDB conditional writes stop the duplicates. |
| `test_race_overdraw.py` | An account has 500,000 paise and 20 threads each try to take 100,000, all with different keys. A balance never goes below 0. Transfers that ran out of retries are sent again with the same key, as a real client would. In the end exactly 5 are COMMITTED, the rest are `INSUFFICIENT_FUNDS`, and the balance is exactly 0. |
| `test_end_to_end_sqs.py` | A mix of messages goes through the real queue: 2 valid, 1 duplicate, 1 not-JSON, 1 zero amount, 1 too large. The worker drains the queue, and balances and stored rejection codes are checked in DynamoDB. |
