# txn-ledger build progress

Branch: `claude/festive-hawking-l2duoh`. Each step ends with `ruff check .` and
`pytest -m "not integration"` passing, then a commit "Step N: <name>" and a push.
A new session continues from the first unticked step.

Local setup: `pip install -r requirements.txt -r requirements-dev.txt` (plus `moto[all]` for
the provisioning test). Unit tests use moto only; never real AWS.

- [x] Step 0 - AWS provisioning script (`scripts/provision_aws.py`, `tests/unit/test_provision.py`)
  - Idempotent boto3 script: STS, 5 DynamoDB tables + TTL, SQS + DLQ, SNS + email sub,
    IAM policy/role/instance profile, EC2 SG + instance, `.env` output to `provision_output.env`.
  - Tested with moto: run twice -> one of each; `--dry-run` creates nothing; `--delete`
    needs the account id; `--no-ec2`; prefix-list warning path. NOT run against real AWS.
- [ ] Step 1 - Skeleton, model, reason codes, deterministic validation
- [ ] Step 2 - DynamoDB repository, idempotent writes, immutable ledger
- [ ] Step 3 - Anomaly rules and SNS alerts
- [ ] Step 4 - SQS worker, simulator, helper scripts
- [ ] Step 5 - Boundary, replay and concurrency tests
- [ ] Step 6 - EC2 deployment and README
- [ ] Step 7 - Final review, coverage, single PR "Complete txn-ledger build"

## Notes / decisions
- `pytest.ini` and `pyproject.toml` (ruff config) were created in Step 0 so the test could run.
- `tests/unit/conftest.py` forces dummy AWS credentials so unit tests can never reach real AWS.
