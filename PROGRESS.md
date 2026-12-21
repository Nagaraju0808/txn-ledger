# txn-ledger build progress

Region: ap-southeast-2 (the organization's SCP allows only this Region). Branch: `claude/pensive-ramanujan-5ozghh`.
Real resource IDs, URLs and ARNs are NOT stored in git. Use `python scripts/check_aws.py` or the AWS console to read them.

- [x] Fix Region in CLAUDE.md (first commit)
- [x] Step 0: real AWS resources created through the AWS MCP connector and checked
  - 5 DynamoDB tables ACTIVE, TTL `expires_at` on TxnIdempotency ENABLED
  - SQS txn-submissions (+ DLQ, maxReceiveCount 3), SNS txn-anomaly-alerts with an email subscription (PendingConfirmation until the user clicks the link)
  - IAM TxnLedgerAppPolicy, TxnLedgerEC2Role + instance profile
  - EC2 txn-ledger-sg + t3.micro txn-ledger-dev (running)
  - conditional-write test passed; demo accounts seeded (ACC-000001/2/3/9)
- [x] Step 1: scripts/provision_aws.py (idempotent, --dry-run, --no-ec2, --delete) + tests/unit/test_provision.py (9 tests). Also added pytest.ini, requirements*.txt, ruff.toml early because the tests need them.
- [ ] Step 2: skeleton, model, reason codes, validation
- [ ] Step 3: repository, idempotent writes, events, service
- [ ] Step 4: anomaly rules + SNS
- [ ] Step 5: worker, simulator, helper scripts
- [ ] Step 6: boundary / replay / concurrency tests
- [ ] Step 7: EC2 deployment files + README
- [ ] Step 8: final review, coverage >= 85% on ledger/, single PR
