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
- [x] Step 2: config/settings.py, ledger/{codes,models,canonical,rules}.py, .env.example, tests (test_rules.py, test_models.py). Notes: txn_type != TRANSFER and memo > 140 chars use FORMAT_INVALID_TYPE; non-object JSON uses MESSAGE_NOT_JSON; payload_hash covers all fields except memo.
- [x] Step 3: ledger/state_machine.py, repository.py (one TransactWriteItems per transfer, CancellationReasons + ALL_OLD mapping, 3 retries), service.py (LedgerService.process_submission), demo.py (seed data); tests/unit/conftest.py + test_repository/test_service/test_state_machine. Extra: flag_transaction() writes the FLAGGED event and sets the row state in one transaction; a redelivered submission_id that was rejected returns the stored rejection.
- [x] Step 4: ledger/anomaly.py (HIGH_VALUE, VELOCITY, REPLAY_STORM, REJECTION_BURST; in-memory sliding windows; 5-min suppression; HIGH_VALUE/VELOCITY flag the txn even if the alert is suppressed), wired into LedgerService; tests/unit/test_anomaly.py (moto SNS -> SQS).
- [x] Step 5: worker/consumer.py (Consumer + build_service, --once, --max-messages, SIGTERM/SIGINT), simulator/producer.py (7 modes), scripts/check_aws.py, seed_accounts.py, report.py; tests test_worker/test_producer/test_scripts.
- [x] Step 6: tests/unit/test_boundaries.py, test_replay.py (incl. thread races on moto via LockedClient), tests/integration/ (conftest skip unless RUN_INTEGRATION=1, race_same_key, race_overdraw, end_to_end_sqs), TESTING.md. Overdraw test resends retry-exhausted transfers with the same key before asserting exactly 5 commits.
- [x] Step 7: scripts/ec2_setup.sh, scripts/deploy_update.sh, deploy/txn-worker.service, README.md (mermaid architecture + state machine, code table, idempotency explanation, provision/test/deploy/demo). grep for AWS CLI use: none (only "provision_aws import" lines match).
- [x] Step 8: final review against the 6 goals. Added tests for flag failures, orphan flag, append_event give-up, unexpected DynamoDB errors, event paging, worker main(); removed unused IDX_IDEMPOTENCY; README notes null = missing. Coverage: ledger/ 99%, worker/ 99% (195 unit tests). PR "Complete txn-ledger build" opened.

## What is left (for the user)
- Click "Confirm subscription" in the AWS SNS e-mail.
- After the PR is merged: Part E of the guide (clone on EC2, scripts/ec2_setup.sh, fill .env, systemd service, run the demo and RUN_INTEGRATION=1 tests).

## Part E: running on EC2 (done through the AWS MCP connector, using SSM Run Command)
- [x] Temporarily attached AmazonSSMManagedInstanceCore to TxnLedgerEC2Role (so commands could run without SSH); detached again at the end.
- [x] Cloned main on txn-ledger-dev, ran scripts/ec2_setup.sh, wrote .env (on the instance only, chmod 600).
- [x] scripts/check_aws.py: all 10 OK (SNS subscription still pending until the e-mail link is clicked).
- [x] Unit tests on EC2: 195 passed; ruff clean.
- [x] Integration tests against real AWS (RUN_INTEGRATION=1): 3 passed (race same key, race overdraw, end-to-end SQS).
- [x] txn-worker systemd service installed, enabled, active.
- [x] Demo (seed --reset + all 7 simulator modes): queue and DLQ drained to 0; report: money conserved (1,600,000), no negative balances, no event gaps, every validation code seen once.
- [x] Bug found in the demo: worker log lines were buffered under systemd (63 messages, only 44 lines in the journal). Fixed: flush each line + PYTHONUNBUFFERED=1 in the unit file (follow-up PR).
- [ ] After the follow-up PR is merged: on EC2 run `bash scripts/deploy_update.sh` and `sudo cp deploy/txn-worker.service /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl restart txn-worker`.

## Dashboard
- [x] dashboard/app.py (Lambda handler, Basic auth with sha256 of the password, read-only data, HTML escaped), scripts/deploy_dashboard.py (idempotent), tests test_dashboard.py + test_deploy_dashboard.py. config/settings.py now imports python-dotenv lazily (not in the Lambda runtime).
- [x] Deployed to ap-southeast-2 through the AWS MCP connector (function txn-ledger-dashboard, role TxnLedgerDashboardRole, policy TxnLedgerDashboardPolicy, public Function URL; the password is not stored anywhere in git).
- [x] Login fix: browsers showed only "Login required" because Lambda Function URLs do not pass the WWW-Authenticate header through, so no password box appeared. The dashboard now has its own sign-in page (form POST /login, signed HttpOnly/Secure/SameSite=Strict session cookie for 12 h, Sign out link). Basic auth still works for scripts. Redeployed to Lambda.

## Web app (interactive UI)
- [x] Receipts: `TxnSubmissions` (pk submission_id, TTL expires_at, 7 days). The worker stores each message's first outcome (best effort, never changes the result). Added to provision_aws.py, check_aws.py, settings, .env.example.
- [x] dashboard/ui.py + dashboard/app.py: Overview, Send a transfer (form + raw JSON) with a live step-by-step result page, Scenarios (7 one-click demos with expected vs actual), Transaction history, How it works. CSRF token on every POST; Basic auth read-only.
- [x] Lambda policy: + dynamodb:BatchGetItem, + sqs:SendMessage on txn-submissions only. Still no table writes.
- [x] Tests: tests/unit/test_webapp.py (send → track, replay/conflict buttons, every rejection step, scenarios, CSRF, bad ids), receipt tests in test_service.py.
- [x] Deployed: TxnSubmissions + TTL created, worker on EC2 fast-forwarded to this branch and restarted (check_aws 12/12 OK), Lambda code + policy updated, every page checked live.
- [x] RUNBOOK.md: step-by-step instructions (web app, EC2 terminal, tests, setup from nothing). Screen recording of the full run made against the live app.
