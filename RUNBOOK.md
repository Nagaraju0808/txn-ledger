# Run the txn-ledger project, step by step

Everything runs in AWS Asia Pacific (Sydney), `ap-southeast-2`. All AWS access is through
boto3 (never the AWS CLI). Values such as queue URLs live in `.env`, never in git.

## Part A: use the web app (no terminal needed)

For the results below to match exactly, start from the demo balances
(`scripts/seed_accounts.py --reset`, Part B).

1. Open the app link (a Lambda Function URL that ends in `.lambda-url.ap-southeast-2.on.aws`).
   Sign in with user `admin` and the password you were given.
2. **Overview.** You see the live balances, the counts and the health check. "Healthy" means
   the total of all balances still equals the ₹16,000 that was seeded, no balance is
   negative, and no transaction history has a gap.
3. **How it works.** This page explains the journey of a transfer, the 12 checks in order,
   why duplicates cannot happen, the risk rules and all 18 reason codes.
4. **Send a transfer.** Enter ₹250 from ACC-000001 to ACC-000002 and press *Send transfer*.
   The result page fills in by itself, step by step: queue → worker → 12 checks →
   idempotency key → one all-or-nothing write → risk check → delete. The result is COMMITTED.
5. On that page press **Send the same request again**. The result is REPLAYED: same key,
   same content, so no money moves again.
6. Go back and press **Same key, different amount**. The result is REJECTED with
   `IDEMPOTENCY_KEY_CONFLICT`.
7. **Send a transfer** with amount `0`. The result is REJECTED at the checks with
   `BUSINESS_AMOUNT_NOT_POSITIVE`, and nothing is written to the ledger.
8. **Send a transfer** of ₹10 from ACC-000003 (balance ₹0 after a reset; see Part B). The
   result is REJECTED at the write with `INSUFFICIENT_FUNDS`.
9. **Scenarios → Every broken message.** 13 messages, each rejected with the expected code.
10. **Scenarios → 10 copies at the same moment.** Exactly 1 COMMITTED and 9 REPLAYED.
11. **Scenarios → Overdraw race.** Only as many transfers succeed as the balance allows, and
    the balance never goes negative.
12. **Scenarios → Burst (risk alert).** 8 quick transfers. Every transfer past the 5th within
    60 seconds is FLAGGED (6 to 8 if nothing else left ACC-000001 in the last minute) and a
    VELOCITY alert email arrives (at most one per rule and account every 5 minutes).
13. **Overview.** Click a FLAGGED transaction to see its history: RECEIVED, VALIDATED,
    COMMITTED, FLAGGED.
14. **Overview** again: still Healthy, total ₹16,000.

## Part B: the same from the EC2 terminal

Open the EC2 console, select `txn-ledger-dev`, then Connect → EC2 Instance Connect → Connect.

```bash
cd ~/txn-ledger
```
```bash
.venv/bin/python scripts/check_aws.py
```
All lines should say OK (6 tables, 2 TTL settings, 2 queues, the topic and the account).

```bash
journalctl -u txn-worker -f
```
Leave this open in a second terminal: one JSON line per message the worker handles.

```bash
.venv/bin/python -m simulator.producer normal 5
```
Other modes: `invalid`, `replay 5`, `conflict`, `race 10`, `overdraw 5`, `burst 8`.

```bash
.venv/bin/python scripts/report.py
```
Shows the counts and proves the books balance (money conserved, no negative balances, no
event gaps).

```bash
.venv/bin/python scripts/seed_accounts.py --reset
```
Puts the demo balances back.

## Part C: run the tests

```bash
.venv/bin/pytest -m "not integration"
```
Unit tests: no AWS needed (moto imitates AWS).

```bash
RUN_INTEGRATION=1 .venv/bin/pytest -m integration
```
Integration tests against real AWS: the 50-thread same-key race, the 20-thread overdraw race,
and an end-to-end run through the real queue.

## Part D: set it up from nothing (if the resources do not exist yet)

```bash
python scripts/provision_aws.py --email you@example.com --region ap-southeast-2
```
Creates the 6 tables, both queues, the topic, IAM role and the EC2 instance; prints the
`.env` values. Click "Confirm subscription" in the AWS email.

```bash
python scripts/deploy_dashboard.py --region ap-southeast-2
```
Creates or updates the web app and prints its link (and, the first time, its password).

On the EC2 instance: clone the repo, run `bash scripts/ec2_setup.sh`, fill in `.env`, then
install the service from `deploy/txn-worker.service`. After a code change:
`bash scripts/deploy_update.sh`.

## Cost

The t3.micro instance costs money while it runs (Free Tier for new accounts). Stop it in the
EC2 console when it is not needed; the worker starts again by itself on boot. DynamoDB
on-demand, SQS, SNS and Lambda cost next to nothing at demo volumes.
