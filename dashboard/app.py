"""The txn-ledger web app, served by AWS Lambda through a Function URL.

Pages: an overview of the ledger, a form to send one transfer and watch it go through
every step, one-click demo scenarios, one transaction's history, and "How it works".

What it may do: read the Txn* tables and the queue sizes, and put messages on the
txn-submissions queue, like any client. It never writes to the ledger tables: the worker
on EC2 does that, exactly as for every other message.

Login: a sign-in form sets a signed, HttpOnly, Secure, SameSite=Strict session cookie
(12 hours). HTTP Basic auth also works for reading pages (handy for curl). The password
is never stored: only its sha256 is kept in DASHBOARD_PASSWORD_SHA256. If that variable is
missing, every request is refused (fail closed). Every POST needs the session cookie and
a CSRF token derived from it.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
import random
import re
import secrets
import time
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import parse_qs

import boto3

from config.settings import Settings
from dashboard import ui
from dashboard.ui import e, rupees  # noqa: F401  (rupees is part of this module's API)
from ledger.repository import plain
from scripts.report import build_report, scan_all

RECENT = 25
TXN_ID_RE = re.compile(r"txn_[0-9a-f]{24}")
MSG_ID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
AMOUNT_RE = re.compile(r"-?\d+(\.\d{1,2})?")
MAX_RAW_BODY = 4000
SECURITY_HEADERS = {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; "
    "form-action 'self'; frame-ancestors 'none'",
}


# ---------------------------------------------------------------- auth
def authorized(header: str | None, user: str, password_sha256: str) -> bool:
    """True only for 'Basic base64(user:password)' with the right user and password."""
    if not password_sha256 or not header or not header.startswith("Basic "):
        return False
    try:
        decoded = base64.b64decode(header[6:].strip(), validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError):
        return False
    given_user, sep, given_password = decoded.partition(":")
    if not sep:
        return False
    digest = hashlib.sha256(given_password.encode("utf-8")).hexdigest()
    user_ok = hmac.compare_digest(given_user.encode(), user.encode())
    return hmac.compare_digest(digest, password_sha256.lower()) and user_ok


# ---------------------------------------------------------------- reading
def queue_depth(sqs, url: str) -> dict[str, str]:
    if not url:
        return {"visible": "n/a", "in_flight": "n/a"}
    try:
        a = sqs.get_queue_attributes(
            QueueUrl=url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
            ],
        )["Attributes"]
        return {
            "visible": a.get("ApproximateNumberOfMessages", "?"),
            "in_flight": a.get("ApproximateNumberOfMessagesNotVisible", "?"),
        }
    except Exception:  # the page should still render
        return {"visible": "error", "in_flight": "error"}


def collect(ddb, sqs, s: Settings) -> dict[str, Any]:
    accounts = sorted(scan_all(ddb, s.table_accounts), key=lambda a: a["account_id"])
    txns = sorted(
        scan_all(ddb, s.table_transactions),
        key=lambda t: t.get("committed_at", ""),
        reverse=True,
    )
    rejections = sorted(
        scan_all(ddb, s.table_rejections),
        key=lambda r: r.get("rejected_at", ""),
        reverse=True,
    )
    return {
        "report": build_report(ddb, s),
        "accounts": accounts,
        "transactions": txns[:RECENT],
        "rejections": rejections[:RECENT],
        "queue": queue_depth(sqs, s.queue_url),
        "dlq": queue_depth(sqs, s.dlq_url),
    }


def get(ddb, table: str, key: str, value: str) -> dict | None:
    item = ddb.get_item(TableName=table, Key={key: {"S": value}}, ConsistentRead=True).get("Item")
    return plain(item)


def events_of(ddb, s: Settings, txn_id: str) -> list[dict]:
    items = ddb.query(
        TableName=s.table_events,
        KeyConditionExpression="transaction_id = :t",
        ExpressionAttributeValues={":t": {"S": txn_id}},
        ConsistentRead=True,
    )["Items"]
    return [plain(i) for i in items]


def receipts_for(ddb, s: Settings, ids: list[str]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for i in range(0, len(ids), 100):
        keys = [{"submission_id": {"S": m}} for m in ids[i : i + 100]]
        req = {s.table_submissions: {"Keys": keys, "ConsistentRead": True}}
        while req:
            resp = ddb.batch_get_item(RequestItems=req)
            for item in resp["Responses"].get(s.table_submissions, []):
                row = plain(item)
                out[row["submission_id"]] = row
            req = resp.get("UnprocessedKeys") or {}
    return out


# ---------------------------------------------------------------- sending
def iso_now(now: int) -> str:
    return datetime.fromtimestamp(now, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_key() -> str:
    return f"web-{secrets.token_hex(6)}"


def sample_body(now: int) -> str:
    return json.dumps(
        {
            "idempotency_key": new_key(),
            "source_account": "ACC-000001",
            "dest_account": "ACC-000002",
            "amount_minor": 25000,
            "currency": "INR",
            "txn_type": "TRANSFER",
            "created_at": iso_now(now),
            "memo": "raw message from the web app",
        },
        indent=2,
    )


def amount_value(text: str) -> int | str:
    """'250.50' -> 25050 paise. Anything else is sent as typed, so the worker can
    refuse it with its own reason code (that is the point of the demo)."""
    t = text.strip()
    if AMOUNT_RE.fullmatch(t):
        try:
            return int(Decimal(t) * 100)
        except InvalidOperation:  # pragma: no cover - the regex already guards this
            return t
    return t


def body_from_form(form: dict[str, str], now: int) -> str:
    body: dict[str, Any] = {
        "idempotency_key": form.get("idempotency_key", "").strip(),
        "source_account": form.get("source_account", "").strip(),
        "dest_account": form.get("dest_account", "").strip(),
        "amount_minor": amount_value(form.get("amount", "")),
        "currency": "INR",
        "txn_type": "TRANSFER",
        "created_at": iso_now(now),
    }
    memo = form.get("memo", "").strip()
    if memo:
        body["memo"] = memo
    return json.dumps(body)


def send(sqs, s: Settings, body: str) -> str:
    return sqs.send_message(QueueUrl=s.queue_url, MessageBody=body)["MessageId"]


def run_scenario(sqs, s: Settings, mode: str, now: int) -> list[str]:
    # Imported here: only this action needs the simulator.
    from simulator.producer import PARALLEL_MODES, build, send_all

    n = ui.SCENARIOS[mode]["n"]
    bodies = build(mode, n, datetime.fromtimestamp(now, UTC), s, random.Random())
    return send_all(lambda b: send(sqs, s, b), bodies, mode in PARALLEL_MODES)


def expected_codes(mode: str, now: int, s: Settings) -> list[str] | None:
    if mode != "invalid":
        return None
    from simulator.producer import invalid_messages

    return [c.value for c, _ in invalid_messages(datetime.fromtimestamp(now, UTC), s)]


# ---------------------------------------------------------------- sessions
# Browsers never see a Basic-auth challenge from a Lambda Function URL (AWS rewrites the
# WWW-Authenticate header), so people log in with a form and get a signed session cookie.
SESSION_COOKIE = "txn_session"
SESSION_SECONDS = 12 * 3600


def _session_key(password_sha256: str) -> bytes:
    # Derived from the stored hash: a new password logs everybody out.
    return hashlib.sha256(b"txn-ledger-session:" + password_sha256.encode()).digest()


def make_session(password_sha256: str, now: int) -> str:
    expires = str(now + SESSION_SECONDS)
    sig = hmac.new(_session_key(password_sha256), expires.encode(), hashlib.sha256).hexdigest()
    return f"{expires}.{sig}"


def valid_session(token: str | None, password_sha256: str, now: int) -> bool:
    if not token or not password_sha256 or "." not in token:
        return False
    expires, _, sig = token.partition(".")
    if not expires.isdigit() or int(expires) < now:
        return False
    good = hmac.new(_session_key(password_sha256), expires.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, good)


def password_ok(user: str, password: str, expected_user: str, password_sha256: str) -> bool:
    if not password_sha256:
        return False
    digest = hashlib.sha256(password.encode("utf-8")).hexdigest()
    user_ok = hmac.compare_digest(user.encode(), expected_user.encode())
    return hmac.compare_digest(digest, password_sha256.lower()) and user_ok


def _cookies(event: dict, headers: dict) -> dict[str, str]:
    raw = list(event.get("cookies") or [])
    if headers.get("cookie"):
        raw.extend(headers["cookie"].split(";"))
    jar = {}
    for c in raw:
        name, _, value = c.strip().partition("=")
        if name:
            jar[name] = value
    return jar


def _form(event: dict) -> dict[str, str]:
    body = event.get("body") or ""
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode("utf-8", "replace")
    return {k: v[0] for k, v in parse_qs(body, keep_blank_values=True).items()}


def csrf_token(password_sha256: str, session: str) -> str:
    return hmac.new(
        _session_key(password_sha256), b"csrf:" + session.encode(), hashlib.sha256
    ).hexdigest()


def login_page(error: str = "") -> str:
    msg = f'<p class="err">{e(error)}</p>' if error else ""
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>txn-ledger · sign in</title><style>
body{{margin:0;min-height:100vh;display:grid;place-items:center;background:#f6f7f9;
font:15px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:#1c2330}}
@media (prefers-color-scheme:dark){{body{{background:#11141a;color:#e6e8ec}}
form{{background:#171b22!important;border-color:#262b35!important}}
input{{background:#11141a;color:#e6e8ec;border-color:#262b35!important}}}}
form{{background:#fff;border:1px solid #e3e6eb;border-radius:12px;padding:28px;width:320px}}
h1{{font-size:18px;margin:0 0 4px}} p{{margin:0 0 18px;color:#6b7385;font-size:13px}}
label{{display:block;font-size:13px;margin:12px 0 4px}}
input{{width:100%;box-sizing:border-box;padding:9px 10px;border:1px solid #d5d9e0;
border-radius:8px;font:inherit}}
button{{margin-top:18px;width:100%;padding:10px;border:0;border-radius:8px;
background:#2f5bd3;color:#fff;font:inherit;font-weight:600;cursor:pointer}}
.err{{color:#b42318;margin:12px 0 0}}
</style></head><body>
<form method="post" action="/login">
<h1>txn-ledger</h1>
<p>Send transfers, run the demo scenarios and watch the ledger. Please sign in.</p>
<label for="u">Username</label><input id="u" name="username" value="admin"
 autocomplete="username" required>
<label for="p">Password</label><input id="p" name="password" type="password"
 autocomplete="current-password" required autofocus>
{msg}<button type="submit">Sign in</button></form></body></html>"""


def _page(
    status: int, body: str, cookies: list[str] | None = None, location: str | None = None
) -> dict:
    headers = dict(SECURITY_HEADERS)
    if location:
        headers["Location"] = location
    resp = {"statusCode": status, "headers": headers, "body": body}
    if cookies:
        resp["cookies"] = cookies
    return resp


# ---------------------------------------------------------------- lambda
def handler(event: dict, context: Any = None, ddb=None, sqs=None, now: int | None = None) -> dict:
    now = int(time.time()) if now is None else now
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    user = os.environ.get("DASHBOARD_USER", "admin")
    pw_hash = os.environ.get("DASHBOARD_PASSWORD_SHA256", "")
    method = (event.get("requestContext", {}).get("http", {}).get("method") or "GET").upper()
    path = event.get("rawPath") or "/"
    cookie_attrs = f"Path=/; Max-Age={SESSION_SECONDS}; HttpOnly; Secure; SameSite=Strict"

    if path == "/logout":
        return _page(
            303,
            "",
            [f"{SESSION_COOKIE}=; Path=/; Max-Age=0; HttpOnly; Secure; SameSite=Strict"],
            "/",
        )
    if path == "/login" and method == "POST":
        form = _form(event)
        if password_ok(form.get("username", ""), form.get("password", ""), user, pw_hash):
            token = make_session(pw_hash, now)
            return _page(303, "", [f"{SESSION_COOKIE}={token}; {cookie_attrs}"], "/")
        return _page(401, login_page("Wrong username or password."))

    session = _cookies(event, headers).get(SESSION_COOKIE, "")
    signed_in = valid_session(session, pw_hash, now)
    if not signed_in and not authorized(headers.get("authorization"), user, pw_hash):
        return _page(401, login_page())
    csrf = csrf_token(pw_hash, session) if signed_in else ""

    s = Settings.from_env()
    ddb = ddb or boto3.client("dynamodb", region_name=s.aws_region)
    sqs = sqs or boto3.client("sqs", region_name=s.aws_region)
    params = event.get("queryStringParameters") or {}

    if method == "POST":
        form = _form(event)
        # Changes need the browser session and its CSRF token (not Basic auth).
        if not signed_in or not hmac.compare_digest(form.get("csrf", ""), csrf):
            return _page(
                403, ui.layout("Not allowed", "", "<h1>Please reload the page and try again.</h1>")
            )
        if path == "/send":
            return post_send(form, ddb, sqs, s, csrf, now)
        mode = path.removeprefix("/scenarios/")
        if path.startswith("/scenarios/") and mode in ui.SCENARIOS:
            ids = run_scenario(sqs, s, mode, now)
            return _page(303, "", location=f"/batch/{mode}?ids={','.join(ids)}")
        return not_found()

    if path in ("/", ""):
        txn = params.get("txn")
        if txn:  # old links: /?txn=...
            if not TXN_ID_RE.fullmatch(txn):
                return _page(200, ui.overview(collect(ddb, sqs, s)))
            return txn_view(ddb, s, txn)
        return _page(200, ui.overview(collect(ddb, sqs, s)))
    if path == "/send":
        accounts = sorted(scan_all(ddb, s.table_accounts), key=lambda a: a["account_id"])
        return _page(200, ui.send_page(accounts, new_key(), sample_body(now), csrf))
    if path == "/scenarios":
        acc = get(ddb, s.table_accounts, "account_id", "ACC-000002")
        bal = int(acc["balance_minor"]) if acc else None
        return _page(200, ui.scenarios_page(csrf, bal))
    if path == "/learn":
        return _page(200, ui.learn_page())
    if path.startswith("/txn/"):
        txn = path.removeprefix("/txn/")
        return txn_view(ddb, s, txn) if TXN_ID_RE.fullmatch(txn) else not_found()
    if path.startswith("/track/"):
        mid = path.removeprefix("/track/")
        if not MSG_ID_RE.fullmatch(mid):
            return not_found()
        sent = params.get("t", "")
        waited = now - int(sent) if sent.isdigit() else None
        return track_view(ddb, s, mid, csrf, waited)
    if path.startswith("/batch/"):
        mode = path.removeprefix("/batch/")
        ids = [i for i in (params.get("ids") or "").split(",") if MSG_ID_RE.fullmatch(i)][:100]
        if mode not in ui.SCENARIOS or not ids:
            return not_found()
        receipts = receipts_for(ddb, s, ids)
        report = build_report(ddb, s) if len(receipts) == len(ids) else None
        return _page(200, ui.batch_page(mode, ids, receipts, expected_codes(mode, now, s), report))
    return not_found()


def not_found() -> dict:
    return _page(
        404, ui.layout("Not found", "", "<h1>Page not found</h1><p><a href='/'>Overview</a></p>")
    )


def post_send(form: dict[str, str], ddb, sqs, s: Settings, csrf: str, now: int) -> dict:
    if form.get("mode") == "json":
        body = form.get("raw", "")
    else:
        body = body_from_form(form, now)
    if not body.strip() or len(body) > MAX_RAW_BODY:
        accounts = sorted(scan_all(ddb, s.table_accounts), key=lambda a: a["account_id"])
        msg = f"The message must be between 1 and {MAX_RAW_BODY} characters."
        return _page(400, ui.send_page(accounts, new_key(), sample_body(now), csrf, msg))
    mid = send(sqs, s, body)
    return _page(303, "", location=f"/track/{mid}?t={now}")


def txn_view(ddb, s: Settings, txn_id: str) -> dict:
    txn = get(ddb, s.table_transactions, "transaction_id", txn_id)
    return _page(200, ui.txn_page(txn_id, txn, events_of(ddb, s, txn_id)))


def track_view(ddb, s: Settings, mid: str, csrf: str, waited: int | None) -> dict:
    receipt = get(ddb, s.table_submissions, "submission_id", mid)
    txn, events, rejection, balances = None, [], None, {}
    if receipt:
        if receipt.get("transaction_id"):
            txn = get(ddb, s.table_transactions, "transaction_id", receipt["transaction_id"])
            events = events_of(ddb, s, receipt["transaction_id"])
        if receipt.get("status") == "REJECTED":
            rejection = get(ddb, s.table_rejections, "submission_id", mid)
        for acc in {(txn or {}).get("source_account"), (txn or {}).get("dest_account")} - {None}:
            row = get(ddb, s.table_accounts, "account_id", acc)
            if row:
                balances[acc] = int(row["balance_minor"])
    return _page(200, ui.track_page(mid, receipt, txn, events, rejection, balances, csrf, waited))
