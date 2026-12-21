"""Read-only web dashboard, served by AWS Lambda through a Function URL.

It shows account balances, ledger health (money conserved, no negative balances,
no event gaps), transaction and rejection counts, the newest transactions and
rejections, queue depths, and the event history of one transaction (?txn=...).

Login: a sign-in form sets a signed, HttpOnly, Secure, SameSite=Strict session cookie
(12 hours). HTTP Basic auth also works (handy for curl). The password is never stored:
only its sha256 is kept in the DASHBOARD_PASSWORD_SHA256 environment variable. If that
variable is missing, every request is refused (fail closed).

The Lambda role may only read the Txn* tables and the queue attributes; this code
never writes anything.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import html
import os
import re
import time
from typing import Any
from urllib.parse import parse_qs

import boto3

from config.settings import Settings
from ledger.repository import plain
from scripts.report import build_report, scan_all

RECENT = 25
TXN_ID_RE = re.compile(r"txn_[0-9a-f]{24}")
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


# ---------------------------------------------------------------- data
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
    except Exception:  # the dashboard should still render
        return {"visible": "error", "in_flight": "error"}


def collect(ddb, sqs, s: Settings, txn: str | None = None) -> dict[str, Any]:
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
    events: list[dict] = []
    if txn and TXN_ID_RE.fullmatch(txn):
        events = ddb.query(
            TableName=s.table_events,
            KeyConditionExpression="transaction_id = :t",
            ExpressionAttributeValues={":t": {"S": txn}},
            ConsistentRead=True,
        )["Items"]
        events = [plain(ev) for ev in events]
    else:
        txn = None
    return {
        "report": build_report(ddb, s),
        "accounts": accounts,
        "transactions": txns[:RECENT],
        "rejections": rejections[:RECENT],
        "queue": queue_depth(sqs, s.queue_url),
        "dlq": queue_depth(sqs, s.dlq_url),
        "txn": txn,
        "events": events,
    }


# ---------------------------------------------------------------- html
def e(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def rupees(paise: int | None) -> str:
    if paise is None:
        return ""
    sign = "-" if paise < 0 else ""
    whole, rest = divmod(abs(int(paise)), 100)
    return f"{sign}₹{whole:,}.{rest:02d}"


def table(headers: list[str], rows: list[list[str]], empty: str = "Nothing yet") -> str:
    head = "".join(f"<th>{e(h)}</th>" for h in headers)
    if not rows:
        return (
            f'<table><tr>{head}</tr><tr><td colspan="{len(headers)}" class="muted">'
            f"{e(empty)}</td></tr></table>"
        )
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<table><tr>{head}</tr>{body}</table>"


def badge(ok: bool, yes: str, no: str) -> str:
    return f'<span class="badge {"ok" if ok else "bad"}">{e(yes if ok else no)}</span>'


def txn_link(txn_id: str | None) -> str:
    if not txn_id:
        return ""
    return f'<a href="?txn={e(txn_id)}"><code>{e(txn_id)}</code></a>'


def render(d: dict[str, Any]) -> str:
    r = d["report"]
    healthy = (
        r["money_conserved"]
        and not r["negative_balances"]
        and not r["transactions_with_event_gaps"]
    )
    cards = "".join(
        f'<div class="card"><div class="label">{e(label)}</div><div class="value">{value}</div>'
        f"</div>"
        for label, value in [
            ("Ledger health", badge(healthy, "Healthy", "Problem")),
            (
                "Money conserved",
                badge(
                    r["money_conserved"],
                    rupees(r["balance_total"]),
                    f"{rupees(r['balance_total'])} ≠ {rupees(r['expected_total'])}",
                ),
            ),
            ("Committed", e(r["transactions_by_state"].get("COMMITTED", 0))),
            ("Flagged", e(r["transactions_by_state"].get("FLAGGED", 0))),
            ("Rejected", e(sum(r["rejections_by_code"].values()))),
            ("Queue / in flight", f"{e(d['queue']['visible'])} / {e(d['queue']['in_flight'])}"),
            ("Dead-letter queue", e(d["dlq"]["visible"])),
        ]
    )
    accounts = table(
        ["Account", "Status", "Balance", "Version"],
        [
            [
                f"<code>{e(a['account_id'])}</code>",
                badge(a.get("status") == "ACTIVE", "ACTIVE", a.get("status", "?")),
                f'<span class="num">{rupees(a.get("balance_minor"))}</span>',
                e(a.get("version")),
            ]
            for a in d["accounts"]
        ],
    )
    codes = table(
        ["Rejection code", "Count"],
        [
            [f"<code>{e(c)}</code>", e(n)]
            for c, n in sorted(r["rejections_by_code"].items(), key=lambda x: (-x[1], x[0]))
        ],
    )
    txns = table(
        ["Committed at (UTC)", "Transaction", "From", "To", "Amount", "State"],
        [
            [
                e(t.get("committed_at", "")[:19].replace("T", " ")),
                txn_link(t["transaction_id"]),
                e(t.get("source_account")),
                e(t.get("dest_account")),
                f'<span class="num">{rupees(t.get("amount_minor"))}</span>',
                badge(t.get("state") == "COMMITTED", "COMMITTED", t.get("state", "?")),
            ]
            for t in d["transactions"]
        ],
    )
    rejections = table(
        ["Rejected at (UTC)", "Code", "Field", "Detail", "Source"],
        [
            [
                e(x.get("rejected_at", "")[:19].replace("T", " ")),
                f"<code>{e(x.get('code'))}</code>",
                e(x.get("field")),
                e(x.get("detail")),
                e(x.get("source_account")),
            ]
            for x in d["rejections"]
        ],
    )
    history = ""
    if d["txn"]:
        history = (
            f"<section><h2>Event history for <code>{e(d['txn'])}</code> "
            f'<a class="small" href="?">close</a></h2>'
            + table(
                ["Seq", "State", "At (UTC)", "Actor"],
                [
                    [
                        e(ev.get("event_seq")),
                        e(ev.get("state")),
                        e(str(ev.get("at", ""))[:23].replace("T", " ")),
                        e(ev.get("actor")),
                    ]
                    for ev in d["events"]
                ],
                "No events for this transaction",
            )
            + "</section>"
        )
    problems = ""
    if r["negative_balances"] or r["transactions_with_event_gaps"]:
        problems = (
            f'<p class="alert">Negative balances: {e(r["negative_balances"])} · '
            f"Event gaps: {e(r['transactions_with_event_gaps'])}</p>"
        )
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="30">
<title>txn-ledger dashboard</title>
<style>
:root{{--bg:#f6f7f9;--fg:#1c2330;--muted:#6b7385;--line:#e3e6eb;--card:#fff;
--ok:#0f7b4f;--okbg:#e3f5ec;--bad:#b42318;--badbg:#fdecea;--accent:#2f5bd3}}
@media (prefers-color-scheme:dark){{:root{{--bg:#11141a;--fg:#e6e8ec;--muted:#9aa1ae;
--line:#262b35;--card:#171b22;--okbg:#10301f;--ok:#5fd39b;--badbg:#3a1714;--bad:#ff8a80;
--accent:#8fb0ff}}}}
*{{box-sizing:border-box}}
body{{margin:0;font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;
background:var(--bg);color:var(--fg)}}
header{{padding:20px 28px;border-bottom:1px solid var(--line);display:flex;
justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:8px}}
h1{{font-size:18px;margin:0}} h2{{font-size:15px;margin:0 0 10px}}
main{{padding:20px 28px;max-width:1280px;margin:auto}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;
margin-bottom:20px}}
.card,section{{background:var(--card);border:1px solid var(--line);border-radius:10px;
padding:14px 16px}}
.label{{color:var(--muted);font-size:12px;margin-bottom:6px}}
.value{{font-size:20px;font-weight:600;font-variant-numeric:tabular-nums}}
.grid{{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:16px}}
@media (max-width:900px){{.grid{{grid-template-columns:1fr}}}}
section{{margin-bottom:16px;overflow-x:auto}}
table{{border-collapse:collapse;width:100%}}
th,td{{text-align:left;padding:7px 10px;border-bottom:1px solid var(--line);
white-space:nowrap}}
th{{color:var(--muted);font-weight:500;font-size:12px}}
tr:last-child td{{border-bottom:0}}
.num{{font-variant-numeric:tabular-nums}} .muted{{color:var(--muted)}}
code{{font:12px ui-monospace,SFMono-Regular,Menlo,monospace}}
.badge{{display:inline-block;padding:1px 8px;border-radius:999px;font-size:12px;
font-weight:600}}
.ok{{background:var(--okbg);color:var(--ok)}} .bad{{background:var(--badbg);color:var(--bad)}}
.value .badge{{font-size:14px;padding:3px 10px}}
a{{color:var(--accent);text-decoration:none}} a:hover{{text-decoration:underline}}
.small{{font-size:12px;font-weight:400;margin-left:8px}}
.alert{{background:var(--badbg);color:var(--bad);padding:10px 14px;border-radius:8px}}
</style></head><body>
<header><h1>txn-ledger · ledger dashboard</h1>
<span class="muted">Read-only · ap-southeast-2 · refreshes every 30 s ·
{e(r["idempotency_keys"])} idempotency keys · <a href="/logout">Sign out</a></span></header>
<main>
<div class="cards">{cards}</div>
{problems}
{history}
<div class="grid">
<section><h2>Accounts</h2>{accounts}</section>
<section><h2>Rejections by code</h2>{codes}</section>
</div>
<section><h2>Newest transactions</h2>{txns}</section>
<section><h2>Newest rejections</h2>{rejections}</section>
</main></body></html>"""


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
<h1>txn-ledger dashboard</h1><p>Read-only view of the ledger. Please sign in.</p>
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

    signed_in = valid_session(_cookies(event, headers).get(SESSION_COOKIE), pw_hash, now)
    if not signed_in and not authorized(headers.get("authorization"), user, pw_hash):
        return _page(401, login_page())
    s = Settings.from_env()
    ddb = ddb or boto3.client("dynamodb", region_name=s.aws_region)
    sqs = sqs or boto3.client("sqs", region_name=s.aws_region)
    params = event.get("queryStringParameters") or {}
    data = collect(ddb, sqs, s, txn=params.get("txn"))
    return _page(200, render(data))
