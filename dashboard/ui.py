"""HTML for the txn-ledger web app. Pure functions: data in, HTML string out.

Every value that came from the ledger or from a user is escaped with e(). The pages
use no JavaScript: a page that waits for the worker refreshes itself with a meta tag.
"""

from __future__ import annotations

import html
import json
from typing import Any

from ledger.codes import RejectionCode as C

# Which step of the journey a rejection code belongs to.
CHECK_CODES = frozenset(
    c for c in C if c.name.startswith(("MESSAGE_", "SCHEMA_", "FORMAT_", "BUSINESS_"))
)
KEY_CODES = frozenset({C.IDEMPOTENCY_KEY_CONFLICT})
WRITE_CODES = frozenset(set(C) - CHECK_CODES - KEY_CODES)

STATE_TEXT = {
    "RECEIVED": "The worker took the message off the queue.",
    "VALIDATED": "All 12 checks passed.",
    "COMMITTED": "Money moved: debit, credit and this history were written in one step.",
    "FLAGGED": "A risk rule fired and an alert email was sent (or held back if one "
    "went out in the last 5 minutes).",
    "REJECTED": "Refused.",
}

# The 12 checks, in the order the worker runs them (it stops at the first failure).
RULES = [
    ("Required fields are present", C.SCHEMA_REQUIRED_FIELD_MISSING),
    ("No unknown fields", C.SCHEMA_UNKNOWN_FIELD),
    ("Every field has the right type (amount is a whole number of paise)", C.FORMAT_INVALID_TYPE),
    ("Idempotency key: 8-64 letters, digits, - or _", C.FORMAT_INVALID_IDEMPOTENCY_KEY),
    ("Account ids look like ACC-000001", C.FORMAT_INVALID_ACCOUNT_ID),
    ("Currency is INR", C.FORMAT_INVALID_CURRENCY),
    ("Timestamp is ISO-8601 UTC ending in Z", C.FORMAT_INVALID_TIMESTAMP),
    ("Amount is more than 0", C.BUSINESS_AMOUNT_NOT_POSITIVE),
    ("Amount is not above the limit (₹1,00,000)", C.BUSINESS_AMOUNT_ABOVE_LIMIT),
    ("From and to accounts are different", C.BUSINESS_SAME_ACCOUNT),
    ("Not more than 5 minutes in the future", C.BUSINESS_TIMESTAMP_IN_FUTURE),
    ("Not older than 24 hours", C.BUSINESS_TIMESTAMP_TOO_OLD),
]

# One-click demos. n is fixed here, never taken from the request.
SCENARIOS: dict[str, dict[str, Any]] = {
    "normal": {
        "n": 5,
        "title": "Normal transfers",
        "sends": "5 ordinary transfers between ACC-000001 and ACC-000002, random amounts.",
        "expect": "5 COMMITTED. Balances change, the total stays the same.",
    },
    "invalid": {
        "n": 0,
        "title": "Every broken message",
        "sends": "13 broken messages: one that is not JSON and one for each of the 12 checks.",
        "expect": "13 REJECTED, each with its own reason code. No money moves.",
    },
    "replay": {
        "n": 5,
        "title": "Same request 5 times",
        "sends": "One transfer of ₹12.34, sent 5 times with the same idempotency key.",
        "expect": "1 COMMITTED and 4 REPLAYED. Money moves once.",
    },
    "conflict": {
        "n": 0,
        "title": "Same key, different amount",
        "sends": "Two transfers that share an idempotency key but ask for ₹10 and ₹20.",
        "expect": "One COMMITTED, the other REJECTED with IDEMPOTENCY_KEY_CONFLICT.",
    },
    "race": {
        "n": 10,
        "title": "10 copies at the same moment",
        "sends": "The same transfer sent by 10 threads at the exact same moment.",
        "expect": "1 COMMITTED and 9 REPLAYED. Money moves once.",
    },
    "overdraw": {
        "n": 5,
        "title": "Overdraw race",
        "sends": "5 transfers of ₹2,000 from ACC-000002 to ACC-000003, all at the same moment.",
        "expect": "Only as many succeed as the balance allows; the rest are INSUFFICIENT_FUNDS "
        "(or CONCURRENT_UPDATE_RETRY_EXHAUSTED if they lost the race). Never negative.",
    },
    "burst": {
        "n": 8,
        "title": "Burst (risk alert)",
        "sends": "8 quick ₹1 transfers from ACC-000001.",
        "expect": "8 COMMITTED. More than 5 committed transfers from one account in 60 seconds "
        "fires the VELOCITY rule: every transfer past the 5th is FLAGGED (6 to 8 if nothing "
        "else left ACC-000001 in the last minute) and an alert email is sent, at most once "
        "per 5 minutes.",
    },
}


# ---------------------------------------------------------------- small helpers
def e(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def rupees(paise: int | None) -> str:
    if paise is None:
        return ""
    sign = "-" if paise < 0 else ""
    whole, rest = divmod(abs(int(paise)), 100)
    return f"{sign}₹{whole:,}.{rest:02d}"


def when(iso: Any) -> str:
    return e(str(iso or "")[:19].replace("T", " "))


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


STATUS_CLASS = {
    "COMMITTED": "ok",
    "REPLAYED": "info",
    "REJECTED": "bad",
    "FLAGGED": "warn",
    "WAITING": "wait",
    "VALIDATED": "info",
}


def status_badge(status: str | None) -> str:
    s = status or "WAITING"
    return f'<span class="badge {STATUS_CLASS.get(s, "wait")}">{e(s)}</span>'


def txn_link(txn_id: str | None) -> str:
    if not txn_id:
        return ""
    return f'<a href="/txn/{e(txn_id)}"><code>{e(txn_id)}</code></a>'


def code_text(code: str | None) -> str:
    if not code:
        return ""
    try:
        msg = C(code).message
    except ValueError:
        msg = ""
    return f"<code>{e(code)}</code> {e(msg.rstrip('.'))}"


def sentences(*parts: str) -> str:
    """Join already-escaped parts as sentences, skipping empty ones."""
    return " ".join(p.rstrip(". ") + "." for p in parts if p and p.strip(". "))


def csrf_field(token: str) -> str:
    return f'<input type="hidden" name="csrf" value="{e(token)}">'


# ---------------------------------------------------------------- layout
CSS = """
:root{--bg:#f6f7f9;--fg:#1c2330;--muted:#6b7385;--line:#e3e6eb;--card:#fff;
--ok:#0f7b4f;--okbg:#e3f5ec;--bad:#b42318;--badbg:#fdecea;--warn:#93600a;--warnbg:#fdf3dc;
--info:#2f5bd3;--infobg:#e8eefc;--accent:#2f5bd3;--waitbg:#eef0f3}
@media (prefers-color-scheme:dark){:root{--bg:#11141a;--fg:#e6e8ec;--muted:#9aa1ae;
--line:#262b35;--card:#171b22;--okbg:#10301f;--ok:#5fd39b;--badbg:#3a1714;--bad:#ff8a80;
--warnbg:#3a2c0c;--warn:#f5c26b;--infobg:#17264a;--info:#8fb0ff;--accent:#8fb0ff;
--waitbg:#222731}}
*{box-sizing:border-box}
body{margin:0;font:14px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;
background:var(--bg);color:var(--fg)}
header{padding:14px 28px;border-bottom:1px solid var(--line);display:flex;gap:20px;
align-items:center;flex-wrap:wrap;background:var(--card)}
.brand{font-weight:700;font-size:16px;margin-right:8px}
nav{display:flex;gap:4px;flex-wrap:wrap;flex:1}
nav a{padding:6px 12px;border-radius:8px;color:var(--fg)}
nav a.on{background:var(--infobg);color:var(--info);font-weight:600}
nav a:hover{text-decoration:none;background:var(--waitbg)}
main{padding:22px 28px;max-width:1180px;margin:auto}
h1{font-size:20px;margin:0 0 4px}
h2{font-size:15px;margin:0 0 10px}
.lead{color:var(--muted);margin:0 0 18px;max-width:760px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:12px;
margin-bottom:18px}
.card,section{background:var(--card);border:1px solid var(--line);border-radius:10px;
padding:14px 16px}
.label{color:var(--muted);font-size:12px;margin-bottom:6px}
.value{font-size:20px;font-weight:600;font-variant-numeric:tabular-nums}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:16px}
@media (max-width:900px){.grid{grid-template-columns:1fr}}
section{margin-bottom:16px;overflow-x:auto}
table{border-collapse:collapse;width:100%}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--muted);font-weight:500;font-size:12px;white-space:nowrap}
tr:last-child td{border-bottom:0}
.num{font-variant-numeric:tabular-nums;white-space:nowrap} .muted{color:var(--muted)}
code{font:12px ui-monospace,SFMono-Regular,Menlo,monospace}
pre{font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;background:var(--bg);
border:1px solid var(--line);border-radius:8px;padding:10px;overflow-x:auto;margin:6px 0 0;
white-space:pre-wrap;word-break:break-all}
.badge{display:inline-block;padding:1px 8px;border-radius:999px;font-size:12px;
font-weight:600;white-space:nowrap}
.ok{background:var(--okbg);color:var(--ok)} .bad{background:var(--badbg);color:var(--bad)}
.warn{background:var(--warnbg);color:var(--warn)} .info{background:var(--infobg);color:var(--info)}
.wait,.skip{background:var(--waitbg);color:var(--muted)}
.value .badge{font-size:14px;padding:3px 10px}
a{color:var(--accent);text-decoration:none} a:hover{text-decoration:underline}
.alert{background:var(--badbg);color:var(--bad);padding:10px 14px;border-radius:8px}
.note{background:var(--infobg);color:var(--fg);padding:10px 14px;border-radius:8px;
margin-bottom:16px}
label{display:block;font-size:12px;color:var(--muted);margin:10px 0 4px}
input,select,textarea{width:100%;padding:8px 10px;border:1px solid var(--line);border-radius:8px;
font:inherit;background:var(--bg);color:var(--fg)}
textarea{font:12px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;min-height:210px}
.row{display:grid;grid-template-columns:1fr 1fr;gap:12px}
button{margin-top:14px;padding:9px 16px;border:0;border-radius:8px;background:var(--accent);
color:#fff;font:inherit;font-weight:600;cursor:pointer}
button.ghost{background:transparent;color:var(--accent);border:1px solid var(--line)}
.inline{display:inline-block;margin-right:8px}
.steps{list-style:none;padding:0;margin:0}
.steps li{display:grid;grid-template-columns:34px 1fr;gap:12px;padding:12px 0;
border-bottom:1px solid var(--line)}
.steps li:last-child{border-bottom:0}
.dot{width:28px;height:28px;border-radius:50%;display:grid;place-items:center;font-weight:700;
font-size:13px}
.steps b{display:block}
.steps .why{color:var(--muted);font-size:13px}
.scen{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px}
.scen section{display:flex;flex-direction:column;margin:0}
.scen p{margin:4px 0}
.scen form{margin-top:auto}
.flow{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:4px 0 18px}
.flow span{background:var(--card);border:1px solid var(--line);border-radius:8px;
padding:6px 10px;font-weight:600}
.flow i{color:var(--muted);font-style:normal}
"""

NAV = [
    ("/", "Overview"),
    ("/send", "Send a transfer"),
    ("/scenarios", "Scenarios"),
    ("/learn", "How it works"),
]


def layout(title: str, active: str, body: str, refresh: int | None = None) -> str:
    links = "".join(
        f'<a href="{href}"{" class=on" if href == active else ""}>{e(name)}</a>'
        for href, name in NAV
    )
    meta = f'<meta http-equiv="refresh" content="{int(refresh)}">' if refresh else ""
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">{meta}
<title>{e(title)} · txn-ledger</title><style>{CSS}</style></head><body>
<header><span class="brand">txn-ledger</span><nav>{links}</nav>
<a href="/logout" class="muted">Sign out</a></header>
<main>{body}</main></body></html>"""


# ---------------------------------------------------------------- overview
def overview(d: dict[str, Any]) -> str:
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
                when(t.get("committed_at")),
                txn_link(t["transaction_id"]),
                e(t.get("source_account")),
                e(t.get("dest_account")),
                f'<span class="num">{rupees(t.get("amount_minor"))}</span>',
                status_badge(t.get("state")),
            ]
            for t in d["transactions"]
        ],
    )
    rejections = table(
        ["Rejected at (UTC)", "Code", "Field", "Detail", "Source"],
        [
            [
                when(x.get("rejected_at")),
                f"<code>{e(x.get('code'))}</code>",
                e(x.get("field")),
                e(x.get("detail")),
                e(x.get("source_account")),
            ]
            for x in d["rejections"]
        ],
    )
    problems = ""
    if r["negative_balances"] or r["transactions_with_event_gaps"]:
        problems = (
            f'<p class="alert">Negative balances: {e(r["negative_balances"])} · '
            f"Event gaps: {e(r['transactions_with_event_gaps'])}</p>"
        )
    body = f"""<h1>Ledger overview</h1>
<p class="lead">The live state of the ledger in DynamoDB. "Healthy" means the total of all
balances still equals the ₹16,000 that was seeded, no balance is negative and every
transaction's history has no gaps. Refreshes every 30 seconds.
{e(r["idempotency_keys"])} idempotency keys stored.</p>
<div class="cards">{cards}</div>{problems}
<div class="grid">
<section><h2>Accounts</h2>{accounts}</section>
<section><h2>Rejections by code</h2>{codes}</section>
</div>
<section><h2>Newest transactions</h2>{txns}</section>
<section><h2>Newest rejections</h2>{rejections}</section>"""
    return layout("Overview", "/", body, refresh=30)


# ---------------------------------------------------------------- send
def send_page(accounts: list[dict], key: str, sample_json: str, csrf: str, error: str = "") -> str:
    def options(selected: str) -> str:
        return "".join(
            f'<option value="{e(a["account_id"])}"'
            f"{' selected' if a['account_id'] == selected else ''}>"
            f"{e(a['account_id'])} · {e(a.get('status'))} · {rupees(a.get('balance_minor'))}"
            f"</option>"
            for a in accounts
        )

    err = f'<p class="alert">{e(error)}</p>' if error else ""
    body = f"""<h1>Send a transfer</h1>
<p class="lead">This puts one message on the SQS queue, exactly like a phone app would. The
worker on EC2 then checks it and writes it to the ledger. You will see each step as it
happens. The web app itself never changes a balance: it can only send messages.</p>{err}
<div class="grid">
<section><h2>Simple form</h2>
<form method="post" action="/send">{csrf_field(csrf)}<input type="hidden" name="mode" value="form">
<div class="row"><div><label for="src">From account</label>
<select id="src" name="source_account">{options("ACC-000001")}</select></div>
<div><label for="dst">To account</label>
<select id="dst" name="dest_account">{options("ACC-000002")}</select></div></div>
<div class="row"><div><label for="amt">Amount in rupees</label>
<input id="amt" name="amount" value="250.00" required></div>
<div><label for="key">Idempotency key</label>
<input id="key" name="idempotency_key" value="{e(key)}" required></div></div>
<p class="muted">The idempotency key is the request's unique name. Reuse it to see
a replay.</p><label for="memo">Memo (optional)</label>
<input id="memo" name="memo" value="sent from the web app">
<button type="submit">Send transfer</button></form>
<p class="muted">Try these to watch a check fail: amount <code>0</code>, <code>-5</code>,
<code>abc</code> or <code>200000</code>; the same account on both sides; the frozen account
ACC-000009; ACC-000003 (balance ₹0) as the sender; or a key shorter than 8 characters.</p>
</section>
<section><h2>Raw message (for experts)</h2>
<form method="post" action="/send">{csrf_field(csrf)}<input type="hidden" name="mode" value="json">
<label for="raw">The exact text that goes on the queue. Edit anything: add a field, remove one,
change a type, set the date to tomorrow.</label>
<textarea id="raw" name="raw">{e(sample_json)}</textarea>
<button type="submit">Send this message</button></form>
<p class="muted">Amounts here are in paise (₹1 = 100 paise) and must be whole numbers.</p>
</section></div>"""
    return layout("Send a transfer", "/send", body)


# ---------------------------------------------------------------- track one message
def _step(state: str, title: str, why: str) -> str:
    icon = {"ok": "✓", "bad": "✕", "wait": "…", "skip": "–", "info": "↺", "warn": "!"}[state]
    return (
        f'<li><span class="dot {state}">{icon}</span><div><b>{title}</b>'
        f'<div class="why">{why}</div></div></li>'
    )


def track_page(
    message_id: str,
    receipt: dict | None,
    txn: dict | None,
    events: list[dict],
    rejection: dict | None,
    balances: dict[str, int],
    csrf: str,
    waited: int | None,
) -> str:
    status = receipt.get("status") if receipt else None
    code = receipt.get("code") if receipt else None
    try:
        code_enum = C(code) if code else None
    except ValueError:
        code_enum = None
    flagged = any(ev.get("state") == "FLAGGED" for ev in events)

    steps = [_step("ok", "1. Put on the SQS queue", f"Message id <code>{e(message_id)}</code>.")]
    if receipt is None:
        slow = ""
        if waited is not None and waited > 90:
            slow = (
                " It has been more than 90 seconds: the worker may be stopped. The message "
                "stays in the queue and is retried; after 3 failed tries it moves to the "
                "dead-letter queue."
            )
        steps.append(
            _step(
                "wait",
                "2. Waiting for the worker…",
                "The worker on EC2 checks the queue all the time (long polling). This page "
                f"refreshes every 2 seconds.{e(slow)}",
            )
        )
    else:
        steps.append(
            _step(
                "ok",
                "2. The worker took it",
                f"Processed at {when(receipt.get('processed_at'))} UTC.",
            )
        )
        detail = e(receipt.get("detail") or "")
        field = receipt.get("field")
        where = f"Field: <code>{e(field)}</code>" if field else ""
        if code_enum in CHECK_CODES:
            steps.append(
                _step(
                    "bad",
                    "3. Checks failed",
                    sentences(
                        code_text(code),
                        where,
                        detail,
                        "The checks run in a fixed order and stop at the first failure, so "
                        "nothing was written to the ledger",
                    ),
                )
            )
        else:
            steps.append(
                _step(
                    "ok",
                    "3. All 12 checks passed",
                    "JSON, fields, types, formats and business rules.",
                )
            )
        if code_enum in CHECK_CODES:
            steps.append(_step("skip", "4. Idempotency key", "Not reached."))
        elif status == "REPLAYED":
            steps.append(
                _step(
                    "info",
                    "4. Seen this key before: REPLAYED",
                    "The same key with the same content was already committed, so the stored "
                    "result is returned and no money moves again.",
                )
            )
        elif code_enum in KEY_CODES:
            steps.append(
                _step(
                    "bad",
                    "4. Key already used for something else",
                    f"{code_text(code)}. The same key arrived earlier with different content "
                    "(its fingerprint does not match), so this one is refused.",
                )
            )
        else:
            steps.append(_step("ok", "4. New idempotency key", "Never seen before, so go ahead."))
        if status == "COMMITTED":
            src, dst = (txn or {}).get("source_account"), (txn or {}).get("dest_account")
            after = ", ".join(
                f"{e(a)} now {rupees(balances[a])}" for a in (src, dst) if a in balances
            )
            steps.append(
                _step(
                    "ok",
                    "5. Written in one all-or-nothing step: COMMITTED",
                    "One DynamoDB transaction wrote the key, the transaction, the debit, the "
                    f"credit and 3 history events together. {after}.",
                )
            )
        elif code_enum in WRITE_CODES:
            steps.append(
                _step(
                    "bad",
                    "5. The write was refused",
                    sentences(
                        code_text(code),
                        detail,
                        "A condition in the DynamoDB transaction failed, so none of it was written",
                    ),
                )
            )
        else:
            steps.append(_step("skip", "5. Ledger write", "Not needed."))
        if flagged:
            steps.append(
                _step(
                    "warn",
                    "6. Risk check: FLAGGED",
                    "A risk rule fired (HIGH_VALUE or VELOCITY). The transaction got a FLAGGED "
                    "event and an alert email was sent.",
                )
            )
        else:
            steps.append(_step("ok", "6. Risk check", "No risk rule fired for this message."))
        steps.append(
            _step(
                "ok",
                "7. Message deleted from the queue",
                "Only after the answer was safely stored.",
            )
        )

    history = ""
    if events:
        history = (
            "<section><h2>Transaction history (append-only events)</h2>"
            + events_table(events)
            + "</section>"
        )

    raw = ""
    if rejection and rejection.get("raw_body"):
        raw = (
            "<section><h2>The message as received</h2>"
            f"<pre>{e(rejection['raw_body'])}</pre></section>"
        )

    again = ""
    if txn:
        same = json.dumps(request_body(txn), indent=2)
        changed = dict(request_body(txn))
        changed["amount_minor"] = int(changed["amount_minor"]) + 100
        again = f"""<section><h2>Try it again</h2>
<p class="muted">Send the identical request again to see it REPLAYED, or reuse the key with a
different amount (₹1 more) to see IDEMPOTENCY_KEY_CONFLICT.</p>
<form class="inline" method="post" action="/send">{csrf_field(csrf)}
<input type="hidden" name="mode" value="json"><input type="hidden" name="raw" value="{e(same)}">
<button type="submit">Send the same request again</button></form>
<form class="inline" method="post" action="/send">{csrf_field(csrf)}
<input type="hidden" name="mode" value="json">
<input type="hidden" name="raw" value="{e(json.dumps(changed, indent=2))}">
<button class="ghost" type="submit">Same key, different amount</button></form></section>"""

    head = f"<h1>Message result {status_badge(status)}</h1>"
    if txn:
        head += (
            f'<p class="lead">{e(txn.get("source_account"))} → {e(txn.get("dest_account"))}, '
            f"{rupees(txn.get('amount_minor'))}, key <code>{e(txn.get('idempotency_key'))}</code>, "
            f"transaction {txn_link(txn.get('transaction_id'))}</p>"
        )
    body = (
        head
        + f'<section><h2>What happened, step by step</h2><ul class="steps">{"".join(steps)}'
        + "</ul></section>"
        + history
        + raw
        + again
        + '<p><a href="/send">Send another transfer</a> · <a href="/">Overview</a></p>'
    )
    return layout("Message result", "/send", body, refresh=2 if receipt is None else None)


def request_body(txn: dict) -> dict:
    """The client request that produced a stored transaction (for 'send again')."""
    out = {
        k: txn[k]
        for k in (
            "idempotency_key",
            "source_account",
            "dest_account",
            "amount_minor",
            "currency",
            "txn_type",
            "created_at",
        )
        if k in txn
    }
    if txn.get("memo"):
        out["memo"] = txn["memo"]
    return out


def events_table(events: list[dict]) -> str:
    return table(
        ["Seq", "State", "At (UTC)", "Actor", "Meaning"],
        [
            [
                e(ev.get("event_seq")),
                status_badge(ev.get("state")) if ev.get("state") != "RECEIVED" else "RECEIVED",
                e(str(ev.get("at", ""))[:23].replace("T", " ")),
                e(ev.get("actor")),
                e(STATE_TEXT.get(ev.get("state", ""), "")),
            ]
            for ev in events
        ],
        "No events for this transaction",
    )


# ---------------------------------------------------------------- one transaction
def txn_page(txn_id: str, txn: dict | None, events: list[dict]) -> str:
    if txn is None and not events:
        body = (
            f"<h1>Transaction <code>{e(txn_id)}</code></h1>"
            '<p class="lead">No such transaction.</p><p><a href="/">Back to the overview</a></p>'
        )
        return layout("Transaction", "/", body)
    facts = ""
    if txn:
        facts = table(
            ["Field", "Value"],
            [
                ["State", status_badge(txn.get("state"))],
                ["From", f"<code>{e(txn.get('source_account'))}</code>"],
                ["To", f"<code>{e(txn.get('dest_account'))}</code>"],
                ["Amount", f'<span class="num">{rupees(txn.get("amount_minor"))}</span>'],
                ["Idempotency key", f"<code>{e(txn.get('idempotency_key'))}</code>"],
                ["Payload hash (fingerprint)", f"<code>{e(txn.get('payload_hash'))}</code>"],
                ["Created by the client (UTC)", when(txn.get("created_at"))],
                ["Committed (UTC)", when(txn.get("committed_at"))],
                ["Memo", e(txn.get("memo"))],
            ],
        )
    body = f"""<h1>Event history for <code>{e(txn_id)}</code></h1>
<p class="lead">The transaction id is made from the idempotency key (txn_ + the first 24
characters of its sha256), so the same key always means the same transaction. Events are only
ever added, never changed or deleted.</p>
<div class="grid"><section><h2>Transaction</h2>{facts}</section>
<section><h2>Events</h2>{events_table(events)}</section></div>
<p><a href="/">Back to the overview</a></p>"""
    return layout("Transaction", "/", body)


# ---------------------------------------------------------------- scenarios
def scenarios_page(csrf: str, overdraw_balance: int | None) -> str:
    cards = []
    for mode, sc in SCENARIOS.items():
        extra = ""
        if mode == "overdraw" and overdraw_balance is not None:
            extra = (
                f'<p class="muted">ACC-000002 holds {rupees(overdraw_balance)} right now, so at '
                f"most {min(5, max(0, overdraw_balance // 200_000))} can succeed.</p>"
            )
        cards.append(
            f"""<section><h2>{e(sc["title"])}</h2>
<p><b>Sends:</b> {e(sc["sends"])}</p><p><b>Expect:</b> {e(sc["expect"])}</p>{extra}
<form method="post" action="/scenarios/{e(mode)}">{csrf_field(csrf)}
<button type="submit">Run</button></form></section>"""
        )
    body = f"""<h1>Scenarios</h1>
<p class="lead">Each button sends a set of messages to the real queue and then shows what the
worker did with every one of them. They are the same tests the project uses to prove that
duplicates and double-spends cannot happen.</p>
<div class="scen">{"".join(cards)}</div>"""
    return layout("Scenarios", "/scenarios", body)


def batch_page(
    mode: str,
    ids: list[str],
    receipts: dict[str, dict],
    expected_codes: list[str] | None,
    report: dict | None,
) -> str:
    sc = SCENARIOS.get(mode, {"title": mode, "expect": ""})
    done = sum(1 for i in ids if i in receipts)
    counts: dict[str, int] = {}
    rows = []
    for n, mid in enumerate(ids):
        r = receipts.get(mid)
        status = r.get("status") if r else None
        if status:
            counts[status] = counts.get(status, 0) + 1
        exp = ""
        if expected_codes and n < len(expected_codes):
            got = r.get("code") if r else None
            match = r is not None and got == expected_codes[n]
            exp = f"<code>{e(expected_codes[n])}</code> " + (
                badge(True, "as expected", "")
                if match
                else ("" if r is None else badge(False, "", "different"))
            )
        rows.append(
            [
                e(n + 1),
                status_badge(status),
                f"<code>{e(r.get('code'))}</code>" if r and r.get("code") else "",
                exp,
                txn_link(r.get("transaction_id")) if r else "",
                f'<a href="/track/{e(mid)}">steps</a>',
            ]
        )
    headers = ["#", "Result", "Code", "Expected code", "Transaction", ""]
    if not expected_codes:
        headers.pop(3)
        for row in rows:
            row.pop(3)
    summary = " · ".join(f"{status_badge(k)} {v}" for k, v in sorted(counts.items()))
    waiting = len(ids) - done
    state = (
        f'<p class="note">Waiting for the worker: {done} of {len(ids)} done. This page '
        "refreshes every 2 seconds.</p>"
        if waiting
        else ""
    )
    health = ""
    if report is not None and not waiting:
        ok = report["money_conserved"] and not report["negative_balances"]
        health = (
            f"<p>Ledger after the run: {badge(ok, 'Healthy', 'Problem')} total "
            f"{rupees(report['balance_total'])} (seeded {rupees(report['expected_total'])}), "
            f"{len(report['negative_balances'])} negative balances.</p>"
        )
    body = f"""<h1>{e(sc["title"])}</h1>
<p class="lead"><b>Expected:</b> {e(sc["expect"])}</p>{state}
<section><h2>Result: {summary or "nothing processed yet"}</h2>{table(headers, rows)}</section>
{health}<p><a href="/scenarios">Back to scenarios</a> · <a href="/">Overview</a></p>"""
    return layout(sc["title"], "/scenarios", body, refresh=2 if waiting else None)


# ---------------------------------------------------------------- learn
JOURNEY = [
    ("ok", "1. Send", "A client puts a JSON message on the SQS queue txn-submissions."),
    ("ok", "2. Pick up", "The worker on EC2 waits on the queue and takes up to 10 at a time."),
    (
        "ok",
        "3. Check",
        "12 checks in a fixed order (table below). The first failure stops it with a reason "
        "code. Nothing is written before the checks pass.",
    ),
    (
        "info",
        "4. Idempotency",
        "Has this key been seen? Same content: REPLAYED (the stored answer, no new money "
        "movement). Different content: IDEMPOTENCY_KEY_CONFLICT.",
    ),
    (
        "ok",
        "5. One all-or-nothing write",
        "One DynamoDB transaction writes the key, the transaction, the debit, the credit and "
        "3 events. Conditions: the key is new, the sender is ACTIVE, has enough money and was "
        "not changed by someone else meanwhile (version number). If any condition fails, "
        "nothing is written.",
    ),
    ("warn", "6. Risk check", "Four rules look for risky patterns and email through SNS."),
    (
        "ok",
        "7. Delete",
        "The message is deleted from the queue only after the answer is stored. If the worker "
        "crashes, SQS hands it out again; after 3 failures it goes to the dead-letter queue.",
    ),
]


def learn_page() -> str:
    journey = "".join(_step(st, title, e(why)) for st, title, why in JOURNEY)
    rules = table(
        ["#", "Check", "Code if it fails"],
        [[e(i + 1), e(text), f"<code>{e(code)}</code>"] for i, (text, code) in enumerate(RULES)],
    )
    codes = table(
        ["Code", "Meaning", "Found at step"],
        [
            [
                f"<code>{e(c)}</code>",
                e(c.message),
                "checks" if c in CHECK_CODES else ("idempotency" if c in KEY_CODES else "write"),
            ]
            for c in C
        ],
    )
    body = f"""<h1>How it works</h1>
<p class="lead">txn-ledger moves money between demo accounts and guarantees three things: the
same request never moves money twice, a balance never goes below zero, and every refusal has
a clear reason. Amounts are stored as whole paise (₹1 = 100 paise), never as decimals.</p>
<div class="flow"><span>Phone app / simulator / this web app</span><i>→</i>
<span>SQS queue</span><i>→</i><span>Worker on EC2</span><i>→</i><span>DynamoDB</span>
<i>→</i><span>SNS alert email</span></div>
<section><h2>The journey of one transfer</h2><ul class="steps">
{journey}
</ul></section>
<div class="grid"><section><h2>The 12 checks, in order</h2>{rules}</section>
<section><h2>Why duplicates cannot happen</h2>
<p><b>Idempotency key.</b> Every request has a unique name. DynamoDB stores one row per name and
refuses to write it twice (<code>attribute_not_exists</code>).</p>
<p><b>Fingerprint.</b> A sha256 of the request's business fields is stored with the key, so a
reused key with different content is caught.</p>
<p><b>Version number.</b> The debit only happens if the balance is big enough and the account
was not changed since it was read. A loser retries up to 3 times.</p>
<p><b>One transaction.</b> All parts are written together or not at all: never money taken
without money given.</p>
<p><b>Append-only history.</b> Events 1, 2, 3 … can only be added. Allowed moves: RECEIVED →
VALIDATED → COMMITTED → FLAGGED, and RECEIVED or VALIDATED → REJECTED.</p></section></div>
<section><h2>Risk rules (email alerts)</h2>{
        table(
            ["Rule", "Fires when", "Marks the transfer FLAGGED"],
            [
                ["HIGH_VALUE", "One committed transfer of ₹50,000 or more", "Yes"],
                [
                    "VELOCITY",
                    "More than 5 committed transfers from one account in 60 seconds",
                    "Yes",
                ],
                ["REPLAY_STORM", "3 or more replays of one key in 10 minutes", "No"],
                ["REJECTION_BURST", "5 or more refusals for one account in 60 seconds", "No"],
            ],
        )
    }<p class="muted">The same rule for the same account emails at most once every 5 minutes.</p>
</section>
<section><h2>All 18 reason codes</h2>{codes}</section>"""
    return layout("How it works", "/learn", body)
