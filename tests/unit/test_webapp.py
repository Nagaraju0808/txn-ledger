"""The web app's interactive pages, end to end in moto: the app only puts messages on the
queue; the real LedgerService (as the worker would) processes them; the app shows results."""

import hashlib
import re
from urllib.parse import parse_qs, urlencode, urlparse

import boto3
import pytest

from dashboard import app, ui
from ledger.codes import RejectionCode as C
from tests.unit.conftest import REGION, balance
from tests.unit.helpers import NOW

PASSWORD = "correct horse battery"
HASH = hashlib.sha256(PASSWORD.encode()).hexdigest()
T = int(NOW.timestamp())


@pytest.fixture
def web(monkeypatch, ddb, service):
    monkeypatch.setenv("DASHBOARD_PASSWORD_SHA256", HASH)
    monkeypatch.setenv("DASHBOARD_USER", "admin")
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.create_queue(QueueName="txn-submissions")["QueueUrl"]
    monkeypatch.setenv("QUEUE_URL", url)
    session = app.make_session(HASH, T)

    class Web:
        cookie = f"{app.SESSION_COOKIE}={session}"
        csrf = app.csrf_token(HASH, session)

        def get(self, path, query=None, **kw):
            ev = {"rawPath": path, "cookies": [self.cookie], "queryStringParameters": query}
            ev.update(kw)
            return app.handler(ev, ddb=ddb, sqs=sqs, now=T)

        def post(self, path, form, cookie=True, headers=None):
            ev = {
                "rawPath": path,
                "requestContext": {"http": {"method": "POST"}},
                "body": urlencode(form),
                "headers": headers or {},
            }
            if cookie:
                ev["cookies"] = [self.cookie]
            return app.handler(ev, ddb=ddb, sqs=sqs, now=T)

        def work(self):
            """Act as the worker: process and delete everything in the queue."""
            done = 0
            while True:
                msgs = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])
                if not msgs:
                    return done
                for m in msgs:
                    service.process_submission(m["MessageId"], m["Body"], NOW)
                    sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
                    done += 1

    return Web()


def follow(resp):
    assert resp["statusCode"] == 303, resp.get("body", "")[:300]
    loc = urlparse(resp["headers"]["Location"])
    return loc.path, {k: v[0] for k, v in parse_qs(loc.query).items()}


def send_form(web, **over):
    form = {
        "csrf": web.csrf,
        "mode": "form",
        "source_account": "ACC-000001",
        "dest_account": "ACC-000002",
        "amount": "250.50",
        "idempotency_key": "web-test-0001",
        "memo": "hi",
    }
    form.update(over)
    return web.post("/send", form)


def test_send_form_page_lists_accounts_and_carries_csrf(web):
    page = web.get("/send")["body"]
    assert "ACC-000009 · FROZEN" in page and f'value="{web.csrf}"' in page
    assert "&quot;amount_minor&quot;: 25000" in page  # the raw sample message


def test_send_then_track_waits_then_shows_every_step(web, repo):
    path, q = follow(send_form(web))
    assert path.startswith("/track/") and q["t"] == str(T)
    waiting = web.get(path, q)["body"]
    assert "Waiting for the worker" in waiting and 'http-equiv="refresh" content="2"' in waiting
    assert web.work() == 1
    page = web.get(path, q)["body"]
    assert "COMMITTED" in page and "All 12 checks passed" in page and "refresh" not in page
    assert "ACC-000001 now ₹9,749.50" in page  # 25,050 paise left ACC-000001
    assert balance(repo, "ACC-000001") == 1_000_000 - 25_050
    assert "Send the same request again" in page


def test_send_again_gives_replay_and_changed_amount_gives_conflict(web):
    path, q = follow(send_form(web))
    web.work()
    page = web.get(path, q)["body"]
    raws = re.findall(r'name="raw" value="([^"]*)"', page)
    assert len(raws) == 2
    import html

    same, changed = (html.unescape(r) for r in raws)
    p2, q2 = follow(web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": same}))
    p3, q3 = follow(web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": changed}))
    web.work()
    replay = web.get(p2, q2)["body"]
    assert "REPLAYED" in replay and "Seen this key before" in replay
    conflict = web.get(p3, q3)["body"]
    assert "IDEMPOTENCY_KEY_CONFLICT" in conflict and "Key already used" in conflict


@pytest.mark.parametrize(
    "over, code, step",
    [
        ({"amount": "0"}, C.BUSINESS_AMOUNT_NOT_POSITIVE, "Checks failed"),
        ({"amount": "abc"}, C.FORMAT_INVALID_TYPE, "Checks failed"),
        ({"idempotency_key": "short"}, C.FORMAT_INVALID_IDEMPOTENCY_KEY, "Checks failed"),
        ({"source_account": "ACC-000003"}, C.INSUFFICIENT_FUNDS, "The write was refused"),
        ({"source_account": "ACC-000009"}, C.ACCOUNT_NOT_ACTIVE, "The write was refused"),
    ],
)
def test_rejections_show_the_step_that_failed(web, over, code, step):
    path, q = follow(send_form(web, **over))
    web.work()
    page = web.get(path, q)["body"]
    assert "REJECTED" in page and code.value in page and step in page
    assert "The message as received" in page


def test_raw_json_not_json_is_rejected_and_shown(web):
    path, q = follow(web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": "<oops>"}))
    web.work()
    page = web.get(path, q)["body"]
    assert "MESSAGE_NOT_JSON" in page and "&lt;oops&gt;" in page and "<oops>" not in page


def test_track_hints_when_the_worker_seems_stopped(web):
    path, _ = follow(send_form(web))
    page = web.get(path, {"t": str(T - 120)})["body"]
    assert "worker may be stopped" in page


def test_posts_need_session_and_csrf(web):
    assert web.post("/send", {"csrf": "wrong", "mode": "json", "raw": "{}"})["statusCode"] == 403
    no_cookie = web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": "{}"}, cookie=False)
    assert no_cookie["statusCode"] == 401
    basic = "Basic " + __import__("base64").b64encode(f"admin:{PASSWORD}".encode()).decode()
    via_basic = web.post(
        "/send", {"mode": "json", "raw": "{}"}, cookie=False, headers={"Authorization": basic}
    )
    assert via_basic["statusCode"] == 403  # Basic auth may read, never send
    assert web.work() == 0  # nothing reached the queue


def test_empty_or_huge_body_is_refused_before_sending(web):
    assert web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": " "})["statusCode"] == 400
    big = "x" * (app.MAX_RAW_BODY + 1)
    assert web.post("/send", {"csrf": web.csrf, "mode": "json", "raw": big})["statusCode"] == 400
    assert web.work() == 0


def test_scenario_replay_batch(web, repo):
    path, q = follow(web.post("/scenarios/replay", {"csrf": web.csrf}))
    assert path == "/batch/replay" and len(q["ids"].split(",")) == 5
    assert "Waiting for the worker: 0 of 5" in web.get(path, q)["body"]
    web.work()
    page = web.get(path, q)["body"]
    assert ">REPLAYED</span> 4" in page and ">COMMITTED</span> 1" in page  # summary
    assert page.count(">REPLAYED<") == 1 + 4 and page.count(">COMMITTED<") == 1 + 1
    assert "Healthy" in page
    assert balance(repo, "ACC-000001") == 1_000_000 - 1_234


def test_scenario_invalid_compares_with_expected_codes(web):
    path, q = follow(web.post("/scenarios/invalid", {"csrf": web.csrf}))
    web.work()
    page = web.get(path, q)["body"]
    assert page.count("as expected") == 13 and "different" not in page


@pytest.mark.parametrize("mode", ["normal", "conflict", "race", "overdraw", "burst"])
def test_every_scenario_runs(web, mode):
    path, q = follow(web.post(f"/scenarios/{mode}", {"csrf": web.csrf}))
    web.work()
    page = web.get(path, q)["body"]
    assert "Waiting for the worker" not in page and "Ledger after the run" in page


def test_unknown_scenario_and_bad_ids(web):
    assert web.post("/scenarios/nuke", {"csrf": web.csrf})["statusCode"] == 404
    assert web.get("/batch/replay", {"ids": "../../etc"})["statusCode"] == 404
    assert web.get("/batch/nope", {"ids": "0" * 8})["statusCode"] == 404
    assert web.get("/track/not-a-message-id")["statusCode"] == 404
    assert web.get("/txn/<script>")["statusCode"] == 404
    assert web.get("/nothing")["statusCode"] == 404


def test_static_pages(web):
    scen = web.get("/scenarios")["body"]
    assert "ACC-000002 holds ₹5,000.00 right now, so at most 2 can succeed" in scen
    assert all(sc["title"] in scen for sc in ui.SCENARIOS.values())
    learn = web.get("/learn")["body"]
    assert all(c.value in learn for c in C)
    unknown = web.get("/txn/txn_" + "0" * 24)["body"]
    assert "No such transaction" in unknown


def test_amount_value():
    assert app.amount_value("250") == 25_000
    assert app.amount_value("0.05") == 5
    assert app.amount_value(" -5 ") == -500
    assert app.amount_value("1.234") == "1.234"  # sent as typed: the worker refuses it
    assert app.amount_value("abc") == "abc"


def test_step_groups_cover_every_code():
    assert ui.CHECK_CODES | ui.KEY_CODES | ui.WRITE_CODES == set(C)
    assert ui.WRITE_CODES == {
        C.ACCOUNT_NOT_FOUND,
        C.ACCOUNT_NOT_ACTIVE,
        C.INSUFFICIENT_FUNDS,
        C.CONCURRENT_UPDATE_RETRY_EXHAUSTED,
    }
