"""Dashboard Lambda: login, read-only data, HTML escaping (moto DynamoDB + SQS)."""

import base64
import hashlib
import io
import json
import subprocess
import sys
import zipfile
from urllib.parse import urlencode

import boto3
import pytest

from dashboard import app
from ledger.codes import RejectionCode as C
from scripts.deploy_dashboard import PACKAGE_FILES, build_zip
from tests.unit.conftest import REGION
from tests.unit.helpers import NOW, body

PASSWORD = "correct horse battery"
HASH = hashlib.sha256(PASSWORD.encode()).hexdigest()


def basic(user, password):
    return "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("DASHBOARD_PASSWORD_SHA256", HASH)
    monkeypatch.setenv("DASHBOARD_USER", "admin")


@pytest.mark.parametrize(
    "header, ok",
    [
        (basic("admin", PASSWORD), True),
        (basic("admin", "wrong"), False),
        (basic("root", PASSWORD), False),
        ("Basic !!!notbase64", False),
        ("Basic " + base64.b64encode(b"no-colon").decode(), False),
        ("Bearer abc", False),
        (None, False),
    ],
)
def test_authorized(header, ok):
    assert app.authorized(header, "admin", HASH) is ok


def test_fail_closed_without_password_hash():
    assert app.authorized(basic("admin", PASSWORD), "admin", "") is False


def test_handler_shows_login_form(env):
    resp = app.handler({"headers": {}})
    assert resp["statusCode"] == 401
    assert '<form method="post" action="/login">' in resp["body"]
    assert "WWW-Authenticate" not in resp["headers"]  # Function URLs rewrite it anyway


def post_login(username, password, b64=False, now=1_000):
    form = urlencode({"username": username, "password": password})
    return app.handler(
        {
            "rawPath": "/login",
            "requestContext": {"http": {"method": "POST"}},
            "isBase64Encoded": b64,
            "body": base64.b64encode(form.encode()).decode() if b64 else form,
        },
        now=now,
    )


@pytest.mark.parametrize("b64", [False, True])
def test_login_sets_secure_cookie_and_redirects(env, b64):
    resp = post_login("admin", PASSWORD, b64)
    assert resp["statusCode"] == 303 and resp["headers"]["Location"] == "/"
    [cookie] = resp["cookies"]
    assert cookie.startswith("txn_session=")
    for attr in ("HttpOnly", "Secure", "SameSite=Strict", "Path=/"):
        assert attr in cookie


def test_wrong_password_shows_error(env):
    resp = post_login("admin", "nope")
    assert resp["statusCode"] == 401 and "Wrong username or password" in resp["body"]
    assert "cookies" not in resp
    assert post_login("root", PASSWORD)["statusCode"] == 401


def test_session_cookie_grants_access(env, ddb):
    token = post_login("admin", PASSWORD, now=1_000)["cookies"][0].split(";")[0]
    ok = app.handler({"cookies": [token]}, ddb=ddb, sqs=None, now=2_000)
    assert ok["statusCode"] == 200 and "Sign out" in ok["body"]
    via_header = app.handler({"headers": {"Cookie": "a=b; " + token}}, ddb=ddb, sqs=None, now=2_000)
    assert via_header["statusCode"] == 200
    expired = app.handler({"cookies": [token]}, now=1_000 + app.SESSION_SECONDS + 1)
    assert expired["statusCode"] == 401


def test_forged_or_stale_sessions_rejected(env, monkeypatch):
    now = 5_000
    good = app.make_session(HASH, now)
    assert app.valid_session(good, HASH, now)
    exp, _, sig = good.partition(".")
    assert not app.valid_session(f"{int(exp) + 9999}.{sig}", HASH, now)  # tampered expiry
    assert not app.valid_session("garbage", HASH, now)
    assert not app.valid_session("abc.def", HASH, now)
    assert not app.valid_session(good, "0" * 64, now)  # password changed -> logged out
    assert not app.valid_session(good, "", now)


def test_logout_clears_cookie():
    resp = app.handler({"rawPath": "/logout"})
    assert resp["statusCode"] == 303 and "Max-Age=0" in resp["cookies"][0]


def test_password_ok_fails_closed():
    assert not app.password_ok("admin", PASSWORD, "admin", "")


def test_handler_renders_data(env, ddb, service, monkeypatch):
    out = service.process_submission("s-1", json.dumps(body()), NOW)
    service.process_submission("s-2", json.dumps(body(amount_minor=0)), NOW)
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.create_queue(QueueName="txn-submissions")["QueueUrl"]
    monkeypatch.setenv("QUEUE_URL", url)
    resp = app.handler({"headers": {"Authorization": basic("admin", PASSWORD)}}, ddb=ddb, sqs=sqs)
    assert resp["statusCode"] == 200
    page = resp["body"]
    assert resp["headers"]["Cache-Control"] == "no-store"
    assert "Healthy" in page and "₹16,000.00" in page  # 1,600,000 paise conserved
    assert out.transaction_id in page
    assert "ACC-000009" in page and "FROZEN" in page
    assert "BUSINESS_AMOUNT_NOT_POSITIVE" in page
    assert "₹9,900.00" in page  # ACC-000001 after a ₹100 transfer


def test_event_history_and_bad_txn_param(env, ddb, service):
    out = service.process_submission("s-1", json.dumps(body()), NOW)
    auth = {"Authorization": basic("admin", PASSWORD)}
    page = app.handler(
        {"headers": auth, "queryStringParameters": {"txn": out.transaction_id}}, ddb=ddb, sqs=None
    )["body"]
    assert "Event history" in page and "VALIDATED" in page
    page = app.handler(
        {"headers": auth, "queryStringParameters": {"txn": "<script>"}}, ddb=ddb, sqs=None
    )["body"]
    assert "Event history" not in page and "<script>" not in page


def test_html_is_escaped(env, ddb, repo):
    repo.record_rejection("s-x", "{}", C.SCHEMA_UNKNOWN_FIELD, "<img src=x>", "<b>bad</b>", NOW)
    page = app.handler({"headers": {"authorization": basic("admin", PASSWORD)}}, ddb=ddb, sqs=None)[
        "body"
    ]
    assert "<img src=x>" not in page and "&lt;img src=x&gt;" in page
    assert "<b>bad</b>" not in page


def test_queue_depth_handles_errors():
    class Broken:
        def get_queue_attributes(self, **_):
            raise RuntimeError("no access")

    assert app.queue_depth(Broken(), "https://q")["visible"] == "error"
    assert app.queue_depth(None, "")["visible"] == "n/a"


def test_rupees():
    assert app.rupees(1_000_000) == "₹10,000.00"
    assert app.rupees(5) == "₹0.05"
    assert app.rupees(-150) == "-₹1.50"
    assert app.rupees(None) == ""


def test_package_has_files_and_imports_without_dotenv(tmp_path):
    data = build_zip()
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        assert sorted(zf.namelist()) == sorted(PACKAGE_FILES)
        zf.extractall(tmp_path)
    assert build_zip() == data  # reproducible
    code = (
        "import sys\n"
        "class Block:\n"
        "    def find_spec(self, name, *a):\n"
        "        if name == 'dotenv' or name.startswith('dotenv.'):\n"
        "            raise ImportError('dotenv is not in the Lambda runtime')\n"
        "sys.meta_path.insert(0, Block())\n"
        "import dashboard.app\n"
        "print('ok')\n"
    )
    res = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True)
    assert res.stdout.strip() == "ok", res.stderr
