import hashlib

from config.settings import Settings, get_settings
from ledger.canonical import canonical_json, payload_hash
from ledger.codes import MESSAGES, RejectionCode
from ledger.models import TransactionRequest, make_transaction_id
from tests.unit.helpers import body


def test_transaction_id_is_derived_from_key():
    key = "key-0001-abcdef"
    expected = "txn_" + hashlib.sha256(key.encode()).hexdigest()[:24]
    assert make_transaction_id(key) == expected
    assert TransactionRequest.from_dict(body(idempotency_key=key)).transaction_id == expected
    assert len(expected) == 28


def test_request_business_fields_exclude_memo():
    req = TransactionRequest.from_dict(body(memo="hello"))
    assert "memo" not in req.business_fields()
    assert req.memo == "hello"


def test_canonical_json_sorted_compact_utf8():
    assert canonical_json({"b": 1, "a": "₹"}) == '{"a":"₹","b":1}'


def test_hash_same_when_key_order_differs():
    a = body()
    b = dict(reversed(list(a.items())))
    assert list(a) != list(b)
    assert payload_hash(a) == payload_hash(b)


def test_hash_ignores_memo_but_not_amount():
    assert payload_hash(body(memo="x")) == payload_hash(body(memo="y"))
    assert payload_hash(body(amount_minor=1)) != payload_hash(body(amount_minor=2))


def test_every_code_has_a_message():
    assert set(MESSAGES) == set(RejectionCode)
    assert all(c.message for c in RejectionCode)
    assert len(RejectionCode) == 18


def test_settings_from_env():
    s = Settings.from_env(
        {
            "AWS_REGION": "ap-southeast-2",
            "QUEUE_URL": "q",
            "MAX_AMOUNT_MINOR": "5",
            "IDEMPOTENCY_TTL_HOURS": "",
        }
    )
    assert s.aws_region == "ap-southeast-2" and s.queue_url == "q"
    assert s.max_amount_minor == 5 and s.idempotency_ttl_hours == 24
    assert Settings.from_env({}).table_events == "TxnEvents"


def test_get_settings_cached(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("TABLE_ACCOUNTS", "X")
    assert get_settings().table_accounts == "X"
    assert get_settings() is get_settings()
    get_settings.cache_clear()
