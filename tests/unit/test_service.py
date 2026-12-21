import json

from ledger.codes import RejectionCode as C
from tests.unit.conftest import balance
from tests.unit.helpers import NOW, body


def test_not_json(service, repo):
    out = service.process_submission("s-1", "{not json", NOW)
    assert out.status == "REJECTED" and out.code == C.MESSAGE_NOT_JSON
    assert repo.get_rejection("s-1")["raw_body"] == "{not json"


def test_validation_failure_is_stored_with_field(service, repo):
    out = service.process_submission("s-1", json.dumps(body(amount_minor=0)), NOW)
    assert out.code == C.BUSINESS_AMOUNT_NOT_POSITIVE
    row = repo.get_rejection("s-1")
    assert row["code"] == "BUSINESS_AMOUNT_NOT_POSITIVE" and row["field"] == "amount_minor"
    assert row["source_account"] == "ACC-000001"


def test_validation_happens_before_any_write(service, repo):
    service.process_submission("s-1", json.dumps(body(currency="USD")), NOW)
    assert balance(repo, "ACC-000001") == 1_000_000
    assert repo.get_idempotency("key-0001-abcdef") is None


def test_same_submission_id_twice_is_safe(service, repo):
    raw = json.dumps(body(source_account="ACC-000003", dest_account="ACC-000001"))
    first = service.process_submission("s-1", raw, NOW)
    assert first.code == C.INSUFFICIENT_FUNDS
    # money arrives in between, but a redelivery of the same submission keeps its answer
    service.process_submission(
        "s-2",
        json.dumps(
            body(idempotency_key="fund-0003-xx", dest_account="ACC-000003", amount_minor=50_000)
        ),
        NOW,
    )
    again = service.process_submission("s-1", raw, NOW)
    assert again == first


def test_same_submission_id_twice_commit_then_replay(service, repo):
    raw = json.dumps(body())
    assert service.process_submission("s-1", raw, NOW).status == "COMMITTED"
    assert service.process_submission("s-1", raw, NOW).status == "REPLAYED"
    assert balance(repo, "ACC-000001") == 990_000


def test_default_clock_used(service):
    assert service.process_submission("s-1", json.dumps(body())).status == "COMMITTED"


def test_receipt_records_each_outcome(service, repo):
    raw = json.dumps(body())
    service.process_submission("m-1", raw, NOW)
    service.process_submission("m-2", raw, NOW)
    service.process_submission("m-3", json.dumps(body(amount_minor=0)), NOW)
    r1, r2, r3 = (repo.get_receipt(m) for m in ("m-1", "m-2", "m-3"))
    assert r1["status"] == "COMMITTED" and r1["transaction_id"].startswith("txn_")
    assert r2["status"] == "REPLAYED" and r2["transaction_id"] == r1["transaction_id"]
    assert r3["status"] == "REJECTED" and r3["code"] == "BUSINESS_AMOUNT_NOT_POSITIVE"
    assert r3["field"] == "amount_minor"
    assert r1["expires_at"] == int(NOW.timestamp()) + 7 * 86400


def test_receipt_first_outcome_wins_on_redelivery(service, repo):
    raw = json.dumps(body())
    service.process_submission("m-1", raw, NOW)
    again = service.process_submission("m-1", raw, NOW)  # SQS redelivery: a replay
    assert again.status == "REPLAYED"
    assert repo.get_receipt("m-1")["status"] == "COMMITTED"


def test_receipt_failure_never_changes_the_outcome(service, repo, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("table missing")

    monkeypatch.setattr(repo, "record_receipt", boom)
    out = service.process_submission("m-1", json.dumps(body()), NOW)
    assert out.status == "COMMITTED"
    assert repo.get_receipt("m-1") is None
