"""Idempotent commit, conditional writes and the immutable event log (moto DynamoDB)."""

import json

import pytest
from botocore.exceptions import ClientError

from ledger.canonical import payload_hash
from ledger.codes import RejectionCode as C
from ledger.models import TransactionRequest
from ledger.repository import av, plain
from ledger.state_machine import InvalidTransition, State
from tests.unit.conftest import balance
from tests.unit.helpers import NOW, SETTINGS, body


def submit(service, sid="m-1", **overrides):
    return service.process_submission(sid, json.dumps(body(**overrides)), NOW)


def test_happy_path_moves_money_and_writes_3_events(service, repo):
    out = submit(service)
    assert out.status == "COMMITTED" and out.code is None
    assert balance(repo, "ACC-000001") == 990_000
    assert balance(repo, "ACC-000002") == 510_000
    events = repo.get_events(out.transaction_id)
    assert [(e["event_seq"], e["state"]) for e in events] == [
        (1, "RECEIVED"),
        (2, "VALIDATED"),
        (3, "COMMITTED"),
    ]
    assert all(e["actor"] == "worker" and e["payload_hash"] for e in events)
    txn = repo.get_transaction(out.transaction_id)
    assert txn["state"] == "COMMITTED" and txn["version"] == 1 and txn["amount_minor"] == 10_000
    assert repo.get_account("ACC-000001").version == 1
    idem = repo.get_idempotency("key-0001-abcdef")
    assert idem["transaction_id"] == out.transaction_id
    assert idem["expires_at"] == int(NOW.timestamp()) + 24 * 3600


def test_identical_second_call_is_replayed(service, repo):
    first = submit(service, "m-1")
    second = submit(service, "m-2")
    assert second.status == "REPLAYED" and second.transaction_id == first.transaction_id
    assert balance(repo, "ACC-000001") == 990_000
    assert len(repo.get_events(first.transaction_id)) == 3


def test_memo_change_is_still_a_replay(service):
    submit(service, "m-1", memo="a")
    assert submit(service, "m-2", memo="b").status == "REPLAYED"


def test_same_key_different_amount_conflicts(service, repo):
    submit(service, "m-1")
    out = submit(service, "m-2", amount_minor=20_000)
    assert out.status == "REJECTED" and out.code == C.IDEMPOTENCY_KEY_CONFLICT
    assert balance(repo, "ACC-000001") == 990_000
    assert repo.get_rejection("m-2")["code"] == "IDEMPOTENCY_KEY_CONFLICT"


def test_insufficient_funds(service, repo):
    out = submit(service, source_account="ACC-000003", dest_account="ACC-000001")
    assert out.code == C.INSUFFICIENT_FUNDS and out.field == "source_account"
    assert balance(repo, "ACC-000003") == 0
    assert repo.get_transaction(out.transaction_id) is None
    assert repo.get_events(out.transaction_id) == []
    assert repo.get_idempotency("key-0001-abcdef") is None


def test_unknown_source_account(service):
    assert submit(service, source_account="ACC-999999").code == C.ACCOUNT_NOT_FOUND


def test_unknown_dest_account(service, repo):
    out = submit(service, dest_account="ACC-999999")
    assert out.code == C.ACCOUNT_NOT_FOUND and out.field == "dest_account"
    assert balance(repo, "ACC-000001") == 1_000_000


def test_frozen_source_account(service):
    out = submit(service, source_account="ACC-000009")
    assert out.code == C.ACCOUNT_NOT_ACTIVE and out.field == "source_account"


def test_frozen_dest_account(service, repo):
    out = submit(service, dest_account="ACC-000009")
    assert out.code == C.ACCOUNT_NOT_ACTIVE and out.field == "dest_account"
    assert balance(repo, "ACC-000009") == 100_000


def test_full_balance_leaves_zero(service, repo):
    out = submit(
        service, source_account="ACC-000002", dest_account="ACC-000003", amount_minor=500_000
    )
    assert out.status == "COMMITTED"
    assert balance(repo, "ACC-000002") == 0 and balance(repo, "ACC-000003") == 500_000


def test_balance_plus_one_fails(service, repo):
    out = submit(
        service, source_account="ACC-000002", dest_account="ACC-000003", amount_minor=500_001
    )
    assert out.code == C.INSUFFICIENT_FUNDS
    assert balance(repo, "ACC-000002") == 500_000


def test_event_seq_1_cannot_be_overwritten(service, repo, ddb):
    out = submit(service)
    with pytest.raises(ClientError) as e:
        ddb.put_item(**repo._event_put(out.transaction_id, 1, State.REJECTED, "x", None))
    assert e.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert repo.get_events(out.transaction_id)[0]["state"] == "RECEIVED"


def test_committed_to_received_rejected(service, repo):
    out = submit(service)
    with pytest.raises(InvalidTransition):
        repo.append_event(out.transaction_id, "RECEIVED")
    assert len(repo.get_events(out.transaction_id)) == 3


def test_append_event_next_seq_and_flag(service, repo):
    out = submit(service)
    assert repo.append_event(out.transaction_id, "FLAGGED") == 4
    with pytest.raises(InvalidTransition):
        repo.append_event(out.transaction_id, "FLAGGED")


def test_append_event_on_new_transaction(repo):
    assert repo.append_event("txn_new", "RECEIVED") == 1
    assert repo.append_event("txn_new", "REJECTED") == 2
    with pytest.raises(InvalidTransition):
        repo.append_event("txn_other", "COMMITTED")


def test_flag_transaction_sets_state_and_event(service, repo):
    out = submit(service)
    assert repo.flag_transaction(out.transaction_id) == 4
    assert repo.get_transaction(out.transaction_id)["state"] == "FLAGGED"
    assert repo.flag_transaction(out.transaction_id) == 4  # idempotent
    assert len(repo.get_events(out.transaction_id)) == 4


def test_version_clash_retries_then_commits(repo, monkeypatch):
    req = TransactionRequest.from_dict(body())
    real_get = repo.get_account
    calls = {"n": 0}

    def stale(account_id):
        acc = real_get(account_id)
        calls["n"] += 1
        if calls["n"] <= 2 and acc:  # first attempt reads a stale version
            return acc.__class__(acc.account_id, acc.balance_minor, acc.status, acc.version + 9)
        return acc

    monkeypatch.setattr(repo, "get_account", stale)
    out = repo.commit_transfer(req, payload_hash(body()), NOW)
    assert out.status == "COMMITTED"
    assert real_get("ACC-000001").balance_minor == 990_000


def test_version_clash_exhausts_retries(repo, monkeypatch):
    req = TransactionRequest.from_dict(body())
    real_get = repo.get_account

    def always_stale(account_id):
        acc = real_get(account_id)
        return acc.__class__(acc.account_id, acc.balance_minor, acc.status, acc.version + 9)

    monkeypatch.setattr(repo, "get_account", always_stale)
    out = repo.commit_transfer(req, payload_hash(body()), NOW)
    assert out.code == C.CONCURRENT_UPDATE_RETRY_EXHAUSTED
    assert real_get("ACC-000001").balance_minor == 1_000_000


def test_commit_race_lost_on_same_key_is_replay(repo):
    """Second commit with the same key (skipping the service pre-check) is a replay."""
    req = TransactionRequest.from_dict(body())
    h = payload_hash(body())
    assert repo.commit_transfer(req, h, NOW).status == "COMMITTED"
    assert repo.commit_transfer(req, h, NOW).status == "REPLAYED"
    other = TransactionRequest.from_dict(body(amount_minor=1))
    assert repo.commit_transfer(other, payload_hash(body(amount_minor=1)), NOW).code == (
        C.IDEMPOTENCY_KEY_CONFLICT
    )
    assert repo.get_account("ACC-000001").balance_minor == 990_000


def test_transaction_row_without_idempotency_row_is_replay(repo, ddb):
    """If the TTL removed the idempotency row, the transaction row still blocks a duplicate."""
    req = TransactionRequest.from_dict(body())
    h = payload_hash(body())
    repo.commit_transfer(req, h, NOW)
    ddb.delete_item(
        TableName=SETTINGS.table_idempotency, Key={"idempotency_key": {"S": req.idempotency_key}}
    )
    assert repo.commit_transfer(req, h, NOW).status == "REPLAYED"
    assert repo.get_account("ACC-000001").balance_minor == 990_000


def test_record_rejection_once(repo):
    assert repo.record_rejection("s-1", "{}", C.MESSAGE_NOT_JSON, None, "x", NOW) is True
    assert repo.record_rejection("s-1", "{}", C.MESSAGE_NOT_JSON, None, "x", NOW) is False


def test_no_float_values():
    with pytest.raises(TypeError):
        av(1.5)
    assert av(True) == {"BOOL": True}
    assert plain({"a": {"NULL": True}, "b": {"BOOL": False}}) == {"a": None, "b": False}
    assert plain(None) is None


def test_flag_without_transaction_row_raises(repo):
    for state in ("RECEIVED", "VALIDATED", "COMMITTED"):
        repo.append_event("txn_orphan", state)
    with pytest.raises(InvalidTransition):
        repo.flag_transaction("txn_orphan")
    assert len(repo.get_events("txn_orphan")) == 3  # nothing half-written


def test_flag_rejected_transaction_not_allowed(repo):
    repo.append_event("txn_rej", "RECEIVED")
    repo.append_event("txn_rej", "REJECTED")
    with pytest.raises(InvalidTransition):
        repo.flag_transaction("txn_rej")


def test_append_event_gives_up_after_repeated_collisions(repo, monkeypatch):
    def always_collide(**_kw):
        raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "PutItem")

    monkeypatch.setattr(repo.ddb, "put_item", always_collide)
    with pytest.raises(RuntimeError):
        repo.append_event("txn_busy", "RECEIVED")


def test_unexpected_dynamodb_errors_are_raised(repo, monkeypatch):
    def throttled(**_kw):
        raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "X")

    monkeypatch.setattr(repo.ddb, "put_item", throttled)
    monkeypatch.setattr(repo.ddb, "transact_write_items", throttled)
    with pytest.raises(ClientError):
        repo.record_rejection("s-1", "{}", C.MESSAGE_NOT_JSON, None, None, NOW)
    with pytest.raises(ClientError):
        repo.commit_transfer(TransactionRequest.from_dict(body()), payload_hash(body()), NOW)


def test_get_events_pages_through_results(service, repo, monkeypatch):
    out = submit(service)
    real_query = repo.ddb.query

    def small_pages(**kw):
        return real_query(**{**kw, "Limit": 1})

    monkeypatch.setattr(repo.ddb, "query", small_pages)
    assert [e["event_seq"] for e in repo.get_events(out.transaction_id)] == [1, 2, 3]
