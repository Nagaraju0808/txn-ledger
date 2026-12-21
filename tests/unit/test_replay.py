"""The same message 10 times: money moves once."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from ledger.codes import RejectionCode as C
from ledger.demo import SEEDED_TOTAL
from scripts.report import build_report
from tests.unit.conftest import balance
from tests.unit.helpers import NOW, SETTINGS, body


def test_same_message_ten_times(service, repo, ddb):
    raw = json.dumps(body(amount_minor=25_000))
    outs = [service.process_submission(f"msg-{i}", raw, NOW) for i in range(10)]
    statuses = [o.status for o in outs]
    assert statuses.count("COMMITTED") == 1 and statuses.count("REPLAYED") == 9
    assert len({o.transaction_id for o in outs}) == 1
    assert len(ddb.scan(TableName=SETTINGS.table_transactions)["Items"]) == 1
    assert len(repo.get_events(outs[0].transaction_id)) == 3
    assert balance(repo, "ACC-000001") == 975_000
    assert balance(repo, "ACC-000002") == 525_000
    assert build_report(ddb, SETTINGS)["balance_total"] == SEEDED_TOTAL


def test_threads_same_body_commit_once(threaded_service):
    """moto race, one call at a time: 20 threads, same body -> 1 COMMITTED, 19 REPLAYED."""
    service, repo = threaded_service
    raw = json.dumps(body(amount_minor=1_000))
    barrier = Barrier(20)

    def go(i):
        barrier.wait()
        return service.process_submission(f"race-{i}", raw, NOW).status

    with ThreadPoolExecutor(20) as pool:
        statuses = list(pool.map(go, range(20)))
    assert statuses.count("COMMITTED") == 1 and statuses.count("REPLAYED") == 19
    assert balance(repo, "ACC-000001") == 999_000


def test_threads_overdraw_never_negative(threaded_service):
    """In-process race (moto, one call at a time): 10 x 100,000 from an account with 500,000."""
    service, repo = threaded_service
    barrier = Barrier(10)

    def go(i):
        barrier.wait()
        raw = json.dumps(
            body(
                idempotency_key=f"overdraw-{i:04d}",
                source_account="ACC-000002",
                dest_account="ACC-000003",
                amount_minor=100_000,
            )
        )
        return service.process_submission(f"od-{i}", raw, NOW)

    with ThreadPoolExecutor(10) as pool:
        outs = list(pool.map(go, range(10)))
    committed = [o for o in outs if o.status == "COMMITTED"]
    others = {o.code for o in outs if o.status != "COMMITTED"}
    assert others <= {C.INSUFFICIENT_FUNDS, C.CONCURRENT_UPDATE_RETRY_EXHAUSTED}
    assert balance(repo, "ACC-000002") == 500_000 - 100_000 * len(committed) >= 0
    assert balance(repo, "ACC-000003") == 100_000 * len(committed)
    assert len(committed) <= 5
