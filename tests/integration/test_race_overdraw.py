"""20 threads x 100,000 from an account with 500,000 -> exactly 5 commits, never negative."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier

import pytest

from ledger.codes import RejectionCode as C
from simulator.producer import transfer
from tests.integration.conftest import get_balance

pytestmark = pytest.mark.integration
N = 20


def test_race_overdraw(service, make_accounts, ddb, settings, run_id):
    src, dst = make_accounts([500_000, 0])
    now = datetime.now(UTC)
    bodies = [
        json.dumps(transfer(now, src, dst, 100_000, key=f"{run_id}-od-{i:03d}")) for i in range(N)
    ]
    barrier = Barrier(N)

    def go(i):
        barrier.wait()
        return service.process_submission(f"{run_id}-sub-{i}", bodies[i])

    with ThreadPoolExecutor(N) as pool:
        outs = list(pool.map(go, range(N)))
    rest = [o for o in outs if o.status != "COMMITTED"]
    assert {o.code for o in rest} <= {C.INSUFFICIENT_FUNDS, C.CONCURRENT_UPDATE_RETRY_EXHAUSTED}
    assert sum(o.status == "COMMITTED" for o in outs) <= 5
    assert get_balance(ddb, settings, src) >= 0

    # A real client resends a transfer that ran out of retries. Same key, so it is safe:
    # it can never be applied twice.
    for i, o in enumerate(outs):
        if o.code == C.CONCURRENT_UPDATE_RETRY_EXHAUSTED:
            outs[i] = service.process_submission(f"{run_id}-retry-{i}", bodies[i])
    committed = [o for o in outs if o.status == "COMMITTED"]
    assert len(committed) == 5, [(o.status, o.code) for o in outs]
    assert all(o.code == C.INSUFFICIENT_FUNDS for o in outs if o.status != "COMMITTED")
    assert get_balance(ddb, settings, src) == 0
    assert get_balance(ddb, settings, dst) == 500_000
