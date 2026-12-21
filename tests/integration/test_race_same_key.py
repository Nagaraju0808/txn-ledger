"""50 threads send the same body at the same moment -> exactly one commit."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Barrier

import pytest

from simulator.producer import transfer
from tests.integration.conftest import get_balance

pytestmark = pytest.mark.integration
N = 50


def test_race_same_key(service, make_accounts, ddb, settings, run_id):
    src, dst = make_accounts([1_000_000, 0])
    raw = json.dumps(transfer(datetime.now(UTC), src, dst, 10_000, key=f"{run_id}-same"))
    barrier = Barrier(N)

    def go(i):
        barrier.wait()
        return service.process_submission(f"{run_id}-sub-{i}", raw)

    with ThreadPoolExecutor(N) as pool:
        outs = list(pool.map(go, range(N)))
    statuses = [o.status for o in outs]
    assert statuses.count("COMMITTED") == 1, statuses
    assert statuses.count("REPLAYED") == N - 1, statuses
    assert get_balance(ddb, settings, src) == 990_000
    assert get_balance(ddb, settings, dst) == 10_000
