import pytest

from ledger.state_machine import ALLOWED, InvalidTransition, State, assert_move, can_move


@pytest.mark.parametrize("a,b", sorted(ALLOWED))
def test_allowed_moves(a, b):
    assert can_move(a, b)
    assert_move(a, b)


def test_exactly_five_moves():
    assert len(ALLOWED) == 5


@pytest.mark.parametrize(
    "a,b",
    [
        (State.COMMITTED, State.RECEIVED),
        (State.REJECTED, State.COMMITTED),
        (State.RECEIVED, State.COMMITTED),
        (State.FLAGGED, State.COMMITTED),
        (State.COMMITTED, State.COMMITTED),
    ],
)
def test_forbidden_moves(a, b):
    assert not can_move(a, b)
    with pytest.raises(InvalidTransition):
        assert_move(a, b)


def test_first_event_must_be_received():
    assert can_move(None, "RECEIVED")
    assert not can_move(None, "COMMITTED")
