"""Transaction states and the only moves allowed between them."""

from __future__ import annotations

from enum import StrEnum


class State(StrEnum):
    RECEIVED = "RECEIVED"
    VALIDATED = "VALIDATED"
    COMMITTED = "COMMITTED"
    REJECTED = "REJECTED"
    FLAGGED = "FLAGGED"


ALLOWED: frozenset[tuple[State, State]] = frozenset(
    {
        (State.RECEIVED, State.VALIDATED),
        (State.RECEIVED, State.REJECTED),
        (State.VALIDATED, State.COMMITTED),
        (State.VALIDATED, State.REJECTED),
        (State.COMMITTED, State.FLAGGED),
    }
)


class InvalidTransition(ValueError):
    pass


def can_move(current: State | str | None, new: State | str) -> bool:
    """True if `current -> new` is allowed. None means "no events yet": only RECEIVED."""
    new = State(new)
    if current is None:
        return new is State.RECEIVED
    return (State(current), new) in ALLOWED


def assert_move(current: State | str | None, new: State | str) -> None:
    if not can_move(current, new):
        raise InvalidTransition(f"{current} -> {new} is not allowed")
