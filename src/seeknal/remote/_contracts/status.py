"""Run status precedence and state merging logic."""

from typing import Any

from .errors import ContractError

STATES: list[str] = [
    "submitted",
    "granted",
    "starting",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "denied",
    "timed_out",
    "lost",
]
NON_TERMINAL_ORDER: list[str] = [
    "submitted",
    "granted",
    "starting",
    "running",
]
TERMINAL_PRECEDENCE: list[str] = [
    "cancelled",
    "timed_out",
    "denied",
    "failed",
    "succeeded",
    "lost",
]
PROVISIONAL: list[str] = [
    "lost",
]


def is_terminal(state: str) -> bool:
    """Return True if state is a terminal state."""
    if state not in STATES:
        raise ContractError("unknown_status")
    return state in TERMINAL_PRECEDENCE


def merge_status(current: str, incoming: str) -> str:
    """Merge current and incoming run statuses applying precedence rules."""
    if current not in STATES or incoming not in STATES:
        raise ContractError("unknown_status")

    if current == incoming:
        return current

    curr_is_terminal = current in TERMINAL_PRECEDENCE
    inc_is_terminal = incoming in TERMINAL_PRECEDENCE

    # Both non-terminal: forward progress only
    if not curr_is_terminal and not inc_is_terminal:
        idx_curr = NON_TERMINAL_ORDER.index(current)
        idx_inc = NON_TERMINAL_ORDER.index(incoming)
        return incoming if idx_inc > idx_curr else current

    # Non-terminal to terminal: incoming wins
    if not curr_is_terminal and inc_is_terminal:
        return incoming

    # Terminal to non-terminal: never regress, current wins
    if curr_is_terminal and not inc_is_terminal:
        return current

    # Both terminal: resolve by priority in TERMINAL_PRECEDENCE (lower index = higher priority)
    idx_curr = TERMINAL_PRECEDENCE.index(current)
    idx_inc = TERMINAL_PRECEDENCE.index(incoming)
    return incoming if idx_inc < idx_curr else current
