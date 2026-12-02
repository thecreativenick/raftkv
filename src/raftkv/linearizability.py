"""Linearizability checker for a key-value store.

A history is a list of operations, each with the time the client called it and the time it
saw the reply. An operation whose reply never came (timeout, crash) has `ret = None`: it may
or may not have taken effect, at any point after its call.

The checker is the Wing & Gong search with Lowe's memoisation of (linearized set, state),
as in Knossos and Porcupine. Linearizability is local, so each key is checked on its own,
which keeps the search small.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

INF = float("inf")


@dataclass(frozen=True)
class Op:
    client: int
    kind: str  # "get", "put", "append"
    key: str
    value: Any  # argument for put/append; observed result for get
    call: float
    ret: float | None  # None: no reply seen (indeterminate)


def apply(state: str | None, op: Op) -> tuple[bool, str | None]:
    """Run op against the model. Returns (consistent with what the client saw, new state)."""
    if op.kind == "get":
        if op.ret is None:
            return True, state  # an unacknowledged read tells us nothing
        return op.value == state, state
    if op.kind == "put":
        return True, op.value
    if op.kind == "append":
        return True, (state or "") + op.value
    raise ValueError(f"unknown op kind {op.kind!r}")


@dataclass
class Result:
    ok: bool
    key: str | None = None  # the first key that failed
    longest_prefix: list[Op] | None = None  # the longest linearization found for it


def check(history: list[Op], max_states: int = 2_000_000) -> Result:
    by_key: dict[str, list[Op]] = {}
    for op in history:
        by_key.setdefault(op.key, []).append(op)
    for key in sorted(by_key):
        ok, best = check_key(by_key[key], max_states)
        if not ok:
            return Result(False, key, best)
    return Result(True)


def check_key(ops: list[Op], max_states: int = 2_000_000) -> tuple[bool, list[Op]]:
    # Reads without a reply can always be linearized (or left out); drop them.
    ops = [o for o in ops if not (o.kind == "get" and o.ret is None)]
    n = len(ops)
    if n == 0:
        return True, []
    ret = [o.ret if o.ret is not None else INF for o in ops]
    pending_required = sum(1 for o in ops if o.ret is not None)
    seen: set[tuple[int, Any]] = set()
    best: list[int] = []

    # Depth-first search over (set of linearized ops, model state).
    stack: list[tuple[int, Any, list[int]]] = [(0, None, [])]
    while stack:
        done, state, order = stack.pop()
        if len(order) > len(best):
            best = order
        # Success once every op that returned is linearized; the rest may never happen.
        if sum(1 for i in order if ops[i].ret is not None) == pending_required:
            return True, [ops[i] for i in order]
        if (done, state) in seen:
            continue
        seen.add((done, state))
        if len(seen) > max_states:
            raise RuntimeError("search space too large; split the history")
        # An op can go next only if it was called before every remaining op returned.
        deadline = min((ret[i] for i in range(n) if not done >> i & 1), default=INF)
        for i in range(n):
            if done >> i & 1 or ops[i].call > deadline:
                continue
            ok, new_state = apply(state, ops[i])
            if ok:
                stack.append((done | 1 << i, new_state, order + [i]))
    return False, [ops[i] for i in best]
