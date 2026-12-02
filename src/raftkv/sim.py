"""Deterministic discrete-event simulator for a cluster of nodes.

Every source of nondeterminism (message delay, loss, duplication, timers, crashes) comes from
one seeded random generator, so a failing run can be replayed exactly from its seed. Nodes
never see wall-clock time; they get `now` from the simulator.
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Any, Protocol


class Process(Protocol):
    """What the simulator expects from a node."""

    def on_start(self, net: "NodeContext") -> None: ...
    def on_message(self, net: "NodeContext", src: int, msg: Any) -> None: ...
    def on_timer(self, net: "NodeContext", name: str) -> None: ...


@dataclass(order=True)
class _Event:
    time: float
    seq: int
    kind: str = field(compare=False)  # "deliver", "timer", "call"
    dst: int = field(compare=False)
    payload: Any = field(compare=False, default=None)


@dataclass
class NetworkConfig:
    min_delay: float = 0.001
    max_delay: float = 0.010
    drop_rate: float = 0.0
    duplicate_rate: float = 0.0


class NodeContext:
    """The handle a node uses to talk to the world. Bound to one node id."""

    def __init__(self, sim: "Simulator", node_id: int):
        self.sim = sim
        self.id = node_id

    @property
    def now(self) -> float:
        return self.sim.now

    @property
    def peers(self) -> list[int]:
        return [n for n in self.sim.nodes if n != self.id]

    @property
    def rng(self) -> random.Random:
        return self.sim.rng

    def send(self, dst: int, msg: Any) -> None:
        self.sim.send(self.id, dst, msg)

    def set_timer(self, name: str, delay: float) -> None:
        """(Re)arm a named timer. Re-arming cancels the earlier one."""
        self.sim.set_timer(self.id, name, delay)

    def cancel_timer(self, name: str) -> None:
        self.sim.timers.pop((self.id, name), None)


class Simulator:
    def __init__(self, seed: int, config: NetworkConfig | None = None):
        self.seed = seed
        self.rng = random.Random(seed)
        self.config = config or NetworkConfig()
        self.now = 0.0
        self.nodes: dict[int, Process] = {}
        self.up: set[int] = set()
        self.queue: list[_Event] = []
        self.seq = 0
        self.timers: dict[tuple[int, str], int] = {}  # (node, name) -> seq of live timer
        self.blocked: set[tuple[int, int]] = set()  # directed links that drop everything
        self.trace: list[tuple] = []
        self.stats = {"sent": 0, "delivered": 0, "dropped": 0}

    # setup

    def add(self, node_id: int, process: Process) -> None:
        self.nodes[node_id] = process
        self.up.add(node_id)
        process.on_start(NodeContext(self, node_id))

    # scheduling

    def _push(self, time: float, kind: str, dst: int, payload=None) -> int:
        self.seq += 1
        heapq.heappush(self.queue, _Event(time, self.seq, kind, dst, payload))
        return self.seq

    def send(self, src: int, dst: int, msg: Any) -> None:
        self.stats["sent"] += 1
        if dst not in self.nodes:
            raise KeyError(f"no node {dst}")
        cfg = self.config
        copies = 1
        if self.rng.random() < cfg.drop_rate:
            copies = 0
        elif self.rng.random() < cfg.duplicate_rate:
            copies = 2
        for _ in range(copies):
            delay = self.rng.uniform(cfg.min_delay, cfg.max_delay)
            self._push(self.now + delay, "deliver", dst, (src, msg))
        if copies == 0:
            self.stats["dropped"] += 1

    def set_timer(self, node: int, name: str, delay: float) -> None:
        self.timers[(node, name)] = self._push(self.now + delay, "timer", node, name)

    def call_at(self, time: float, fn) -> None:
        """Run fn(sim) at a simulated time: used by tests and nemeses to inject faults."""
        self._push(time, "call", -1, fn)

    # faults

    def partition(self, *groups: set[int]) -> None:
        """Split the cluster: nodes only reach nodes in their own group."""
        self.blocked = {(a, b) for a in self.nodes for b in self.nodes
                        if not any(a in g and b in g for g in groups)}
        self.trace.append((self.now, "partition", tuple(sorted(map(sorted, groups)))))

    def heal(self) -> None:
        self.blocked = set()
        self.trace.append((self.now, "heal"))

    def crash(self, node: int) -> None:
        """Stop a node: its timers and in-flight messages to it are lost."""
        self.up.discard(node)
        for key in [k for k in self.timers if k[0] == node]:
            del self.timers[key]
        self.trace.append((self.now, "crash", node))

    def restart(self, node: int, process: Process) -> None:
        """Start a fresh process for the node (it should reload its durable state)."""
        self.nodes[node] = process
        self.up.add(node)
        self.trace.append((self.now, "restart", node))
        process.on_start(NodeContext(self, node))

    # running

    def step(self) -> bool:
        if not self.queue:
            return False
        ev = heapq.heappop(self.queue)
        self.now = ev.time
        if ev.kind == "call":
            ev.payload(self)
        elif ev.kind == "timer":
            if self.timers.get((ev.dst, ev.payload)) == ev.seq and ev.dst in self.up:
                del self.timers[(ev.dst, ev.payload)]
                self.nodes[ev.dst].on_timer(NodeContext(self, ev.dst), ev.payload)
        elif ev.kind == "deliver":
            src, msg = ev.payload
            if ev.dst not in self.up or (src, ev.dst) in self.blocked:
                self.stats["dropped"] += 1
            else:
                self.stats["delivered"] += 1
                self.trace.append((self.now, "deliver", src, ev.dst, repr(msg)))
                self.nodes[ev.dst].on_message(NodeContext(self, ev.dst), src, msg)
        return True

    def run_until(self, time: float, max_events: int = 10_000_000) -> None:
        n = 0
        while self.queue and self.queue[0].time <= time:
            self.step()
            n += 1
            if n > max_events:
                raise RuntimeError("event limit reached (livelock?)")
        self.now = max(self.now, time)
