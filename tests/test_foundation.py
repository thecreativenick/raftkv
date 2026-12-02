import random

import pytest

from raftkv import NetworkConfig, Op, Simulator, check, check_key


class Gossip:
    """Toy process: floods the highest number it has seen and re-sends on a timer."""

    def __init__(self, value):
        self.value = value

    def on_start(self, net):
        net.set_timer("tick", net.rng.uniform(0.01, 0.02))

    def on_message(self, net, src, msg):
        self.value = max(self.value, msg)

    def on_timer(self, net, name):
        for p in net.peers:
            net.send(p, self.value)
        net.set_timer("tick", 0.02)


def run_gossip(seed, drop=0.3):
    sim = Simulator(seed, NetworkConfig(drop_rate=drop, duplicate_rate=0.1))
    nodes = {i: Gossip(i * 10) for i in range(5)}
    for i, n in nodes.items():
        sim.add(i, n)
    sim.run_until(2.0)
    return sim, nodes


def test_same_seed_same_trace():
    a, _ = run_gossip(7)
    b, _ = run_gossip(7)
    c, _ = run_gossip(8)
    assert a.trace == b.trace and a.stats == b.stats
    assert a.trace != c.trace


def test_gossip_converges_despite_loss():
    _, nodes = run_gossip(1)
    assert {n.value for n in nodes.values()} == {40}


def test_partition_blocks_and_heal_restores():
    sim = Simulator(3)
    nodes = {i: Gossip(i) for i in range(4)}
    for i, n in nodes.items():
        sim.add(i, n)
    sim.partition({0, 1}, {2, 3})
    sim.run_until(1.0)
    assert [n.value for n in nodes.values()] == [1, 1, 3, 3]
    sim.heal()
    sim.run_until(2.0)
    assert {n.value for n in nodes.values()} == {3}


def test_crash_stops_timers_and_delivery():
    sim = Simulator(5)
    nodes = {i: Gossip(i) for i in range(3)}
    for i, n in nodes.items():
        sim.add(i, n)
    sim.crash(2)
    sim.run_until(1.0)
    assert nodes[0].value == 1 and nodes[2].value == 2
    sim.call_at(1.5, lambda s: s.restart(2, nodes[2]))
    sim.run_until(3.0)
    assert {n.value for n in nodes.values()} == {2}


def test_rearming_a_timer_cancels_the_old_one():
    fired = []

    class P:
        def on_start(self, net):
            net.set_timer("t", 1.0)
            net.set_timer("t", 2.0)

        def on_message(self, net, src, msg):
            pass

        def on_timer(self, net, name):
            fired.append(net.now)

    sim = Simulator(0)
    sim.add(0, P())
    sim.run_until(5)
    assert fired == [2.0]


# linearizability

def W(c, v, call, ret, key="x"):
    return Op(c, "put", key, v, call, ret)


def R(c, v, call, ret, key="x"):
    return Op(c, "get", key, v, call, ret)


def test_sequential_history():
    assert check([W(0, "a", 0, 1), R(1, "a", 2, 3), W(0, "b", 4, 5), R(1, "b", 6, 7)]).ok


def test_stale_read_after_write_returned_is_not_linearizable():
    res = check([W(0, "a", 0, 1), W(0, "b", 2, 3), R(1, "a", 4, 5)])
    assert not res.ok and res.key == "x"
    assert len(res.longest_prefix) == 2


def test_concurrent_ops_may_go_either_way():
    # The read overlaps the write, so it can see the old or the new value.
    assert check([W(0, "a", 0, 1), W(1, "b", 2, 10), R(2, "a", 3, 4)]).ok
    assert check([W(0, "a", 0, 1), W(1, "b", 2, 10), R(2, "b", 3, 4)]).ok


def test_reads_cannot_flip_back():
    # Two sequential reads during one write: once "b" is seen, "a" cannot come back.
    h = [W(0, "a", 0, 1), W(1, "b", 2, 10), R(2, "b", 3, 4), R(2, "a", 5, 6)]
    assert not check(h).ok


def test_indeterminate_write_may_or_may_not_happen():
    lost = W(0, "b", 2, None)
    assert check([W(0, "a", 0, 1), lost, R(1, "a", 3, 4)]).ok
    assert check([W(0, "a", 0, 1), lost, R(1, "b", 100, 101)]).ok
    # ...but it cannot take effect before it was called.
    assert not check([W(0, "a", 0, 1), R(1, "b", 1.5, 1.8), lost]).ok


def test_append_order():
    h = [Op(0, "append", "k", "1", 0, 1), Op(1, "append", "k", "2", 0.5, 2),
         R(2, "21", 3, 4, key="k")]
    assert check(h).ok
    h[-1] = R(2, "12", 3, 4, key="k")
    assert check(h).ok
    h[-1] = R(2, "2", 3, 4, key="k")
    assert not check(h).ok


def test_keys_are_independent():
    h = [W(0, "a", 0, 1, key="x"), W(0, "a", 0, 1, key="y"), R(1, None, 2, 3, key="y")]
    res = check(h)
    assert not res.ok and res.key == "y"


@pytest.mark.parametrize("seed", range(20))
def test_random_atomic_register_histories_pass(seed):
    """Histories produced by a truly atomic register, with random overlaps, must pass."""
    rng = random.Random(seed)
    state, t, ops = None, 0.0, []
    for i in range(12):
        call = t + rng.random()
        point = call + rng.random()  # the instant the op takes effect
        ret = point + rng.random()
        if rng.random() < 0.5:
            v = f"v{i}"
            ops.append((point, W(rng.randrange(3), v, call, ret)))
        else:
            ops.append((point, R(rng.randrange(3), None, call, ret)))
        t = call + rng.random() * 0.5
    final = []
    for point, op in sorted(ops, key=lambda p: p[0]):
        if op.kind == "put":
            state = op.value
        else:
            op = Op(op.client, "get", op.key, state, op.call, op.ret)
        final.append(op)
    ok, order = check_key(final)
    assert ok and len(order) == len(final)
