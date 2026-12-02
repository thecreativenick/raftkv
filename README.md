# raftkv

A replicated key-value store built on the Raft consensus algorithm, written so that it can
be tortured: every run happens inside a deterministic simulator that drops, delays and
duplicates messages, splits the network and crashes nodes, and every run's client history
is checked for linearizability. A failing seed replays the exact same bug every time.

## Status

Early scaffold. Done so far:

- A discrete-event simulator: one seeded RNG drives message delay, loss and duplication,
  named timers, partitions, crashes and restarts. Same seed, same trace.
- A linearizability checker for get/put/append histories (Wing & Gong search with
  memoisation, per key). It handles operations that never got a reply, and reports the
  longest valid prefix when a history fails.

## Planned milestones

1. Raft core: leader election, log replication and commit, as in the Raft paper (figure 2),
   running in the simulator.
2. The KV state machine with client sessions, so retried requests run exactly once, and
   linearizable reads (read index or leader lease).
3. Durable state: a write-ahead log and snapshots on disk with fsync, crash recovery, and a
   simulated disk that can lose unsynced writes and tear pages.
4. Nemesis test runner: thousands of seeds with random faults, a shrinker that cuts a failing
   schedule down to a minimal one, and a timeline page that shows what each node did.
5. Membership changes (joint consensus), then the same nodes running over real TCP on
   localhost.

## Success bar

10,000 random seeds of 5-node clusters with partitions, crashes and 30% message loss all
pass the linearizability checker, every acknowledged write survives, and a healthy cluster
elects a new leader within 1 s of simulated time after the old one dies.

## Development

```bash
pip install -e .[dev]
pytest
```
