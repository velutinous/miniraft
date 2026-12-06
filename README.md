# miniraft

**The [Raft consensus algorithm](https://raft.github.io/raft.pdf), built from scratch in JavaScript — zero dependencies.** Leader election, log replication, and the safety rules that keep a replicated log consistent while machines fail. The exact same pure code runs in Node, in the test suite, and in a live browser visualization.

### ▶ [Watch it run — leader election, replication, partition recovery](https://velutinous.github.io/miniraft/demo/)

[![live demo](social.png)](https://velutinous.github.io/miniraft/demo/)

Click a node to cut it off. Split the cluster and watch the minority stall while the majority keeps committing. Heal it and watch the stragglers catch up — because every step is the real algorithm, not an animation.

---

## Why this is interesting

Consensus is the hard part of distributed systems: getting a set of machines to agree on an ordered log of commands even though messages are lost, delayed, and reordered, and any machine can crash at any moment. Raft is the algorithm that made this *understandable*. miniraft implements it directly from the paper:

- **Leader election** with randomized timeouts and the election restriction (a candidate with a stale log can never win).
- **Log replication** via `AppendEntries`, with the log-matching property enforced by the consistency check and conflict truncation.
- **Safe commit** — a leader only advances the commit index on entries **from its own term** (the paper's Figure 8 rule), which is the subtle bit most toy implementations get wrong.
- **Terms as a logical clock** — any message from a newer term makes a node step down.
- **PreVote (§9.6)** — before raising its term to campaign, a node first holds a *pre-election*; a node that can't win one never perturbs the cluster's term. So a partitioned server that has been timing out in isolation can't force a disruptive re-election the moment it reconnects. Try it: `node bin/raft.js prevote`.

There are **no sockets and no wall-clock time**. A node is a pure state machine: `tick()` advances a logical clock, `receive(msg)` handles an RPC, and everything it wants to send goes into an outbox. That is what lets the whole cluster run deterministically — and run unchanged in a browser.

## Install / run

```bash
git clone https://github.com/velutinous/miniraft
cd miniraft
node --test          # the full safety-property suite

node bin/raft.js simulate --nodes 5 --seed 7 --commands 8
node bin/raft.js partition          # isolate the leader, watch a re-election
node bin/raft.js prevote            # PreVote vs no PreVote, side by side
node bin/raft.js simulate --drop 0.3   # a 30%-lossy network still converges
```

```
$ node bin/raft.js partition --seed 5
partition demo: 5 nodes, seed 5
  tick 30: node 3 is leader (term 1)
  >> isolating the leader (node 3)
  tick 40: node 0 elected new leader (term 2)
  >> new leader committed a write while the old one was cut off
  >> healing the partition
  ✓ the old leader stepped down and every node converged
```

## Library

```js
import { Cluster } from "miniraft";

const cluster = new Cluster(5, { seed: 1 });
cluster.runUntil((c) => c.leader());        // run until a leader emerges
cluster.propose({ op: "set", key: "x", value: 42 });
cluster.run(30);                            // let it replicate
cluster.committed(0);                       // -> [{ op: "set", key: "x", value: 42 }]
```

A node directly, if you want to drive your own transport:

```js
import { RaftNode } from "miniraft/raft";

const node = new RaftNode("a", ["b", "c"]);
node.tick();                 // advance its logical clock
node.receive(appendEntries); // hand it an RPC
node.outbox;                 // messages it wants to send — you deliver them
```

### The deterministic simulator

`Cluster` wires N nodes to an in-memory network with configurable latency, a drop probability, and partitions — all driven by a seeded PRNG, so a given seed replays **exactly**.

| Method | What it does |
| --- | --- |
| `step()` / `run(ticks)` | advance the logical clock |
| `runUntil(pred, max)` | step until a predicate holds |
| `propose(cmd)` | send a command to the current leader |
| `leader()` / `leaders()` | the current leader / all nodes claiming leadership |
| `committed(id)` | the committed command sequence a node has applied |
| `partition([[0,1],[2,3,4]])` | cut the cluster into groups |
| `isolate(id)` / `heal()` | cut off one node / reconnect everything |

## Tested properties

`node --test` runs the safety properties of the paper against the simulator, not just happy-path examples:

- **Election Safety** — at most one leader per term, checked across the full run and over 25 seeds.
- **Log Matching + State Machine Safety** — no two nodes ever commit different commands at the same index.
- **Leader completeness through failures** — a minority partition cannot commit; after healing it catches up; committed history survives rolling leader kills.
- **Figure 8** — a leader will not commit a previous-term entry on replica count alone.
- **PreVote** — an isolated node never inflates its term, and a node returning from a partition does not disrupt a stable leader (with a contrast test showing the term running away when PreVote is off).
- **Determinism** — the same seed produces a byte-identical cluster snapshot.

Plus targeted unit tests on the vote restriction, stale-term rejection, and conflict truncation.

## Project layout

```
lib/raft.js      the RaftNode state machine (pure, no I/O, browser-safe)
lib/cluster.js   the seeded, deterministic network simulator
bin/raft.js      CLI: simulate / partition
demo/index.html  the live visualization (imports lib/ unchanged)
test/            the safety-property suite
```

## License

MIT © Luca
