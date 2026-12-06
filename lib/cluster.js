// A deterministic, in-memory simulation of a Raft cluster.
//
// No sockets and no wall clock: time is a logical tick counter, and the
// "network" is a queue of in-flight messages with per-message latency. The
// whole thing is driven by a seeded PRNG, so a given seed replays exactly —
// which is what makes the safety properties in test/ reproducible. The same
// lib/raft.js runs here and in the browser demo.

import { RaftNode, LEADER } from "./raft.js";

// mulberry32: a tiny, fast, seedable PRNG. Deterministic across engines.
export function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class Cluster {
  /**
   * @param {number} n              number of nodes (ids 0..n-1)
   * @param {object} [opts]
   * @param {number} [opts.seed]        PRNG seed (default 1)
   * @param {number} [opts.minLatency]  min message delay in ticks (default 1)
   * @param {number} [opts.maxLatency]  max message delay in ticks (default 2)
   * @param {number} [opts.drop]        per-message drop probability (default 0)
   * @param {number} [opts.electionMin] see RaftNode (default 6)
   * @param {number} [opts.electionMax] see RaftNode (default 12)
   * @param {number} [opts.heartbeat]   see RaftNode (default 1)
   */
  constructor(n, opts = {}) {
    this.seed = opts.seed ?? 1;
    this.minLatency = opts.minLatency ?? 1;
    this.maxLatency = opts.maxLatency ?? 2;
    this.drop = opts.drop ?? 0;
    this.now = 0;
    this.netRng = mulberry32(this.seed ^ 0x9e3779b9);
    this.inflight = []; // {deliverAt, msg}
    this.leaderHistory = new Map(); // term -> Set(ids that were leader in it)

    const ids = Array.from({ length: n }, (_, i) => i);
    this.nodes = new Map();
    // Every node sits in group 0 until partition() moves it.
    this.groups = new Map(ids.map((id) => [id, 0]));

    for (const id of ids) {
      const peers = ids.filter((x) => x !== id);
      const rng = mulberry32((this.seed + (id + 1) * 0x85ebca6b) >>> 0);
      this.nodes.set(
        id,
        new RaftNode(id, peers, {
          rng,
          electionMin: opts.electionMin ?? 6,
          electionMax: opts.electionMax ?? 12,
          heartbeat: opts.heartbeat ?? 1,
          preVote: opts.preVote,
          apply: opts.apply,
        }),
      );
    }
  }

  node(id) {
    return this.nodes.get(id);
  }

  _latency() {
    const span = this.maxLatency - this.minLatency;
    return this.minLatency + Math.floor(this.netRng() * (span + 1));
  }

  // Route everything currently sitting in node outboxes into the network,
  // honouring the current partition map and the drop probability.
  _routeOutboxes() {
    for (const node of this.nodes.values()) {
      if (node.outbox.length === 0) continue;
      for (const msg of node.outbox) {
        const sameGroup = this.groups.get(msg.from) === this.groups.get(msg.to);
        if (!sameGroup) continue; // partitioned: silently lost
        if (this.netRng() < this.drop) continue; // dropped
        this.inflight.push({ deliverAt: this.now + this._latency(), msg });
      }
      node.outbox.length = 0;
    }
  }

  // Advance the simulation by one tick.
  step() {
    this.now += 1;

    // 1. Deliver messages scheduled for this tick.
    const due = [];
    const rest = [];
    for (const item of this.inflight) {
      (item.deliverAt <= this.now ? due : rest).push(item);
    }
    this.inflight = rest;
    for (const { msg } of due) {
      const target = this.nodes.get(msg.to);
      // A partition that formed after a message was in flight still cuts it.
      if (target && this.groups.get(msg.from) === this.groups.get(msg.to)) {
        target.receive(msg);
      }
    }

    // 2. Advance every node's logical clock.
    for (const node of this.nodes.values()) node.tick();

    // 3. Push all resulting messages onto the wire.
    this._routeOutboxes();

    // 4. Record who is leader, for the one-leader-per-term invariant.
    for (const node of this.nodes.values()) {
      if (node.state === LEADER) {
        if (!this.leaderHistory.has(node.currentTerm)) {
          this.leaderHistory.set(node.currentTerm, new Set());
        }
        this.leaderHistory.get(node.currentTerm).add(node.id);
      }
    }
    return this;
  }

  run(ticks) {
    for (let i = 0; i < ticks; i++) this.step();
    return this;
  }

  // Step until predicate(this) is true, or give up after maxTicks.
  // Returns the number of ticks taken, or -1 if it never became true.
  runUntil(predicate, maxTicks = 1000) {
    for (let i = 0; i < maxTicks; i++) {
      if (predicate(this)) return i;
      this.step();
    }
    return predicate(this) ? maxTicks : -1;
  }

  // Nodes that currently believe they are leader.
  leaders() {
    return [...this.nodes.values()].filter((n) => n.state === LEADER);
  }

  // The leader of the highest term, if any (the one a client should talk to).
  leader() {
    let best = null;
    for (const n of this.leaders()) {
      if (!best || n.currentTerm > best.currentTerm) best = n;
    }
    return best;
  }

  // True once a single stable leader exists and no competing leader remains.
  hasStableLeader() {
    const ls = this.leaders();
    if (ls.length !== 1) return false;
    const term = ls[0].currentTerm;
    // No other node thinks it leads an equal-or-higher term.
    return ls[0].currentTerm === term;
  }

  // Propose a command to the current leader. Returns the log index or null.
  propose(command) {
    const l = this.leader();
    return l ? l.propose(command) : null;
  }

  // The committed command sequence as seen by a node.
  committed(id) {
    const n = this.nodes.get(id);
    return n.log.slice(0, n.commitIndex).map((e) => e.command);
  }

  // --- Fault injection -------------------------------------------------------

  // Partition the cluster into groups, e.g. partition([[0,1],[2,3,4]]).
  // Nodes in different groups cannot exchange messages.
  partition(groups) {
    let label = 0;
    for (const group of groups) {
      for (const id of group) this.groups.set(id, label);
      label += 1;
    }
    return this;
  }

  // Remove all partitions: every node can talk to every other node again.
  heal() {
    for (const id of this.nodes.keys()) this.groups.set(id, 0);
    return this;
  }

  // Isolate a single node (its own group); everyone else shares a group.
  isolate(id) {
    for (const other of this.nodes.keys()) this.groups.set(other, 0);
    this.groups.set(id, 1);
    return this;
  }

  snapshot() {
    return [...this.nodes.values()].map((n) => n.snapshot());
  }
}
