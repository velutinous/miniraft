import { test } from "node:test";
import assert from "node:assert/strict";
import { Cluster } from "../lib/cluster.js";
import {
  RaftNode,
  LEADER,
  PRE_VOTE,
  REQUEST_VOTE,
  APPEND_ENTRIES,
} from "../lib/raft.js";

// --- Shared invariant helpers ------------------------------------------------

// Election Safety: no two distinct nodes are leader in the same term.
function assertOneLeaderPerTerm(cluster) {
  for (const [term, ids] of cluster.leaderHistory) {
    assert.ok(
      ids.size <= 1,
      `term ${term} had multiple leaders: ${[...ids].join(", ")}`,
    );
  }
}

// Log Matching + State Machine Safety: every node's committed prefix agrees
// with every other node's committed prefix at every shared index.
function assertNoDivergence(cluster) {
  const committed = [...cluster.nodes.keys()].map((id) => cluster.committed(id));
  const maxLen = Math.max(...committed.map((c) => c.length));
  for (let i = 0; i < maxLen; i++) {
    let seen;
    for (const log of committed) {
      if (i >= log.length) continue;
      const v = JSON.stringify(log[i]);
      if (seen === undefined) seen = v;
      else assert.equal(v, seen, `divergence at committed index ${i}`);
    }
  }
}

// --- Leader election ---------------------------------------------------------

test("a cluster elects exactly one leader", () => {
  const c = new Cluster(5, { seed: 7 });
  const took = c.runUntil((cl) => cl.leaders().length === 1, 500);
  assert.ok(took >= 0, "no leader within 500 ticks");
  c.run(30); // let it stabilise
  assert.equal(c.leaders().length, 1);
  assertOneLeaderPerTerm(c);
});

test("a single-node cluster becomes leader immediately", () => {
  const c = new Cluster(1, { seed: 1 });
  // It still has to wait out its randomized election timeout, then wins its
  // own vote (a majority of one) with no messages exchanged.
  const took = c.runUntil((cl) => cl.leaders().length === 1, 50);
  assert.ok(took >= 0 && took <= 13, `single node took ${took} ticks`);
  assert.equal(c.leader().id, 0);
});

test("election safety holds across many seeds", () => {
  for (let seed = 0; seed < 25; seed++) {
    const c = new Cluster(5, { seed });
    c.run(300);
    assertOneLeaderPerTerm(c);
    assert.equal(c.leaders().length, 1, `seed ${seed}: not exactly one leader`);
  }
});

// --- Log replication ---------------------------------------------------------

test("proposed commands replicate and commit on every node", () => {
  const c = new Cluster(5, { seed: 3 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);

  for (let i = 0; i < 5; i++) {
    const idx = c.propose({ op: "set", key: `k${i}`, value: i });
    assert.ok(idx, "leader rejected a proposal");
    c.run(15);
  }
  c.run(40);

  for (const id of c.nodes.keys()) {
    const n = c.node(id);
    assert.equal(n.commitIndex, 5, `node ${id} committed ${n.commitIndex}/5`);
    assert.equal(n.store.k4, 4, `node ${id} state machine not applied`);
  }
  assertNoDivergence(c);
});

test("non-leaders reject proposals", () => {
  const c = new Cluster(3, { seed: 2 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const leaderId = c.leader().id;
  for (const id of c.nodes.keys()) {
    if (id === leaderId) continue;
    assert.equal(c.node(id).propose({ op: "set", key: "x", value: 1 }), null);
  }
});

// --- Fault tolerance ---------------------------------------------------------

test("a minority partition cannot commit; it catches up after healing", () => {
  const c = new Cluster(5, { seed: 11 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);

  // Force a known leader into the majority side by isolating two nodes.
  const leaderId = c.leader().id;
  const others = [...c.nodes.keys()].filter((id) => id !== leaderId);
  const minority = others.slice(0, 2); // 2 nodes cut off
  const majority = [leaderId, ...others.slice(2)]; // 3 nodes, still a quorum
  c.partition([majority, minority]);
  c.run(40);

  // The majority can still elect/keep a leader and commit.
  const majLeader = majority
    .map((id) => c.node(id))
    .find((n) => n.state === LEADER);
  assert.ok(majLeader, "majority lost its leader");
  const idx = majLeader.propose({ op: "set", key: "quorum", value: "yes" });
  assert.ok(idx);
  c.run(40);
  assert.ok(majLeader.commitIndex >= idx, "majority failed to commit");

  // The isolated minority must NOT have that entry committed.
  for (const id of minority) {
    assert.ok(
      c.node(id).store.quorum === undefined,
      `isolated node ${id} committed without a quorum`,
    );
  }

  // Heal and let the stragglers catch up.
  c.heal();
  c.run(120);
  assertNoDivergence(c);
  for (const id of c.nodes.keys()) {
    assert.equal(c.node(id).store.quorum, "yes", `node ${id} did not catch up`);
  }
  assertOneLeaderPerTerm(c);
});

test("the cluster re-elects after the leader is isolated", () => {
  const c = new Cluster(5, { seed: 5 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const oldLeader = c.leader().id;

  c.isolate(oldLeader);
  // A new leader must emerge among the remaining four.
  const took = c.runUntil(
    (cl) =>
      [...cl.nodes.keys()].some(
        (id) => id !== oldLeader && cl.node(id).state === LEADER,
      ),
    500,
  );
  assert.ok(took >= 0, "no re-election after isolating the leader");
  const newLeader = [...c.nodes.keys()].find(
    (id) => id !== oldLeader && c.node(id).state === LEADER,
  );
  assert.notEqual(newLeader, oldLeader);
  assert.ok(c.node(newLeader).currentTerm > c.node(oldLeader).currentTerm);

  // Heal: the old leader must step down and converge.
  c.heal();
  c.run(120);
  assertOneLeaderPerTerm(c);
  assertNoDivergence(c);
});

test("committed history survives rolling leader failures", () => {
  const c = new Cluster(5, { seed: 9 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);

  let written = 0;
  for (let round = 0; round < 3; round++) {
    const l = c.leader();
    assert.ok(l, `round ${round}: no leader`);
    for (let i = 0; i < 3; i++) {
      if (c.propose({ op: "set", key: `r${round}-${i}`, value: 1 })) written++;
      c.run(10);
    }
    c.run(30);
    // Kill the current leader and let another take over.
    c.isolate(l.id);
    c.runUntil(
      (cl) =>
        [...cl.nodes.keys()].some(
          (id) => id !== l.id && cl.node(id).state === LEADER,
        ),
      500,
    );
    c.heal();
    c.run(40);
  }
  c.run(60);
  assertOneLeaderPerTerm(c);
  assertNoDivergence(c);
  // Whatever committed must be identical everywhere; at least something did.
  assert.ok(written > 0);
  const lengths = [...c.nodes.keys()].map((id) => c.node(id).commitIndex);
  assert.ok(Math.max(...lengths) > 0, "nothing ever committed");
});

// --- Determinism -------------------------------------------------------------

test("the same seed replays identically", () => {
  const run = () => {
    const c = new Cluster(5, { seed: 42 });
    c.runUntil((cl) => cl.leader(), 500);
    c.run(20);
    for (let i = 0; i < 4; i++) {
      c.propose({ op: "set", key: `k${i}`, value: i });
      c.run(12);
    }
    c.run(30);
    return JSON.stringify(c.snapshot());
  };
  assert.equal(run(), run());
});

// --- Targeted unit tests on the node's safety rules --------------------------

test("RequestVote is denied to a candidate with a stale log", () => {
  // A follower whose log is ahead must reject a candidate that is behind.
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5 });
  n.currentTerm = 2;
  n.log = [
    { term: 1, command: "a" },
    { term: 2, command: "b" },
  ];
  n.receive({
    type: REQUEST_VOTE,
    from: 1,
    term: 2,
    lastLogIndex: 1, // shorter / older
    lastLogTerm: 1,
  });
  const reply = n.outbox.find((m) => m.type === "RequestVoteReply");
  assert.equal(reply.voteGranted, false);
});

test("RequestVote is granted to an up-to-date candidate", () => {
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5 });
  n.currentTerm = 2;
  n.log = [{ term: 1, command: "a" }];
  n.receive({
    type: REQUEST_VOTE,
    from: 1,
    term: 3,
    lastLogIndex: 2,
    lastLogTerm: 3,
  });
  const reply = n.outbox.find((m) => m.type === "RequestVoteReply");
  assert.equal(reply.voteGranted, true);
  assert.equal(n.votedFor, 1);
  assert.equal(n.currentTerm, 3);
});

test("a stale AppendEntries from an old term is rejected", () => {
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5 });
  n.currentTerm = 5;
  n.receive({
    type: APPEND_ENTRIES,
    from: 1,
    term: 3,
    prevLogIndex: 0,
    prevLogTerm: 0,
    entries: [],
    leaderCommit: 0,
  });
  const reply = n.outbox.find((m) => m.type === "AppendEntriesReply");
  assert.equal(reply.success, false);
  assert.equal(reply.term, 5);
});

test("a conflicting follower entry is overwritten by the leader's", () => {
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5 });
  n.currentTerm = 2;
  n.log = [
    { term: 1, command: "a" },
    { term: 1, command: "WRONG" }, // conflicts with the leader at index 2
  ];
  n.receive({
    type: APPEND_ENTRIES,
    from: 1,
    term: 2,
    prevLogIndex: 1,
    prevLogTerm: 1,
    entries: [{ term: 2, command: "b" }],
    leaderCommit: 2,
  });
  assert.equal(n.log.length, 2);
  assert.equal(n.log[1].command, "b");
  assert.equal(n.log[1].term, 2);
  assert.equal(n.commitIndex, 2);
});

test("a leader only commits an entry from its own term by majority", () => {
  // Figure 8 rule: a leader must not consider an older-term entry committed
  // on replica count alone — only an entry from currentTerm drives commit.
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5 });
  n.state = LEADER;
  n.currentTerm = 3;
  n.leaderId = 0;
  // Index 1 is from an older term; index 2 is from the current term.
  n.log = [
    { term: 1, command: "old" },
    { term: 3, command: "new" },
  ];
  n.nextIndex = { 1: 3, 2: 3 };
  n.matchIndex = { 1: 1, 2: 0 };

  // Follower 1 reports it has index 1 (the old-term entry) only.
  n._advanceCommit();
  assert.equal(n.commitIndex, 0, "committed an old-term entry on count alone");

  // Now a majority also has index 2 (current term) -> both commit.
  n.matchIndex = { 1: 2, 2: 0 };
  n._advanceCommit();
  assert.equal(n.commitIndex, 2);
});

// --- PreVote (Raft §9.6): a partitioned node must not disrupt the cluster -----

test("PreVote keeps an isolated node from inflating its term", () => {
  const c = new Cluster(5, { seed: 4 }); // preVote on by default
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const victim = [...c.nodes.keys()].find((id) => id !== c.leader().id);
  const termAtIsolation = c.node(victim).currentTerm;

  c.isolate(victim);
  c.run(400); // long enough for many would-be elections

  // With PreVote it can never win a pre-election alone, so it never campaigns
  // and its term stays put.
  assert.equal(
    c.node(victim).currentTerm,
    termAtIsolation,
    "isolated node inflated its term despite PreVote",
  );
  assert.notEqual(c.node(victim).state, LEADER);
});

test("without PreVote, an isolated node's term runs away (shows the problem)", () => {
  const c = new Cluster(5, { seed: 4, preVote: false });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const victim = [...c.nodes.keys()].find((id) => id !== c.leader().id);
  const termAtIsolation = c.node(victim).currentTerm;

  c.isolate(victim);
  c.run(400);

  // The plain protocol lets the lonely node campaign over and over, so its term
  // climbs without bound — exactly what PreVote prevents.
  assert.ok(
    c.node(victim).currentTerm > termAtIsolation + 5,
    `expected runaway term, got ${c.node(victim).currentTerm} vs ${termAtIsolation}`,
  );
});

test("a reconnecting node does not disrupt a stable leader (PreVote)", () => {
  const c = new Cluster(5, { seed: 8 });
  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const leaderId = c.leader().id;
  const leaderTerm = c.leader().currentTerm;
  const victim = [...c.nodes.keys()].find((id) => id !== leaderId);

  c.isolate(victim); // cut off a follower (majority remains)
  c.run(300);
  c.heal(); // it comes back with its term un-inflated
  c.run(120);

  // The same leader is still leading at the same term: the returning node
  // rejoined as a follower without forcing an election.
  assert.equal(c.leader().id, leaderId, "leadership changed on reconnect");
  assert.equal(c.leader().currentTerm, leaderTerm, "term jumped on reconnect");
  assertOneLeaderPerTerm(c);
  assertNoDivergence(c);
});

test("a pre-vote is denied while a leader is being heard, granted when it's gone", () => {
  const n = new RaftNode(0, [1, 2], { rng: () => 0.5, electionMin: 5 });
  n.currentTerm = 3;
  // Just heard from a leader: timer fresh -> deny, and do not change our term.
  n.electionElapsed = 0;
  n.receive({ type: PRE_VOTE, from: 1, term: 4, lastLogIndex: 0, lastLogTerm: 0 });
  let reply = n.outbox.at(-1);
  assert.equal(reply.type, "PreVoteReply");
  assert.equal(reply.preVoteGranted, false);
  assert.equal(n.currentTerm, 3, "a pre-vote request must not change our term");

  // No leader heard for a full timeout: grant.
  n.outbox.length = 0;
  n.electionElapsed = 6;
  n.receive({ type: PRE_VOTE, from: 1, term: 4, lastLogIndex: 0, lastLogTerm: 0 });
  reply = n.outbox.at(-1);
  assert.equal(reply.preVoteGranted, true);
  assert.equal(n.currentTerm, 3, "granting a pre-vote must not change our term");
  assert.equal(n.votedFor, null, "a pre-vote must not record a real vote");
});
