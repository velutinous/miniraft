// miniraft — a from-scratch implementation of the Raft consensus algorithm.
//
// This file implements a single Raft node as a deterministic state machine.
// It performs NO I/O: time advances in discrete logical ticks via tick(), and
// messages arrive through receive(). Everything a node wants to send is pushed
// onto `this.outbox`, which the driver (lib/cluster.js) collects. That makes a
// whole cluster reproducible and testable without sockets or wall-clock time —
// and lets the exact same code run in a browser (demo/index.html).
//
// The algorithm follows the Raft paper (Ongaro & Ousterhout, "In Search of an
// Understandable Consensus Algorithm", 2014): leader election, log replication,
// and the safety rules (election restriction, log matching, commit by term).

export const FOLLOWER = "follower";
export const CANDIDATE = "candidate";
export const LEADER = "leader";

// Message types exchanged between nodes.
export const PRE_VOTE = "PreVote";
export const PRE_VOTE_REPLY = "PreVoteReply";
export const REQUEST_VOTE = "RequestVote";
export const REQUEST_VOTE_REPLY = "RequestVoteReply";
export const APPEND_ENTRIES = "AppendEntries";
export const APPEND_ENTRIES_REPLY = "AppendEntriesReply";

export class RaftNode {
  /**
   * @param {string|number} id   this node's id
   * @param {Array} peers        ids of the other nodes in the cluster
   * @param {object} [opts]
   * @param {() => number} [opts.rng]   returns 0..1; seed it for determinism
   * @param {number} [opts.electionMin] min election timeout in ticks (default 5)
   * @param {number} [opts.electionMax] max election timeout in ticks (default 10)
   * @param {number} [opts.heartbeat]   heartbeat interval in ticks (default 1)
   * @param {boolean} [opts.preVote]    run a pre-election before campaigning (default true)
   * @param {(cmd:any, store:object) => void} [opts.apply] state-machine applier
   */
  constructor(id, peers, opts = {}) {
    this.id = id;
    this.peers = peers.slice();
    this.rng = opts.rng || Math.random;
    this.electionMin = opts.electionMin ?? 5;
    this.electionMax = opts.electionMax ?? 10;
    this.heartbeatInterval = opts.heartbeat ?? 1;
    // PreVote (Raft §9.6): run a pre-election before bumping the term, so a
    // partitioned node can't disrupt the cluster with an inflated term when it
    // reconnects. On by default; set false to get the plain protocol.
    this.preVoteEnabled = opts.preVote ?? true;
    this.applyFn =
      opts.apply ||
      ((cmd, store) => {
        // Default state machine: a key/value store. Commands are
        // {op:"set", key, value} or {op:"del", key}.
        if (!cmd || typeof cmd !== "object") return;
        if (cmd.op === "set") store[cmd.key] = cmd.value;
        else if (cmd.op === "del") delete store[cmd.key];
      });

    // --- Persistent state (would survive a crash in a real system) ---
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = []; // log[i] is the (i+1)-th entry: {term, command}

    // --- Volatile state ---
    this.state = FOLLOWER;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.leaderId = null;

    // --- Leader-only volatile state ---
    this.nextIndex = {};
    this.matchIndex = {};

    // --- Candidate-only state ---
    this.votesGranted = new Set();

    // --- Pre-candidate state (PreVote) ---
    this.preVoting = false; // true while seeking pre-votes
    this.preVotesGranted = new Set();

    // --- Timers (in ticks) ---
    this.electionElapsed = 0;
    this.heartbeatElapsed = 0;
    this.electionTimeout = this._randomTimeout();

    // --- Outputs ---
    this.outbox = []; // messages to be delivered by the driver
    this.store = {}; // applied state-machine state
    this.applied = []; // ordered list of applied commands (for inspection)
  }

  // ---------------------------------------------------------------------------
  // Log helpers (1-based logical indices; index 0 means "before the log").
  // ---------------------------------------------------------------------------
  lastLogIndex() {
    return this.log.length;
  }
  termAt(index) {
    if (index <= 0 || index > this.log.length) return 0;
    return this.log[index - 1].term;
  }
  lastLogTerm() {
    return this.termAt(this.log.length);
  }

  _randomTimeout() {
    const span = this.electionMax - this.electionMin;
    return this.electionMin + Math.floor(this.rng() * (span + 1));
  }

  _send(msg) {
    this.outbox.push({ from: this.id, ...msg });
  }

  _resetElectionTimer() {
    this.electionElapsed = 0;
    this.electionTimeout = this._randomTimeout();
  }

  _becomeFollower(term) {
    this.state = FOLLOWER;
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }
    this.nextIndex = {};
    this.matchIndex = {};
    this.votesGranted = new Set();
    this.preVoting = false;
  }

  // The election timer fired. With PreVote, first hold a pre-election for the
  // *next* term without changing our own term; only a pre-vote majority lets us
  // actually campaign. Without it, campaign straight away.
  _startElection() {
    if (this.preVoteEnabled) this._startPreVote();
    else this._becomeCandidate();
  }

  // Seek pre-votes for term currentTerm+1. We do NOT raise our term or record a
  // vote here — that is the whole point: a node that cannot win a real election
  // never perturbs the cluster's term.
  _startPreVote() {
    this.preVoting = true;
    this.state = FOLLOWER;
    this.leaderId = null;
    this.preVotesGranted = new Set([this.id]);
    this._resetElectionTimer();
    if (this._hasMajority(this.preVotesGranted.size)) {
      this._becomeCandidate();
      return;
    }
    for (const peer of this.peers) {
      this._send({
        type: PRE_VOTE,
        to: peer,
        term: this.currentTerm + 1, // the term we would campaign for
        lastLogIndex: this.lastLogIndex(),
        lastLogTerm: this.lastLogTerm(),
      });
    }
  }

  _becomeCandidate() {
    this.state = CANDIDATE;
    this.preVoting = false;
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.votesGranted = new Set([this.id]);
    this._resetElectionTimer();
    // Single-node cluster: a candidate with a majority of 1 wins at once.
    if (this._hasMajority(this.votesGranted.size)) {
      this._becomeLeader();
      return;
    }
    for (const peer of this.peers) {
      this._send({
        type: REQUEST_VOTE,
        to: peer,
        term: this.currentTerm,
        lastLogIndex: this.lastLogIndex(),
        lastLogTerm: this.lastLogTerm(),
      });
    }
  }

  _becomeLeader() {
    this.state = LEADER;
    this.leaderId = this.id;
    const next = this.lastLogIndex() + 1;
    this.nextIndex = {};
    this.matchIndex = {};
    for (const peer of this.peers) {
      this.nextIndex[peer] = next;
      this.matchIndex[peer] = 0;
    }
    this.heartbeatElapsed = 0;
    this._broadcastAppend();
  }

  _clusterSize() {
    return this.peers.length + 1;
  }
  _hasMajority(count) {
    return count > this._clusterSize() / 2;
  }

  // ---------------------------------------------------------------------------
  // Client entry point: propose a command. Only a leader accepts it; the entry
  // is appended locally and replicated by the normal AppendEntries flow.
  // Returns the log index on success, or null if this node is not the leader.
  // ---------------------------------------------------------------------------
  propose(command) {
    if (this.state !== LEADER) return null;
    this.log.push({ term: this.currentTerm, command });
    this.matchIndex[this.id] = this.lastLogIndex();
    this._broadcastAppend();
    return this.lastLogIndex();
  }

  // ---------------------------------------------------------------------------
  // Logical clock: advance one tick.
  // ---------------------------------------------------------------------------
  tick() {
    if (this.state === LEADER) {
      this.heartbeatElapsed += 1;
      if (this.heartbeatElapsed >= this.heartbeatInterval) {
        this.heartbeatElapsed = 0;
        this._broadcastAppend();
      }
    } else {
      this.electionElapsed += 1;
      if (this.electionElapsed >= this.electionTimeout) {
        this._startElection();
      }
    }
    this._applyCommitted();
  }

  _broadcastAppend() {
    for (const peer of this.peers) this._sendAppend(peer);
  }

  _sendAppend(peer) {
    const nextIdx = this.nextIndex[peer] ?? this.lastLogIndex() + 1;
    const prevLogIndex = nextIdx - 1;
    const prevLogTerm = this.termAt(prevLogIndex);
    const entries = this.log.slice(prevLogIndex); // entries at indices >= nextIdx
    this._send({
      type: APPEND_ENTRIES,
      to: peer,
      term: this.currentTerm,
      prevLogIndex,
      prevLogTerm,
      entries: entries.map((e) => ({ term: e.term, command: e.command })),
      leaderCommit: this.commitIndex,
    });
  }

  // ---------------------------------------------------------------------------
  // Receive a message. May push replies to this.outbox.
  // ---------------------------------------------------------------------------
  receive(msg) {
    // Rule for all servers: if the message's term is newer, step down first.
    // A PreVote *request* carries a hypothetical term (the sender's term + 1)
    // and must never make us step down or raise our term — that is exactly the
    // disruption PreVote exists to prevent. Its reply, though, carries the
    // responder's real term, so it follows the normal rule.
    if (msg.term > this.currentTerm && msg.type !== PRE_VOTE) {
      this._becomeFollower(msg.term);
    }
    switch (msg.type) {
      case PRE_VOTE:
        return this._onPreVote(msg);
      case PRE_VOTE_REPLY:
        return this._onPreVoteReply(msg);
      case REQUEST_VOTE:
        return this._onRequestVote(msg);
      case REQUEST_VOTE_REPLY:
        return this._onRequestVoteReply(msg);
      case APPEND_ENTRIES:
        return this._onAppendEntries(msg);
      case APPEND_ENTRIES_REPLY:
        return this._onAppendEntriesReply(msg);
      default:
        return;
    }
  }

  // Grant a pre-vote if the candidate's log is at least as up-to-date AND we
  // have not heard from a current leader within a full election timeout (if we
  // had, a leader is alive and no election is warranted). We record nothing and
  // change no term — a pre-vote is a hypothetical, not a commitment.
  _onPreVote(msg) {
    const upToDate =
      msg.lastLogTerm > this.lastLogTerm() ||
      (msg.lastLogTerm === this.lastLogTerm() &&
        msg.lastLogIndex >= this.lastLogIndex());
    // msg.term is the candidate's (currentTerm + 1); it must be for a term at
    // least as new as ours would campaign for.
    const termOk = msg.term > this.currentTerm;
    const leaderMissing = this.state !== LEADER && this.electionElapsed >= this.electionMin;
    const granted = upToDate && termOk && leaderMissing;
    this._send({
      type: PRE_VOTE_REPLY,
      to: msg.from,
      term: this.currentTerm,
      preVoteGranted: granted,
    });
  }

  _onPreVoteReply(msg) {
    if (!this.preVoting) return;
    if (msg.preVoteGranted) {
      this.preVotesGranted.add(msg.from);
      // Won the pre-election: now it is safe to raise the term and campaign.
      if (this._hasMajority(this.preVotesGranted.size)) this._becomeCandidate();
    }
  }

  _onRequestVote(msg) {
    let granted = false;
    if (msg.term >= this.currentTerm) {
      const canVote = this.votedFor == null || this.votedFor === msg.from;
      // Election restriction: candidate's log must be at least as up-to-date.
      const upToDate =
        msg.lastLogTerm > this.lastLogTerm() ||
        (msg.lastLogTerm === this.lastLogTerm() &&
          msg.lastLogIndex >= this.lastLogIndex());
      if (canVote && upToDate) {
        granted = true;
        this.votedFor = msg.from;
        this._resetElectionTimer();
      }
    }
    this._send({
      type: REQUEST_VOTE_REPLY,
      to: msg.from,
      term: this.currentTerm,
      voteGranted: granted,
    });
  }

  _onRequestVoteReply(msg) {
    if (this.state !== CANDIDATE || msg.term !== this.currentTerm) return;
    if (msg.voteGranted) {
      this.votesGranted.add(msg.from);
      if (this._hasMajority(this.votesGranted.size)) this._becomeLeader();
    }
  }

  _onAppendEntries(msg) {
    // Stale leader: reject.
    if (msg.term < this.currentTerm) {
      this._send({
        type: APPEND_ENTRIES_REPLY,
        to: msg.from,
        term: this.currentTerm,
        success: false,
        matchIndex: 0,
      });
      return;
    }
    // Valid leader for this term: recognise it and defer the election.
    this.state = FOLLOWER;
    this.preVoting = false;
    this.leaderId = msg.from;
    this._resetElectionTimer();

    // Log consistency check at prevLogIndex.
    if (
      msg.prevLogIndex > 0 &&
      (msg.prevLogIndex > this.lastLogIndex() ||
        this.termAt(msg.prevLogIndex) !== msg.prevLogTerm)
    ) {
      this._send({
        type: APPEND_ENTRIES_REPLY,
        to: msg.from,
        term: this.currentTerm,
        success: false,
        matchIndex: 0,
      });
      return;
    }

    // Append any new entries, deleting conflicts (log matching property).
    let index = msg.prevLogIndex;
    for (const entry of msg.entries) {
      index += 1;
      if (index <= this.lastLogIndex()) {
        if (this.termAt(index) !== entry.term) {
          this.log.length = index - 1; // truncate the conflict and all after
          this.log.push({ term: entry.term, command: entry.command });
        }
        // else: already present and matching, skip.
      } else {
        this.log.push({ term: entry.term, command: entry.command });
      }
    }

    if (msg.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(msg.leaderCommit, this.lastLogIndex());
    }
    this._applyCommitted();

    this._send({
      type: APPEND_ENTRIES_REPLY,
      to: msg.from,
      term: this.currentTerm,
      success: true,
      matchIndex: index,
    });
  }

  _onAppendEntriesReply(msg) {
    if (this.state !== LEADER || msg.term !== this.currentTerm) return;
    if (msg.success) {
      this.matchIndex[msg.from] = Math.max(
        this.matchIndex[msg.from] || 0,
        msg.matchIndex,
      );
      this.nextIndex[msg.from] = this.matchIndex[msg.from] + 1;
      this._advanceCommit();
    } else {
      // Back off and retry from an earlier index.
      const n = this.nextIndex[msg.from] ?? this.lastLogIndex() + 1;
      this.nextIndex[msg.from] = Math.max(1, n - 1);
      this._sendAppend(msg.from);
    }
  }

  // A leader advances commitIndex to the highest N replicated on a majority,
  // but only for entries from its OWN term (the paper's Figure 8 rule).
  _advanceCommit() {
    for (let n = this.lastLogIndex(); n > this.commitIndex; n--) {
      if (this.termAt(n) !== this.currentTerm) continue;
      let count = 1; // leader itself
      for (const peer of this.peers) {
        if ((this.matchIndex[peer] || 0) >= n) count += 1;
      }
      if (this._hasMajority(count)) {
        this.commitIndex = n;
        this._applyCommitted();
        break;
      }
    }
  }

  _applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log[this.lastApplied - 1];
      if (entry) {
        this.applyFn(entry.command, this.store);
        this.applied.push(entry.command);
      }
    }
  }

  // A compact snapshot of this node, for inspection and visualisation.
  snapshot() {
    return {
      id: this.id,
      state: this.state,
      term: this.currentTerm,
      votedFor: this.votedFor,
      leaderId: this.leaderId,
      logLength: this.log.length,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      log: this.log.map((e) => e.term),
    };
  }
}
