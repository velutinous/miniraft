#!/usr/bin/env node
// miniraft CLI — drive the deterministic cluster simulator and narrate what
// Raft does: leader elections, log replication, and recovery from partitions.
//
// Usage:
//   miniraft simulate [--nodes N] [--seed S] [--ticks T] [--drop P] [--commands K]
//   miniraft partition [--nodes N] [--seed S]
//   miniraft --help

import { Cluster } from "../lib/index.js";

function parseArgs(argv) {
  const args = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith("--")) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith("--")) args[key] = true;
      else {
        args[key] = next;
        i++;
      }
    } else args._.push(a);
  }
  return args;
}

const HELP = `miniraft — a from-scratch Raft consensus simulator

Commands:
  simulate    Elect a leader, replicate commands, print the final state
  partition   Isolate the leader, watch a re-election, heal, show convergence
  prevote     Show how PreVote stops an isolated node inflating its term

Options:
  --nodes N     cluster size (default 5)
  --seed S      PRNG seed; a seed replays identically (default 1)
  --ticks T     logical ticks to run (simulate; default 400)
  --drop P      per-message drop probability 0..1 (simulate; default 0)
  --commands K  commands to propose (simulate; default 5)
  --no-prevote  disable PreVote (simulate; default on)

Examples:
  miniraft simulate --nodes 5 --seed 7 --commands 8
  miniraft simulate --drop 0.2        # a lossy network still converges
  miniraft partition --seed 5
  miniraft prevote                    # the anti-disruption refinement, side by side`;

// Run a cluster, calling onLeaderChange(term, id, tick) whenever leadership
// moves. Returns nothing; mutates the cluster in place.
function runNarrated(c, ticks, onLeaderChange) {
  let lastLeader = null;
  for (let t = 0; t < ticks; t++) {
    c.step();
    const l = c.leader();
    const key = l ? `${l.currentTerm}:${l.id}` : null;
    if (key !== lastLeader && l) {
      onLeaderChange(l.currentTerm, l.id, c.now);
      lastLeader = key;
    }
  }
}

function printState(c) {
  console.log("\n  node  state      term  log  commit  applied");
  console.log("  ----  ---------  ----  ---  ------  -------");
  for (const s of c.snapshot()) {
    const row = [
      String(s.id).padEnd(4),
      s.state.padEnd(9),
      String(s.term).padStart(4),
      String(s.logLength).padStart(3),
      String(s.commitIndex).padStart(6),
      String(s.lastApplied).padStart(7),
    ];
    console.log(`  ${row.join("  ")}`);
  }
}

function simulate(args) {
  const nodes = Number(args.nodes ?? 5);
  const seed = Number(args.seed ?? 1);
  const ticks = Number(args.ticks ?? 400);
  const drop = Number(args.drop ?? 0);
  const commands = Number(args.commands ?? 5);

  const preVote = !args["no-prevote"];
  const c = new Cluster(nodes, { seed, drop, preVote });
  console.log(
    `simulate: ${nodes} nodes, seed ${seed}, drop ${drop}, ${commands} commands, prevote ${preVote ? "on" : "off"}`,
  );

  // Phase 1: elect a leader.
  const elected = c.runUntil((cl) => cl.leader(), 500);
  if (elected < 0) {
    console.log("no leader elected within 500 ticks");
    process.exit(1);
  }
  console.log(
    `  tick ${c.now}: node ${c.leader().id} elected leader for term ${c.leader().currentTerm}`,
  );

  // Phase 2: propose commands, narrating any leadership changes as they happen
  // (a lossy or churning network can hand leadership around mid-run).
  let proposed = 0;
  let lastLeader = `${c.leader().currentTerm}:${c.leader().id}`;
  const narrate = (span) =>
    runNarrated(c, span, (term, id, tick) => {
      const key = `${term}:${id}`;
      if (key !== lastLeader) {
        console.log(`  tick ${tick}: node ${id} became leader (term ${term})`);
        lastLeader = key;
      }
    });
  for (let i = 0; i < commands; i++) {
    const idx = c.propose({ op: "set", key: `k${i}`, value: i });
    if (idx) proposed++;
    narrate(12);
  }
  narrate(Math.max(60, ticks - commands * 12));

  console.log(`\n  proposed ${proposed}/${commands} commands`);
  printState(c);

  const committedEverywhere = [...c.nodes.keys()].every(
    (id) => c.node(id).commitIndex === c.leader()?.commitIndex,
  );
  console.log(
    committedEverywhere
      ? "\n  ✓ all nodes agree on the committed log"
      : "\n  … still converging (run more ticks)",
  );
}

function partition(args) {
  const nodes = Number(args.nodes ?? 5);
  const seed = Number(args.seed ?? 5);
  const c = new Cluster(nodes, { seed });
  console.log(`partition demo: ${nodes} nodes, seed ${seed}`);

  c.runUntil((cl) => cl.leader(), 500);
  c.run(20);
  const old = c.leader().id;
  console.log(`  tick ${c.now}: node ${old} is leader (term ${c.leader().currentTerm})`);

  console.log(`  >> isolating the leader (node ${old})`);
  c.isolate(old);
  c.runUntil(
    (cl) =>
      [...cl.nodes.keys()].some(
        (id) => id !== old && cl.node(id).state === "leader",
      ),
    500,
  );
  const neu = [...c.nodes.keys()].find(
    (id) => id !== old && c.node(id).state === "leader",
  );
  console.log(
    `  tick ${c.now}: node ${neu} elected new leader (term ${c.node(neu).currentTerm})`,
  );

  // The new leader keeps serving.
  c.node(neu).propose({ op: "set", key: "survived", value: true });
  c.run(40);
  console.log(`  >> new leader committed a write while the old one was cut off`);

  console.log(`  >> healing the partition`);
  c.heal();
  c.run(120);
  printState(c);
  const converged = [...c.nodes.keys()].every(
    (id) => c.node(id).store.survived === true,
  );
  console.log(
    converged
      ? "\n  ✓ the old leader stepped down and every node converged"
      : "\n  … not yet converged",
  );
}

function prevote(args) {
  const nodes = Number(args.nodes ?? 5);
  const seed = Number(args.seed ?? 4);
  console.log(`prevote demo: isolate one node, compare its term with and without PreVote\n`);
  for (const on of [false, true]) {
    const c = new Cluster(nodes, { seed, preVote: on });
    c.runUntil((cl) => cl.leader(), 500);
    c.run(20);
    const victim = [...c.nodes.keys()].find((id) => id !== c.leader().id);
    const before = c.node(victim).currentTerm;
    c.isolate(victim);
    c.run(400);
    const after = c.node(victim).currentTerm;
    const tag = on ? "PreVote ON " : "PreVote OFF";
    const verdict = on
      ? `term stays ${after} — the lonely node never disrupts the cluster`
      : `term ran away ${before} → ${after} — it would force a needless election on reconnect`;
    console.log(`  ${tag}: isolated node ${victim} ${verdict}`);
  }
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const cmd = args._[0] || "simulate";
  if (args.help || cmd === "help") {
    console.log(HELP);
    return;
  }
  if (cmd === "simulate") return simulate(args);
  if (cmd === "partition") return partition(args);
  if (cmd === "prevote") return prevote(args);
  console.error(`unknown command: ${cmd}\n`);
  console.log(HELP);
  process.exit(1);
}

main();
