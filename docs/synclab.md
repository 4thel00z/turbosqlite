# Sync lab

`synclab/` holds ten prototype designs for syncing turbosqlite databases between nodes, and a simulator that runs each one under injected faults and checks the result. It exists to choose a design. Nothing in it ships in the wheel.

```bash
make synclab                 # every design, every fault profile, 5 seeds per case
make synclab SEEDS=40        # more seeds
make synclab-bugs            # switch on each design's deliberate bug, name the check that catches it

python -m synclab --design fenced-writer --workload append --profile mix --seed 7 -v
```

A failing case prints the command that reproduces it. The same seed always gives the same run.

## How a run works

One Python process simulates 3 or 5 nodes. Time is virtual, so 50 simulated seconds take about half a second. Every node keeps its data in real turbosqlite databases; the network, the clocks and the object store are simulated.

1. Five clients send transactions for 30 simulated seconds and record when each one was sent and how it ended: `ok`, `fail` (certainly not applied) or `info` (no answer, so unknown).
2. Meanwhile a nemesis injects faults every 0.5 to 3 seconds.
3. Five seconds before the clients stop, all faults are healed. After another 20 quiet seconds the final state of every node is read.
4. Checkers compare the recorded history and the final states with what the design claims.

## Faults

| profile | what happens |
|---|---|
| `partition` | a random group of nodes is cut off from the rest, in both directions or one; cut-off nodes may also lose the object store |
| `crash` | a node dies, either at once or after a set number of its next durable steps (a database write, a page write, a message, a store request), so it can die in the middle of a handler; it loses its memory and any open transaction |
| `clock` | a node's wall clock jumps forward or backward, by milliseconds or by up to five minutes |
| `network` | messages are lost, duplicated and delayed by up to 300 ms; object store requests time out, and a timed-out request may still take effect seconds later |
| `wipe` | a node loses its whole disk and starts empty |
| `corrupt` | one byte of a stored log entry is changed, combined with partitions and crashes |
| `mix` | every fault the design claims to survive, at once |

## Designs

| name | how it replicates | a write is acknowledged when |
|---|---|---|
| `lww-hlc` | last-writer-wins per column, ordered by hybrid logical clocks; replicas sync with one hub | it is committed locally |
| `causal-length` | a counter per row settles delete against insert, a version per column settles the value; replicas pull from each other | it is committed locally |
| `gossip` | the same merge rule, spread by broadcast and repaired by comparing range hashes | it is committed locally |
| `server-rebase` | one server orders all transactions; a client commits locally, uploads its queue and replays unconfirmed transactions on new server state | it is committed locally |
| `page-shipping` | one writer ships its WAL pages to object storage once a second; replicas apply them | it is committed on the writer |
| `fenced-writer` | page shipping with failover: a lease names the writer, and put-if-absent segments stop a stale writer | its pages are in object storage |
| `object-log` | every node uploads batches of statements; put-if-absent log entries give them one order | its batch is in the shared log |
| `raft-statements` | Raft over SQL statements | a majority stored it |
| `raft-pages` | Raft over WAL pages; the leader runs ahead on a working copy | a majority stored it |
| `raft-repair` | Raft with a checksum per log entry, background scrubbing and repair from peers | a majority stored it |

## Workloads and checks

| workload | transactions | checks |
|---|---|---|
| `set` | inserts of unique rows | `no-lost`: every acknowledged insert is in every final state. `no-phantom`: nothing else is. `bounded-loss`: an insert lost to a wipe was acknowledged shortly before it |
| `append` | one to three reads and appends on a few lists | `serializable`: every list a client saw is a prefix of the final list, and the read and write dependencies between transactions have no cycle. `strict-serializable`: still no cycle with real-time order added. `no-lost`, `no-dup`, `no-garbage`, `session-order` |
| `churn` | inserts, column updates and deletes on documents | `private-exact`: a row only one client writes ends as that client left it. `paired-exact`: when one client writes `title` and another writes `body` of the same row, both last writes survive. `valid`: every final value was written by someone |

Every workload also checks `converge` (all nodes end with the same tables), `integrity` (`pragma integrity_check`) and `panic-free` (no node raised an exception).

A design is judged only on what it claims. The merge-based designs do not claim `no-lost` for `append`, because two replicas appending to the same list at the same time keep one of the two results. The report lists such checks as "not claimed" with the number of runs that broke them.

## Deliberate bugs

Each design has a switch that breaks it in a known way: a Raft leader that commits without a majority, segments written without a condition, a merge rule without a tie-break, and so on. `make synclab-bugs` runs them. A checker that fails to catch its bug is a broken checker, so the test suite runs these too.

## What the simulator does not cover

- Real sockets, real processes and real `kill -9`. A crash here falls between two durable steps of a handler, never inside a single SQLite commit; the RAM-first chaos tests cover that part.
- The object store is modeled as correct: conditional writes are atomic and reads see the latest write.
- No membership changes, no log compaction and no snapshots. A wiped node replays from the first segment or log entry.
- Clients never retry, so duplicate requests from clients are not exercised.
