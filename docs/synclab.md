# Sync lab

`synclab/` holds ten prototype designs for syncing turbosqlite databases between nodes, and a simulator that runs each one under injected faults and checks the result. It exists to choose a design. Nothing in it ships in the wheel.

```bash
make synclab                 # every design, every fault profile, 5 seeds per case
make synclab SEEDS=40        # more seeds
make synclab-bugs            # switch on each design's deliberate bug, name the check that catches it
make synclab-live            # the same designs as real processes: TCP sockets, kill -9, SIGSTOP

python -m synclab --design fenced-writer --workload append --profile mix --seed 7 -v
python -m synclab --design lww-hlc --workload set --profile wipe+pause --seed 3 -v
```

A failing case prints the command that reproduces it. In the simulator the same seed always gives the same run. `--profile` takes a name from the table below or several faults joined with `+`.

## How a run works

One Python process simulates 3 or 5 nodes. Time is virtual, so 50 simulated seconds take about half a second. Every node keeps its data in real turbosqlite databases; the network, the clocks and the object store are simulated.

1. Five clients send transactions for 30 simulated seconds and record when each one was sent and how it ended: `ok`, `fail` (certainly not applied) or `info` (no answer, so unknown). A client that gets no answer within 0.4 to 1.2 seconds sends the same request again, up to three times, and a refused request is sent to another node. Every design therefore has to recognize a request it has already run.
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
| `pause` | a node stops for 0.2 to 6 seconds and then carries on as if nothing happened, with everything that arrived meanwhile delivered at once; for designs that use the bucket, half the pauses begin right after the node's next write to it |
| `bucket` | the object store misbehaves, combined with pauses and crashes: reads and listings return a state up to 2 seconds old, a write that succeeded is reported as a conflict with itself, and a read returns a damaged body |
| `corrupt` | one byte of a stored log entry is changed, combined with partitions and crashes |
| `mix` | every fault the design claims to survive, at once |

One more profile, `split`, makes conditional writes non-atomic: two writers that both ask for "put if absent" within 200 ms can both be told yes. No design claims to survive it. It is there to show which designs depend on the bucket getting this right: under `split`, `object-log` broke a claim in 82 of 90 runs, while `fenced-writer` and `page-shipping` broke none in 90 each.

## Designs

| name | how it replicates | a write is acknowledged when |
|---|---|---|
| `lww-hlc` | last-writer-wins per column, ordered by hybrid logical clocks; replicas sync with one hub | it is committed locally |
| `causal-length` | a counter per row settles delete against insert, a version per column settles the value; replicas pull from each other | it is committed locally |
| `gossip` | the same merge rule, spread by broadcast and repaired by comparing range hashes | it is committed locally |
| `server-rebase` | one server orders all transactions; a client commits locally, uploads its queue and replays unconfirmed transactions on new server state | it is committed locally |
| `page-shipping` | one writer ships its WAL pages to object storage once a second; replicas apply them | it is committed on the writer |
| `fenced-writer` | page shipping with failover: a lease names the writer, put-if-absent segments stop a stale writer, snapshots let old segments be deleted | its pages are in object storage |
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

Every workload also checks `converge` (all nodes end with the same tables), `integrity` (`pragma integrity_check`) and `panic-free` (no node raised an exception). A design with compaction is also checked for `compact`: the number of objects left in the bucket at the end stays under a limit.

A design is judged only on what it claims. The merge-based designs do not claim `no-lost` for `append`, because two replicas appending to the same list at the same time keep one of the two results. `object-log` does not claim `strict-serializable` under `bucket`, because it answers a read after looking for the next log entry, and a stale bucket can say there is none. The report lists such checks as "not claimed" with the number of runs that broke them.

## Deliberate bugs

Each design has one or more switches that break it in a known way: a Raft leader that commits without a majority, segments written without a condition, a merge rule without a tie-break, a retried request that runs twice, and so on. `make synclab-bugs` runs them. A checker that fails to catch its bug is a broken checker, so the test suite runs these too.

## Real processes

`python -m synclab.live` runs the same design code outside the simulator. Every node is its own Python process with its databases in real files. Nodes talk to each other, to the bucket and to the clients over TCP on localhost. The harness process holds the bucket, the clients and a switch that every node-to-node message passes through, which is where partitions, loss, duplicates and delays are applied.

| fault | in the simulator | with real processes |
|---|---|---|
| crash | an exception between two durable steps | `SIGKILL` at any moment, also inside a SQLite commit or a page write |
| pause | the node's events are held back | `SIGSTOP`, then `SIGCONT` |
| wipe | the node's databases are dropped | `SIGKILL`, then the node's directory is deleted |
| partition, network | messages dropped in the event queue | frames dropped, duplicated or delayed in the switch |
| clock | an offset on the node's clock | an offset sent to the process, added to its wall clock |
| bucket | the same `Bucket` class in both | |

The history is checked by the same checkers. Runs take real time (15 seconds of load and 10 quiet seconds by default) and a seed fixes the workload and the choice of faults, not the timing, so a failing run may not repeat. `make synclab-live` runs every design and workload once under `mix`.

## fenced-writer in detail

`fenced-writer` is the design with the most rules, and each rule below is there because a run broke without it. Its deliberate bugs switch the rules off one at a time.

- **One history.** Segment `n` is written with put-if-absent. A new writer first writes an empty fence segment at the end of the log, so a stale writer's next segment hits a conflict.
- **A second look after the fence.** A node can be paused between taking the lease and writing its fence. If two snapshots are taken meanwhile, the slot it aims at has been deleted and its put-if-absent succeeds in the middle of deleted history. So a new writer updates the manifest once more after its fence, and gives up if someone else holds it by then (`no-confirm`).
- **Fences are never deleted.** The sweep removes segments below the snapshot but keeps every fence, because a stale writer's next put-if-absent goes to exactly that slot (`drop-fences`).
- **Segments are chained.** Each segment carries a link that names the one before it. A node that applied something else at an index sees a mismatch at the next index and restores from the snapshot.
- **Reads go through the manifest.** A read-only batch is answered after a conditional write to the manifest succeeds. Looking for the next segment is not enough when the bucket returns stale reads.
- **A retried request runs once.** The `done` table lives in the replicated pages, so any writer knows what the last one already ran (`replay`).
- **Objects carry a checksum.** A read with a bad checksum counts as a failed read (`no-checksum`).

The simulator did not produce a violation for the old read path (a plain read of the next segment), so that rule rests on the argument and not on a failing run.

## What is not covered

- The bucket is a model. Real object stores may fail in ways the four modeled ones do not, and persistent damage to a stored object is not modeled: a segment that is lost for good stops `fenced-writer` at that index.
- Compaction exists only in `fenced-writer`. The other log-based designs replay from the first entry after a wipe.
- No membership changes. The set of nodes is fixed for a run.
- A wiped node gets a new identity. A client that retries a request across a wipe of a merge-based replica can see it applied twice; those designs remember requests per node, not per cluster.
- The real-process tier runs on one machine. It has no real disks failing, no power loss (the RAM-first chaos tests cover torn log writes) and no real network between hosts.
