# Accord

`internal/accord` implements the Accord protocol (CEP-15), following the
design of Apache Cassandra's accord library (`cassandra-accord`:
`primitives`, `local`, `messages`, `coordinate`) and its integration in
Cassandra (`service/accord`). EPaxos was used only for background. The
Java code is a reference: the Go code reuses its concepts and message
names, not its class structure.

## Command lifecycle and storage

Every Accord command moves through these statuses on a replica:

`NotDefined` → `PreAccepted` → `Accepted` → `Committed` → `Stable` → `PreApplied` → `Applied` *(or `Invalidated` if cancelled)*

**Every** state change is kept in memory (the command stores' `cmds`) **and** synced to
disk in the Accord journal (`BatchJournal`, group-committed into a single
`fsync`) *before* the replica replies, and replayed into memory on restart.
Only `Applied` writes rows into the user's DB table:

| Status | In memory (command stores)? | On disk (Accord journal)? | Written to user DB table? |
| --- | --- | --- | --- |
| `PreAccepted` / `Accepted` | Yes | Yes | No |
| `Committed` / `Stable` | Yes | Yes | No |
| `PreApplied` | Yes (has `Writes`) | Yes (has `Writes`) | No (waiting on earlier deps) |
| `Applied` | Yes (until truncated/forgotten) | Yes (until truncated/forgotten) | **Yes** |

Why early phases must be synced to disk before replying:
- **`PreAccepted`:** if a replica voted `FastVote = true` only in memory,
  crashed, and restarted with `NotDefined`, a recovery would see
  `FastVote = false` and could wrongly invalidate a fast-path transaction.
- **`Accepted` / `Promised`:** just like Paxos, forgetting an accepted
  proposal or promised ballot across a crash would break consensus.

Once an `Applied` command becomes `Durable` everywhere, it is later
truncated (after `RetainApplied`, default 1 min) to just its ID, status,
and timestamp, and eventually forgotten (removed from memory and journal)
once below the durability sync-point bound.

Memory holds every command, but not necessarily all of each (`cache.go`,
Cassandra's `AccordCache`): past a budget (`Config.CacheBytes`, the
server's `-accord-cache-size`, by default 10% of the container's memory as
Cassandra's `accord.cache_size` is 10% of the heap), the heavy fields of
finished commands (dependencies, writes, result, the transaction's
statements) are dropped, least recently used first, and read back from the
journal when needed (`AccordCommandStore.loadCommand`).
- **Which:** `Invalidated` commands, `Applied` sync points (never sent
  again, never informed durable), and `Applied` transactions durable at
  every replica (until then the progress log may send their writes again),
  once their latest record is written.
- **What stays:** what every scan of a store reads: status, timestamps,
  ballots, keys, the transaction's kind, keys and ranges, its scope (absent:
  every key). Lists of ranges are shared between records by their encoding
  (`intern.go`): a node keeping 29,000 sync points over the same 41 tables
  held a copy each, 380 MB.
- **Read back:** by `get` (every handler's entry), by the handlers that
  answer with a command's outcome or dependencies (status, recovery, the
  progress log's re-sending), and before a command is saved again: a record
  is never written without them. Shrinking happens between handlers (when
  one releases the store) and at every progress-log tick (for what became
  shrinkable once its record was written, in an idle store), never under a
  handler. A journal that keeps itself compact (`SelfCompacting`, the
  segment journal) is never rewritten whole by the stores: that would read
  every command back at once.
- **Replay:** the journal is read one record at a time (`CommandLoader`,
  the replay into `AccordCache`), each store kept within its budget as it
  goes: a long journal is never held decoded at once.
- **Observed:** `cache_bytes`, `shrunk`, `reloaded` in
  `system_views.accord_stats` and `/metrics`. The test suites run with
  `ACCORD_TEST_CACHE_BYTES=1` shrink every finished command at once.

## Protocol

- **Timestamps** (`primitives.go`): epoch, hybrid logical clock, node,
  ordered in that order. Each node's clock ticks in microseconds: every
  new timestamp is the maximum of the current wall clock, `last + 1`, and
  `after + 1` (for any timestamp it must follow). Whenever a node receives
  a remote timestamp, it advances `last` to at least that value. Two nodes
  can produce the same HLC: the node breaks the tie between timestamps.
  Cells, though, carry the HLC alone, so a transaction's writes take a
  separate write HLC, strictly above every conflicting write applied
  before it and decided once for all replicas (`UniqueHLC`, see "HLC
  order" below). An earlier clock gave every value a 10-bit per-node tag
  so that clocks never collided; rounding up to the tag spaced a node's
  transactions about 1 ms apart, which under load ran the clock ahead of
  the wall clock and let a transaction's cells beat ordinary writes made
  just after it.
- **Ballots** (`primitives.go`): a `Ballot` is a `Timestamp` (`Epoch`,
  `HLC`, `Node`) that orders competing coordinators for the same
  transaction (like a Paxos ballot number). The original coordinator
  always uses the zero ballot (`Ballot{}`), while any recovery coordinator
  mints a fresh non-zero ballot from its own clock (`clock.Next(0)` and
  its node id). Replicas record the highest ballot they have promised
  (`Promised`) and refuse any `Accept`, `AcceptInvalidate`,
  `DecideUniqueHlc`, or privileged fast-path commit from a lower
  ballot—preempting stale coordinators without needing a central counter.
- **PreAccept** (`replica.go`, `Commands.preaccept`): If the transaction's
  TxnID is in the current epoch and newer than every conflicting
  transaction the replica has seen on those keys, the replica votes to
  execute it at TxnID. Otherwise, it proposes a later timestamp. It
  returns the conflicting transactions with lower ids (its dependencies).

  Example (replica `n1` already saw writes `T1 (100)` and `T3 (300)` on
  `acctA`):
  - **No newer conflict (`T4 (400)`):** `400 > 300`, so `n1` votes to
    execute `T4` at `400` (`FastVote = true`) and returns dependencies
    `[T1 (100), T3 (300)]` (everything `< 400`).
  - **Newer conflict (`T2 (200)` arrived after `T3`):** `200 < 300`, so
    `n1` refuses the fast path (`FastVote = false`), proposes executing
    `T2` at `301`, and returns `[T1 (100)]` (everything `< 200`); the
    subsequent `Accept` round at `301` recomputes dependencies `< 301` and
    picks up `T3 (300)` too. `T2` is pushed after `T3` because `T3`
    already arrived without seeing `T2` and may have committed on the fast
    path; `T2` then executes second and stamps its cells at `301` so its
    writes supersede `T3`'s (`300`). Because `T2` and `T3` were
    concurrent, `T3 -> T2` is a valid serial order: every replica ends up
    with the same sequential result (no lost updates).
- **Fast path** (`coordinate.go`, `CoordinateTransaction`): if a fast
  quorum of every shard voted for the TxnID, the transaction executes there
  with the merged dependencies of the fast votes. Fast quorums follow
  `Shard.simpleFastQuorumSize`: all 3 of 3 replicas, 4 of 5.
- **Privileged coordinator** (`PrivilegedCoordinatorWithoutDeps`): for a
  single-key transaction whose coordinator is also one of the key's
  replicas, the coordinator votes locally first, lowering the fast quorum
  to 2 of 3 replicas (`privilegedWithoutDepsFastQuorumSize`). To take the
  fast path, the coordinator must commit locally before promising any
  recovery ballot. As a result, if a recovery reaches that coordinator and
  sees the transaction is still undecided, recovery knows the fast path
  was never taken; if recovery cannot reach it, recovery assumes it may
  have voted. As in cassandra-accord `fc4a769`, multi-key transactions
  don't use it.

  Example (replicas `{n0, n1, n2}`, privileged coordinator `n0`, fast
  quorum = 2 of 3):
  1. **Fast path on `n0`:** `n0` votes locally (`FastVote = true`), gets a
     second fast vote from `n1`, and calls `fastCommit` locally under its
     lock. It succeeds only if `n0.Promised == 0`; if a recovery already
     promised a higher ballot on `n0`, `n0` aborts the fast path.
  2. **Recovery reaches `n0` (quorum `{n0, n2}`, ballot `B1 > 0`):**
     - If `n0` ran `fastCommit` first, `n0` replies `Committed` and
       recovery finishes executing `T`.
     - If `Recover(B1)` arrived first, `n0` sets `Promised = B1` and
       replies `PreAccepted` (undecided). Because `n0` can no longer
       fast-commit, recovery knows the fast path was never taken and
       safely invalidates `T`.
  3. **Recovery cannot reach `n0` (quorum `{n1, n2}`):**
     - If `n1` voted `FastVote = true` and `n2` voted `FastVote = false`
       (1 vote against), `n0` might have already fast-committed with `n1`
       (`n0 + n1 = 2/3`). Recovery assumes `n0` may have voted fast and
       preserves `T` by proposing it at `TxnID`.
     - If both `n1` and `n2` voted `FastVote = false` (2 votes against,
       `2 > 3 - 2`), even assuming `n0` voted fast leaves at most 1 fast
       vote — not enough for 2 of 3 — so recovery safely invalidates `T`.
- **Medium path**: if a slow quorum of every shard (but not a fast quorum)
  voted for the TxnID, one Accept round of that proposal commits it, with
  the votes' dependencies. The replicas don't compute new ones. It is off
  for privileged transactions (cassandra-accord `fc4a769`: the medium path
  with coordinator-optimised quorums is not correctly implemented).

  Example (continuing `T2 (200)` and `T3 (300)` on replicas `{n1, n2, n3}` —
  why `T3` cannot execute before `T2` on `n1` even though `T3` arrived at
  `n1` first):
  1. **Why `T2 (200)` still commits at `200`:** `n1` saw `T3` first and
     voted `FastVote = false` (`301`) for `T2`, but `n2` and `n3` saw `T2`
     before `T3` and both voted `FastVote = true` (`200`) — a 2-of-3
     medium quorum. `T2` commits at `200`, and `n1` overwrites its
     tentative `301` with `200`.
  2. **What happens when `T3 (300)` tries to commit:** `n1` alone cannot
     execute `T3`; `T3`'s coordinator must get a quorum (at least 2 of 3),
     which must include `n2` or `n3`. Both already witnessed `T2 (200)`
     before `T3 (300)`, so they return `T2 (200)` inside `T3`'s `Deps`.
  3. **How `T3` is held back on `n1`:** when `T3`'s coordinator sends
     `Commit(ExecuteAt = 300, Deps = [T1, T2])` to `n1`, `n1` sees
     `T2 (200) < T3 (300)` in `T3.Deps` and `blockerLocked` holds `T3`
     back until `T2` finishes applying. All three replicas execute
     `T2 (200)` first, then `T3 (300)` second.
- **Slow path** (`Propose`): the coordinator proposes the latest timestamp
  to every replica in an Accept round. The Accept round also recomputes
  dependencies against that timestamp.
- **Commit and stable** (`Stabilise`, CASSANDRA-18365): in one round, the
  coordinator commits the decision to a quorum of every shard while also
  sending `Stable` + `Read` (`StableThenRead`) to the read replicas.
  Because the decision is already final (recorded by a fast quorum or an
  Accept quorum) and read replicas only read (nothing is written until
  both the commit quorum and `DecideUniqueHlc` finish), this saves a round
  trip. The remaining replicas are marked `Stable` right after the commit
  quorum succeeds. Any dependencies a recovery adds to a stable decision
  execute after the transaction, so they cannot change its reads.

  Example (`acctA` starts at `$100`; `T1 (100)` withdraws `$100`;
  `T2 (200)` runs `IF balance >= 100 THEN withdraw 100` with
  `D1 = [T1 (100)]`):
  - **Why `Deps` matter on reads:** when `Stable + Read` for `T2 (200)`
    arrives at `n1`, `n1` must wait for `T1 (100)` to apply before reading
    `acctA`. Without waiting, `n1` would read stale `100` and `T2` would
    double-spend; waiting ensures `n1` reads `0` and `T2`'s `IF` is false.
  - **Why recovery adding a dep later cannot change `n1`'s read:** suppose
    `T2 (200)` committed on quorum `{n1, n2}` with `D1 = [T1 (100)]`, the
    coordinator crashes after `n1` reads, and a recovery on `{n2, n3}`
    discovers another conflicting transaction `T3` on `n3` and produces
    `D2 = [T1 (100), T3]`. `T3` can never execute before `200` (say at
    `150`):
    1. *Before `T2`:* if `T3` had already committed at `150`, its 2-of-3
       quorum would have intersected `{n1, n2}`, so `T3` would already be
       in `D1`.
    2. *After `T2`:* any 2-of-3 quorum for `T3 (150)` must hit `n1` or
       `n2`, which already recorded `T2 (200)`. Seeing `150 < 200`, they
       refuse the fast path and push `T3` past `200` (e.g. `201`); at most
       `n3` alone voted `150`, so `T3` is forced to `ExecuteAt >= 201` (or
       invalidated).

    Since `T2 (200)` only waits for dependencies with `ExecuteAt < 200`,
    `n1`'s read with `D1` and recovery's read with `D2` always see the
    exact same rows.
- **Reads** happen only **after** `ExecuteAt` and `Deps` are decided —
  piggybacked on the `Commit` round as `Stable + Read` (`StableThenRead`)
  to save a round trip. The coordinator picks the nearest replica from
  cluster topology metadata (`DataCenter` / `Rack`): itself first, then
  same rack, then same data center, then other data centers (as upstream
  picks read candidates). That replica waits until all earlier `Deps` have
  applied locally, then reads the rows and replies. If none of a shard's
  read replicas could read (a dependency still recovering, a replica
  unreachable), the coordinator retries the read every 50 ms until its
  deadline: the decision is already final (the transaction will apply
  anyway and can no longer be cancelled), so giving up early only loses
  the outcome for the client. If the deadline still expires, the
  coordinator returns `ErrTimeout`, but the transaction is **not** rolled
  back — a replica's progress log later recovers and finishes applying it.
  From the client's perspective, a timeout can happen either before a
  quorum agreed (likely invalidated) or after (will finish applying), so
  there are three client outcomes:

  | Response to client | Meaning | Client action |
  | --- | --- | --- |
  | Success | Definitely applied | - |
  | `ErrInvalidated` / `Unavailable` | Definitely not applied | Safe to retry as-is |
  | `ErrTimeout` | Unknown (may apply or be invalidated) | Check state or retry with an idempotency key |
- **Execute** (`ExecuteTxn`, `StableThenRead`): a replica answers a read
  once every dependency that executes earlier has applied. The read
  happens under the store lock, so the command's own writes cannot slip in
  between. The coordinator computes the writes and result
  (`Agent.Execute`) and applies them everywhere (`Persist`). It returns
  the result to the client as soon as a majority (`slow path quorum`, e.g. 2 of
  3) has applied them — even for fast-path transactions —
  then keeps retrying any remaining replica in the background, and marks
  the transaction durable once all replicas have applied it (by sending
  `InformDurable` to all of them). If the coordinator crashes before
  finishing — or if a replica misses `InformDurable` — any replica with
  `Applied && !Durable` runs `ensureDurable` from its progress log (when
  it falls due in the progress log's timer queue, home shard first). Like
  accord's CheckStatus then Propagate (Apply `Minimal`, then `Maximal`),
  it first sends every replica a minimal `Apply` carrying only the id:
  replicas that already have the execution result (`PreApplied` or
  `Applied`) reply `ok` once applied, while replicas that don't have it
  yet reply `insufficient` and only then receive the full `Apply`
  (everything they need to apply from scratch). (`PreApplied` means the
  replica has journaled the `Writes` + `Result` and is just waiting for
  earlier dependencies with `ExecuteAt < T.ExecuteAt` to apply locally
  before writing to the DB and transitioning to `Applied`.) Once every
  replica has replied `ok`, it sends `InformDurable` (best-effort) to all
  replicas (including itself); otherwise it retries when next due. A
  replica known to be down delays only this last step: the replicas that
  are up still get the outcome.

    **Home shard and delay (`homeDelay`):** the **home key** is `keys[0]`
    (the first partition key in `txn.Keys`), and the **home shard** is the replica set
    owning `keys[0]`. For example, for `[acc_1, acc_2]` where `{n1, n2, n3}`
    own `acc_1` and `{n4, n5, n6}` own `acc_2`, `{n1, n2, n3}` are always
    the home shard (`1×` delay with jitter) and `{n4, n5, n6}` wait `3×`
    longer as a backup. Once a home-shard replica finishes and sends `InformDurable`,
    the non-home replicas stop without doing duplicate work.
- **Recovery** (`Recover`, `BeginRecovery`): any replica's progress log
  triggers recovery in two cases — either a transaction itself has stalled
  without progress, or a later transaction `T` is stuck waiting on an
  earlier dependency `D` (`T.blockedOn = D`, so `T` triggers `D`'s
  recovery to unblock itself). In both cases it waits `RecoverAfter`
  (default 2 s), or `RecoverAfter / 10` (200 ms, at least
  `ProgressInterval`) once the stalled transaction's coordinator is known
  to be down (`Config.Alive`).
  When `T` triggers recovery of an unknown dependency `D` (whose `Txn` and
  full key list the replica doesn't have yet), it starts recovery using
  only the key(s) where `D` appeared in `T.Deps` (`depKeys(T.Deps, D)`).
  Once a reply reveals `D`'s full key list, recovery restarts across all
  of `D`'s actual keys.

  Example (how a replica discovers `D`'s full key list during recovery):
  1. `D (100)` touches `{keyA, keyC}` and sends `PreAccept` to `keyA`'s
     replicas `{n1, n2, n3}`, but the packet to `n1` is dropped while `n2`
     and `n3` receive it.
  2. `T (200)` touches `{keyA, keyB}`. Because `n2` and `n3` witnessed
     `D (100)` on `keyA`, they return `D (100)` in `T.Deps[keyA]` (`Deps`
     carries only `map[Key][]TxnID`, not `D`'s full `Txn` or key list).
  3. `T (200)` sends `Commit(T, Deps = {keyA: [D (100)]})` to `n1`. Now
     `n1` has never heard of `D` directly — it only knows `D (100)` is a
     dependency on `keyA` — so `T` sits **blocked waiting on `D`**
     (`T.blockedOn = D`).
  4. Once `T` stays blocked on `D` past `RecoverAfter` (e.g. `D`'s
     coordinator stalled or crashed), `n1`'s progress log **triggers `D`'s
     recovery to unblock `T`**, starting with `[keyA]` from `T.Deps`. When
     `n2` replies with `D`'s full `Txn` (`Keys = [keyA, keyC]`), `n1`
     restarts `D`'s recovery across `[keyA, keyC]`.

  The recovery coordinator takes a ballot and gathers a quorum of every
  shard. Replicas in the quorum often report different statuses (e.g. one
  is `Applied` while another is still `PreAccepted`); recovery acts on the
  **highest (most-progressed) status reported by any replica**, in
  top-to-bottom priority order (`phase()` — seeing even one replica at a
  final status like `Invalidated`, `Applied`, `Stable`, or `Committed` is
  authoritative and catches lagging replicas up; `Invalidated` and
  `Committed`/`Stable`/`Applied` are mutually exclusive by consensus, so a
  quorum never sees both at once):

  | Level | status in quorum | What recovery does |
  | --- | --- | --- |
  | **Decided (outcome known)** | Applied / PreApplied / Invalidated | Applies again everywhere (skips re-reading/re-executing), or commits the invalidation. |
  | **Decided (not yet executed)** | Stable or Committed | Re-stabilises and executes. |
  | **Accepted** | Accepted / AcceptedInvalidate (highest ballot) | Re-proposes that timestamp (or invalidation), with dependencies from the latest phase merged with what replicas witnessed (`LatestDeps`). |
  | **Undecided** | Nothing accepted (`PreAccepted` / `NotDefined`) | Checks whether the fast path was possible (see below). |

  A replica that answers `Truncated` (the transaction is below its
  redundancy bound) is left out. If another reply has the transaction
  decided, recovery completes it as above. If not, the bound proves it can
  never commit: the universal sync point applied at that replica without
  it, and its barrier refuses it. Recovery then invalidates it. (Taking
  `Truncated` for "applied everywhere" left such a transaction pre-accepted
  on its other shards, and every later transaction there waited on it.)

  In the **Undecided** branch (no replica in the quorum reported
  `Accepted`, so the slow/medium path never committed), recovery never
  invents a new slow-path timestamp — it either invalidates `T`, waits, or
  preserves `T` at `T.TxnID`. During `Recover(T)`, each replica scans its
  conflicting commands on `T`'s keys and returns `Rejects` and `Wait`
  right inside `recoverReply` (no extra round trip):

  1. **Invalidate `T`** (if the fast path was impossible, `T` definitely
     never committed — invalidating it is fast, unblocks waiting
     transactions, and works even when recovery doesn't have statement, `T.Txn`):
     - replicas' votes didn't reach the fast path quorum; or
     - **`supersedingRejects` (`rep.Rejects = true`):** indirect proof
       from another transaction `O` (even if `{n1, n2}` both voted fast
       for `T (100)` and `n3` wasn't asked) that `T` could never have
       collected 3/3 fast votes:
       - *`O` already decided at `ExecuteAt = 200` (`> 100`) without `T`
         in `O.Deps`:* `O` got a 2-of-3 quorum that had not seen `T (100)`
         yet; any replica that saw `O (200)` before `T (100)` refused
         `FastVote` for `T` (`100 < 200`).
       - *`O` is only `Accepted`, with `O.TxnID = 200 > T.TxnID (100)`,
         without `T` in `O.Deps`:* before `Accept`, `O` ran `PreAccept` on
         a 2-of-3 quorum that had not seen `T (100)` yet — so those
         replicas already saw `O (200)` before `T (100)` and refused
         `FastVote` for `T` even before `O` finishes deciding.
  2. **Wait and retry (`simpleWait`, `rep.Wait`):** if an earlier
     transaction (`O.TxnID = 50 < T.TxnID (100)`) is only `Accepted` at
     `ExecuteAt = 200` without `T`, seeing `O (50)` before `T (100)` did
     *not* block `T`'s fast vote (`100 > 50`). Recovery can't prove `T`
     missed the fast path yet, so it waits for `O` to decide first, then
     restarts recovery (with no deadlock, since deciding `O` does not wait
     for `T`):
     - *`O` commits at `200` without `T` in `O.Deps`:* hits Case 1 of
       `supersedingRejects` → invalidates `T`.
     - *`O` commits at `200` with `T` in `O.Deps`:* `O` already knows to
       wait for `T` → proposes `T` at `100` (`T` runs first, `O` second).
     - *`O` is `Invalidated` (or commits at `50 < 100`):* `O` does not
       execute after `T` → proposes `T` at `100`.
  3. **Propose `T` at `T.TxnID`:** otherwise the fast path may have
     succeeded (e.g. `{n1, n2}` both voted fast and the crashed
     coordinator may have already collected `n3`'s fast vote and committed
     `T` at `T.TxnID`). Recovery cannot invalidate `T` or move it to a
     later timestamp — it keeps `ExecuteAt = T.TxnID` and runs `Accept` →
     `Commit` → `Execute` → `Apply` so every replica executes `T` at
     `T.TxnID`.
- **Replica-side execution** (`ReplicaExecution.BLIND_WRITE`,
  `Commands.replicaExecute`): a single-key blind write (`Txn.Blind`: it
  reads nothing, so its writes follow from its definition and timestamp)
  is executed by each of its replicas, not by its coordinator.
  - **When:** on the fast path, if every fast vote was `Ready`
    (`READY_TO_EXECUTE`): the voter had already applied every dependency it
    returned, and every write applied on the key has an HLC below the
    TxnID's. Every earlier write is then a dependency with a final HLC
    below the TxnID's, so the TxnID's HLC is the write HLC wherever it
    executes (`HAS_UNIQUE_HLC`): nobody reads, and no round decides it.
  - **How:** the coordinator commits the decision to a quorum of every shard
    with that HLC accepted at ballot 0, then sends every replica (pending
    ones too) `Stable` with `Execute`. Each one computes the writes itself
    (`ReplicaExecutor.ExecuteAtReplica`) once its dependencies have applied,
    applies them, and answers. The coordinator answers the client once a
    quorum of every shard has applied them, then marks the transaction
    durable as `Persist` does. That is two rounds after the decision
    instead of three (`StableThenRead`, `DecideUniqueHlc`, `Apply`), and
    no writes travel.
  - **The HLC is decided:** the commit quorum accepts it as `DecideUniqueHlc`
    would, so a recovery adopts it. A replica that already promised a
    recovery's ballot refuses it (Paxos), and the coordinator yields to the
    recovery, which then decides the HLC.
  - **A replica that cannot compute the writes** as every other node does
    (in the database, one without the schema the transaction was made with)
    stays `Stable`; its progress log fetches the outcome another replica
    computed. Every other case (a vote not `Ready`, a slow path, a read)
    goes the usual way.
  - **In the database:** plain writes (`mode` write) are blind:
    `INSERT`/`UPDATE`/`DELETE` without conditions on `full` and
    `mixed_reads` tables, unless a node would compute them differently:
    a `uuid()` or `now()` (random bits on each node), or a list operation
    that reads the row (`l[i] = v`, `DELETE l[i]`, `l = l - [v]`: each
    replica would read its own data). Those are executed by their
    coordinator, which sends the cells; `ExecuteAtReplica` refuses them too.
  - **Streamed data:** a replica is not `Ready` while the data streamed in
    for the key (its bootstrap point) holds a write at the TxnID's HLC or
    above, as the read path raises the write HLC above it. `system_views.accord_stats` counts
    `replica_executed` (coordinated) and `executed_here` (as a replica).
- **Waiting for recovery coordinator** (`awaitOutcome`): a still-alive
  original coordinator that was preempted by a recovery (e.g. while
  slow/paused) or whose attempt went stale polls replicas (`CheckStatus`)
  for the outcome so it can return the result to its waiting client. Once
  even one replica (say `n1`) reports `PreApplied` or `Applied`, the
  transaction definitely succeeded, **but** `n1` might still be the only
  replica that applied it — so `awaitOutcome` calls `persist` and waits
  until a majority (`slowQuorum`, e.g. 2 of 3) has applied the writes
  before answering the client. Without that, on tables where writes/LWTs
  use Accord but reads bypass Accord (`transactional_mode = off` or
  `mixed_reads`), a plain `QUORUM` read right after `"OK"` could hit
  `{n2, n3}` (still holding the old value) and violate read-your-writes.
- **Invalidation** (`Invalidate`): permanently cancels a transaction so it
  will never execute or write anything (unblocking later transactions
  waiting on it as a dependency). Recovery gets `AcceptInvalidate` at a
  slow quorum so no other coordinator can revive it, then commits
  `Invalidated` everywhere. Recovery only invalidates after proving the
  transaction never committed. If the original coordinator is still alive,
  it gets preempted, awaits the outcome, and returns `ErrInvalidated` to
  the client (stale-epoch/barrier refusals retry automatically with a new
  `TxnID`); if it crashed, the client sees a disconnect or timeout. Either
  way the transaction never ran, so retrying is safe.
- **Progress log** (`DefaultProgressLog`) finds stalled transactions:
  - an undecided command left untouched;
  - a stable command waiting on a dependency;
  - an applied command not yet durable (see Execute).

  It first fetches the outcome from other replicas (`FetchData`,
  `Propagate`), and recovers the transaction when nobody has finished it.
  It is implemented as a min-heap timer queue: each command is scheduled
  for its next deadline (`dueAt`) — a stall check (`RecoverAfter`,
  default 2 s), truncation (`RetainApplied`, default 1 min after becoming
  `Applied` and `Durable`), or tombstone deletion (`TombstoneRetention`,
  default 10 min) — and is re-scheduled with a new `dueAt` whenever its
  status changes (outdated heap entries are skipped when popped). A tick
  (every `ProgressInterval`) looks only at the commands due, never at
  every command the node keeps. While a command's coordinator is still
  alive (which normally waits the full `RecoverAfter` = 2 s), the queue
  still rechecks it every `RecoverAfter / 10` (200 ms) so that if the
  coordinator goes down, recovery triggers after 200 ms instead of
  waiting out the full 2 s. Cleanup sweeps based on durability bounds —
  deleting applied/invalidated records below the universal redundancy
  bound (`RedundantBefore`), and dropping local dependency lists below the
  majority bound (`MajorityDurable`) — do not run on every 100 ms tick;
  they run only when those bounds actually advance (e.g. when a durability
  round finishes, default every 30 s).
- **Ephemeral reads** (`CoordinateEphemeralRead`): a single-key read-only
  transaction is not committed or journaled.
  1. A quorum of every shard reports the writes on the key that are not yet
     applied at every replica.
  2. One replica waits until those have applied there, then reads.

  **Why it never misses an acknowledged write:** any write that already
  returned `"OK"` was applied at a majority (e.g. `{n1, n2}` of 3), and
  Step 1 asks a majority (e.g. `{n2, n3}`) for writes not yet applied
  everywhere. Because two majorities always overlap on at least one
  replica (`n2`), either that write is already durable on all 3 replicas
  or `n2` reports it so Step 2 waits for it before reading.

  **Why multi-key reads cannot be ephemeral:** without a shared
  `ExecuteAt` timestamp across keys, a read of `{acc_1, acc_2}` during a
  transfer could see `acc_1` after the transfer and `acc_2` before it (a
  torn snapshot). Multi-key reads therefore run the full Accord protocol
  so all keys are read at one consistent snapshot.
- **Epochs** (`Topologies`): an **epoch** is a cluster-wide version number
  (`1, 2, 3, ...`) that increments whenever the topology or schema changes
  (e.g. Epoch 1 owns `keyA` on `{n1, n2, n3}`; in Epoch 2, `n4` replaces
  `n3` so `keyA` is on `{n1, n2, n4}`). Every `TxnID` (e.g. `{Epoch: 1, HLC: ..., Node: "n1", Kind: Write}`)
  embeds the epoch when the transaction started (`TxnID.Epoch`), and `ExecuteAt`
  carries the epoch when it executes (`ExecuteAt.Epoch`). Each protocol
  phase needs a quorum in **every epoch** from `TxnID.Epoch` (or the oldest
  unsynchronised epoch) through `ExecuteAt.Epoch`: the coordinator sends to
  the union `{n1, n2, n3, n4}` and waits until **both** `{n1, n2, n3}` and
  `{n1, n2, n4}` have a majority (`{n1, n2}` passes; `{n1, n3}` or
  `{n1, n4}` alone is not enough). Even a transaction starting in Epoch 2
  still includes Epoch 1 until Epoch 1 is synchronised — Epoch 1 cannot be
  retired instantly because nodes learn about Epoch 2 at slightly different
  times, so an Epoch-1 transaction on `{n2, n3}` and an Epoch-2 transaction
  on `{n1, n4}` would otherwise not overlap at all (keeping Epoch 1 in
  quorums lets Epoch-2 traffic keep running without pausing the cluster).
  - **Synchronisation:** older epochs are safely retired once no
    transaction of theirs can still be in progress: the epoch-sync leader
    (the live normal node with the lowest address up to date on metadata,
    `Config.IsLeader`) runs an exclusive sync point over the changed
    ranges (placing a barrier that refuses new Epoch-1 transactions and
    waiting for in-flight ones to finish), then tells every node the epoch
    is synchronised (see "Epoch synchronisation" below).
  - **Epoch mismatches (ahead vs. behind):** when a receiver's epoch
    differs from a message's epoch (`TxnID.Epoch` or `ExecuteAt.Epoch`):

    | Case | Receiver | Message | Status of Epoch 1 | What happens |
    | --- | --- | --- | --- | --- |
    | **Newer epoch** *(ahead, old epoch still active)* | Epoch 2 | Epoch 1 | Not yet synchronised | Refuses `FastVote` and proposes an Epoch-2 timestamp; if `T` takes the slow path at Epoch 2, `Accept` spans Epochs 1..2 so it also reaches `n4` and picks up `n4`'s dependencies. |
    | **Stale epoch** *(ahead, old epoch retired)* | Epoch 2 | Epoch 1 | Already synchronised | Refuses the new transaction (`StaleTopology`); coordinator recovers/invalidates it and retries with a new `TxnID` in Epoch 2. |
    | **Unknown epoch** *(behind)* | Epoch 1 | Epoch 2 | — | Waits and asks the sender for Epoch 2 (`FetchEpoch`) before processing or executing (a coordinator waits likewise before proposing/executing/applying at a replica-proposed epoch). |

    A replica never executes a transaction before it knows both
    `TxnID.Epoch` and `ExecuteAt.Epoch` — which keys a replica owns
    depends on the epochs the transaction spans, so falling back to an
    older epoch would miss keys the replica is a pending replica for and
    permanently lose their writes.
  - **HLC order:** `ExecuteAt` (`{Epoch, HLC, Node}`) decides the order
    transactions execute in, while Cassandra cells only store a single
    `int64` HLC (no epoch or node). So writes use a separate cell
    timestamp, `UniqueHLC` (`>= ExecuteAt.HLC`), to keep written cells in
    execution order without changing the SSTable cell format:
    1. An execution timestamp exceeds every conflicting one its replicas
       witnessed in HLC too (`mergeMax`, as upstream's
       `Timestamp.mergeMax`).
    2. When a replica answers a read at execution time, it reports a
       minimum HLC strictly above every earlier write applied on those
       keys (and above any streamed bootstrap bound); the coordinator
       executes and persists with `UniqueHLC = max(ExecuteAt.HLC, MinHLC)`
       (`TimestampWithUniqueHlc` / `ExecuteTxn` in upstream). This covers
       two cases where `T2` executes after `T1` but `T2`'s `ExecuteAt.HLC`
       is not strictly higher:
       - **Same HLC across shards (different coordinators, slow path):**
         `T1` (`{keyA, keyB}`, coordinator `n1`) and `T2` (`{keyA, keyC}`,
         coordinator `n2`) both take the slow path; `keyB` and `keyC`
         propose the exact same microsecond (`500`) on different nodes, so
         on shared `keyA`, `T1` executes at `{1, 500, "n1"}` and `T2` at
         `{1, 500, "n2"}` (`"n2" > "n1"`). `UniqueHLC` bumps `T2`'s cell
         timestamp to `501` so it supersedes `T1`'s `500`.
       - **Lower HLC in a newer epoch (even on one key):** `T1` in Epoch 1
         takes the slow path at `{1, 500, "n1"}`, while `T2` in Epoch 2
         (on a node with a slightly slower clock) takes the fast path at
         `{2, 400, "n2"}`. Because Epoch compares first, `T2` runs after
         `T1` despite `400 < 500`; `UniqueHLC` bumps `T2`'s cell timestamp
         to `501` so it does not lose to `T1`'s `500`.
    3. That HLC is decided before any replica applies the transaction
       (`DecideUniqueHlc`): because `UniqueHLC` depends on whichever
       replica answered the read, the original coordinator and a recovery
       coordinator could compute different write HLCs. If replicas simply
       kept the first HLC they received, replicas would store the same
       write at different timestamps—causing a later transaction to win on
       one replica and lose on another. To prevent that, the executor first
       has a quorum of every shard accept one `UniqueHLC` at its ballot (a
       replica that promised a higher ballot refuses, preempting the
       executor; one that already applied the transaction answers its final
       HLC), and any later recovery adopts the HLC accepted at the highest
       ballot. The reads go out with the commit round instead of after it,
       so this costs no extra round trip.
  - **Late ownership** (`late_owned`): a transaction applied here that
    gains a key this node owned at the epoch it executed at is counted.
    Gaining keys of a later epoch is normal (a range the node starts
    receiving: the streamed data holds the write).
- **Exclusive sync points** (`syncpoint.go`, `CoordinateSyncPoint`): a
  transaction over ranges, with no reads or writes.
  - **Proposal:** a quorum of every shard (in every epoch not yet
    synchronised) witnesses it. Each replica records a barrier for its
    ranges and returns every transaction there with a lower id.
  - **Barrier:** a replica that witnessed it refuses any new transaction
    with a lower id (PreAccept and the original Accept answer "stale"; a
    recovery reports a superseding reject). Such a transaction's coordinator
    recovers it, which invalidates it, and retries with a new id.
  - **Applying:** a sync point is applied once every one of its
    dependencies has applied, so afterwards every transaction with a lower
    id on its ranges has applied or can never commit.
  - **Abandoned ones:** a sync point is never recovered. One its coordinator
    abandons only leaves barriers, and is invalidated locally after a while.
- **Epoch synchronisation**: for each new epoch, in order, the epoch-sync
  leader finds every range whose replicas or pending replicas changed from
  the previous epoch. (The leader is the live normal node with the lowest
  address that is at least up to date on the metadata epoch—this prevents
  a partitioned node with the lowest address from blocking epoch sync. A
  range starting to move to a node changes only its pending replicas:
  earlier-epoch transactions, which do not reach that node, must finish
  before data is streamed to it.)
  1. It runs one sync point over all of them, with quorums in both
     epochs. The barrier refuses any earlier-epoch transaction the sync
     point doesn't follow. A sync point needing quorums returns as soon as
     they applied it, not once every replica answered (one that does not
     answer cost a request timeout per changed range, which a node joining
     waits for).
  2. Once the sync points apply, no earlier-epoch transaction is in progress
     there, and every node is told the epoch is synchronised. Each node
     journals its synchronised epoch, and the leader re-sends it every
     durability interval, for nodes that restarted without it or joined
     since. A node waiting for an epoch to be synchronised (one about to
     bootstrap) also asks the others for theirs (`GetSyncedEpoch`) every
     200 ms, instead of waiting for the leader's notice, which a node
     joining was not there for.
  3. Phases then stop including the earlier epochs. An epoch that changed no
     replicas (a schema change) needs no sync point.
- **Durability** (`CoordinateShardDurable`, `RedundantBefore`): each node
  periodically runs a sync point over the ranges it is the first replica
  of, applied at every replica (pending replicas included: a bootstrap's
  sync point, whose pending replicas are the nodes about to receive the
  data, does not wait for them). It skips
  ranges with no transaction above their current bound, and finished sync
  points count: an epoch's synchronisation, over a table's whole range, is
  otherwise never covered on a table without key transactions. Each sync
  point's id then becomes the range's redundancy bound on every replica and
  pending replica.
  - **Sync point records:** a finished sync point is forgotten once newer
    bounds cover every part of its ranges the node replicates, whatever
    the bounds' own ranges (one per vnode range, from each node's rounds);
    strictly newer, so the record carrying a bound (`Redundant`) stays until
    a newer one replaces it: one per range. `sync_point_records` (in
    `system_views.accord_stats`) counts the others, 0 once rounds ran.
    Rounds and the synchronisation of epochs start no sync point while a
    quorum of a shard is known to be down (and no universal one while any
    replica is), and a failed synchronisation is retried after a backoff
    (from the progress interval, doubling up to the durability interval):
    each attempt is a sync point kept until a recovery finishes it, and
    retried at every tick they piled up by the thousand an hour.
  - **Forgetting:** below the bound, applied and invalidated records are
    forgotten (with their journal records).
  - **Late messages:** a late message about a forgotten transaction is
    refused (PreAccept, Accept), and its recovery reports it durable.
  - **Unknown dependencies:** below the bound they count as applied.
  - **Missed bounds:** a replica that missed a bound and waits on a
    transaction the others forgot learns the bound from their status reply
    (`Truncated`, with their bounds) and adopts it: the sync point applied
    there too. The adopted bound is journaled before anything below it is
    forgotten.
  - **Majority fallback** (`SetMajorityDurable`): when a replica is down
    the universal sync point times out. The round then settles for one
    applied at a majority: barriers rise everywhere, and applied records
    below it drop their local dependencies. A replica coming back catches
    up through the next universal round, whose sync point waits for (and
    fetches) what it missed.
  - **Idle keys:** a key with no transactions left whose latest timestamp is
    below its bound is forgotten; the barrier refuses anything it would
    have ordered.
- **Joining nodes** (`Bootstrap`): before streaming data, a joining node
  takes one sync point across all ranges it will own in every table. As
  soon as a quorum of every shard applies it, the sync point succeeds; the
  node lingers for at most half a request timeout to include any other
  live replicas (skipping nodes marked down by `Config.Alive`). Replicas
  that didn't apply the sync point (down, cut off, or behind the epoch)
  are simply excluded as streaming sources (below). Previously, it waited
  up to 8 s for every replica first. If the sync point fails, the join
  fails (and can be retried), unless a range has no live quorum
  (`ErrUnavailable`, a replica being replaced at RF 2): no transaction
  commits there meanwhile, and the node goes without the point.
  - **One sync point, after the epoch is synchronised:** it first waits
    (briefly, best effort) until the epoch it learnt of the movement in is
    synchronised: until then, a transaction of an earlier epoch, whose
    replicas do not include the new node, may commit with an id above the
    sync point and never reach it. One sync point over every range, not
    one per range: a transaction on a range with an id between that range's
    point and a later one's would be covered by neither.
  - **Per range:** a node keeps one bootstrap point per range it received
    (the store's `bootstrapped` bounds), not one for the node. It only skips
    unknown dependencies where its data reflects them: on a range it
    replicated all along, it waits for each one. A single node-wide point,
    raised by a later bootstrap, let a transaction on such a range execute,
    and read, before a dependency's writes had applied there.
  - **Sources:** the point is only valid where the data comes from: the
    data is streamed only from replicas that applied the sync point.
  - **Leaving and removed nodes' ranges:** the node driving the movement
    takes the sync point (`BootstrapPoints`) before streaming, applied at
    every node the data is streamed from, and tells the nodes taking over
    once they have the data (`SendBootstrapped`, best effort: a node not
    told fetches the earlier transactions instead). The sync point is not
    optional: without it, a transaction of the epoch before could apply at
    the source after the export, and at a node taking over only on the keys
    it replicated then. Its failure fails the movement, as for a join.
    Learning a point wakes the commands waiting on dependencies below it.
  - **Persisted:** the bootstrap points are journaled and restored on
    restart.
  - **Streamed data:** it then holds every transaction before the sync
    point; later ones reach the node as a pending replica, since writes go
    to the replicas of every epoch up to the current one.
  - **Earlier dependencies:** the node doesn't wait to apply earlier ones it
    doesn't know, because writes are timestamped cells and the latest wins
    in any order. Its reads wait until they are fetched; it answers "not
    ready" and the coordinator reads from another replica.
  - **Reads:** a replica reads, for a transaction, only the keys it is a
    read replica of at the execution epoch, and waits only for their
    dependencies: keys it is only pending on may still be streaming to it.
    (It answered them, and the coordinator then skipped their own shard;
    and an unknown dependency on them held up the read of the others until
    the request timed out.) The coordinator keeps a reply's reads only for
    the keys its replica reads for.
- **Partial dependencies** (`PartialDeps`, `LatestDeps`): a replica is
  sent, and journals, only the dependencies of the keys it replicates or is
  a pending replica of in some epoch the transaction spans (up to the
  coordinator's newest), with those keys (`Scope`). Accept, Commit, Stable
  and Apply are cut per recipient; for a transaction over many shards,
  messages and records shrink with the number of shards.
  - **Merging:** whoever adopts dependencies from replicas (recovery, a
    replica fetching an outcome, `awaitOutcome`, `ensureDurable`) merges the
    decided ones of several replies and checks that they cover every key it
    needs. A fetching replica adopts an outcome only once the replies cover
    its own keys.
  - **Keys no reply covers** (a decision committed at some shards only, its
    coordinator stopped): an Accept round at the decided timestamp, to a
    quorum of those keys' shards, recomputes them
    (`LatestDeps.withCommitted`'s `proposeOnly`). A replica with the
    decision answers the dependencies it knows before it; one without
    accepts the timestamp first, so that no conflicting transaction can
    later commit below it unseen.

    Example (`T` over `k0` on `{n0, n1, n2}` and `k3` on `{n3, n4, n0}`;
    the coordinator committed `T` at `n1` only, with `k0`'s dependencies,
    then stopped): a recovery hears `{n0, n1}` for `k0` and `{n3, n4}` for
    `k3`. `n1` holds the decision but not the dependencies on `k3`, so
    the recovery asks `k3`'s replicas to accept `T`'s timestamp and report
    what they know before it; `T` then executes on `k3` after those, not
    with no dependency there.
  - **Superseding rejects:** a recovery reads another transaction's
    dependencies on a key only if its scope covers the key.
  - Sync points keep whole dependencies: they are over ranges.
- **Shards** group a transaction's keys by the pair `(read replicas,
  pending replicas)`—not by read replicas alone. Otherwise, a node that is
  only a pending replica for key A would mistakenly appear to own key B
  just because A and B share the same read replicas.
- **Command stores** (`CommandStores`, `stores.go`): a node splits its keys
  over several command stores (`Config.CommandStores`, default the number
  of CPUs, at most 8), by a hash of the token. Each has its own lock,
  commands, conflict index, bounds and progress queue, so requests on
  keys of different stores run in parallel instead of queueing on one lock.
  - **A transaction** has a command in each store holding some of the keys
    it touches here, with the dependencies of those keys only: each store
    keeps its part of the node's partial dependencies (`Scope`). A
    dependency on a key is a command of the key's store, so a command only
    ever waits on commands of its own store.
  - **Requests** are handled by each store concerned in turn, holding one
    store lock at a time (no lock order to get wrong), and the replies
    merged: refusals win; PreAccept takes the latest proposal and a fast
    vote only if every store voted fast; reads and dependencies are unions.
    An ephemeral read of keys involves only those keys' stores (one, for
    a single-partition read); a range read, every store. Handlers that wait
    (a read waiting for its dependencies, an Apply for its writes) run in
    every store concerned at once, so one store waiting on a
    stalled dependency does not hold up the others. A recovery or status
    reply reports the most advanced store's state; once decided, with the
    dependencies of every store holding the decision (Committed, Stable or
    applied alike), and the keys they cover. The coordinator completes the others' as it does for replicas
    (`decidedDeps`). A store below its redundancy bound is reported
    (`Redundant`), as a replica answering `Truncated` is.
  - **Sync points** are over ranges: proposed to and applied in every
    store; each waits on the dependencies of its own keys. Each store's
    part claims every key, so a sync point's status is its least advanced
    store's, with every store's dependencies: another replica adopts it
    whole only once every store holds its part.
  - **Waiting stores:** a store whose commands wait on a transaction gets
    every message about it, whatever keys the message names. An
    invalidation fetched from replicas that hold it under another store's
    keys (those a recovery started from) otherwise reached that store only,
    and the fetch, having found the outcome, never recovered it: the
    waiting commands waited forever.
  - **Keys gained:** when a topology change gives the node keys of a
    transaction held in another store (a range moving to it), the key's
    store gets a copy of its state, without dependencies for the new keys.
    A single store grew the command's keys; without the copy, commands on
    those keys waited for it forever (in a decommission, the bootstrap
    sync point then waited on them).
  - **Journal:** a record names its store. The number of stores is
    journaled and kept across restarts, whatever the configuration says. A
    journal from before the split (records, no count) keeps one store.
- **Journal** (`Journal`, `AccordJournal`): every state change is made
  durable before the replica answers, and replayed at startup.
  - **Format** (`codec.go`): a command is a binary record: a version byte,
    a table of the node ids it mentions (timestamps and dependencies refer
    to them by index), then its fields as varints, absent ones left out
    (a dependency's HLC is the difference from the previous one on its key).
    A command with dependencies takes a quarter of its JSON or less. Older
    JSON records still decode.
  - **Segments** (`SegmentJournal`, Cassandra's `journal` package): records
    are appended to the active segment file, framed with their length and a
    CRC32C; a full segment (32 MiB) is sealed and a new one started.
    Each batch is written at the end of the segment's good records, not
    the file's: a write that fails part way (a full disk) leaves bytes the
    retry overwrites, and a segment is cut back to its good records before
    it is sealed (if that fails, it stays active), since only the last
    segment may end torn. If the active segment, cut back, cannot be
    reopened (no file descriptors left), its writes fail rather than go to
    the replaced file, and the next use of it (a write, a load, sealing
    it) reopens it; it is never sealed with its handle closed. An
    index in memory points each command at its latest record. A torn record
    at the end of the last segment (a crash mid-write) is cut off at
    startup; anywhere else it is corruption, and the node does not start.
  - **Compaction:** once the sealed segments hold as many superseded bytes
    as live ones, a background compaction copies their live records into
    one segment, named after the largest it replaces with the next
    generation (so it replays after them), then removes them oldest first,
    each removal synced. Deleted commands leave nothing in the output: after
    a crash at any point, what is left replays to the same state, as a
    command's deletion is never removed before its earlier records.
    A compaction is considered after every batch and when the journal
    opens, not only when a segment fills: a node forgetting a backlog writes
    small deletions that fill none, and kept 30 segments (580 MB) of
    deleted records, with an index entry each, for good. An active segment
    that is mostly such records (a quarter of the segment size or more,
    three quarters of it dead) is sealed early to be compacted too. Live
    records are copied one at a time, not gathered in memory first, and a
    compaction that ran while more was deleted is followed by another.
  - **Group commit** (`BatchJournal`): handlers encode their records under
    their command store's lock and queue them; one writer, shared by the
    stores, makes each batch durable with one sync, and a handler waits for
    its records after releasing the lock.
    Replicas also read transaction data outside the lock (a command's own
    writes wait for its reads in progress).
  - **Errors:** a failed batch is retried until it is written, and nothing
    queued after it counts as durable before it: the replica stops
    answering rather than answer with state the journal lacks (its memory
    already holds that state, so even a retried request would otherwise be
    answered from it). Failures are counted (`journal_errors`). A journal
    without batches goes through the same writer, one record at a time.
  - **Truncation:** a transaction applied at every replica is truncated
    after `RetainApplied` to its id, status and timestamp. An erased
    command is only adopted once it is durably decided everywhere
    (CASSANDRA-18365).
  - **Forgetting:** below the durability bound, as above. Without
    durability rounds, truncated and invalidated records are forgotten after
    `TombstoneRetention`, and each key keeps the largest timestamp it
    witnessed, so a late message about a forgotten transaction gets no
    fast-path vote.
- **Progress** (`ProgressLog`): a stalled transaction is recovered first by
  the replicas of its home key (the first); the others wait three times
  longer. Background retries of an outcome to replicas that missed it are
  bounded (1024 transactions); beyond that, replicas catch up by fetching
  and through durability rounds.
- **Observability** (`Stats`, `Commands`), exposed as two virtual tables:
  - `system_views.accord_stats`: fast, medium and slow paths, recoveries,
    invalidations, ephemeral and range reads, sync points, durability
    and majority rounds, epoch syncs, journal errors, shed retries, stale
    refusals, timeouts, command and key counts, barriers,
    redundancy bounds, and epochs.
  - `system_views.accord_txns`: the transactions in progress on the node,
    with their status, execution timestamp and what they wait on
    (`DebugBlockedTxns`).

## In the database

`internal/db/accord.go` connects the protocol to the database:

- **Node ids** (`accord_ids.go`): Accord knows a node by its host id, as
  Cassandra's knows it by its `NodeId` (`AccordTopology.tcmIdToAccord`),
  and a message goes to the node's current address, looked up when it is
  sent (`AccordEndpointMapper`): the latest start the node gossips, else
  the metadata's. A message received is from the node gossiping at the
  address it came from. A node restarted at another address (a recreated
  pod's new IP) is still the replica the topologies of the epochs before
  name. With addresses for ids, as before, those epochs named its old
  address alone where it was the only replica; every transaction, and the
  sync point that would synchronise them, must reach a quorum of each epoch
  since the last one synchronised, and no transaction ever committed
  again. Transaction ids from then still carry addresses (in the journal,
  and from nodes of that version during a rolling upgrade):
  `Config.Canonical` maps each to the node that had the address at the
  transaction's epoch, from an address history kept from the metadata log
  at startup and each metadata installed. A privileged transaction's
  coordinator must be recognised among its replicas for a recovery to
  judge its fast path with the quorum it was decided with, which a node of
  the older version cannot for an id of the new form: nodes gossip
  `AccordHostIDs`, and the privileged coordinator path is used only while
  every node of the metadata that has not left does.

- **Every table** runs its conditional statements (and conditional
  batches), its LOGGED batches spanning several partitions, and SERIAL
  reads on Accord: Paxos was removed, and there is no batchlog. A logged
  batch is then atomic (all or nothing, and never seen half applied); its
  cells keep the client's timestamp (`USING TIMESTAMP`, or the protocol
  batch's), and it needs a quorum of each partition's replicas, whatever
  the consistency level. UNLOGGED and COUNTER batches, and logged ones on
  one partition (atomic anyway), are applied as plain writes. The
  `transactional_mode` table option chooses what else does:
  - `off` (the default): nothing else. The transaction reads the
    conditions at QUORUM from the executing replica (`AccordInteropRead`),
    because other writes bypass Accord. SERIAL reads run an Accord
    read-only transaction, then read at QUORUM with blocking read repair.
  - `mixed_reads`: plain writes run on Accord too, and the table takes
    `BEGIN TRANSACTION` (with interop reads); non-SERIAL reads don't.
  - `full`: every statement runs on Accord.

  When fewer than a quorum of a key's replicas are alive, the statement
  fails with Unavailable before coordinating.
- **`full` tables** route every statement through Accord:
  - conditional statements and conditional batches;
  - plain writes and batches, as one transaction each (custom timestamps,
    and batches mixing transactional and other tables, are refused);
  - single-partition reads at any consistency, as read transactions,
    paged: each page is one transaction carrying the select's paging state;
  - reads of several partitions, which first run a read-only transaction
    on each;
  - range reads (`TxnRangeRead`, read ephemerally):
    1. The range is split by the replica sets of the newest epoch.
    2. For each sub-range in token order, a quorum of its replicas (in every
       epoch not yet synchronised) reports the writes in it not yet applied
       everywhere.
    3. One replica reads the sub-range once those writes have applied there.

    Replicas keep the keys they index in token order, so a range's pending
    writes are found by binary search, not by scanning every key.

    Each partition read reflects every write acknowledged before the read
    started. The reads go sub-range by sub-range until the page is full, and
    the paging state records the sub-range to resume from, its own paging
    state, and what is left of the `LIMIT`.

    Aggregates and `GROUP BY` over ranges:
    - **`GROUP BY`:** groups always hold whole partitions, so each sub-range
      returns complete groups, and the `LIMIT` is applied across them.
    - **Plain aggregates:** each sub-range returns its partial state (count,
      sum, min and max, first values), which the coordinator merges.
      `avg` is merged as a sum and a count.
- **Transactions** (`txn.go`, `TransactionStatement`):
  `BEGIN TRANSACTION … COMMIT TRANSACTION` supports:
  - `LET` assignments of one row (the full primary key, or the partition
    key and `LIMIT 1`);
  - a `SELECT`, or a `SELECT` of `LET` references, returned to the client;
  - `IF … THEN`, `ELSE IF … THEN`, `ELSE … END IF` blocks, with comparisons
    and `IS [NOT] NULL` on references;
  - references as update values;
  - arithmetic (`+ - * / %`, with precedence) on references, literals and
    bind markers, in values and conditions. Operand types come from the
    references, and a null operand gives null;
  - `c += v` and `c -= v` on numeric columns (an implicit read of the
    updated row; a missing value counts as zero);
  - Cassandra's validation messages.

  In a cluster, the statement is one Accord transaction over every
  partition it reads or may write. Replicas read the `LET` rows and the
  `SELECT`; the coordinator evaluates the blocks and updates. On a single
  node it runs under a lock.
- **Keys:** a key is a partition: its token, plus the table's storage id
  and the partition key. An epoch's topology maps it to the replicas of its
  keyspace in that epoch's ring.
- **Transaction contents:** a transaction carries the statements' text and
  bound values, so any node can execute it again. Replicas read the rows
  the conditions need from their own data. The coordinator checks the
  conditions and computes the writes, timestamped with the execution hlc.
  List element paths are deterministic, so every coordinator computes the
  same writes.
- **Schema pinning:** a transaction carries the metadata epoch it was made
  at and a fingerprint of each table it uses (columns, types and options).
  Replicas and coordinators prepare its statements against a metadata
  snapshot whose tables have those fingerprints: the current one, or one of
  the last 64 kept. So every one of them, on either side of an `ALTER`,
  computes the same reads and writes. A node behind the transaction's epoch
  catches up first. Only when no kept snapshot matches (a change long ago,
  or before the node restarted) does the replica read nothing; the
  transaction then writes nothing and fails with "the schema of a table
  changed during the transaction; retry it".
- **Storage:** the journal's segments are in `accord_journal/` in the data
  directory; each group-committed batch is one synced write. A journal an
  older version kept in an engine table (one JSON row per command) is moved
  into the segments at startup, then the table is dropped. Messages use `VerbAccord` on their own stage.

## Tests

- `internal/accord/sim_test.go` runs an in-memory cluster of 5 nodes at
  RF 3 under these conditions:
  - no faults;
  - 5% message loss;
  - crashes and restarts from the journal;
  - partitions.

  It runs a list-append workload, as accord's burn test does, and checks
  four things:
  - every replica of a key holds the same list, in execution order;
  - every acknowledged transaction read exactly the values appended before
    its execution timestamp;
  - acknowledged appends are applied once, and invalidated ones never;
  - real-time order is respected (strict serializability).

  Liveness: of the transactions whose coordinator stayed up, at least half
  are acknowledged (one whose coordinator crashed ends unknown to its
  client).

  The simulation runs in a `testing/synctest` bubble: a fake clock that
  advances only when every goroutine of the cluster is blocked. Delays,
  timeouts and the fault schedule therefore play out the same on a loaded
  machine, or under the race detector, as on an idle one, and waiting costs
  no real time: the crash test takes about 4 s instead of 30–45 s. The
  network's delays and losses and the faults are drawn from a fixed seed.
  The goroutine interleaving is still the Go scheduler's, so two runs are
  not identical, but the checks hold on every run (400 of 400 crash runs).
  A crash is a real one: `Node.Stop` cancels and waits for everything the
  node started, so a crashed node sends nothing more.
- `internal/accord/recovery_test.go` covers specific cases:
  - a fast-path commit that reached one replica, recovered without it;
  - a transaction barely witnessed, then invalidated;
  - Accept reaching a newer epoch's replicas;
  - a transaction applied at a quorum whose coordinator stopped before
    reaching the last replica, which never heard of it: the progress log
    sends the full outcome to that replica only (the others get the id),
    then marks it durable;
  - a dependency recovered by a node that does not know it, on keys it does
    not touch: those shards have no votes for it, which must not count as
    "no fast path" (that invalidated a transaction decided on the fast
    path).
- `internal/accord/syncpoint_test.go`:
  - a sync point under load (every dependency applied, lower ids refused);
  - durability rounds every 300 ms under message loss (all checks hold,
    records forgotten, late messages refused);
  - bootstrap at a sync point, kept across a restart;
  - per-range bootstrap points: a later bootstrap leaves earlier ranges'
    points alone, and points sent by another node (`SendBootstrapped`) are
    kept across a restart;
  - an unknown earlier dependency skipped on a bootstrapped range and
    waited for on another;
  - shards split by pending replicas (`review_test.go`);
  - `moving_test.go`: a replica behind the epoch waits for it before
    applying, reads skip keys a replica is only pending on, pending
    replicas changing a range's epoch sync, bootstrap points waking
    waiting commands, late ownership counted, `UniqueHLC` across epochs
    and same-HLC ties, a recovery adopting the decided write HLC, a
    preempted executor's HLC refused, `propose` keeping input
    dependencies, universal durability sync points waiting for pending
    replicas, and a bootstrap's sync point not waiting for them; a quorum
    sync point returning without waiting for a silent replica, a bootstrap
    point lingering only for live replicas, a node waiting for an epoch to
    be synchronised asking the others (`GetSyncedEpoch`), and the decided
    write HLC floored at the execution timestamp and waiting for the
    execution epoch;
  - majority durability with a replica down, and its catching up.
- `internal/accord/journal_test.go`: the codec against random commands
  (and older JSON records), and the segmented journal: reopening, torn
  tails, corrupt sealed segments, and crash images of the filesystem
  (unsynced writes lost at random) taken while compactions run, each
  reopening with every acknowledged record and no deleted one.
  `TestAccordJournalMigration` (`internal/db`): an engine-table journal
  moved into segments.
- `internal/accord/partial_test.go`: each replica keeps the dependencies
  of its keys only, and a recovery finding a decision committed at one
  shard recomputes the other shard's dependencies.
- `internal/accord/replicaexec_test.go`: blind writes executed by each
  replica, a replica that cannot compute the writes fetching them, and the
  write HLC refused after a recovery's promise. The simulations run a third
  of their transactions as blind single-key appends (the no-fault one checks
  that replicas executed some), and their checks (every replica holds the
  same list, each acknowledged append once at its timestamp) catch replicas
  writing at different HLCs. `TestClusterAccordReplicaExecution`
  (`internal/db`): plain writes to a `full` table.
- `internal/accord/stores_test.go`: a transaction over two stores holds
  each store's dependencies there, merged back in its status; the number
  of stores kept across restarts; a transaction copied to the store of a
  key the node gains; a fetched invalidation waking another store's
  commands. The simulations run 4 stores per node.
- `TestRecoverTruncatedUndecided`: an undecided transaction below one
  shard's redundancy bound is invalidated.
- `internal/accord/review_test.go`: recovery across epochs, a `Truncated`
  outcome, and ephemeral reads retried at a newer epoch.
- `TestTransactionSchemaPinned` (`internal/db`): a table changed under a
  transaction.
- `TestClusterAccordDecommission` (`internal/db`): transfers while a node
  leaves; balances are conserved, the replicas converge, the nodes taking
  over learn their bootstrap points, and no late ownership is counted.
- `TestPrivilegedRestrictions`: the two cassandra-accord `fc4a769`
  restrictions.
- `internal/db` cluster tests:
  - `TestClusterAccord`: concurrent compare-and-set from every node, with a
    replica down, and then after it restarts;
  - `TestClusterLWT` and `TestClusterInterop`: lightweight transactions on
    ordinary and `mixed_reads` tables;
  - `TestClusterAccordDurability`: durability rounds, with the virtual
    tables reporting them.

## Not done

- **Range reads:** they are ephemeral, so they form a per-partition
  snapshot, not one across the range. Sync points are the only range
  transactions; as in Cassandra, `BEGIN TRANSACTION` rejects range reads.
- **Unported upstream work:** `PrivilegedCoordinatorWithDeps`,
  replica-side execution of transactions that read (`ReplicaExecution.ALL`:
  it needs a data store that detects reads racing their own writes), and
  Paxos migration (unnecessary here: Paxos was
  removed).
- **Transaction results:** the result of a transaction is not paged (a
  transaction executes once, as in Cassandra).
