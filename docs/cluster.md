# Clusters

Nodes form a cluster as Cassandra nodes do, with the same consistency
levels and the same failure behaviour seen from drivers. Everything is in
`internal/cluster` (transport, membership, ring) and `internal/db/proxy.go`,
`topology.go` (coordination), with no memberlist or Raft dependency (the
only library is LZ4, for internode compression).

```
cassandra-room -addr 10.0.0.1:9042 -listen-address 10.0.0.1:7000 -seeds 10.0.0.1:7000 -admin-address 10.0.0.1:7199
```

## Addresses

As Cassandra's, each node has an address it listens on and an address it is
known by, for other nodes and for clients:

| | Listens on | Known by |
|---|---|---|
| Internode | `-listen-address` (`listen_address`) | `-broadcast-address` (`broadcast_address`), default the listen address |
| Clients | `-addr` (`rpc_address`) | `-broadcast-rpc-address` (`broadcast_rpc_address`), default the `-addr` host |

The broadcast address is the node's identity: other nodes connect to it, the
cluster metadata and seeds name it, and `system.peers` lists it. It is for
nodes that cannot be reached at the address they listen on: behind NAT, in
another network or Kubernetes cluster (`-listen-address 0.0.0.0:7000` needs
one). The client broadcast address is what drivers find in `system.local`
and `system.peers` and connect to (`-addr :9042` in a cluster needs one).
Host names are resolved at startup.

With `-prefer-local` (`prefer_local`), nodes of the same data center connect
to each other at their listen addresses, recorded in the cluster metadata,
and use broadcast addresses only across data centers; `system.peers` shows
the listen address as `preferred_ip`. With internode TLS and
`-internode-verify-hostname`, a certificate is checked against the address
connected to, so it names both.

## Client encryption

`-client-cert` and `-client-key` encrypt the native port
(`client_encryption_options`); with `-client-ca`, clients must also present
a certificate signed by that CA (`require_client_auth`), and with
`-client-tls-optional` the port also accepts unencrypted connections
(`optional: true`, told apart by the first byte of a TLS handshake). The
handshake must complete within 10 seconds. The certificate, key and CA are
read again when the files change (renewed certificates, as a mounted secret
gets them), at the next handshake.

## Membership and ring

Cassandra's legacy design gossips everything (tokens, status, schema
versions) and lets each node derive the ring from what it has heard. Here,
as in CEP-21 (Transactional Cluster Metadata, Cassandra 5.1+), the two
jobs are split: **gossip only says who is alive**, and **cluster metadata
is a linearized log of epochs**.

- **Messaging** (`MessagingService`, `internal/cluster/messaging.go`):
  request/response over TCP, with Cassandra 4.0's protections:
  - up to three connections per peer by message class: urgent
    (membership, metadata service), small (reads, writes), large
    (streaming, range reads, repair, and any message over 64 KiB), so a
    large message never delays a heartbeat or a write;
  - a handshake checking the protocol version (a cluster runs one version:
    a peer on another is refused), then frames carrying a CRC32C of header and payload
    (a mismatch closes the connection) and the sender's deadline;
  - queue limits as `internode_application_*_queue_*`: 4 MiB per
    connection, then 128 MiB per endpoint and 512 MiB in all. Outbound, a
    request past them fails as overloaded; inbound, a connection past them
    is not read until requests finish, which pushes back through TCP;
  - requests past their deadline when they arrive or when a worker frees
    up are dropped and counted; handlers get the deadline as a context and
    long ones (range reads) stop when it passes; each kind of work (reads,
    writes, gossip, metadata, streaming, statements) has a bounded number
    of workers;
  - optionally mutually authenticated TLS (`-internode-cert/-key/-ca`,
    checking the CA chain, and names with `-internode-verify-hostname`;
    the files are read again when they change, for the next connections)
    and LZ4 compression of payloads over 512 bytes
    (`-internode-compression`, on by default).
- **Membership** (`membership.go`, after hashicorp/memberlist: SWIM with
  the Lifeguard extensions):
  - every probe interval (1 s) a node pings one member, in shuffled
    round-robin order; with no ack it asks 3 others to ping it (indirect
    probe);
  - a member that fails both probes becomes *suspect*; the suspicion
    timeout starts at `SuspicionMaxTimeoutMult` × min and shrinks towards
    min (`SuspicionMult` × log10(N) × interval) as other members confirm it
    independently; then the member is *dead*;
  - a node told it is suspect refutes it by raising its incarnation;
    liveness is ordered by (generation, incarnation), so a restarted node
    (new generation) is alive again at once;
  - the local health score (awareness) stretches probe timeouts when this
    node itself is slow, so it does not accuse healthy peers;
  - alive/suspect/dead messages are piggybacked on gossip every 200 ms to 3
    random members, each retransmitted RetransmitMult × ceil(log10(N+1))
    times (transmit-limited queue);
  - a full state exchange with a random member every 30 s (push-pull)
    repairs anything gossip lost, and is how a new node joins through a
    seed.

  The endpoint state is only address, host id, generation and the node's
  **metadata epoch**; nothing about tokens or schema.
- **Cluster metadata** (`cms.go`, `internal/db/metadata.go`, after
  CEP-21): the schema, the roles and the node directory (address, host id,
  native address, DC, rack, tokens, status) form the metadata, with an
  epoch. Every change (DDL, role changes, a node registering, joining or
  leaving) is a transformation: the proposer plans it on a copy of its
  in-memory metadata at the slot's epoch (if that metadata is behind, it
  catches up and plans again) and the **Cluster Metadata Service** chooses the entry
  of the next epoch by single-decree Paxos among its members (the seeds at
  first). The acceptors of epoch N+1 are the members recorded at epoch N,
  read together with it. Concurrent changes are serialized: a proposer
  whose slot was taken catches up and plans again. Each change carries an
  entry id, so a change chosen through another proposer is not applied
  twice.
- **Metadata log** (`internal/db/metalog.go`, TCM's LocalLog): an epoch's
  entry holds only the change: the scalars, the keyspaces, tables, roles
  and nodes it added, changed or removed, and a hash of the resulting
  metadata. Committed entries are pushed to the live nodes, which apply
  them in epoch order; a node that misses some (a gap, or a higher epoch
  seen in gossip) fetches the entries after its epoch from a peer and
  replays them, or a snapshot when the peer's log (the last 256 entries)
  no longer reaches back. A hash mismatch also falls back to a snapshot.
  Applying an entry decodes and hashes only the elements it changes (and
  the tables of a keyspace whose types it changes): each snapshot keeps
  its elements encoded with a SHA-256 digest each, and the hash an entry
  is checked against covers the scalars, the XOR of each collection's
  digests and of the retained log entries', so unchanged elements are
  neither encoded again nor decoded, and still count (one that differs
  from the proposer's is detected). The schema version is derived from
  the same sums. The proposer builds the entry the same way: the
  elements the change did not touch keep their encodings and digests
  (tables the copy shares by pointer, keyspaces, roles and nodes that are
  equal), so planning a change encodes only what it changes, not the
  whole metadata.
  Each node logs an entry durably (`metadata-log.json`) before installing
  it and replays logged entries at startup, so a crash in between loses
  nothing. Installing creates storage for new tables and drops storage of
  removed ones.
- **Ring** (`ring.go`): built from the metadata's node directory, never
  from gossip, so all nodes at the same epoch agree on the replicas. Each
  node has `-num-tokens` random vnode tokens. SimpleStrategy and
  NetworkTopologyStrategy (rack-aware) place replicas.

## Coordination (StorageProxy)

Statements run through a storage interface: the local engine on a single
node, the coordinator in a cluster.

- **Writes** go to every replica of each partition, in every data center;
  the coordinator waits for the consistency level's blockFor acks per
  partition (for `LOCAL_ONE`, `LOCAL_QUORUM` and `LOCAL_SERIAL`, acks from
  this data center only: the others still get the write).
- **Forwarding** (`FORWARD_TO`, `sendMessagesToNonlocalDC`): replicas in
  this data center are sent the write directly. In each other data center,
  replicas receiving the same writes are sent one message, to a random one
  of them, which delivers it to the others over its own connections; each
  answers the coordinator directly (`RESPOND_TO`). So a write crosses to
  each data center once instead of once per replica. A replica the
  forwarding node cannot reach is reported to the coordinator as failed
  (and hinted); if the forwarding node itself cannot be sent the message,
  the others are sent it directly. A replica
  that does not answer within the write timeout is hinted, as one that
  fails. Too few live
  replicas: `Unavailable`; no answer in time: `WriteTimeout` (at ANY, the
  replicas that did not answer in time are hinted at once, and the hint
  meets ANY). Down or
  failing replicas get **hints**, stored locally and replayed when they come
  back (and every 5 s), as Cassandra's hinted handoff: no hints for a node
  down longer than `max_hint_window` (3 h); a hint expires after the
  smallest `gc_grace_seconds` of its tables (none for tables with 0);
  replay is throttled to `hinted_handoff_throttle` (1 MiB/s) shared by the
  nodes being replayed to; hints for nodes that left are dropped. Nodes joining or taking over a range also receive
  its writes (pending ranges).
- **Reads** of a row ask one replica (this node first) for the data and
  the others blockFor needs for a digest; matching digests answer at once,
  a mismatch reads full rows from everyone who answered and merges them
  (row fragments merge by timestamp, so the merge is the reconciliation).
  A replica slower than the table's `speculative_retry` (a percentile of
  that table's recent replica reads, `99p` by default; a fixed `Nms`;
  `ALWAYS`; `NONE`; or `MIN`/`MAX` of two), or failing, gets another
  replica asked in its place. Range reads read full rows from the
  replicas (no digests, as in Cassandra), retry a failed replica with one
  of the same data center for EACH_QUORUM, and repair the replicas that
  returned less. Replicas that
  returned less get the merged row (blocking read repair). Range scans read
  one ring range at a time, in pages, cutting each page at the first
  replica page that was truncated. A replica answers row and range reads
  without the cells its partition's deletion and range tombstones shadow
  (as a Cassandra replica applies its tombstones), though they are stored
  until compaction: read repair never copies such a row to a replica that
  compacted it away and, past `gc_grace_seconds`, purged the deletion,
  which would resurrect it. Forward reads starting at or before a
  partition's header take its deletions from the scan itself (they sort
  before its rows); reverse reads, and pages starting within a partition,
  read them with one scan of the partition's header and tombstones.
  Tables without clustering columns are not filtered.
- **Schema** and role changes are metadata commits (above), from any node.
- **Counters** are CounterMutations: the coordinator builds deltas, each
  partition's leader (this node if it is a live replica, else a live one
  in this data center, which evaluates LOCAL_QUORUM, else the first live
  one) turns them into its counter shard and replicates the result; a statement or batch may span
  partitions.
- **EACH_QUORUM** under NetworkTopologyStrategy needs a quorum in every
  data center, for reads and writes; writes also wait for pending
  replicas on top of any consistency level (blockForWrite).
- **Lightweight transactions** are Accord transactions on every table
  (Paxos was removed; see `docs/accord.md`). Tables whose other writes
  bypass Accord (`transactional_mode` `off`, the default) have their
  conditions read at QUORUM by the executing replica (interop reads). SERIAL
  reads first run an Accord read-only transaction, then read at QUORUM.
- Drivers see the cluster through `system.peers`/`peers_v2` and route
  token-aware.

## Management API

`-admin-address` serves the management API (`internal/manage`), what an
operator needs of a node (Cassandra's Management API and nodetool), as JSON
over HTTP, optionally with TLS (`-admin-cert`, `-admin-key`) and required
client certificates (`-admin-ca`; `GET /api/v1/health`, `/api/v1/ready` and
`/metrics` stay open to probes and scrapers, which present none; the files
are read again when they change, as the client port's are):

| | |
|---|---|
| `GET /api/v1/health`, `/api/v1/ready` | liveness; readiness (in the ring and serving clients) |
| `GET /api/v1/node`, `/api/v1/nodes` | this node; every node (address, host id, data center, rack, status, up, tokens, metadata service membership) |
| `GET /api/v1/ring?keyspace=` | ranges and their replicas (`describering`) |
| `GET /api/v1/keyspaces` | the user keyspaces |
| `POST /api/v1/flush` | flush every memtable |
| `POST /api/v1/decommission` | leave the ring, in the background (`/node` shows LEAVING, MID_LEAVE, then LEFT) |
| `POST /api/v1/cleanup?keyspace=`, `/removenode?node=`, `/cms?members=` | as nodetool |
| `POST /api/v1/cms?resume`, `?cancel`; `GET /api/v1/cms` | finish or give up the reconfiguration of the metadata service in progress; its members and target |
| `POST /api/v1/cancel?node=` | give up the join (or replacement) of a node gone for good, or the leave of any node |
| `POST /api/v1/repair` | `{"keyspace","table","start","end","incremental","force","preview"}`: a token range (start, end], wrapping allowed, or the whole keyspace; with `incremental`, only data no repair has covered; `force` repairs incrementally with the live replicas without marking data repaired; `preview` (`unrepaired`, `repaired`, `all`) only compares |
| `GET /api/v1/repair?keyspace=` | each table's repaired, unrepaired and pending bytes on this node, and its percent repaired |
| `POST /api/v1/snapshots`, `DELETE /api/v1/snapshots/{name}` | snapshot user keyspaces (returns each table's files), clear |
| `POST /api/v1/import` | `{"keyspace","table","files"}`: load sstables into a table on this node |
| `POST /api/v1/load` | `{"keyspace","table","files","consistency"}`: write sstables' rows through the coordinator to their replicas in this cluster, whatever its topology (sstableloader); `ALL` by default |
| `POST /api/v1/commitlog/archive` | close the commit log's segment, so every acknowledged write is archived; `{"files"}`: the archived segments (needs `-commitlog-archive-dir`) |
| `POST /api/v1/commitlog/replay` | `{"files","tables","until"}`: replay archived segments on this node, leaving out what was written after `until` (microseconds); `tables` maps the storage ids a snapshot reported to `keyspace.table` |
| `GET /metrics` | Prometheus metrics: client requests' latency (by kind and consistency level) and errors (timeouts, unavailables...), each table's size, sstables and memtables, its sstable bytes by repair set (repaired, unrepaired, pending), flushes, compactions and anticompactions, hints, streamed bytes (by direction, and whether by `sendfile`/`splice`, copied or in messages), nodes up and down by data center, dropped and forwarded messages, thread pools, Accord's paths, recoveries and queues, native connections, the Go runtime and process |
| `GET /debug/pprof/` | with `-pprof` only: Go's runtime profiles of the running process (`net/http/pprof`), behind `-admin-ca` like the rest. `goroutine?debug=2` gives every goroutine's stack and how long it has waited, with no restart (a SIGQUIT dump ends the process); also `heap`, `profile` (CPU), `mutex` and `block` (sampled while `-pprof` is on), `trace` |

A restore is a truncate (new, empty storage on every node) followed by each
node importing its own snapshot files. Into a cluster of another topology
(other nodes, tokens or replication), each table's files from every node of
the backup are loaded instead (`/api/v1/load`): the coordinator sends each
partition to its replicas here, keeping timestamps and deletions.

Point in time: with `-commitlog-archive-dir`, the engine hard-links every
commit log segment it moves on from into that directory (segments are then
not reused). A restore to time T imports the last backup before T, then
replays each node's segments since, leaving out cells and deletions whose
timestamps are after T (Cassandra's `restore_point_in_time`). Writes are
matched to tables by storage id, so writes from before a `TRUNCATE` never
come back. `-flags-file` reads further flags
from a file, one per line (the command line overrides them), for an init
container to set per-pod flags.

## Topology (admin endpoint)

- **Streaming** (`internal/db/stream.go`) moves ranges as sstable files,
  as Cassandra's entire-sstable streaming does: the source exports the
  range (sstables wholly inside it hard-linked, the sections of the others
  written out), the receiver pulls the files over a stream connection
  and imports them (hard-linked into the table, not rewritten). A stream
  connection is an internode connection of its own (a fourth class after
  the handshake, so files never delay messages) carrying raw bytes: the
  receiver asks for a file, the source answers with its length and its
  bytes. On disk and without TLS the bytes stay in the kernel, as in
  Cassandra's zero-copy streaming: the source sends the file with
  `sendfile`, the receiver writes the socket to the file with `splice`;
  with TLS they are copied once each way. Integrity is checked by the
  import, which reads every block and verifies its checksum. A receiver
  that cannot open a stream connection pulls 4 MiB chunks in messages
  over the large-message connection instead. A node
  that must push a range asks the receiver to pull it. Bootstrap,
  decommission and removenode record every range they finish
  (`stream-progress.json`), so an interrupted operation run again resumes
  where it stopped.
- **Range movements** go through TCM's three steps, each a commit:
  Prepare, Mid, Finish. While ranges move, writes go to the old owners and
  the new ones together (and need a quorum plus every pending replica);
  reads use the old owners until the Mid step, the new ones from then on:

  |        | JOINING   | MID_JOIN  | LEAVING   | MID_LEAVE |
  |--------|-----------|-----------|-----------|-----------|
  | read   | old       | new       | old       | new       |
  | write  | old + new | old + new | old + new | old + new |

  **Epoch fencing**: a coordinator tags each request to a replica
  (mutations, counter updates, row, digest and range reads, read repairs)
  with the epoch of the placements it planned it with. A replica refuses a
  request planned before the placements of a range it touches last
  changed, in its keyspace: each replica keeps, per keyspace, a ring of
  the epochs at which each token range's read or write owners last
  changed (on each change of placements it compares the old and new
  owners range by range), so a movement, or a change of replication,
  refuses only the requests of the ranges it changes, as TCM's fencing
  by affected ranges does; the rest of the ring is served whatever the
  coordinator's epoch. A restarted replica does not know what changed
  before it started, and refuses every request planned before its epoch
  then. So does a replica that catches up from a snapshot, skipping
  epochs: placements may have changed and changed back in between. The
  coordinator, refused, catches up with the log from that replica and
  plans the request again (up to 3 times; refused replicas get no hints,
  and counter deltas are only sent again to the leader that refused them,
  which applied nothing). Hints and streaming are not fenced. The other
  way round, a replica that gets a request planned with newer metadata
  than its own catches up from its sender (or else from the metadata
  service), in the background, serving requests meanwhile; one that does
  not know a table the request names (created, not yet pushed to it)
  catches up first, instead of failing the request. Concurrent requests
  that find it behind fetch the log once (`CatchUpTo`).

  After each commit the node driving the movement runs a **progress
  barrier**: for every range whose owners change, enough of its old owners
  and of its new ones (in each data center, under
  NetworkTopologyStrategy) reach the epoch (`VerbMetadataSync`) and finish
  the requests they admitted before it, that any quorum of them includes
  one: n − (RF/2 + 1) + 1 of n. A node that does not answer is not
  skipped (a node cut off or paused, not only a crashed one, may come
  back), it just need not be one of them. From then on no request
  planned before the step reaches a quorum, however late it arrives, so
  the requests that succeed are at most one step apart, and a quorum read
  at any step meets a quorum write at any neighbouring one (jumping from
  old reads to new ones in one step, as before, does not). A barrier
  takes a round trip, not a wait for request timeouts.
- **Locked ranges** (TCM's LockedRanges): movements run together when
  they move disjoint ranges. Before a join, a replace, a decommission or
  a removenode starts, each movement's footprint is computed: the ranges
  whose replicas, in some keyspace, can change at any step of any
  combination of the movements in progress. A range's replicas are found
  by walking the ring clockwise from its end until the replication is
  met; the walk over the nodes certain to own their tokens throughout
  (normal, not moving) goes at least as far as the walk at any
  combination of steps, since movements only add nodes to it, and its
  racks are counted over every node involved, so NTS's rack rule never
  stops it short. A movement changes a range's replicas only if one of
  its tokens lies within that walk. That bound alone overstates the
  ranges (with NetworkTopologyStrategy, a node in the walk may be one the
  rack rule skips), so for each movement found in it the walk is run
  again over the bound's tokens, twice in lockstep (the movement before
  and after its step), and the movement keeps the range only if the two
  can pick different replicas for some steps of the others. The walks
  branch on another movement's step only where they meet one of its
  tokens, and stop as soon as the answer is known: a data center
  complete on both sides with different replicas, or both sides in the
  same state with none of the movement's tokens ahead. Branches reaching
  the same state (the replicas taken as sets, the nodes skipped, the
  steps still to matter) are explored once, and keyspaces with the same
  replication are placed once. The footprints are exact. A conflict check
  places only the new movement's ranges and who else moves them; it takes
  about 20 ms with 10 movements in progress on 200 nodes of 16 tokens,
  100 ms with 30, 600 ms with 60. Its work is capped (about a second) so
  a metadata commit stays bounded: past the cap, reached only around
  100 movements at once on such a cluster, the remaining candidates keep
  their ranges, which is safe. The footprint of the new movement must not meet another's (a leave can
  make a range's replicas reach a node another movement adds, which the
  combinations cover); there is no limit on the number of movements at
  once. A property test checks the footprints against every combination
  of steps, both ways. Each range then sees
  the placements of one movement at every step. A movement streams only
  its own ranges, and its progress barriers wait only for its ranges'
  replicas. A joining or replacing node whose ranges are locked waits
  (up to 10 minutes); decommission and removenode return the error.
  Concurrent leaves also check together that enough nodes remain for
  every replication factor. Footprints are computed from the metadata
  when a movement starts, not recorded with it, so the other change that
  moves them is checked too: an `ALTER KEYSPACE` of the replication is
  refused while a movement in progress moves ranges of the keyspace under
  the old replication or the new one (as Cassandra refuses replication
  changes during range movements); its other properties still change,
  and keyspaces the movements do not touch are not held up. A
  `CREATE KEYSPACE` is refused if movements in progress would share
  ranges of the new keyspace, or if leaves in progress would leave it
  fewer nodes than its replication factor (a leave counts until it is
  done, MID_LEAVE included); otherwise it is created, as it holds no
  data yet. Nodes are told apart by host id, so a replacement that
  reuses the dead node's address (a pod of a StatefulSet) keeps both in
  the walks and rings. Cancel and removenode take an address or a host
  id; an address both nodes share names the moving one for a cancel and
  the replaced one for a removenode.
- **Bootstrap**: a new node catches up with the metadata, then commits its
  registration as JOINING (TCM's PrepareJoin: from that epoch writes also
  go to it), waits for the barrier, streams the ranges it will own from
  current replicas, commits MID_JOIN (reads move to it), waits for the
  barrier and commits NORMAL (FinishJoin). A node restarted mid-join
  resumes from its step. The first node of a cluster registers as NORMAL
  directly.
- **Decommission** (`POST /api/v1/decommission`): refused for CMS members, and if
  fewer nodes than a replication factor would remain; otherwise the node
  commits LEAVING (PrepareLeave), streams its ranges to their new replicas
  after the barrier, commits MID_LEAVE, and after the next barrier
  replays its hints and commits LEFT (FinishLeave).
- **Repair** (`POST /api/v1/repair`): for each range this node
  replicates, each replica builds a Merkle tree (the engine's, over purged
  rows); differing leaves are streamed both ways.
- **Incremental repair** (`"incremental": true`; Cassandra 4's
  consistent incremental repair, `internal/db/increpair.go`). Every
  replica of the coordinator's ranges must be up, unless forced. A session
  runs in three steps:
  1. **Prepare.** Every replica records the session, then anticompacts
     the unrepaired data of the ranges it shares with the coordinator
     into the session's pending set.
  2. **Validate and stream.** Trees of the pending sets alone are compared.
     Differing ranges stream between pending sets: first from every replica
     to the coordinator, then from the coordinator to every replica. Only
     those streams change a pending set, so afterwards every replica's set
     holds the same data.
  3. **Finalize.** Every replica first promises that it still holds the
     session, the coordinator last. Once all have, the session is decided: every replica marks
     its pending set repaired at the session's start. A replica the
     finalize does not reach stays promised, and finalizes later (below).

  If a step before the promises fails, the session fails: the pending
  sets go back to unrepaired data, for a later session. Each replica
  persists its sessions' states (`repair-sessions.json`) before acting on
  them, so sessions survive restarts and the loss of their coordinator.
  At startup a replica fails the sessions it had only prepared and keeps
  the promised ones. A janitor, every minute, fails prepared sessions
  whose coordinator has been down for a minute or that idle for an hour,
  and resolves promised sessions left unfinalized by asking the other
  participants (Cassandra's LocalSessions): one finalized finalizes it,
  one failed fails it, one only prepared (or unreachable) makes it wait,
  and otherwise it finalizes: all promised, the coordinator had decided
  so. The coordinator promises only after every other participant and
  finalizes itself first, so its record is the decision (a coordinator
  restarted before all promised fails the session at startup): if the coordinator no longer knows the session (it failed it
  more than a day ago, or lost its disk), the session fails. Another
  participant that lost the session counts for neither: it may have
  finalized before, and the data it had is the same, every participant
  having streamed before any promised (a node that lost its disk lost
  its sstables too, and is replaced or rebuilt anyway). Ended sessions
  are remembered for a day to answer those questions. Later sessions
  validate and stream only data written since; repaired data is never
  compared again. The response reports the session, the bytes validated,
  whether the data was marked repaired, and the replicas the finalize did
  not reach.
  - **Force** (`"force": true`, nodetool repair `--force`): the replicas
    that are down are left out and reported. The live replicas
    synchronize, but the session then fails instead of finalizing, so
    nothing is marked repaired: the replicas left out may lack the data.
  - **Preview** (`"preview": "unrepaired" | "repaired" | "all"`, nodetool
    repair `--preview`, `--validate`): the live replicas' trees of their
    unrepaired data (flushed first), their repaired data, or all of it are
    compared and nothing is streamed; the response counts the ranges that
    differ. Repaired data should always agree: its differences count in
    `cassandra_room_repaired_data_mismatches_total`. The table option `only_purge_repaired_tombstones` (in
  `compaction`) keeps deletions until they are repaired.
- **Cleanup** (`POST /api/v1/cleanup?keyspace=`): rewrites the tables without the rows of ranges this node no longer replicates, as
  nodetool cleanup does after nodes join; refused while nodes are joining
  or leaving.
- **Removenode** (`POST /api/v1/removenode?node=`, an address or host id): a dead
  node is committed LEAVING; for each of its ranges, the nodes that become
  replicas get the data from a surviving replica (the coordinator asks the
  source to push it); then it is MID_LEAVE, and LEFT, with barriers in
  between as for a decommission. It also finishes the leave of a node that
  died decommissioning. A node that died joining is refused: made
  LEAVING, it would be an owner reads go to, though it never had the
  data; its join is cancelled instead.
- **Cancel** (`POST /api/v1/cancel?node=`; TCM's
  CancelInProgressSequence): gives up a movement, so that it no longer
  holds its ranges.
  - A join or replacement of a dead node: from JOINING one commit makes
    the node LEFT (reads never moved to it). From MID_JOIN the steps are
    undone in turn: back to JOINING (reads return to the old owners,
    writes still reach both), a progress barrier that does not wait for
    the dead node, then LEFT. A node being replaced stays NORMAL, to be
    replaced again.
  - A leave (decommission or removenode), of a live or dead node, from
    any node including the leaving one: from LEAVING one commit makes it
    NORMAL again (reads never left it); from MID_LEAVE it is LEAVING again
    (reads return to it; it got every write meanwhile), then NORMAL after
    a progress barrier. Each step checks the state it moves from, so a
    decommission still running fails at its next step; a decommission or
    removenode started again streams everything again (writes after the
    cancel reached only the old owners).
- **Replace** (`-replace-address` on a new node's first boot): the new
  node takes the dead node's tokens as JOINING with `Replaces` set (writes
  of those ranges reach it as a pending replica, the dead node counts as
  down even if the address is reused), streams them from the other
  replicas, commits MID_JOIN (reads move to it), then one commit makes it
  NORMAL and the dead node LEFT; barriers as for a join.
- **Metadata service membership** (`POST /api/v1/cms?members=`) is
  part of the metadata: the members of epoch N decide epoch N+1. As TCM's
  Prepare/AdvanceCMSReconfiguration, a reconfiguration moves one member
  per epoch, additions first; a node is brought up to date with the log
  (`VerbMetadataSync`) before it is added. The target is committed first
  (PREPARE_CMS_RECONFIGURATION, `CMSTarget` in the metadata) and cleared
  by the step that reaches it, so an interrupted reconfiguration is known
  to every node: any of them finishes it (`POST /api/v1/cms?resume`) or
  gives it up (`?cancel`, keeping the members of its last step), and
  another one is refused meanwhile. A step checks the members it starts
  from and the target, so two nodes advancing the same one do not mix
  steps. The seeds are the initial members.
- **Metadata history**: each commit records its epoch, kind (REGISTER,
  MID_JOIN/FINISH_JOIN, PREPARE_LEAVE/MID_LEAVE/FINISH_LEAVE,
  PREPARE_REMOVE/MID_REMOVE/FINISH_REMOVE,
  PREPARE_REPLACE/MID_REPLACE/FINISH_REPLACE,
  PREPARE_CMS_RECONFIGURATION/RECONFIGURE_CMS/CANCEL_CMS_RECONFIGURATION,
  SCHEMA_CHANGE, ROLES)
  and what it did; the last 256 are in `system_views.cluster_metadata_log`,
  the node directory in `system_views.cluster_metadata_directory`.
- `GET /api/v1/nodes` is nodetool status.

## Not done

- Range movements: a conflict check past its work cap (around 100
  movements at once on 200 nodes) keeps the remaining candidates' ranges
  locked rather than search further; so does a range whose walk meets
  more than 12 movements each bringing a rack its data center lacks.

## Tests

`internal/cluster` tests messaging, SWIM joins, state spread, failure
detection and restart with a new generation, refutation, the suspicion
timeout, concurrent CMS commits from three proposers (exactly one epoch
per change, the same metadata everywhere), commits while the members
change one at a time, catching up by replaying a peer's log or from a
snapshot, and replica placement. `internal/db/metalog_test.go` checks that
entries hold only the changed elements and rebuild the same metadata,
divergence detection, and replay of logged entries at startup. `internal/db/cluster_test.go` runs in-process
clusters: schema propagation, replication at RF 3, QUORUM with a node down
and ALL unavailable, metadata catch-up and hint replay after restart, read repair of a divergent
replica, counters and LWT from every coordinator,
bootstrap streaming, repair of divergent replicas and decommission.
`internal/db/increpair_test.go` runs incremental repairs:
- Diverged replicas end up equal and wholly repaired.
- A session with nothing new validates nothing, and the next one validates
  only new data.
- A session needs every replica up, unless forced: a forced session
  synchronizes the live replicas without marking their data repaired.
- A failed session gives its data back.
- A restarted replica releases the sessions it had only prepared, and
  keeps the promised ones, which it then finalizes from a peer that
  finalized; all-promised sessions finalize, and a prepared session left
  by its coordinator fails, failing the promised ones with it. A peer
  that lost a finalized session (its disk) does not make the others
  fail it, while a coordinator that no longer knows a session it failed
  does. A coordinator stopped after some promises has not promised
  itself.
- Previews compare the unrepaired, repaired or all data without
  streaming, and catch repaired data that differs.
`internal/cluster/placements_test.go` checks that quorum reads and writes
intersect at every pair of neighbouring steps of a join, a leave and a
replace, and fail to when a step is skipped;
`internal/db/transitions_test.go` checks the steps' commits, that the
barrier waits for the nodes, and that a second movement of the same
ranges waits or is refused; `internal/db/movement_test.go` checks which
movements conflict (directly, and through one another), that the
footprints equal those of every combination of steps on random rings
(up to 6 movements, and 7 to 10 crowding small rings), and that focused
on one movement they are its own and the others' where they meet it,
that a join the rack rule skips does not conflict with a leave whose
walk crosses it, that a replication change is refused while a movement
moves the keyspace's ranges under the old replication or the new one
(and through CQL during a leave, until it is cancelled, and off a data
center a leave moves), which keyspaces are created during movements,
replacements that reuse the dead node's address, a decommission
running to its end while a node joins elsewhere, and cancelling a leave
from LEAVING and MID_LEAVE; `internal/db/cancel_test.go` checks cancelling a dead joiner from
JOINING and MID_JOIN (removenode refuses it; another node joins after),
and a replica catching up when a write names a table it has not heard
of; `internal/db/fence_test.go` checks the fence, the barrier's
quorums, and a node cut off from the log during a join: the join does not
wait for it, its writes and reads with the old placements are refused
(they succeed without fencing), and once reconnected it catches up when
refused and its requests succeed. The
gocql test runs three nodes on 127.0.0.1-3 and checks token-aware routing
to all of them. Three real processes were also checked with cqlsh: QUORUM
with one node killed, Unavailable at ALL, hint delivery on restart, and
decommission.
