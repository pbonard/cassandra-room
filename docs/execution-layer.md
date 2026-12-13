# Execution layer

The execution layer sits between the CQL native protocol server
(`internal/server`) and the storage engine (`internal/storage/lsm`). It is
a port of Cassandra's `cql3` statements, `schema` and the read/write paths
of `db`, with the Java classes as the reference for behaviour and error
messages. This document covers a node's own execution; replication,
consistency levels and cluster operations are in `docs/cluster.md`, and
transactions in `docs/accord.md`.

```
internal/cql     lexer + recursive-descent parser -> raw statements (Parser.g, CQLStatement.Raw)
internal/types   CQL types: literals, validation, byte-comparable keys (db/marshal, utils/bytecomparable)
internal/db      schema, prepare, execute: DDL, INSERT/UPDATE/DELETE/BATCH, SELECT, LWT, DESCRIBE,
                 virtual system tables (cql3/statements, schema, SystemKeyspace, SchemaKeyspace)
internal/server  native protocol v3-v5: framing, compression, admission control, prepared cache
```

The server calls `db.Prepare` and `db.Execute` directly. The earlier
`QueryHandler`/`Request` callback, the server's placeholder results, the
generated ANTLR parser (41k lines) and its separate AST-building pass are
gone: the hand-written parser produces the raw statements the execution
layer prepares, and is about 20x faster (3 µs for a typical SELECT, 62 µs
with ANTLR).

## Statements

A query is parsed, then *prepared* against the current schema
(`Prepared`): column names are resolved, terms are converted to their
receivers' types (`Term.Raw.prepare`), bind markers get their specifications
(name and type, returned in the PREPARED result), and the WHERE clause is
analysed (`StatementRestrictions`). Execution binds the request's values.
A prepared statement records the schema version; after a schema change it
is re-prepared transparently on its next execution, so its id stays valid.
Unprepared QUERY messages go through the same path and the same cache.

| CQL | Java reference | Notes |
|---|---|---|
| USE | `UseStatement` | |
| CREATE/ALTER/DROP KEYSPACE | `CreateKeyspaceStatement`, ... | SimpleStrategy and NetworkTopologyStrategy (rack-aware) place replicas in a cluster (`docs/cluster.md`) |
| CREATE TABLE | `CreateTableStatement.builder` | same validation and messages; regular columns ordered by name |
| ALTER TABLE ADD/DROP/RENAME/WITH | `AlterTableStatement` | a dropped column's cells are ignored; re-adding gives a new column |
| DROP TABLE, TRUNCATE | `DropTableStatement`, `TruncateStatement` | TRUNCATE switches the table to new, empty storage |
| INSERT, UPDATE, DELETE | `ModificationStatement` | USING TTL/TIMESTAMP, default_time_to_live, IN on keys, static columns, row/range/partition deletions |
| BATCH (CQL and protocol) | `BatchStatement` | one timestamp; on a node, one engine batch. In a cluster, LOGGED batches over several partitions are one Accord transaction (atomic, no batchlog); UNLOGGED, COUNTER and single-partition ones are plain writes (`docs/accord.md`) |
| IF NOT EXISTS / IF EXISTS / IF conditions | `CQL3CasRequest`, `StorageProxy.cas` | single partition; Accord transactions in a cluster (Paxos was removed), a striped lock on a single node |
| SELECT | `SelectStatement` | see below |
| DESCRIBE | `DescribeStatement` | KEYSPACES, TABLES, KEYSPACE, TABLE, SCHEMA, CLUSTER (cqlsh 6 uses it) |

SELECT supports partition key EQ/IN (all components), `token()` ranges,
full scans, clustering prefixes of EQ/IN followed by a slice (single- or
multi-column, including multi-column slices over columns of mixed order),
ORDER BY (reversing the clustering), LIMIT, PER PARTITION LIMIT, DISTINCT,
ALLOW FILTERING on any column (including CONTAINS on frozen collections),
`writetime`, `ttl`, `token`, `cast`, aliases, and the aggregates `count`,
`min`, `max`, `sum`, `avg`. A partition with static data and no rows
returns one row of its static columns, as in Cassandra.

A read in the reverse of the clustering order (ORDER BY ... DESC on an
ascending table, or the other way) reads backwards, as Scylla's native
reverse reads do, so it reads about the rows it returns (LIMIT 1 reads one
row, not the partition):

- the partition's static row, partition deletion and range tombstones come
  first, with a short forward read (they are stored before its rows);
- then the clustering ranges from the last to the first, each from its end
  down, through the storage engine's reverse iterator (memtables by
  skiplist searches, sstables by Pebble's `SeekLT`/`Prev`, merged with a
  max-heap), in chunks sized to what the query still needs;
- in a cluster, replicas answer `READ_RANGE_REVERSE` with a page from the
  end down, and the coordinator merges them in reverse (the page cutoff and
  read repair mirrored);
- paging resumes below the last row returned. Paging uses an
opaque state holding the last row's storage key and the remaining LIMIT and
PER PARTITION LIMIT counts.

Errors are the protocol's: `Invalid`, `SyntaxError`, `ConfigError`,
`AlreadyExists`, `Unauthorized` (system keyspaces), with Cassandra's
messages (for example the ALLOW FILTERING message).

## Data layout

Each table has its own storage table in the engine. Rows are stored in
token order, as with Murmur3Partitioner:

```
partition prefix P = token (8 bytes, sign bit flipped) | escaped partition key
table without clustering columns:  row       = P
table with clustering columns:     header    = P | 0x10      static row and partition deletion
                                   tombstone = P | 0x18 | ...  range deletion (bounds in cells)
                                   row       = P | clustering components | 0x38
```

- The token is Cassandra's `MurmurHash.hash3_x64_128` (with its
  sign-extension quirk), checked against the Java code's output.
- The partition key is its serialized form (CompositeType for several
  columns), escaped as a byte-comparable blob, so equal tokens sort by key
  bytes as `DecoratedKey` does.
- Clustering keys use the byte-comparable encoding of
  `ByteComparable.md`: separators 0x40 (value), 0x3E (null), 0x3F/0x41
  (empty), terminator 0x38, bound terminators 0x20/0x60; DESC columns are
  bit-inverted. Slices are therefore plain key ranges. bigint, timestamp
  and time use the fixed-length signed form; varint and decimal use simple
  order-preserving forms of our own (decimals that compare equal, such as
  1.0 and 1.00, are the same clustering, as in Cassandra; reads return the
  canonical form).
- A row value (the `row` package) holds cells by column id. Column 0 is the
  primary key liveness (the row marker INSERT writes), so a row inserted
  with null columns exists and a row created by UPDATE disappears when its
  cells are deleted.
- Row deletions are row-level deletions, purged by the engine's normal
  rules. Partition and range deletions shadow rows under other keys, so they
  are stored as live cells (timestamp, local deletion time as value), which
  the engine's row-by-row purging leaves alone: purging them by
  gc_grace_seconds alone could resurrect older rows in sstables not part of
  the compaction. A compaction filter purges them instead (see "Purging
  deletions" below).

## Schema and system tables

The schema is kept as an immutable snapshot swapped on each DDL statement,
and persisted in `schema.json` (written to a temporary file, synced,
renamed). Storage tables are created before the schema is saved and dropped
after, and at startup storage missing from the schema is dropped, so a
crash at any point leaves a consistent state. The schema version (in
`system.local`) is a digest of the definitions.

`system.local`, `system.peers`, `system.peers_v2` and `system_schema.*`
(keyspaces, tables, columns, column_masks, and empty dropped_columns, triggers, views,
types, functions, aggregates, indexes) are virtual tables generated on each
read and served through the same SELECT path, so drivers' metadata queries
work unchanged. The node reports release version 5.0.4. A single node owns
the whole ring; in a cluster `system.local` and `system.peers` list each
node's tokens, data center and rack, as drivers expect for token-aware
routing.

Clients that `REGISTER` for `SCHEMA_CHANGE` events are pushed one (on
stream -1) for each keyspace, table and user type created, altered or
dropped, by every node as it installs the metadata version; a dropped
keyspace is one event. Drivers that cache the schema (gocql v2, the Java
driver) refresh their metadata on them.

In a cluster, clients that `REGISTER` for `TOPOLOGY_CHANGE` and
`STATUS_CHANGE` are told of the other nodes' changes, as Cassandra's
`Server.EventNotifier` and TCM's `ClientNotificationListener` tell them
(`internal/db/node_events.go`), at each node's client address:

- `NEW_NODE`, `REMOVED_NODE` and `MOVED_NODE` come from the cluster
  metadata each node installs: a node entering the ring (`NORMAL`, or a
  leaving step if its join was missed), leaving it (`LEFT`), or whose
  tokens changed; a node whose client address changed is removed at the
  old one and added at the new one, and a replaced node is removed before
  its replacement is added. A node removed while another node joined at
  its address is not announced removed when it finally leaves: the
  address stays in the ring;
- `UP` and `DOWN` come from gossip: a ring member is up while it is alive
  and serving clients. A node gossips whether it serves clients
  (`Serving`, Cassandra's `RPC_READY`): the native protocol server sets it
  as it starts listening and clears it when shutting down, before
  draining, telling every live node at once (not at the next gossip
  rounds: the node may stop right after), so drivers move their requests
  elsewhere at once. A node's status is read from its own gossip state,
  by host id: another node at the same address (replacing it, or
  replaced by it) does not make it up.

`NEW_NODE` waits until the node serves clients (a driver told earlier
could not connect to it), and a node waiting for it has no status or
`MOVED_NODE` events meanwhile; an event repeating the last one sent about
a node is not sent again, except `MOVED_NODE`, which each change of
tokens sends; a node does not announce its own status, and its own join
only if it already serves clients (otherwise its clients find it in the
ring); and an event about another node at this node's own client address
is not sent (CASSANDRA-10052).

`system.peers` and `system.peers_v2` list the same ring members, leaving
nodes included until they left, so that a driver refreshing its metadata
on an event finds the node it was told of; a leaving node whose address a
`NORMAL` node took is left out, as it is of status events.
Drivers add, drop and reconnect to nodes on these events instead of
waiting for their own reconnection schedule (gocql, for one, retries a
down node every minute by default). Nodes of an earlier version do not gossip
`Serving`, so they are not announced up (or as new) until they run this
one.

Also virtual: `system.size_estimates` and `system.table_estimates` (per
table and primary range, estimated from the engine's row counts and a
sample of partition sizes, as Spark's connector reads them),
`system_views.settings`, `disk_usage`, `thread_pools` (the internode
stages: active, limit, dropped), `cluster_metadata_log` and
`cluster_metadata_directory`.

## Tracing

A request sent with the tracing flag (cqlsh's `TRACING ON`, drivers'
query tracing) gets a session id in its response, and its coordinator
records events: the statement and consistency, the replicas written and
read (data and digest requests), acknowledgements, failures and hints,
speculative retries, digest mismatches, read repairs and local reads and
writes. Each node keeps its traces for 24 hours (at most 1000) as
`system_traces.sessions` and `system_traces.events`. Replicas do not add
events of their own.

## Configuration

`cmd/cassandra-room` (`-h` lists every flag):

- storage: `-data-dir`, `-commitlog-sync` (`periodic`, the default, fsyncs
  every `-commitlog-sync-period`, 10 s; `batch` fsyncs before acknowledging
  each write), `-commitlog-archive-dir`, `-memtable-space`;
- native port: `-addr`, `-max-concurrent-requests`, `-max-inflight-bytes`,
  `-max-frame-size` (admission control), `-write-timeout`,
  `-shutdown-timeout` (draining in-flight requests);
- `-cluster-name`, and `-authenticator` (`AllowAllAuthenticator` or
  `PasswordAuthenticator`, default superuser `cassandra`/`cassandra`) and
  `-authorizer` (`AllowAllAuthorizer` or `CassandraAuthorizer`), and
  `-dynamic-data-masking` (`dynamic_data_masking_enabled`, off by default);
- clusters (`docs/cluster.md`): `-listen-address`, `-seeds`, `-dc`,
  `-rack`, `-num-tokens`, `-replace-address`, broadcast addresses,
  internode and client TLS, `-admin-address`, `-flags-file`, `-pprof`;
- memory: `-accord-cache-size` (what Accord keeps its commands' full state
  in: `auto`, the default, 10% of the container's memory limit; `0`, no
  limit; or a size such as `64MiB`; see `docs/accord.md`). Unless
  `GOMEMLIMIT` is set, the Go runtime keeps under 80% of the container's
  memory limit (cgroup v2 or v1): it collects as it nears it, not only once
  the heap doubled.

Table compaction options map to the engine: UnifiedCompactionStrategy
options one to one (scaling_parameters, base_shard_count,
target_sstable_size, min_sstable_size, sstable_growth, ...);
TimeWindowCompactionStrategy to UCS partitioned by time window (window unit
and size, unsafe_aggressive_sstable_expiration); SizeTiered and Leveled run as UCS with
T4 and L10. gc_grace_seconds sets the purge horizon. The compression map
selects the sstables' block compression (validated as Cassandra's
CompressionParams; see storage-engine.md). Options changed by ALTER TABLE
apply to the table at once, as the new schema is installed; compression
applies to the sstables written from then on.

## Also supported

- **Multi-cell columns** (cells with paths in the row format): non-frozen `list`, `set`, `map`
  and user types store one cell per element, keyed by a path (the
  byte-comparable element or key, a time-ordered id for lists, the field
  index for UDTs). Overwriting a collection writes a complex deletion at
  ts-1 first, as Cassandra's setters do. All collection operations work:
  `+`/`-`, prepend, `m[k] = v`, `l[i] = v`, `u.f = v`, element deletes; list
  index operations read before writing.
- **User-defined types**: CREATE/ALTER/DROP TYPE, frozen and non-frozen,
  `{field: value}` literals, `system_schema.types`, DESCRIBE.
- **Counters**: counter tables with Cassandra's validation; a counter cell
  holds a context of per-node shards (id, clock, count) merged by clock,
  updated by read-modify-write of the node's own shard. Deleting a counter
  is final, as Cassandra documents (this also keeps merging associative).
- **JSON**: SELECT JSON, INSERT JSON (DEFAULT NULL/UNSET), toJson(),
  fromJson().
- **GROUP BY** on a primary key prefix, **arithmetic** in selections,
  **conditional batches** (one partition).
- **Native functions** of Cassandra 5.0 (`functions.go`), in selections and
  in terms (INSERT values, SET, WHERE), resolved from their arguments' types
  as Cassandra's FunctionResolver does (an untyped constant has its
  preferred type, or the receiver's; a bind marker needs a cast where
  the function is overloaded):
  - math: `abs`, `exp`, `log`, `log10`, `round` on every number type,
    returning the argument's type with Java's conversions (decimal `exp`
    and `log` to the input's precision, between 32 and 10000 digits;
    `ArithmeticException`s as server errors, as Cassandra reports them;
    a varint `exp` over about a million digits overflows). Decimals print
    as `BigDecimal.toString` does, in scientific notation for a negative
    scale or a value under 10^-6 (`1E+3`), in text and JSON;
  - collections: `map_keys`, `map_values`, `collection_count`,
    `collection_min`, `collection_max`, `collection_sum`, `collection_avg`;
  - formatting: `format_bytes` and `format_time`, with optional source and
    target units;
  - masking: `mask_null`, `mask_default`, `mask_replace`, `mask_inner`,
    `mask_outer`, `mask_hash`.

  By choice, the time-UUID functions are not supported in selections
  (`dateOf`, `unixTimestampOf`, `toDate`, `toTimestamp`,
  `toUnixTimestamp`); `toDate`, `toTimestamp` and `toUnixTimestamp` work in
  terms, as do `now()`, `minTimeuuid` and `maxTimeuuid`.
- **Dynamic data masking** (`masking.go`), with `-dynamic-data-masking`:
  `MASKED WITH fn(args)` or `MASKED WITH DEFAULT` in CREATE TABLE and
  ALTER TABLE ADD, `ALTER TABLE ... ALTER col MASKED WITH ... | DROP
  MASKED`, `system_schema.column_masks` and DESCRIBE. A user without
  UNMASK on the table reads the masked values, which functions and
  aggregates also see (ordering uses the real values; `token()` hashes
  the masked key); restricting a masked column in WHERE needs UNMASK or
  SELECT_MASKED, unless masking is disabled. Superusers, and everyone
  without `CassandraAuthorizer`, see the values. Accord reads carry the
  user to the replicas that evaluate them. Mask arguments are constants
  (collection, tuple and UDT literals included), checked against the
  function when the mask is created. Masks can be dropped while masking is
  disabled, but not created.

  In a transaction, the user needs SELECT on every table read and MODIFY
  on every table written; the returned SELECT and the LET values it
  returns are masked. Stricter than Cassandra, which does not check LET
  values used in conditions and updates: a LET restriction or condition
  that uses a masked column needs UNMASK or SELECT_MASKED, and an update
  that uses one (which could copy it out) needs UNMASK. A reference names a
  column the LET selects as such, not an alias or an expression.
  Increments read the real value.
- **Authentication and authorization**: PasswordAuthenticator (SASL PLAIN,
  bcrypt), roles, GRANT/REVOKE on keyspaces/tables/roles, LIST
  ROLES/USERS/PERMISSIONS.
- **Clusters**: see `docs/cluster.md`.

## Purging deletions

Partition deletions and range tombstones are rows of their own (the
partition header and tombstone rows). Compaction runs a per-partition
filter (`purge.go`, an `lsm.RowFilter`): it drops the rows, static cells
and range tombstones a deletion shadows, and drops the deletion itself
once it is older than `gc_grace_seconds` and no older data of the
partition (or of the range) remains outside the compaction, in other
sstables or the memtables.

## Not supported, by design

These Cassandra features are not part of cassandra-room and will not be
added. Their statements are refused with an `Invalid` error naming the
feature (`CREATE INDEX: secondary indexes (including SAI) are not
supported`), so a client knows it is not a syntax problem:

| Feature | Statements refused |
|---|---|
| Secondary indexes, including SAI | `CREATE [CUSTOM] INDEX`, `DROP INDEX` |
| Vector search | `ORDER BY ... ANN OF` |
| Vector types | `vector<type, n>` columns |
| `LIKE` (an SAI query) | `WHERE ... LIKE` |
| User-defined functions | `CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION` |
| User-defined aggregates | `CREATE [OR REPLACE] AGGREGATE`, `DROP AGGREGATE` (built-in aggregates are supported) |
| Materialized views | `CREATE`, `ALTER`, `DROP MATERIALIZED VIEW` |
| Triggers | `CREATE TRIGGER`, `DROP TRIGGER` |

Queries on non-key columns use `ALLOW FILTERING` instead of an index.
The schema tables for these objects (`system_schema.indexes`, `functions`,
`aggregates`, `views`, `triggers`) exist and stay empty, so drivers and
cqlsh that read them work.

## Tests

- `internal/types`: byte-comparable order and round trips for every key
  type against independent comparators, reversed and inside sequences;
  literal parsing.
- `internal/cql`: parsing of every supported statement, AST checks, syntax
  errors.
- `internal/db`: CRUD and row liveness, clustering (static columns, range,
  row and partition deletions, ORDER BY, IN, multi-column slices), paging
  through every query shape against the unpaged result, TTL and timestamps,
  schema persistence across restarts and the system tables, LWT, DESCRIBE,
  Murmur3 against Cassandra's Java implementation; the native functions
  (`functions_test.go`, `decimal_math_test.go`) and dynamic data masking
  with permissions, restarts, transactions and Accord reads
  (`TestDynamicDataMasking`, `TestClusterMasking`, `TestTransactionMasking`,
  `TestMaskArguments`).
- `internal/server`: protocol tests on a real (in-memory) database, schema
  change events (`TestSchemaChangeEvents`), and `TestGocql`, which runs the
  gocql driver (`github.com/apache/cassandra-gocql-driver/v2`) over TCP
  with protocols v3 and v4: every common type, paging, batches, LWT, TTL,
  error codes and schema metadata (refreshed from the events). `TestNodeEvents` (each client gets the node events it registered for)
  and `TestGocqlNodeEvents`: gocql, connected to one node of a cluster,
  adds a node that joins, uses one that restarts serving clients again
  long before its own reconnection schedule, and drops one that leaves;
  `db.TestClusterNodeEvents` checks the events a node sends, and
  `db.TestTopologyChanges` the ring changes derived from node states. cqlsh 6.2 (Python driver, protocol v5) was also checked by hand:
  queries, DESCRIBE and `system.local` display correctly.

`BenchmarkExecute` (in-process, no network, one core): a 6-column insert
takes about 8.6 µs and a point SELECT about 17 µs, most of it in the
memtable (the benchmark rewrites the same 100k keys, so reads merge several
fragments).
