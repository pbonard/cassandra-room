# cassandra-room

cassandra-room is a database written in Go that speaks Apache Cassandra's
CQL and native protocol. Existing drivers (gocql, the Python driver, cqlsh)
connect to it unchanged. It follows Cassandra 5's behaviour and error
messages, with the Java code as the reference, and replaces parts of
Cassandra's design with newer ones:

- **Storage:** its own LSM engine, organized as Cassandra's is (a commit
  log per node; a memtable, sstables and Unified Compaction Strategy per
  table). Data is stored in Pebble's sstable format
  ([docs/storage-engine.md](docs/storage-engine.md)).
- **Execution:** a hand-written CQL parser and a port of Cassandra's `cql3`
  statements and read/write paths
  ([docs/execution-layer.md](docs/execution-layer.md)).
- **Clusters:** gossip only tracks liveness (SWIM). Schema, roles and
  topology go through a linearized metadata log, as in CEP-21
  (Transactional Cluster Metadata). Replication, consistency levels,
  hints, read repair and incremental repair work as in Cassandra
  ([docs/cluster.md](docs/cluster.md)).
- **Transactions:** lightweight transactions, SERIAL reads and logged
  multi-partition batches run on Accord (CEP-15). Paxos and the batchlog
  were removed ([docs/accord.md](docs/accord.md)).

The repository also contains a Kubernetes operator
([operator/README.md](operator/README.md)) and a tool that copies
keyspaces from Apache Cassandra into cassandra-room
(`cmd/cassandra-migration-tool`).

## Quick start

```bash
go build ./cmd/cassandra-room
```

```bash
./cassandra-room -data-dir /tmp/cassandra-room
```

```bash
cqlsh 127.0.0.1 9042
```

A node of a cluster:

```bash
./cassandra-room -addr 10.0.0.1:9042 -listen-address 10.0.0.1:7000 -seeds 10.0.0.1:7000 -admin-address 10.0.0.1:7199
```

`./cassandra-room -h` lists every flag. Images are published to GHCR:
`ghcr.io/pbonard/cassandra-room`, `ghcr.io/pbonard/cassandra-room-operator`
and `ghcr.io/pbonard/cassandra-migration-tool`.

## Compatibility with Apache Cassandra

cassandra-room aims to behave like Cassandra for everything it supports.
The sections below list where it does not. A feature that is not supported
is refused with an `Invalid` error that names it (for example,
`CREATE INDEX: secondary indexes (including SAI) are not supported`), so
clients can tell it apart from a syntax error.

### Not supported, by design

These features will not be added:

| Feature | What is refused |
|---|---|
| Secondary indexes, including SAI | `CREATE [CUSTOM] INDEX`, `DROP INDEX` |
| Vector search | `ORDER BY ... ANN OF` |
| Vector types | `vector<type, n>` columns |
| `LIKE` (an SAI query) | `WHERE ... LIKE` |
| User-defined functions | `CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION` |
| User-defined aggregates | `CREATE [OR REPLACE] AGGREGATE`, `DROP AGGREGATE` |
| Materialized views | `CREATE`, `ALTER`, `DROP MATERIALIZED VIEW` |
| Triggers | `CREATE TRIGGER`, `DROP TRIGGER` |
| `COMPACT STORAGE` tables | `CREATE TABLE ... WITH COMPACT STORAGE` |

To query a non-key column, use `ALLOW FILTERING` instead of an index.
Built-in aggregates (`count`, `min`, `max`, `sum`, `avg`) are supported.
The schema tables for these objects (`system_schema.indexes`, `functions`,
`aggregates`, `views`, `triggers`) exist but are always empty, so drivers
and cqlsh that read them still work.

### Not supported

- **Time-UUID functions in selections:** `dateOf`, `unixTimestampOf`,
  `toDate`, `toTimestamp` and `toUnixTimestamp` are refused in a SELECT
  clause. `toDate`, `toTimestamp`, `toUnixTimestamp`, `now()`,
  `minTimeuuid` and `maxTimeuuid` work in terms (INSERT values, SET,
  WHERE).
- **Change data capture:** the `cdc` table option is accepted and stored,
  but no CDC log is written.
- **Other partitioners:** only `Murmur3Partitioner` exists.
  `RandomPartitioner` and `ByteOrderedPartitioner` are not available.
- **Native protocol v1 and v2:** only v3, v4 and v5 are served.
- **Range reads in transactions:** as in Cassandra, `BEGIN TRANSACTION`
  refuses range reads. Range reads outside transactions are consistent per
  partition, not across the range.
- **Paging of transaction results:** a transaction's result is returned in
  one piece, as in Cassandra.

### Different from Cassandra

- **Files on disk:** sstables use Pebble's format and the commit log is
  the engine's own. Neither is byte-compatible with Cassandra's, so
  Cassandra's sstables, commit logs, `sstableloader`, `sstabledump` and
  other sstable tools cannot be used. To move data from Cassandra, use
  `cassandra-migration-tool`, which copies tables over CQL and keeps
  each cell's write timestamp and remaining TTL. It refuses tables with
  lists, maps or counters.
- **No Paxos, no batchlog:** conditional statements (`IF ...`), SERIAL and
  LOCAL_SERIAL reads, and LOGGED batches over several partitions run as
  Accord transactions. A logged batch is atomic and never seen half
  applied, and it needs a quorum of each partition's replicas whatever
  the consistency level. On a single node, conditions use a local lock.
- **No gossip of state:** tokens, schema and node status are not gossiped.
  They come from the cluster metadata log, as in Cassandra 5.1's
  Transactional Cluster Metadata. A cluster runs one internode protocol
  version, and a peer on another version is refused, so there is no mixed
  Cassandra/cassandra-room cluster and no rolling upgrade from Cassandra.
- **No JMX or nodetool:** operations are an HTTP/JSON management API
  (`-admin-address`) covering what nodetool and the Management API for
  Apache Cassandra provide (status, ring, flush, decommission, cleanup,
  removenode, repair, snapshots, import, load, commit log archiving and
  point-in-time replay). Metrics are exposed in Prometheus format at
  `/metrics`.
- **No `cassandra.yaml`:** configuration is command-line flags, or a
  flags file (`-flags-file`).
- **Compaction strategies:** every table uses Unified Compaction Strategy.
  `SizeTieredCompactionStrategy` and `LeveledCompactionStrategy` are
  accepted and run as UCS with `T4` and `L10`.
  `TimeWindowCompactionStrategy` runs as UCS partitioned by time window.
- **Compression:** `LZ4Compressor` maps to MinLZ (Pebble has no LZ4),
  `ZstdCompressor` and `DeflateCompressor` to Zstandard, and
  `SnappyCompressor` to Snappy. `chunk_length_in_kb` is accepted, but the
  block size is the engine's.
- **Data masking in transactions:** stricter than Cassandra. A LET value
  that reads a masked column needs `UNMASK` or `SELECT_MASKED` to be used
  in a condition, and `UNMASK` to be used in an update.

### Accepted, but with no effect

These table options are validated, stored and shown by
`system_schema.tables` and `DESCRIBE`, so schemas from Cassandra load
unchanged, but they do not change anything:
`bloom_filter_fp_chance`, `caching`, `cdc`, `crc_check_chance`,
`min_index_interval`, `max_index_interval`, `memtable_flush_period_in_ms`,
`additional_write_policy`. `allow_auto_snapshot`, `incremental_backups`,
`memtable`, `extensions`, `read_repair_chance` and
`dclocal_read_repair_chance` are accepted and ignored.

## Documentation

- [docs/storage-engine.md](docs/storage-engine.md): the LSM engine,
  compaction, purging, streaming and benchmarks
- [docs/execution-layer.md](docs/execution-layer.md): CQL statements, data
  layout, system tables, configuration
- [docs/cluster.md](docs/cluster.md): membership, cluster metadata,
  coordination, management API, topology changes
- [docs/accord.md](docs/accord.md): the Accord protocol and transactions
- [operator/README.md](operator/README.md): the Kubernetes operator

## License

Apache License 2.0. See [LICENSE](LICENSE).
