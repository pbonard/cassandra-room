# cassandra-room

cassandra-room is a database written in Go that speaks Apache Cassandra's
CQL and native protocol. This page lists what it does not support compared
with Apache Cassandra (trunk, 6.0 and 7.0 features included).

A feature refused by design gets an `Invalid` error that names it (for
example, `CREATE INDEX: secondary indexes (including SAI) are not
supported`). Other unsupported syntax gets a syntax error or an "unknown
function" error.

## Not supported, by design

These features will not be added:

| Feature | What is refused |
|---|---|
| Secondary indexes, including SAI | `CREATE [CUSTOM] INDEX`, `DROP INDEX`, `DESCRIBE INDEX`, custom index expressions (`expr(...)`) |
| Vector search | `ORDER BY ... ANN OF`, `similarity_cosine`, `similarity_euclidean`, `similarity_dot_product` |
| Vector types | `vector<type, n>` columns |
| `LIKE` (an SAI query) | `WHERE ... LIKE` |
| User-defined functions | `CREATE [OR REPLACE] FUNCTION`, `DROP FUNCTION`, `DESCRIBE FUNCTION` |
| User-defined aggregates | `CREATE [OR REPLACE] AGGREGATE`, `DROP AGGREGATE`, `DESCRIBE AGGREGATE` |
| Materialized views | `CREATE`, `ALTER`, `DROP`, `DESCRIBE MATERIALIZED VIEW` |
| Triggers | `CREATE TRIGGER`, `DROP TRIGGER` |
| `COMPACT STORAGE` tables | `CREATE TABLE ... WITH COMPACT STORAGE` |

To query a non-key column, use `ALLOW FILTERING` instead of an index. The
schema tables for these objects (`system_schema.indexes`, `functions`,
`aggregates`, `views`, `triggers`) exist but are always empty.

## CQL

### Schema statements

- `CREATE TABLE ... LIKE` (CEP-43, copying a table's schema)
- Column constraints: `CHECK` (CEP-42)
- `COMMENT ON` and `SECURITY LABEL ON` keyspaces, tables, columns, types
  and fields
- `ALTER TABLE ... DROP ... USING TIMESTAMP`
- `DESCRIBE TYPE <name>` (`DESCRIBE TYPES` works)
- Transient replication (`'datacenter1': '3/1'` in
  NetworkTopologyStrategy)
- The Accord `fast_path` keyspace option

### WHERE clauses

- `BETWEEN`, on columns, `token()` and tuples of clustering columns, in
  SELECT and DELETE
- `!=`, `NOT IN`, `NOT CONTAINS` and `NOT CONTAINS KEY`
- Multi-column `IN`: `(c1, c2) IN ((1, 2), (3, 4))` (multi-column `=` and
  slices work)

### Selections

- Collection element and slice selection: `l[0]`, `m['key']`, `m[1..5]`
- UDT field selection: `addr.street`
- `writetime` and `ttl` of non-frozen collections and UDTs, and of their
  elements: `writetime(l)`, `writetime(m[1])`
- String concatenation: `s + 'x'` (number arithmetic works)
- Date and time arithmetic: `ts - 1d`, `'2024-01-01' + 1h`
- `GROUP BY` with a function, including the time-window function `floor`

### Conditions (`IF`)

- Conditions on collection elements and UDT fields: `IF l[0] = 1`,
  `IF m['k'] = 1`, `IF addr.zip = 1`
- `IF ... CONTAINS` and `IF ... CONTAINS KEY`
- `IF v != ...`
- `IF v IN (...)` on a regular column fails with
  `Invalid tuple literal`

### Functions

- Time and UUID functions in a SELECT clause: `now()`, `uuid()`,
  `currentTimestamp()`, `currentDate()`, `currentTime()`,
  `currentTimeUUID()`, `toDate`, `toTimestamp`, `toUnixTimestamp`,
  `dateOf`, `unixTimestampOf`. The legacy names work in terms (INSERT
  values, SET, WHERE).
- The snake_case names that Cassandra 5.0 introduced: `to_timestamp`,
  `to_date`, `to_unix_timestamp`, `current_timestamp`, `current_date`,
  `current_time`, `current_timeuuid`, `min_timeuuid`, `max_timeuuid`,
  `to_json`, `from_json`. Use the legacy names (`toTimestamp`, `minTimeuuid`,
  `toJson`, ...).
- Blob conversion functions: `intAsBlob`, `blobAsInt`, `textAsBlob`, and
  the other `<type>AsBlob` / `blobAs<type>` functions, in both naming styles
- `length` and `octet_length`
- `floor`

## Roles and permissions

- Role options: `HASHED PASSWORD`, `GENERATED PASSWORD` (CEP-24),
  `ACCESS TO DATACENTERS` (network authorizer), `ACCESS FROM CIDRS` (CIDR
  authorizer)
- `ADD IDENTITY`, `DROP IDENTITY` and `MutualTlsAuthenticator`
- `LIST SUPERUSERS`
- Several permissions in one statement: `GRANT SELECT, MODIFY ON ...`
- The `ALL TABLES IN KEYSPACE` resource
- Function and MBean resources: `ON ALL FUNCTIONS`, `ON FUNCTION ...`,
  `ON ALL MBEANS`, `ON MBEAN ...`
- Authenticators other than `AllowAllAuthenticator` and
  `PasswordAuthenticator`; authorizers other than `AllowAllAuthorizer` and
  `CassandraAuthorizer`; role name and password policies (CEP-55)

## System keyspaces and virtual tables

- `system_auth` and `system_distributed` do not exist. Roles and
  permissions are part of the cluster metadata.
- `system.batches`, `system.paxos`, `system.compaction_history`
  and `system.top_partitions` do not exist.
- The only virtual tables are `system_views.settings`, `thread_pools`,
  `disk_usage`, `accord_stats`, `accord_txns`,
  `cluster_metadata_directory` and `cluster_metadata_log`, with
  `system_virtual_schema`. `clients`, `caches`, `sstable_tasks`,
  `snapshots`, `system_logs`, `queries`, `pending_hints`, `streaming`,
  `gossip_info`, the latency tables, `max_partition_size`, the
  per-read histograms, the auth cache tables, `repairs` and the others do
  not exist.

## Storage

- Cassandra's sstable and commit log formats. Data is stored in Pebble's
  sstable format, so Cassandra's sstable files and tools (`sstableloader`,
  `sstabledump`, `sstablescrub`, `sstablepartitions`, ...) cannot be used.
  To copy data from Cassandra, use `cmd/cassandra-migration-tool`, which
  refuses tables with lists, maps or counters.
- Compaction strategies other than UCS: `SizeTieredCompactionStrategy`,
  `LeveledCompactionStrategy` and `TimeWindowCompactionStrategy` are
  accepted but run as UCS.
- LZ4 compression: `LZ4Compressor` is accepted and uses MinLZ.
  `chunk_length_in_kb` is ignored.
- Trie memtables and the BTI sstable format: the `memtable` option is
  accepted and ignored.
- Row, key and counter caches: the `caching` option is accepted and
  ignored.
- Change data capture: the `cdc` option is accepted and nothing is
  captured.
- Other ignored table options: `bloom_filter_fp_chance`,
  `crc_check_chance`, `min_index_interval`, `max_index_interval`,
  `memtable_flush_period_in_ms`, `additional_write_policy`,
  `allow_auto_snapshot`, `incremental_backups`, `extensions`,
  `read_repair_chance`, `dclocal_read_repair_chance`.

## Cluster

- Partitioners other than `Murmur3Partitioner`
- Paxos (v1 and v2) and Paxos repair: conditional statements and SERIAL
  reads run on Accord
- The batchlog: logged batches over several partitions run as Accord
  transactions
- Range reads inside `BEGIN TRANSACTION`, and paging of transaction results
- Snitches: data center and rack come from `-dc` and `-rack`. Cloud
  snitches (`Ec2Snitch`, `GoogleCloudSnitch`, `AzureSnitch`, ...) and
  `PropertyFileSnitch` are not available.
- Mixed clusters with Apache Cassandra nodes, and rolling upgrades from
  Cassandra
- Auto repair (CEP-37): repairs are started through the management API or
  the operator's `RepairSchedule`

## Operations

- JMX and nodetool. The management API covers status, ring, flush,
  cleanup, decommission, removenode, repair, snapshots, import, load and
  commit log archiving. `move`, `rebuild`, `assassinate`, `drain`,
  `compact`, `scrub`, `verify`, `upgradesstables`, `garbagecollect`,
  throughput settings and `tablestats`/`tpstats`-style commands have no
  equivalent (metrics are in Prometheus format at `/metrics`).
- `cassandra.yaml`: configuration is command-line flags
- Guardrails
- Audit logging and full query logging (`fqltool`)
- Native transport rate limiting
- Partition denylisting
- Read and write thresholds that warn or fail queries (tombstones, batch
  size, partition size)
- Probabilistic tracing (`nodetool settraceprobability`): only requests
  with the tracing flag are traced
- Native protocol v1 and v2: only v3, v4 and v5 are served

## License

Apache License 2.0. See [LICENSE](LICENSE).
