# cassandra-room-operator

A Kubernetes operator for cassandra-room clusters, built from this repository
as a second binary, `cmd/cassandra-room-operator`, beside the server
(`cmd/cassandra-room`). The server does not import the operator's packages,
so its binary carries no Kubernetes libraries.

It does what k8ssandra-operator, cass-operator, Reaper and Medusa do for
Cassandra, as one Go binary built on controller-runtime:

| | Cassandra | here |
|---|---|---|
| Data centers | cass-operator (`CassandraDatacenter`) | `CassandraRoomDatacenter` |
| Clusters across Kubernetes clusters | k8ssandra-operator (`K8ssandraCluster`, `ClientConfig`) | `CassandraRoomCluster`, `ClientConfig` |
| Node agent | Management API for Apache Cassandra (a JVM agent) | cassandra-room's own management API (`-admin-address`) |
| Configuration | cass-config-builder, `cassandra.yaml` | server flags, and a flags file node-init writes per pod |
| Repairs | Reaper | `RepairSchedule` |
| Backups | Medusa (`MedusaBackupJob`, `MedusaBackupSchedule`, `MedusaRestoreJob`) | `CassandraRoomBackup`, `CassandraRoomBackupSchedule`, `CassandraRoomRestore` |

```
cmd/cassandra-room-operator/   the binary: manager | node-init | agent
operator/
  api/v1alpha1/                the API (CRDs generated in config/crd)
  config/                      CRDs, RBAC, deployment (kustomize), samples
  charts/                      the Helm chart
  Dockerfile, Makefile
internal/operator/
  dc/                          data centers (the data plane)
  cluster/                     clusters across Kubernetes clusters (the control plane)
  remote/                      clients of remote Kubernetes clusters (ClientConfig)
  repair/                      scheduled repairs
  backup/                      backups and restores (data and control plane)
  agent/                       the backup agent beside each node
  catalog/                     the backups' layout in the object store
  objstore/                    S3 (and S3-compatible) storage
  nodeinit/                    the nodes' init container
  mgmt/                        the management API's client
  testenv/, e2e/, samples/     tests: envtest harness, real binary, CRD validation
```

## Install

Each release (GitHub releases, `vX.Y.Z` tags) publishes, for linux/amd64:

- the images `ghcr.io/pbonard/cassandra-room:X.Y.Z` (the server) and
  `ghcr.io/pbonard/cassandra-room-operator:X.Y.Z` (the operator, node-init
  and the backup agent), also tagged `latest`;
- the Helm chart, `cassandra-room-operator-X.Y.Z.tgz`, whose default image
  is the operator's of its version;
- both binaries, `cassandra-room-X.Y.Z-linux-amd64.tar.gz` and
  `cassandra-room-operator-X.Y.Z-linux-amd64.tar.gz` (static: any Linux
  distribution), and their `SHA256SUMS`.

```
helm install cassandra-room-operator https://github.com/pbonard/cassandra-room/releases/download/v0.1.0/cassandra-room-operator-0.1.0.tgz \
  -n cassandra-room-system --create-namespace
# or, from a checkout
kubectl apply -k operator/config/default
```

Then set the server's image in the `CassandraRoomCluster`
(`ghcr.io/pbonard/cassandra-room:0.1.0`, as in `config/samples`). Every
merge to `main` also publishes both images, tagged `main` and
`sha-<commit>`, once the kind test passes.

The images are built from `operator/Dockerfile` (`make docker-build` in
`operator/`, with the repository's root as the build context) and the root
`Dockerfile`.

To release: set `version` and `appVersion` in the chart's `Chart.yaml`
(and the images of `config/manager` and `config/samples`), merge, then push
the tag `vX.Y.Z` on `main`. CI runs the kind test, publishes the images and
creates the release; it refuses a tag that does not match the chart.

## A data center

Each data center is a StatefulSet per rack, nodes spread evenly over the
racks. Each pod runs:

- **node-init** (init container, the operator's image): writes the flags that
  depend on the pod to a file the server reads (`-flags-file`): its
  addresses, the seeds, and the node it replaces, if any.
- **cassandra-room**: probes on its management API (`/api/v1/health`,
  `/api/v1/ready`), with a startup probe long enough for a bootstrap's
  streaming.
- **backup-agent** (with backups configured, the operator's image): shares
  the data volume. Its API (port 8090) takes names only as single path
  segments, from requests and from manifests alike.

The controller:

- **scales up** one node at a time, the rack with the fewest nodes first. A
  node that had joined before (its volume exists, after a stop) restarts at
  once;
- **scales down** by decommissioning the last node of the fullest rack. Once
  it has left the ring, its pod and volume go. It does not go below a
  keyspace's replication factor in the data center (the node would refuse to
  leave): the `Blocked` condition says which keyspace to lower first;
- **replaces** dead nodes listed in `replaceNodes`: the pod comes back with an
  empty volume and `-replace-address` of the dead node's host id;
- **rolls out** template changes (image, configuration,
  `rollingRestartRequestedAt`) one rack at a time, each rack's pods one at a
  time;
- **stops** a data center (`stopped: true`): no pods, volumes kept;
- **creates the superuser role** from its secret (generated if missing). It
  logs in once as the default superuser, then disables that login;
- **keeps the metadata service's members**: three nodes spread over the
  racks, with `manageCMS` or from the cluster;
- **sets the keyspaces' replication** in the data center from `replication`
  (see below);
- **expands the volumes** when `storage.size` grows (see below);
- **reports** each node's host id, address and ring status, the seeds, and
  each keyspace's replication factor in the data center.

### Replication and adding a data center to a cluster with data

`replication` gives the data center's replication factor in keyspaces (they
must use `NetworkTopologyStrategy`), by keyspace, with `"*"` for every user
keyspace not listed:

```yaml
replication: {"*": 3, audit: 1}
```

Once the data center is ready, the operator alters each keyspace whose
factor in the data center differs (`0` removes the data center from it).
It reads the replication again at each resync (every 30 seconds), so a
keyspace created later is altered too. It refuses a factor above the data
center's size, and removing the only data center of a keyspace.

A data center whose factor in a keyspace grew does not hold that keyspace's
data yet. The operator then streams it there: it creates a one-off
`RepairSchedule` (`<data center>-rebuild`, `once: true`) of those keyspaces,
coordinated by the data center's nodes. Every replica of each range, in every
data center, takes part, and the new replicas receive what they lack (as
`nodetool rebuild`, which cassandra-room does not have, would stream it). The
run is asked before the keyspaces are altered, and waits until the ring has
replicas of each in the data center (a `RepairWaiting` event): it never
finishes without streaming; a keyspace whose factor here goes back to 0
before the run starts leaves it. A keyspace asked while a run goes on waits
for the next run. A failed run is retried after a delay that grows with the
attempts. `status.rebuild` shows
what is being streamed, and the `Replicated` condition becomes true once it
is done. Meanwhile, reads at `LOCAL_*` consistency in the new data center may
miss data.

### Growing volumes

A StatefulSet's volume claim templates cannot change. When `storage.size`
grows, once the data center is ready, the operator:

1. checks that the volumes' storage class allows expansion
   (`allowVolumeExpansion`); otherwise the `VolumesExpanded` condition says
   so and nothing changes;
2. raises each claim's request; the storage driver and the kubelet then grow
   the volume and its file system online;
3. deletes the rack's StatefulSet, leaving its pods and claims (orphan), and
   creates it again with the new template. The pods keep running: their
   template is the same.

A smaller size or another storage class is refused (see Validation).

### Validation

The CRDs carry validation rules (CEL, `x-kubernetes-validations`), so the
API server refuses changes the operator cannot make, without a webhook
server:

- a data center's `clusterName`, `datacenterName` and storage class cannot
  change, and its storage cannot shrink;
- racks can be added, not removed or renamed, and `size` must be at least
  the number of racks (or 0);
- in a cluster, data centers are keyed by name (no duplicates), and each one's
  `k8sContext` and `namespace` cannot change: renaming or moving a data center
  is adding one and removing the other. A smaller volume is refused by the
  data center: the cluster's `Blocked` condition shows the refusal;
- a restore's `pointInTime` needs `mode: Import`, and `sourceCluster` needs
  `mode: Load`. Restores and cluster backups cannot be changed once
  created.

What depends on the cluster's data cannot be checked there. Removing a data
center that keyspaces still replicate to is held by the operator instead
(see below).

Seeds are the first pod of each of the first three racks. A pod's IP changes
when it restarts: cassandra-room nodes keep their identity (host id) and their
place in the metadata service across address changes.

### Addresses

`networking.mode`:

- **PodIP** (the default): pod IPs, for one Kubernetes cluster, or clusters
  whose pod networks are routed to each other.
- **HostNetwork**: the hosts' addresses.
- **LoadBalancer**: a Service of type LoadBalancer per node, whose address is
  the node's broadcast address (and its client address). With `preferLocal`,
  nodes of a data center talk to each other at their pod addresses.

### TLS

Secrets in the format cert-manager writes (`tls.crt`, `tls.key`, `ca.crt`):

- `tls.internode`: mutually authenticated;
- `tls.client`: the native port, optionally requiring client certificates or
  also accepting plaintext;
- `tls.management`: the management API, which then requires a client
  certificate from `ca.crt` (but for `GET /api/v1/health`, `/api/v1/ready`
  and `/metrics`, for probes and scrapers). The operator and the backup
  agents present the secret's certificate, and the agents' API requires it
  too. Without it, the agents' API (port 8090) is plain HTTP, open to
  whatever reaches the pods: restrict it with a NetworkPolicy.

Nodes (internode, client and management ports) and agents read the mounted
certificates again when they change: a renewed secret is taken at the next
handshake, without a restart (a renewal
not yet complete, a key that does not match its certificate, keeps the
previous one).

In a multi-cluster deployment, the control plane copies the secrets it has
into the data centers' clusters when they are missing there.

## Clusters across Kubernetes clusters

A `CassandraRoomCluster` lists data centers. Each may name a `ClientConfig`
(`k8sContext`): a kubeconfig in a secret, giving access to the Kubernetes
cluster that runs it. The operator in the control plane's cluster:

- creates each data center's `CassandraRoomDatacenter` there, in order, each
  once the previous ones are ready;
- links them: each data center's seeds are the others' `additionalSeeds`;
- spreads the metadata service's members over the data centers (an odd
  number, at least three, at most seven) and has the first data center
  maintain them (when the first data center is removed, the next one takes
  over, and the one removed no longer sets them);
- copies the superuser, TLS and backup credentials secrets;
- creates the cluster's repair schedules beside the first data center (and
  moves them when that changes), and removes the copies of its secrets where
  no data center of it remains;
- passes each data center's `replication` on to it, and reports each one's
  keyspaces' factors and the keyspaces being streamed to it;
- removes a data center dropped from the spec: its nodes are decommissioned,
  then the object deleted. While keyspaces still replicate to it, nothing is
  removed and the `Blocked` condition lists them. To remove a data center,
  first set its `replication` to `{"*": 0}` and wait for `Replicated`, or
  alter the keyspaces yourself.
  Its nodes leave once the metadata service has moved off them.
- deletes, when deleted, what it created in every Kubernetes cluster: its
  data centers (those being removed too), its repair schedules (those
  dropped from `repairs` go at once) and the copies of its secrets.

The control plane watches the objects it creates in remote clusters (data
centers, and the per-data-center parts of backups and restores) through a
cache per remote cluster, restarted when its kubeconfig changes. Each such
object is annotated with the object it belongs to, since owner references
cannot cross clusters; it resyncs only every few minutes as a safety net. The
kubeconfig's user must be able to list and watch those objects.

Every Kubernetes cluster runs the operator. The ones without the control
plane run `manager --control-plane=false`. See `config/samples/multi-dc.yaml`
for nine nodes in three data centers in three clusters.

## Repairs (`RepairSchedule`)

A run splits each keyspace's ring into segments: about `segmentsPerNode` per
node. It repairs each segment through the management API of a replica in the
schedule's data center; every replica of the range takes part. The scheduler:

- runs `parallelism` segments at once, never two on the same replicas;
- pauses after a segment for `duration × (1/intensity − 1)`;
- retries a failing segment `maxRetries` times;
- stops starting segments while `paused` (the run resumes where it was);
- keeps the plan in a ConfigMap, so a run survives an operator restart; the
  run's counts are taken from it;
- schedules runs by cron (`schedule`), or at once when `runRequestedAt`
  changes; with `once`, runs once at creation and then only when
  `runRequestedAt` changes;
- keeps the latest runs' results (repaired, failed, mismatches, bytes
  streamed) in the status;
- leaves out ranges with no replica in its data center (an event names the
  keyspaces skipped: repair them from a data center they replicate to), and
  fails the segments left when none of their replicas there has been ready
  for `segmentTimeout` (it looks again every 10 seconds meanwhile); a `once`
  run (a rebuild) waits instead for the keyspaces to have replicas there;
- computes the next run again when `schedule` changes (so do backup
  schedules).

## Backups and restores (S3)

Every node's agent backs it up:

1. a snapshot through the management API (hard links: no copy);
2. the snapshot's files uploaded under their content's SHA-256: a file an
   earlier backup uploaded is not uploaded again (sstables are immutable), so
   every backup is incremental and still complete;
3. a manifest of the node's tables and files.

Each data center's part is complete once all its nodes' are. The operator
then records the schema of the keyspaces backed up (`DESCRIBE KEYSPACE`
over CQL: their replication, user types and tables), then an index object
marks the part complete.

- **Layout:** `<cluster>/data/<sha256>`, `<cluster>/backups/<backup>/<dc>/<pod>.json`,
  `<cluster>/backups/<backup>/<dc>/schema.json`,
  `<cluster>/backups/<backup>/<dc>/index.json`.
- **Deleting** a `CassandraRoomBackup` deletes its manifests, then the files no
  other backup names.
- **Schedules:** a `CassandraRoomBackupSchedule` creates backups by cron and
  deletes the oldest beyond `keep`.

A `CassandraRoomRestore` restores a backup. The first data center creates
the keyspaces, user types and tables of the backup that the cluster lacks,
as the backup recorded them (`schema: Create`, the default; `Existing`
leaves the schema alone). Existing ones are never changed. A keyspace it
creates gets the backup's replication, whose data centers must all be the
cluster's, or `replication` (a factor per data center, e.g.
`{east: 3}`) for a cluster whose data centers have other names. Backups
taken before schemas were recorded create nothing: their tables must exist.

Every node first downloads its files (and, for a point in time, its commit
log). Only once every data center's nodes have, does the first data center
truncate the backup's tables, which gives them new, empty storage on every
node: a restore that fails while downloading (a missing object, a commit
log that does not reach the point in time) loses nothing. Then, by `mode`:

- **Import** (the default; the cluster the backup was taken from, with the
  same data centers and pods, as Medusa requires): every node's agent
  downloads its own files, checks them against their hashes, and imports
  them.
- **Load** (any topology: more or fewer nodes, other tokens or replication,
  or another cluster with `sourceCluster`, its name in the same bucket):
  the first data center's nodes share out one data center's files of the
  backup (`sourceDatacenter`, default its first) and write them through
  themselves as coordinators, to the replicas that own each partition now
  (sstableloader), at `consistency` (default `ALL`). Timestamps and
  deletions are kept.

Writes to the restored tables meanwhile are lost, so stop writing to them
first.

An agent removes a restore's downloads when it fails, once imported, when
no one has asked about it for a day (its restore was deleted), and at start
(a restarted agent has forgotten its jobs). Agent jobs are named by the
UID of the backup's or restore's object: a name reused is a new job.

### Point in time

With `backup.commitLogArchive`, each node keeps every commit log segment
(`-commitlog-archive-dir`, hard links on its volume) and its agent uploads
them every `interval` (default 1m) to
`<cluster>/commitlog/<dc>/<pod>/<round>-<segment>`, then deletes them
locally. Each upload round first closes the node's current segment, so a
round holds every write acknowledged before it.

A restore with `pointInTime` (Import only) imports the last backup before
that time, then each node replays its segments from the backup's snapshot
up to the first round after the point in time, leaving out cells and
deletions written later (by write timestamp, as Cassandra's
`restore_point_in_time` does). Writes are matched to tables by the storage
ids the backup recorded, so rows truncated before the backup do not come
back. Deleting backups prunes the segments older than the oldest backup
kept.

Storage: `backup.bucket`, `prefix`, `region`, `endpoint` with
`forcePathStyle` for MinIO and similar stores, and `credentialsSecret`
(`access_key_id`, `secret_access_key`). Without credentials, the default AWS
chain applies (IRSA, instance roles).

## Development

```
cd operator
make generate manifests   # deepcopy, CRDs, RBAC (controller-gen)
make test                 # unit and envtest tests (setup-envtest)
make build                # bin/cassandra-room-operator
```

- **Controller tests:** a real API server (envtest), with a fake kubelet
  (pods, volumes, StatefulSet rollouts) and fake nodes. The multi-cluster test
  runs two API servers.
- **`internal/operator/e2e`:** runs against a real cassandra-room binary
  (`go build ./cmd/cassandra-room`, then `CASSANDRA_ROOM_BIN=...`): the management API client, the superuser setup
  and replication changes over CQL, and a backup, truncate and restore
  through the agent.
- **`internal/operator/samples`:** creates every sample on the API server, which
  validates them against the CRDs, and checks the CRDs' validation rules.
- **`internal/operator/kind`:** the end-to-end test on a real Kubernetes
  cluster, with both images. `hack/kind/e2e.sh` builds the images, creates
  a kind cluster (three workers, one per zone), loads the images, installs
  the chart, runs [Garage](https://garagehq.deuxfleurs.fr) as the S3 store,
  routes the pod network from the host (the test talks CQL to the pods'
  IPs: Linux, root or sudo), then runs the test: a data center of three
  nodes over three racks, writes, scale up to four and down to three
  (checked at `ALL`), a backup to Garage (its objects checked), changes, a
  restore (the backup's rows, and only those), and the cluster's deletion
  (pods and volumes gone). On failure, the objects, events and every
  pod's logs go to `$ARTIFACTS`. CI runs it on every push and pull request
  (`.github/workflows/kind-e2e.yml`).

  ```
  operator/hack/kind/e2e.sh                  # from the repository's root
  KEEP_CLUSTER=1 operator/hack/kind/e2e.sh   # keep the kind cluster, to run again on it
  ```

## Metrics

Every node serves Prometheus metrics on its management API (`/metrics`:
client request latencies and errors by kind and consistency level, table
sizes, compactions, hints, dropped messages, thread pools, nodes up and down,
Accord). The pods carry the `prometheus.io/scrape`, `port`, `path` and
`scheme` annotations; with the Prometheus operator, a PodMonitor selecting
`app.kubernetes.io/name: cassandra-room` on the `management` port does the
same. The operator exposes controller-runtime's metrics.

## Not done

See [`docs/gap-analysis.md`](docs/gap-analysis.md) for a comparison with
k8ssandra-operator and cass-operator, and what remains.
