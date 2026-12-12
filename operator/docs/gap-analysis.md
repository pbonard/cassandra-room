# Compared with k8ssandra-operator and cass-operator

This compares cassandra-room-operator with k8ssandra-operator and
cass-operator (their `main` branches, November 2026: the `apis/` and
`controllers/` trees), and lists what remains to do, most important first.

## Can it deploy a cassandra-room cluster today?

Yes, on kind: CI builds both images and runs an end-to-end test on a kind
cluster (see below). What has been tested:

- Every controller runs against a real API server (envtest), with a fake
  kubelet and fake nodes. This includes the multi-cluster tests with two
  API servers.
- The management client, the superuser setup, and backups, restores,
  loads and point-in-time restores run against a real cassandra-room
  binary (`internal/operator/e2e`).
- The samples are validated by the CRDs.
- On kind, with both images and the Helm chart (`internal/operator/kind`,
  run by `operator/hack/kind/e2e.sh` and `.github/workflows/kind-e2e.yml`):
  a data center of three nodes over three racks (one worker per zone),
  writes over CQL, scale up to four nodes and down to three (read back at
  `ALL`), a backup to an S3-compatible store (Garage), a restore, and the
  cluster's deletion down to its volumes. Its first run found that the
  operator could not delete a data center's volumes (its role lacked
  `deletecollection` on persistentvolumeclaims, which envtest, running as
  an administrator, does not check), so deleting a data center, or its
  namespace, never finished.

What a first real deployment needs:

1. **Images.** Build and push cassandra-room's image (its `Dockerfile`) and
   the operator's (`operator/Dockerfile`, which also provides node-init and
   the backup agent). Then set them in the chart's `image` value and in the
   `CassandraRoomCluster`'s `image`. CI publishes both to GHCR (linux/amd64,
   `latest` and `sha-<commit>`) at each merge to `main`.
2. **Install.** `helm install` or `kubectl apply -k config/default`, then
   apply `config/samples/single-dc.yaml`.
3. **Check on a cloud cluster.** The kind test covers real PVC binding and
   scheduling over zones, probes while nodes bootstrap and stream, the
   non-root user with `fsGroup` writing the volume, and the
   agent's S3 access with keys. Still unchecked:
   - the anti-affinity rules (the test allows two nodes per worker, for its
     fourth node on three workers);
   - volume expansion (kind's storage class does not allow it);
   - IRSA or instance roles for S3;
   - TLS secrets from cert-manager;
   - LoadBalancer addresses;
   - pod restarts at new IPs under a rolling restart, and node replacement.
4. **Multi-cluster.**
   - Create a kubeconfig secret per remote cluster, whose user can
     create, list and watch the operator's CRDs, secrets and configmaps
     there.
   - Make the pod networks routable between clusters (or use
     `networking.mode: LoadBalancer` or `HostNetwork`).

The CI builds both images and runs the kind test on every push and pull
request.

## What both have that is done here

| | k8ssandra-operator / cass-operator | here |
|---|---|---|
| Data centers, racks, scale up and down, decommission | `CassandraDatacenter` | `CassandraRoomDatacenter` |
| Replace dead nodes | `replaceNodes`, `CassandraTask replacenode` | `replaceNodes` |
| Rolling restarts, stop and resume | `rollingRestartRequested`, `stopped` | same |
| Superuser | `superuserSecretName` | `superuserSecret` (generated if missing) |
| Multi-cluster | `K8ssandraCluster`, `ClientConfig` | `CassandraRoomCluster`, `ClientConfig`, with watches through remote caches |
| Additional seeds, external seeds | `additionalSeeds` | same, wired across data centers |
| Host network, load balancers | `networking.hostNetwork`, `nodePort` | `networking.mode` (PodIP, HostNetwork, LoadBalancer) |
| Internode and client TLS | keystores (`*EncryptionStores`) | PEM secrets (cert-manager's format), management TLS too |
| PodDisruptionBudget | yes | yes |
| Repairs | Reaper (a separate service with its own storage) | `RepairSchedule`, in the operator (segments, intensity, parallelism, pause, retries) |
| Backups | Medusa (a Python sidecar) | `CassandraRoomBackup`, schedules, retention (`keep`), content-addressed incremental files |
| Restores | `MedusaRestoreJob`, same topology | Import (same topology), **Load into any topology or cluster**, **point in time** |
| Schema in backups | Medusa stores `schema.cql` with each backup | `schema.json` per backup (`DESCRIBE KEYSPACE`); restores create the keyspaces, types and tables missing, with `replication` remapped to the target's data centers |
| Point in time | Medusa `pitr` (commit log archiving to the bucket) | `commitLogArchive`: rounds uploaded by the agent, replay with timestamp cutoff |
| Metrics | MCAC or the management API's `/metrics`, `ServiceMonitor` | `/metrics` on every node, scrape annotations |
| Metadata service (CMS) | none: Cassandra 5's TCM is not managed | members spread over data centers and racks |
| Validating changes | webhooks (`K8ssandraCluster`, `MedusaRestoreJob`) | CEL rules in the CRDs: immutable names, placement and storage class, no shrinking volumes, racks only added, restore modes; removals of data centers still replicated to held by the operator |
| Adding a data center with data | `updateReplicationOfSystemKeyspaces`, `k8ssandra.io/dc-replication`, `CassandraTask rebuild` | `replication` per data center, applied once it is ready, then a one-off repair streams the data to it |
| Volume expansion | `AllowStorageChangesAnnotation` | claims expanded, StatefulSet recreated with orphaned pods, when the storage class allows it |

## What remains, by priority

### 1. Must have before production

- **Extend the kind test.** It covers a data center's life (create, write,
  scale up and down, back up, restore, delete). Still to add: rolling
  restarts and image upgrades, replacing a node, TLS from cert-manager,
  repairs, point-in-time and `Load` restores, and two data centers (one
  kind cluster each, through `ClientConfig`).
- **Versioned releases and arm64.** Images are published from `main`
  only (`latest`, `sha-<commit>`), for linux/amd64.

### 2. Operations users expect

- **Tasks** (cass-operator's `CassandraTask` and `ScheduledTask`,
  k8ssandra's `K8ssandraTask` across data centers). Here there are only
  `rollingRestartRequestedAt`, `replaceNodes`, and repairs. Proposed: a
  `CassandraRoomTask` with `restart`, `cleanup`, `flush`, `compact`,
  `rebuild` and `upgradesstables` for a data center or the whole cluster,
  with concurrency and a cron schedule.
  - cleanup and flush already exist on the management API;
  - compact, rebuild and garbage collection need endpoints in
    cassandra-room;
  - scrub, move and tsreload have no cassandra-room equivalent.
- **Canary upgrades and upgrade control** (`canaryUpgrade`,
  `canaryUpgradeCount`, `forceUpgradeRacks`, `maxUnavailable`,
  `minReadySeconds`): roll out a new image to N nodes first, then stop for
  a check.
- **Pod customization.** cass-operator has `podTemplateSpec`
  (`containers`, `initContainers`, `extraVolumes`, `additionalLabels`,
  `additionalAnnotations`, `priorityClassName`, `podSecurityContext`,
  `readOnlyRootFilesystem`, `additionalServiceConfig`). Here the pod is
  fixed, apart from resources, node selector, tolerations and service
  account. A strategic-merge `podTemplate` is the general answer.
- **Users** (cass-operator's `users`: roles created from secrets). Here
  only the superuser is managed.
- **A contact points service** (k8ssandra's `contact_points_service.go`):
  a cluster-wide Service clients can use. Each data center has its own
  service here.

### 3. Backups

- **Storage providers.** Medusa supports S3 and S3-compatible stores, GCS,
  Azure and local storage. Here only S3 and S3-compatible stores are
  supported. GCS works through its S3 interoperability (HMAC keys). Native
  GCS and Azure clients fit behind `objstore.Store`.
- **Purges by age** (`maxBackupAge`) and a separate purge task
  (`MedusaTask purge`). Here, schedules keep the last `keep`; there is no
  age limit and no purge of unscheduled backups.
- **Transfer limits** (`transferMaxBandwidth`, multipart thresholds). Here
  there is concurrency only.
- **Syncing the catalog into objects.** Medusa's `MedusaTask sync` creates
  `MedusaBackup` objects for the backups in the bucket, for example in a
  new Kubernetes cluster. Here a restore of another cluster names the
  backup directly (`sourceCluster`), but the backups are not listed as
  objects.

### 4. Repairs

- **Reaper's UI and REST API, incremental repairs, and per-table
  schedules with blacklists.** `RepairSchedule` covers full repairs by
  segment. It has no UI and no incremental repairs (cassandra-room has no
  repaired/unrepaired sstable split).
- **Rebuild without a repair.** A data center added to a cluster with data
  is streamed its data by a repair run of its keyspaces. A cassandra-room
  `rebuild` endpoint streaming from one source data center would compare
  nothing and be faster.

### 5. Observability and secrets

- **A ServiceMonitor or PodMonitor** created by the operator when the
  Prometheus operator's CRDs exist (k8ssandra's `telemetry.prometheus`).
  Today it's annotations only.
- **Logs** (k8ssandra's Vector agent and the `server-system-logger`
  sidecar). cassandra-room logs to stdout, so any cluster log collector
  works. Nothing is missing unless structured logs are wanted.
- **Secret replication** (`ReplicatedSecret`) and external secret
  providers (`secretsProvider: external`, Vault injection). Here the
  control plane copies the superuser, TLS and backup credentials secrets it
  knows, but there is no general replication object and no external
  provider mode.
- **Management API authentication** (`managementApiAuth`). Here
  management TLS with client certificates covers it.

### 6. Not applicable

- `serverType` and `serverVersion` (DSE, HCD), `dseWorkloads`, the JMX
  init container, MCAC, cass-config-builder: there is one server, and its
  configuration is flags.
- CDC (`cdc`, Pulsar): cassandra-room has no CDC log.
- Stargate: removed from k8ssandra-operator. CQL is the API.
