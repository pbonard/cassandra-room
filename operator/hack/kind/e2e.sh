#!/usr/bin/env bash
# The end-to-end test on kind, as CI runs it (.github/workflows/kind-e2e.yml):
#
#   1. builds the server's and the operator's images from this repository;
#   2. creates a kind cluster (cluster.yaml: three workers, one per zone)
#      and loads the images into it;
#   3. installs the operator with its Helm chart;
#   4. runs Garage, an S3-compatible store, for the backups (garage.yaml);
#   5. routes the cluster's pod network from this host (the test talks CQL
#      to the pods at their IPs; Linux only, needs root or sudo);
#   6. runs internal/operator/kind: a data center of three nodes, writes,
#      scale up and down, a backup and a restore.
#
# On failure, the cluster's state and logs go to $ARTIFACTS. Settings, from
# the environment:
#
#   KIND_CLUSTER    the kind cluster's name (default cassandra-room-e2e); an
#                   existing one is reused
#   KIND_CONFIG     its configuration (default cluster.yaml beside this file)
#   SERVER_IMAGE    the server's image (default cassandra-room:e2e)
#   OPERATOR_IMAGE  the operator's image (default cassandra-room-operator:e2e)
#   SKIP_BUILD      set: do not build the images (they must exist locally)
#   NAMESPACE       the test's namespace (default e2e), recreated
#   KEEP_CLUSTER    set: keep the kind cluster at the end
#   ARTIFACTS       where diagnostics go (default operator/bin/e2e-artifacts)
#   TEST_TIMEOUT    go test's -timeout (default 45m)
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
KIND_CLUSTER=${KIND_CLUSTER:-cassandra-room-e2e}
KIND_CONFIG=${KIND_CONFIG:-$here/cluster.yaml}
SERVER_IMAGE=${SERVER_IMAGE:-cassandra-room:e2e}
OPERATOR_IMAGE=${OPERATOR_IMAGE:-cassandra-room-operator:e2e}
GARAGE_IMAGE=dxflrs/garage:v2.1.0
NAMESPACE=${NAMESPACE:-e2e}
ARTIFACTS=${ARTIFACTS:-$root/operator/bin/e2e-artifacts}
TEST_TIMEOUT=${TEST_TIMEOUT:-45m}
OPERATOR_NS=cassandra-room-system

log() { echo "==> $*" >&2; }
sudo_() { if [ "$(id -u)" = 0 ]; then "$@"; else sudo "$@"; fi; }

# diagnostics collects the cluster's state and logs into $ARTIFACTS.
diagnostics() {
  log "collecting diagnostics into $ARTIFACTS"
  mkdir -p "$ARTIFACTS"
  set +e
  for ns in "$NAMESPACE" "$OPERATOR_NS"; do
    kubectl -n "$ns" get all,pvc,events -o wide > "$ARTIFACTS/$ns-resources.txt" 2>&1
    kubectl -n "$ns" describe pods > "$ARTIFACTS/$ns-pods.txt" 2>&1
    for pod in $(kubectl -n "$ns" get pods -o name 2>/dev/null); do
      name=${pod#pod/}
      kubectl -n "$ns" logs "$name" --all-containers --prefix > "$ARTIFACTS/$ns-$name.log" 2>&1
      kubectl -n "$ns" logs "$name" --all-containers --prefix --previous > "$ARTIFACTS/$ns-$name.previous.log" 2>/dev/null \
        || rm -f "$ARTIFACTS/$ns-$name.previous.log"
    done
  done
  kubectl -n "$NAMESPACE" get cassandraroomclusters,cassandraroomdatacenters,cassandraroombackups,datacenterbackups,cassandraroomrestores,datacenterrestores,repairschedules \
    -o yaml > "$ARTIFACTS/custom-resources.yaml" 2>&1
  kubectl get nodes -o wide > "$ARTIFACTS/nodes.txt" 2>&1
  kind export logs --name "$KIND_CLUSTER" "$ARTIFACTS/kind" > /dev/null 2>&1
  set -e
}

# load puts a local image into the kind nodes. Through an archive of the
# host's platform only: `kind load docker-image` fails on multi-platform
# images with Docker's containerd image store.
load() {
  local tar
  tar=$(mktemp)
  docker save --platform "linux/$(go env GOARCH)" "$1" -o "$tar" 2>/dev/null || docker save "$1" -o "$tar"
  kind load image-archive --name "$KIND_CLUSTER" "$tar"
  rm -f "$tar"
}

finish() {
  rc=$?
  if [ "$rc" != 0 ]; then
    diagnostics
  fi
  if [ -z "${KEEP_CLUSTER:-}" ]; then
    log "deleting the kind cluster"
    kind delete cluster --name "$KIND_CLUSTER" || true
  fi
  exit "$rc"
}

if [ -z "${SKIP_BUILD:-}" ]; then
  log "building $SERVER_IMAGE and $OPERATOR_IMAGE"
  docker build -t "$SERVER_IMAGE" "$root"
  docker build -f "$root/operator/Dockerfile" -t "$OPERATOR_IMAGE" "$root"
fi
docker image inspect "$GARAGE_IMAGE" > /dev/null 2>&1 || docker pull "$GARAGE_IMAGE"

if ! kind get clusters | grep -qx "$KIND_CLUSTER"; then
  log "creating the kind cluster $KIND_CLUSTER"
  kind create cluster --name "$KIND_CLUSTER" --config "$KIND_CONFIG" --wait 5m
fi
trap finish EXIT
# The cluster's own kubeconfig, for kubectl, helm and the test alike.
mkdir -p "$root/operator/bin"
export KUBECONFIG="$root/operator/bin/kind-$KIND_CLUSTER.kubeconfig"
kind get kubeconfig --name "$KIND_CLUSTER" > "$KUBECONFIG"

log "loading the images"
for image in "$SERVER_IMAGE" "$OPERATOR_IMAGE" "$GARAGE_IMAGE"; do
  load "$image"
done

log "installing the operator"
helm upgrade --install cassandra-room-operator "$root/operator/charts/cassandra-room-operator" \
  -n "$OPERATOR_NS" --create-namespace \
  --set image.repository="${OPERATOR_IMAGE%:*}" --set image.tag="${OPERATOR_IMAGE##*:}" \
  --set image.pullPolicy=IfNotPresent --wait --timeout 5m
# A reused cluster: the image's tag is the same, its content may not be.
kubectl -n "$OPERATOR_NS" rollout restart deploy/cassandra-room-operator
kubectl -n "$OPERATOR_NS" rollout status deploy/cassandra-room-operator --timeout 5m

log "creating the namespace $NAMESPACE and Garage"
kubectl delete namespace "$NAMESPACE" --ignore-not-found --timeout 5m
kubectl create namespace "$NAMESPACE"
kubectl -n "$NAMESPACE" apply -f "$here/garage.yaml"
"$here/garage-setup.sh" "$NAMESPACE" backups

log "routing the pod network"
cidrs=()
while read -r cidr ip; do
  sudo_ ip route replace "$cidr" via "$ip"
  cidrs+=("$cidr")
done < <(kubectl get nodes -o jsonpath='{range .items[*]}{.spec.podCIDR} {.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')

log "running the test"
cd "$root"
no_proxy_cidrs=$(IFS=,; echo "${cidrs[*]}")
KIND_E2E_NAMESPACE="$NAMESPACE" CASSANDRA_ROOM_IMAGE="$SERVER_IMAGE" \
  NO_PROXY="${NO_PROXY:+$NO_PROXY,}$no_proxy_cidrs" no_proxy="${no_proxy:+$no_proxy,}$no_proxy_cidrs" \
  go test -count=1 -v -timeout "$TEST_TIMEOUT" ./internal/operator/kind/
