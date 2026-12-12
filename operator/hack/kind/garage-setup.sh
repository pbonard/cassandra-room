#!/usr/bin/env bash
# Sets up the Garage of garage.yaml in namespace $1: a layout of its one
# node, the key of the garage-credentials secret, and the bucket $2 that key
# owns.
set -euo pipefail
ns=$1 bucket=$2
g() { kubectl -n "$ns" exec deploy/garage -- /garage "$@"; }
kubectl -n "$ns" rollout status deploy/garage --timeout=3m
node=""
for _ in $(seq 1 60); do
  node=$(g node id -q 2>/dev/null | cut -d@ -f1) && [ -n "$node" ] && break
  sleep 2
done
[ -n "$node" ] || { echo "garage: no node id" >&2; exit 1; }
if ! g layout show | grep -q "^Current cluster layout version: [1-9]"; then
  g layout assign -z dc1 -c 1G "$node"
  g layout apply --version 1
fi
key=$(kubectl -n "$ns" get secret garage-credentials -o jsonpath='{.data.access_key_id}' | base64 -d)
secret=$(kubectl -n "$ns" get secret garage-credentials -o jsonpath='{.data.secret_access_key}' | base64 -d)
g key info "$key" >/dev/null 2>&1 || g key import --yes -n e2e "$key" "$secret"
g bucket info "$bucket" >/dev/null 2>&1 || g bucket create "$bucket"
g bucket allow --read --write --owner "$bucket" --key "$key"
