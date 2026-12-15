#!/usr/bin/env bash
# Run the five shared payload decode-recovery cases against an installed Go SDK
# (this module's go.mod) and a published Native image.
#
#   scripts/conformance/decode_recovery/run.sh [native-image] [result-dir]
#
# Containers and the network are named after DR_CONTAINER_PREFIX and removed on exit.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
image=${1:-ghcr.io/durable-workflow/server:3.50.1}
results=${2:-$here/results}
prefix=${DR_CONTAINER_PREFIX:-decode-recovery}
go_image=${DR_GO_IMAGE:-golang:1.26}
mkdir -p "$results"
work=$(mktemp -d)
store="$work/external"
mkdir -m 0777 "$store"
token="dr-$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
cleanup() {
  docker rm -f "$prefix-server" >/dev/null 2>&1 || true
  docker network rm "$prefix" >/dev/null 2>&1 || true
  docker run --rm -v "$work:/w" "$go_image" sh -c 'rm -rf /w/external' >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT
docker network create "$prefix" >/dev/null
docker run -d --rm --name "$prefix-server" --network "$prefix" \
  -e DB_CONNECTION=sqlite -e DB_DATABASE=/tmp/dw.sqlite -e DW_AUTH_TOKEN="$token" \
  -v "$store:/external" "$image" >/dev/null
timeout 60 bash -c "until docker logs '$prefix-server' 2>&1 | grep -q listening; do sleep 1; done"
docker inspect "$image" --format '{{index .RepoDigests 0}}' > "$results/server-image.txt"
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e GOPATH=/tmp/go -e GOCACHE=/tmp/gocache \
  -e GOWORK=off -e GOFLAGS=-mod=readonly -v "$here:/src" -w /src "$go_image" \
  sh -c 'go mod verify >/dev/null && go build -o /tmp/dr . && cp /tmp/dr /src/.dr-bin'
status=0
for case in activity_result signal_input update_input child_result external_payload; do
  if docker run --rm --network "$prefix" --user "$(id -u):$(id -g)" \
      -e DW_ENDPOINT="http://$prefix-server:8080" -e DW_AUTH_TOKEN="$token" \
      -e DR_PREFIX="$prefix" -e DR_EXTERNAL_ROOT=/external -v "$store:/external" \
      -v "$here:/src" -w /src "$go_image" ./.dr-bin "$case" > "$results/$case.json"; then
    echo "$case: pass"
  else
    echo "$case: FAIL" >&2
    status=1
  fi
done
rm -f "$here/.dr-bin"
exit "$status"
