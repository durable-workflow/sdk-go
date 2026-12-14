#!/usr/bin/env bash
# Run every shared worker lifecycle case with the exact published Go SDK
# against a digest-pinned Native server, assemble one receipt and check it
# with the shared lifecycle checker. A worker that negotiates provisional
# activity delivery runs the provisional matrix. A Go pseudo-version runs a
# source preflight of that commit through the public module proxy.
set -euo pipefail
umask 077

tag_pattern='^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$'
pseudo_pattern='^v[0-9]+\.[0-9]+\.[0-9]+-(0\.)?[0-9]{14}-[0-9a-f]{12}$'
if [[ $# != 3 || ! ( $3 =~ $tag_pattern || $3 =~ $pseudo_pattern ) ]]; then
    printf 'Usage: bash run-lifecycle.sh NEW_RECEIPT CORPUS_CHECKOUT GO_SDK_TAG_OR_PSEUDO_VERSION\n' >&2
    exit 2
fi

receipt=$1
corpus=$(cd -- "$2" && pwd -P)
tag=$3
receipt_version=$tag
if [[ $tag =~ $pseudo_pattern ]]; then receipt_version=source-$tag; fi
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
module=go.durable-workflow.com/sdk
go_image=golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
native_index=sha256:50e353f1dc3b243867200b2573fffe047c2b567655e2dc2e57d8ab94175fd3ac
native=ghcr.io/durable-workflow/server@$native_index
native_version=3.57.0
fixture=/corpus/conformance/lifecycle/worker-lifecycle-v1.json
test ! -e "$receipt"

scratch=$(mktemp -d)
prefix=${LIFECYCLE_CONTAINER_PREFIX:-dw-go-lifecycle}-${scratch##*.}
server=$prefix-server
server_started=false
cleanup() {
    if "$server_started"; then docker stop --time 3 "$server" >/dev/null || true; fi
    find "$scratch" -depth -delete
}
trap cleanup EXIT

mkdir "$scratch/sigterm" "$scratch/recovery"
cp "$here"/sigterm/{main,fixture,terminal,build_info,api_v0,api_v1}.go "$scratch/sigterm/"
cp "$here"/recovery/{main,worker,history,stale,cancellation,provisional,api_v0,api_v1}.go "$scratch/recovery/"
docker run --rm --init --name "$prefix-build" --cpus 2 --memory 1536m --pids-limit 180 \
    --user "$(id -u):$(id -g)" -w /work \
    --mount "type=bind,src=$scratch,dst=/work" \
    --tmpfs /cache:rw,nosuid,nodev,mode=1777,size=768m \
    -e GOTOOLCHAIN=local -e GOWORK=off -e GOSUMDB=sum.golang.org \
    -e GOMODCACHE=/cache/modules -e GOCACHE=/cache/build \
    --entrypoint /bin/bash "$go_image" -euc '
    module=$1
    tag=$2
    go mod init example.invalid/go-worker-lifecycle
    go mod edit -require="$module@$tag"
    GOPROXY=https://proxy.golang.org go mod download -json "$module@$tag" > module.json
    sha256sum "$GOMODCACHE/cache/download/$module/@v/$tag.zip" | cut -d " " -f 1 > package.sha256
    # v0.34.0 froze the v1 API; api_v0.go adapts the harness to earlier tags.
    api=dwapi_v1
    if [[ "$(printf "%s\n" v0.34.0 "$tag" | sort -V | head -n 1)" != v0.34.0 ]]; then
        api=dwapi_v0
    fi
    GOPROXY=off go build -mod=readonly -trimpath -tags "$api" -o drain ./sigterm
    GOPROXY=off go build -mod=readonly -trimpath -tags "$api" -o recovery-driver ./recovery
' lifecycle-build "$module" "$tag"

# The recovery cases wait out one activity lease; keep it short.
printf 'DW_ENDPOINT=http://127.0.0.1:8080\nDW_AUTH_TOKEN=%s\n' "$(openssl rand -hex 32)" > "$scratch/runtime.env"
docker run --rm --detach --init --name "$server" --network none --cpus 1 --memory 512m --pids-limit 120 \
    --tmpfs /app/database:rw,nosuid,nodev,mode=1777,size=64m \
    --tmpfs /app/storage:rw,nosuid,nodev,mode=1777,size=16m \
    --env-file "$scratch/runtime.env" -e DB_CONNECTION=sqlite -e DW_ACTIVITY_TASK_TIMEOUT=4 "$native" >/dev/null
server_started=true

docker run --rm --init --name "$prefix-cases" --network "container:$server" --cpus 1 --memory 512m --pids-limit 160 \
    --user "$(id -u):$(id -g)" -w /work --env-file "$scratch/runtime.env" \
    --mount "type=bind,src=$scratch,dst=/work" \
    --mount "type=bind,src=$corpus,dst=/corpus,readonly" \
    -e "DW_LIFECYCLE_FIXTURE=$fixture" --entrypoint /bin/bash "$go_image" -euc '
    for (( attempt=1; attempt<=50; attempt++ )); do
        if curl -fsS --max-time 1 "$DW_ENDPOINT/api/ready" >/dev/null 2>&1; then break; fi
        if (( attempt == 50 )); then exit 1; fi
        sleep .2
    done
    ./drain --sdk-build-info > sdk-build.json
    # A worker that negotiates provisional delivery never starts an attempt
    # for a held delivery; its matrix replaces the two v1 delivery cells.
    ./recovery-driver negotiation > negotiation.json
    delivery=(shutdown_deregistration shutdown_expiry)
    if [[ $(cat negotiation.json) == "{\"activity_delivery_release_v1\":true}" ]]; then
        delivery=(shutdown_provisional_delivery shutdown_provisional_expiry)
    fi
    ./drain > sigterm_drain.json
    ./drain terminal-report > terminal_report.json
    for case in "${delivery[@]}" fenced_worker_release stale_report cancellation_latency; do
        ./recovery-driver "$case" > "$case.json"
    done
'

jq -e --arg name "$module" --arg tag "$tag" --slurpfile package "$scratch/module.json" '
    .path == $name and .version == $tag and .replace == null and
    (.sum | startswith("h1:")) and .sum == $package[0].Sum and
    $package[0].Path == $name and $package[0].Version == $tag
' "$scratch/sdk-build.json" >/dev/null

matrix=()
delivery=(shutdown_deregistration shutdown_expiry)
if jq -e '.activity_delivery_release_v1 == true' "$scratch/negotiation.json" >/dev/null; then
    matrix=(--provisional-matrix)
    delivery=(shutdown_provisional_delivery shutdown_provisional_expiry)
fi
cases=(sigterm_drain terminal_report "${delivery[@]}" fenced_worker_release stale_report cancellation_latency)
args=()
selected=
for name in "${cases[@]}"; do
    args+=(--slurpfile "$name" "$scratch/$name.json")
    selected+="${selected:+, }$name: \$$name[0]"
done
jq -n --arg module "$module" --arg tag "$receipt_version" --arg package "$(cat "$scratch/package.sha256")" \
    --arg index "$native_index" --arg version "$native_version" \
    --slurpfile build "$scratch/sdk-build.json" "${args[@]}" '
    {
        schema: "durable-workflow.worker-lifecycle-receipts/v1",
        sdk: {name: $module, version: $tag, sha256: $package},
        sdk_build: $build[0],
        runtime: {name: "durable-workflow/server", version: $version, sha256: ($index | split(":")[1])},
        cases: {'"$selected"'}
    }
' > "$scratch/receipt.json"
python3 -I "$corpus/conformance/lifecycle/check_receipts.py" "$scratch/receipt.json" "${matrix[@]}"
(set -o noclobber; cat -- "$scratch/receipt.json" > "$receipt")
