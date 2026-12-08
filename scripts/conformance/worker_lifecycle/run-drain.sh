#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 3 || ! $3 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf 'Usage: bash run-drain.sh NEW_RECEIPT CORPUS_CHECKOUT GO_SDK_TAG\n' >&2
    exit 2
fi

receipt=$1
corpus=$(cd -- "$2" && pwd -P)
tag=$3
driver=$(cd -- "$(dirname -- "$0")/sigterm" && pwd -P)
module=go.durable-workflow.com/sdk
go_image=golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
native=ghcr.io/durable-workflow/server@sha256:60e4ae2682e366c6804a387d91cd90e31eb6b93858af1ad2ce126968af980f9b
native_version=3.49.0
fixture=/corpus/conformance/lifecycle/worker-lifecycle-v1.json
test ! -e "$receipt"

scratch=$(mktemp -d)
server=dw-go-drain-${scratch##*.}
server_started=false
cleanup() {
    if "$server_started"; then docker stop --time 3 "$server" >/dev/null || true; fi
    find "$scratch" -depth -delete
}
trap cleanup EXIT

docker run --rm --init --cpus 2 --memory 1536m --pids-limit 180 \
    --user "$(id -u):$(id -g)" -w /work \
    --mount "type=bind,src=$scratch,dst=/work" \
    --mount "type=bind,src=$driver,dst=/driver,readonly" \
    --tmpfs /cache:rw,nosuid,nodev,mode=1777,size=512m \
    -e GOTOOLCHAIN=local -e GOWORK=off -e GOSUMDB=sum.golang.org \
    -e GOMODCACHE=/cache/modules -e GOCACHE=/cache/build \
    --entrypoint /bin/bash "$go_image" -euc '
    module=$1
    tag=$2
    cp /driver/{main,fixture,terminal,build_info}.go .
    go mod init example.invalid/go-worker-drain
    go mod edit -require="$module@$tag"
    GOPROXY=https://proxy.golang.org go mod download -json "$module@$tag" > module.json
    sha256sum "$GOMODCACHE/cache/download/$module/@v/$tag.zip" | cut -d " " -f 1 > package.sha256
    GOPROXY=off go build -mod=readonly -trimpath -o drain .
' drain-build "$module" "$tag"

printf 'DW_ENDPOINT=http://127.0.0.1:8080\nDW_AUTH_TOKEN=%s\n' "$(openssl rand -hex 32)" > "$scratch/runtime.env"
docker run --rm --detach --init --name "$server" --network none --cpus 1 --memory 512m --pids-limit 120 \
    --tmpfs /app/database:rw,nosuid,nodev,mode=1777,size=64m \
    --tmpfs /app/storage:rw,nosuid,nodev,mode=1777,size=16m \
    --env-file "$scratch/runtime.env" -e DB_CONNECTION=sqlite "$native" >/dev/null
server_started=true

docker run --rm --init --network "container:$server" --cpus 1 --memory 512m --pids-limit 120 \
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
    ./drain > sigterm.json
    ./drain terminal-report > terminal.json
'

jq -e --arg name "$module" --arg tag "$tag" --slurpfile package "$scratch/module.json" '
    .path == $name and .version == $tag and .replace == null and
    (.sum | startswith("h1:")) and .sum == $package[0].Sum and
    $package[0].Path == $name and $package[0].Version == $tag
' "$scratch/sdk-build.json" >/dev/null

jq -n --arg module "$module" --arg tag "$tag" --arg package "$(cat "$scratch/package.sha256")" \
    --arg image "$native" --arg version "$native_version" \
    --slurpfile build "$scratch/sdk-build.json" --slurpfile drain "$scratch/sigterm.json" \
    --slurpfile terminal "$scratch/terminal.json" '
    {
        schema: "durable-workflow.worker-lifecycle-receipts/v1",
        sdk: {name: $module, version: $tag, sha256: $package},
        sdk_build: $build[0],
        runtime: {name: "native-server", version: $version, sha256: ($image | split(":")[1])},
        cases: {sigterm_drain: $drain[0], terminal_report: $terminal[0]}
    }
' > "$scratch/receipt.json"
python3 -I "$corpus/conformance/lifecycle/check_receipts.py" "$scratch/receipt.json" \
    --case sigterm_drain --case terminal_report
(set -o noclobber; cat -- "$scratch/receipt.json" > "$receipt")
