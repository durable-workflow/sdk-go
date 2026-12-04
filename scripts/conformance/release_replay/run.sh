#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 3 || $2 == "$3" ]]; then
    printf '%s\n' 'Usage: bash run.sh NEW_OUTPUT_DIR PREDECESSOR_TAG CANDIDATE_TAG' >&2
    exit 2
fi
for tag in "$2" "$3"; do
    if ! [[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?$ ]]; then
        printf 'Expected a published Go module tag, got %s\n' "$tag" >&2
        exit 2
    fi
done

source_dir=$(cd -- "$(dirname -- "$0")" && pwd -P)
mkdir -- "$1"
out=$(cd -- "$1" && pwd -P)
predecessor=$2
candidate=$3
module=go.durable-workflow.com/sdk
go_image=golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
server_image=ghcr.io/durable-workflow/server@sha256:3803f4807b3028b7d935a9155c0b1b516ada210affc09a416b2bb7f82df036b4
prefix="${DW_REPLAY_RESOURCE_PREFIX:-dw-go-release-replay}-$$"
network="$prefix-net"
server="$prefix-server"
environment="$out/runtime.env"
families=(single-activity signal-wait condition-timeout)

for tag in "$predecessor" "$candidate"; do
    mkdir "$out/$tag"
    cp "$source_dir"/{main.go,go.mod,go.sum} "$out/$tag/"
done
mkdir "$out/cases"
printf 'Replay evidence: %s\n' "$out"

docker run --rm --init --name "$prefix-build" --cpus 2 --memory 1536m --pids-limit 180 \
    --user "$(id -u):$(id -g)" -v "$out:/work" -w /work \
    --tmpfs /replay-cache:rw,nosuid,nodev,mode=1777,size=512m \
    -e GOTOOLCHAIN=local -e GOSUMDB=sum.golang.org -e GOCACHE=/replay-cache/build \
    --entrypoint /bin/bash "$go_image" -euc '
    module=$1
    shift
    mkdir /replay-cache/{build,direct,proxy}
    for tag in "$@"; do
        (
            cd "$tag"
            go mod edit -require="$module@$tag"
            GOPROXY=https://proxy.golang.org GOMODCACHE=/replay-cache/proxy go mod download -json "$module@$tag" > proxy.json
            GOPROXY=direct GOMODCACHE=/replay-cache/direct go mod download -json "$module@$tag" > direct.json
            GOPROXY=off GOMODCACHE=/replay-cache/proxy go build -mod=readonly -trimpath -o fixture .
            go version -m fixture > build.txt
        )
    done
' replay "$module" "$predecessor" "$candidate"

for tag in "$predecessor" "$candidate"; do
    jq -e --arg name "$module" --arg tag "$tag" --slurpfile direct "$out/$tag/direct.json" '
        .Path == $name and .Version == $tag and
        (.Sum | startswith("h1:")) and .Sum == $direct[0].Sum and
        .GoModSum == $direct[0].GoModSum and (($direct[0].Origin.Hash // "") | test("^[a-f0-9]{40}$"))
    ' "$out/$tag/proxy.json" >/dev/null
    awk -v name="$module" -v tag="$tag" -v sum="$(jq -r .Sum "$out/$tag/proxy.json")" '
        $1 == "dep" && $2 == name && $3 == tag && $4 == sum { selected++ }
        END { exit(selected != 1) }
    ' "$out/$tag/build.txt"
done

server_started=0
network_created=0
cleanup() {
    if (( server_started )); then docker stop --time 3 "$server" >/dev/null 2>&1 || true; fi
    if (( network_created )); then docker network rm "$network" >/dev/null 2>&1 || true; fi
    if [[ -f "$environment" ]]; then unlink "$environment"; fi
}
trap cleanup EXIT
printf 'DW_AUTH_TOKEN=%s\nDW_ENDPOINT=http://%s:8080\n' "$(openssl rand -hex 32)" "$server" > "$environment"
docker network create --internal "$network" >/dev/null
network_created=1
docker run --rm --detach --init --name "$server" --network "$network" --cpus 1 --memory 512m --pids-limit 120 \
    --env-file "$environment" -e DB_CONNECTION=sqlite -e DB_DATABASE=/tmp/replay.sqlite \
    --tmpfs /tmp:rw,nosuid,nodev,mode=1777,size=64m "$server_image" >/dev/null
server_started=1

docker run --rm --init --name "$prefix-live" --network "$network" --cpus 1 --memory 512m \
    --user "$(id -u):$(id -g)" -v "$out:/work" -w /work --env-file "$environment" \
    --entrypoint /bin/bash "$go_image" -euc '
    for attempt in $(seq 1 30); do
        if curl -fsS --max-time 1 "$DW_ENDPOINT/api/ready" >/dev/null 2>&1; then break; fi
        if (( attempt == 30 )); then echo "Native replay server did not become ready" >&2; exit 1; fi
        sleep 0.2
    done
    predecessor=$1
    candidate=$2
    shift 2
    check() {
        local writer="$1" reader="$2" family="$3" label="$4"
        local key="qualification-go-replay-$family-$label"
        local evidence="/work/cases/$family/$label"
        "/work/$writer/fixture" write "$family" "$key" "$evidence"
        "/work/$reader/fixture" resume "$family" "$key" "$evidence" > "$evidence.result.json"
        printf "%s %s %s -> %s passed\n" "$family" "$label" "$writer" "$reader"
    }
    for family in "$@"; do
        mkdir "/work/cases/$family"
        check "$predecessor" "$predecessor" "$family" predecessor
        check "$candidate" "$candidate" "$family" candidate
        check "$predecessor" "$candidate" "$family" upgrade
        check "$candidate" "$predecessor" "$family" rollback
    done
' replay "$predecessor" "$candidate" "${families[@]}"

docker run --rm --init --name "$prefix-offline" --network none --cpus 1 --memory 512m \
    --user "$(id -u):$(id -g)" -v "$out:/work:ro" -w /work \
    --entrypoint /bin/bash "$go_image" -euc '
    predecessor=$1
    candidate=$2
    shift 2
    for family in "$@"; do
        "/work/$candidate/fixture" replay "$family" "/work/cases/$family/predecessor.history.json"
        "/work/$predecessor/fixture" replay "$family" "/work/cases/$family/candidate.history.json"
        printf "%s offline replay passed in both directions\n" "$family"
    done
' replay "$predecessor" "$candidate" "${families[@]}"

jq -n --arg server "$server_image" --arg toolchain "$go_image" \
    --slurpfile predecessor "$out/$predecessor/direct.json" --slurpfile candidate "$out/$candidate/direct.json" \
    'def module_identity: {path:.Path, version:.Version, checksum:.Sum, source_revision:.Origin.Hash};
     {server_image:$server, toolchain_image:$toolchain, predecessor:($predecessor[0]|module_identity),
      candidate:($candidate[0]|module_identity), families:$ARGS.positional,
      offline_replay:"passed", live_restart:"passed"}' --args "${families[@]}" > "$out/receipt.json"
