#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() {
    printf '%s\n' 'Usage: bash run.sh NEW_OUTPUT_DIR PREDECESSOR_TAG CANDIDATE_TAG' \
        '       bash run.sh NEW_OUTPUT_DIR PREDECESSOR_TAG --source COMMIT' >&2
    exit 2
}

source_dir=$(cd -- "$(dirname -- "$0")" && pwd -P)
candidate_revision=''
if [[ $# == 4 && $3 == --source && $4 =~ ^[a-f0-9]{40}$ ]]; then
    repository="$source_dir/../../.."
    candidate_revision=$(git -C "$repository" rev-parse --verify --end-of-options "$4^{commit}")
    candidate=candidate-source
elif [[ $# == 3 && $2 != "$3" ]]; then
    candidate=$3
else
    usage
fi

published_tags=("$2")
if [[ -z "$candidate_revision" ]]; then published_tags+=("$candidate"); fi
for tag in "${published_tags[@]}"; do
    if ! [[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?$ ]]; then
        printf 'Expected a published Go module tag, got %s\n' "$tag" >&2
        exit 2
    fi
done

mkdir -- "$1"
out=$(cd -- "$1" && pwd -P)
predecessor=$2
module=go.durable-workflow.com/sdk
go_image=golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5
server_image=ghcr.io/durable-workflow/server@sha256:3803f4807b3028b7d935a9155c0b1b516ada210affc09a416b2bb7f82df036b4
prefix="${DW_REPLAY_RESOURCE_PREFIX:-dw-go-release-replay}-$$"
server=''
environment="$out/runtime.env"
databases="$out/.replay-storage"
families=(single-activity signal-wait condition-timeout update-wait)
reorder_family=reordered-activity-results
fixture_dir="$source_dir/../../../testdata/replay-regressions"
report="$source_dir/../../../worker/testdata/reordered-activity-results-after-checkpoint-report.json"

for tag in "$predecessor" "$candidate"; do
    mkdir "$out/$tag"
    cp "$source_dir"/{main.go,go.mod,go.sum} "$out/$tag/"
done
if [[ -n "$candidate_revision" ]]; then
    mkdir "$out/candidate-module"
    git -C "$repository" archive "$candidate_revision" | tar -xf - -C "$out/candidate-module"
    jq -n --arg path "$module" --arg revision "$candidate_revision" \
        '{path:$path,source_revision:$revision}' > "$out/$candidate/identity.json"
fi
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
            if [[ "$tag" == candidate-source ]]; then
                go mod edit -require="$module@v0.0.0" -replace="$module=/work/candidate-module"
            else
                go mod edit -require="$module@$tag"
                GOPROXY=https://proxy.golang.org GOMODCACHE=/replay-cache/proxy go mod download -json "$module@$tag" > proxy.json
                GOPROXY=direct GOMODCACHE=/replay-cache/direct go mod download -json "$module@$tag" > direct.json
            fi
            GOPROXY=off GOMODCACHE=/replay-cache/proxy go build -mod=readonly -trimpath -o fixture .
            go version -m fixture > build.txt
        )
    done
' replay "$module" "$predecessor" "$candidate"

for tag in "${published_tags[@]}"; do
    jq -e --arg name "$module" --arg tag "$tag" --slurpfile direct "$out/$tag/direct.json" '
        .Path == $name and .Version == $tag and
        (.Sum | startswith("h1:")) and .Sum == $direct[0].Sum and
        .GoModSum == $direct[0].GoModSum and (($direct[0].Origin.Hash // "") | test("^[a-f0-9]{40}$"))
    ' "$out/$tag/proxy.json" >/dev/null
    awk -v name="$module" -v tag="$tag" -v sum="$(jq -r .Sum "$out/$tag/proxy.json")" '
        $1 == "dep" && $2 == name && $3 == tag && $4 == sum { selected++ }
        END { exit(selected != 1) }
    ' "$out/$tag/build.txt"
    jq '{path:.Path,version:.Version,checksum:.Sum,source_revision:.Origin.Hash}' \
        "$out/$tag/direct.json" > "$out/$tag/identity.json"
done
if [[ -n "$candidate_revision" ]]; then
    awk -v name="$module" '
        $1 == "dep" && $2 == name && $3 == "v0.0.0" { dependency = 1; next }
        dependency && $1 == "=>" && $2 == "/work/candidate-module" { selected++ }
        { dependency = 0 }
        END { exit(selected != 1) }
    ' "$out/$candidate/build.txt"
fi

server_started=0
cleanup() {
    if (( server_started )); then docker stop --time 3 "$server" >/dev/null 2>&1 || true; fi
    if [[ -f "$environment" ]]; then unlink "$environment"; fi
    if [[ -d "$databases" ]]; then
        for file in "$databases"/{original,checkpoint}.sqlite{,-shm,-wal}; do
            if [[ -f "$file" ]]; then unlink "$file"; fi
        done
        rmdir "$databases"
    fi
}
trap cleanup EXIT
mkdir "$databases"
printf 'DW_AUTH_TOKEN=%s\nDW_ENDPOINT=http://127.0.0.1:8080\n' "$(openssl rand -hex 32)" > "$environment"

start_server() {
    # Docker may still be removing the prior --rm container after stop returns.
    server="$prefix-server-$1"
    docker run --rm --detach --init --name "$server" --network none --cpus 1 --memory 512m --pids-limit 120 \
        --user "$(id -u):$(id -g)" --env-file "$environment" -e DB_CONNECTION=sqlite -e "DB_DATABASE=/replay-storage/$1.sqlite" \
        -v "$databases:/replay-storage" --tmpfs /tmp:rw,nosuid,nodev,mode=1777,size=64m "$server_image" >/dev/null
    server_started=1
}

start_server original

# The worker shares the server's loopback interface. Neither process has an external network.
wait_for_server='
    for attempt in $(seq 1 30); do
        if curl -fsS --max-time 1 "$DW_ENDPOINT/api/ready" >/dev/null 2>&1; then break; fi
        if (( attempt == 30 )); then echo "Native replay server did not become ready" >&2; exit 1; fi
        sleep 0.2
    done
'
run_live() {
    local phase="$1" body="$2"
    shift 2
    docker run --rm --init --name "$prefix-$phase" --network "container:$server" --cpus 1 --memory 512m --pids-limit 120 \
        --user "$(id -u):$(id -g)" -v "$out:/work" -w /work --env-file "$environment" \
        --entrypoint /bin/bash "$go_image" -euc "$wait_for_server
$body" replay "$predecessor" "$candidate" "$reorder_family" "$@"
}

run_live live '
    predecessor=$1
    candidate=$2
    reorder_family=$3
    shift 3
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
    mkdir "/work/cases/$reorder_family"
    "/work/$predecessor/fixture" write "$reorder_family" qualification-go-reorder-upgrade "/work/cases/$reorder_family/upgrade"
    "/work/$candidate/fixture" write "$reorder_family" qualification-go-reorder-rollback "/work/cases/$reorder_family/rollback"
' "${families[@]}"

python3 "$source_dir/reorder_fixture.py" snapshot "$databases/original.sqlite" "$databases/checkpoint.sqlite"
run_live control '
    "/work/$2/fixture" resume "$3" qualification-go-reorder-upgrade "/work/cases/$3/upgrade" > "/work/cases/$3/upgrade.result.json"
    "/work/$1/fixture" resume "$3" qualification-go-reorder-rollback "/work/cases/$3/rollback" > "/work/cases/$3/rollback.result.json"
'

docker stop --time 3 "$server" >/dev/null
server_started=0
reorder_cases=("$out/cases/$reorder_family/upgrade" "$out/cases/$reorder_family/rollback")
python3 "$source_dir/reorder_fixture.py" reorder "$databases/checkpoint.sqlite" \
    "$fixture_dir/reordered-activity-results-after-checkpoint.json" "${reorder_cases[@]}"
start_server checkpoint
run_live reordered '
    "/work/$2/fixture" mismatch-live "$3" qualification-go-reorder-upgrade "/work/cases/$3/upgrade" > "/work/cases/$3/upgrade.live-report.json"
    "/work/$1/fixture" mismatch-live "$3" qualification-go-reorder-rollback "/work/cases/$3/rollback" > "/work/cases/$3/rollback.live-report.json"
'
python3 "$source_dir/reorder_fixture.py" confirm "${reorder_cases[@]}"

docker run --rm --init --name "$prefix-offline" --network none --cpus 1 --memory 512m --pids-limit 120 \
    --user "$(id -u):$(id -g)" -v "$out:/work:ro" -w /work \
    --entrypoint /bin/bash "$go_image" -euc '
    predecessor=$1
    candidate=$2
    reorder_family=$3
    shift 3
    for family in "$@"; do
        "/work/$candidate/fixture" replay "$family" "/work/cases/$family/predecessor.history.json"
        "/work/$predecessor/fixture" replay "$family" "/work/cases/$family/candidate.history.json"
        printf "%s offline replay passed in both directions\n" "$family"
    done
    "/work/$candidate/fixture" replay "$reorder_family" "/work/cases/$reorder_family/upgrade.history.json"
    "/work/$predecessor/fixture" replay "$reorder_family" "/work/cases/$reorder_family/rollback.history.json"
' replay "$predecessor" "$candidate" "$reorder_family" "${families[@]}"

docker run --rm --init --name "$prefix-offline-reordered" --network none --cpus 1 --memory 512m --pids-limit 120 \
    --user "$(id -u):$(id -g)" -v "$out:/work:ro" -w /work \
    --entrypoint /bin/bash "$go_image" -euc '
    "/work/$2/fixture" mismatch-offline "$3" "/work/cases/$3/upgrade.reordered.json"
    "/work/$1/fixture" mismatch-offline "$3" "/work/cases/$3/rollback.reordered.json"
' replay "$predecessor" "$candidate" "$reorder_family" > "$out/cases/$reorder_family/offline-reports.jsonl"

jq -e --slurpfile expected "$report" --slurpfile upgrade "${reorder_cases[0]}.live-report.json" \
    --slurpfile rollback "${reorder_cases[1]}.live-report.json" -s '
    length == 2 and .[0] == $upgrade[0] and .[1] == $rollback[0] and all(.[]; . == $expected[0])
' "$out/cases/$reorder_family/offline-reports.jsonl" >/dev/null
printf '%s\n' 'Restarted and offline workers agreed on the shared mismatch in both directions'

jq -n --arg server "$server_image" --arg toolchain "$go_image" \
    --slurpfile predecessor "$out/$predecessor/identity.json" --slurpfile candidate "$out/$candidate/identity.json" \
    '{server_image:$server, toolchain_image:$toolchain, predecessor:$predecessor[0],
      candidate:$candidate[0], families:$ARGS.positional,
      offline_replay:"passed", live_restart:"passed", reordered_results_after_restart:"passed"}' --args "${families[@]}" > "$out/receipt.json"
