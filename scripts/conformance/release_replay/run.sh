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
flag_server_image=ghcr.io/durable-workflow/server@sha256:74b2f95da8b3e6ab6a93e2d21dfe048f2d11382c80c4439f2274f61d8ffd2009
future_server_image=ghcr.io/durable-workflow/server@sha256:7d5395642d56a75c73db6bac43cd0a3a0d1ce8f0c46a5529025294cef9349ef5
flag_corpus_revision=a356fa8795c45c8d6ea1deea699f61e603145ba2
flag_cases=(ordinary known unknown)
server=''
environment="$out/runtime.env"
databases="$out/.replay-storage"
families=(single-activity signal-wait condition-timeout update-wait)
extended_families=(version-marker saga-compensation continue-as-new)
future_tracked=(activity-future-join activity-future-retry activity-future-failure)
future_untracked=(activity-future-join-untracked activity-future-retry-untracked activity-future-failure-untracked)
future_families=("${future_tracked[@]}" "${future_untracked[@]}")
selection_tracked=(select-activity select-timer)
selection_untracked=(select-activity-untracked select-timer-untracked)
selection_families=("${selection_tracked[@]}" "${selection_untracked[@]}")
condition_families=(parallel-condition parallel-condition-untracked)
timer_families=(parallel-timer parallel-timer-untracked)
patch_family=staged-patch-legacy
deprecated_patch_family=deprecated-patch
reorder_family=reordered-activity-results
fixture_dir="$source_dir/../../../testdata/replay-regressions"
report="$source_dir/../../../worker/testdata/reordered-activity-results-after-checkpoint-report.json"

for tag in "$predecessor" "$candidate"; do
    mkdir "$out/$tag"
    cp "$source_dir"/{main.go,api_v0.go,api_v1.go,behavior_flags.go,continuation.go,activity_join.go,selection.go} \
        "$source_dir"/{parallel_condition.go,parallel_timer.go,staged_patch.go,go.mod,go.sum} "$out/$tag/"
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
            # v0.34.0 froze the v1 API; api_v0.go and api_v1.go adapt the shared source.
            api=dwapi_v0
            if [[ "$tag" == candidate-source || "$(printf "%s\n" v0.34.0 "$tag" | sort -V | head -n 1)" == v0.34.0 ]]; then
                api=dwapi_v1
            fi
            GOPROXY=off GOMODCACHE=/replay-cache/proxy go build -mod=readonly -trimpath -tags "$api" -o fixture .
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
        for file in "$databases"/*.sqlite{,-shm,-wal}; do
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
    local image="${2:-$server_image}"
    server="$prefix-server-${3:-$1}"
    docker run --rm --detach --init --name "$server" --network none --cpus 1 --memory 512m --pids-limit 120 \
        --user "$(id -u):$(id -g)" --env-file "$environment" -e DB_CONNECTION=sqlite -e "DB_DATABASE=/replay-storage/$1.sqlite" \
        -e "DW_WORKFLOW_TURN_ENROLLMENT=${4:-false}" \
        -v "$databases:/replay-storage" --tmpfs /tmp:rw,nosuid,nodev,mode=1777,size=64m "$image" >/dev/null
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

live_families='
    predecessor=$1
    candidate=$2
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
'
run_live live "$live_families" "${families[@]}"
run_live write-reorder '
    reorder_family=$3
    mkdir "/work/cases/$reorder_family"
    "/work/$1/fixture" write "$reorder_family" qualification-go-reorder-upgrade "/work/cases/$reorder_family/upgrade"
    "/work/$2/fixture" write "$reorder_family" qualification-go-reorder-rollback "/work/cases/$reorder_family/rollback"
'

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

docker stop --time 3 "$server" >/dev/null
server_started=0
start_server extended "$flag_server_image" extended true
run_live extended "$live_families" "${extended_families[@]}"

docker stop --time 3 "$server" >/dev/null
server_started=0
start_server futures-tracked "$future_server_image" futures-tracked true
run_live futures-tracked "$live_families" \
    "${future_tracked[@]}" "${selection_tracked[@]}" "${condition_families[0]}" "${timer_families[0]}" \
    "$patch_family" "$deprecated_patch_family"

docker stop --time 3 "$server" >/dev/null
server_started=0
start_server futures-untracked "$future_server_image" futures-untracked false
run_live futures-untracked "$live_families" \
    "${future_untracked[@]}" "${selection_untracked[@]}" "${condition_families[1]}" "${timer_families[1]}"

docker run --rm --init --name "$prefix-offline" --network none --cpus 1 --memory 512m --pids-limit 120 \
    --user "$(id -u):$(id -g)" -v "$out:/work:ro" -w /work \
    --entrypoint /bin/bash "$go_image" -euc '
    predecessor=$1
    candidate=$2
    reorder_family=$3
    patch_family=$4
    shift 4
    replay_case() {
        local reader="$1" family="$2" label="$3"
        local evidence="/work/cases/$family/$label"
        "/work/$reader/fixture" replay "$family" "$evidence.history.json"
        if [[ "$family" == "$patch_family" ]]; then
            "/work/$reader/fixture" replay "$family" "$evidence.activated.history.json"
        fi
    }
    for family in "$@"; do
        replay_case "$candidate" "$family" predecessor
        replay_case "$predecessor" "$family" candidate
        replay_case "$candidate" "$family" upgrade
        replay_case "$predecessor" "$family" rollback
        printf "%s offline replay passed in both directions\n" "$family"
    done
    "/work/$candidate/fixture" replay "$reorder_family" "/work/cases/$reorder_family/upgrade.history.json"
    "/work/$predecessor/fixture" replay "$reorder_family" "/work/cases/$reorder_family/rollback.history.json"
' replay "$predecessor" "$candidate" "$reorder_family" "$patch_family" \
    "${families[@]}" "${extended_families[@]}" "${future_families[@]}" "${selection_families[@]}" \
    "${condition_families[@]}" "${timer_families[@]}" "$patch_family" "$deprecated_patch_family"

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

# Compare marked and unmarked runs on the first published import-capable
# Native image. Both versions start from independent copies of the same cut.
docker stop --time 3 "$server" >/dev/null
server_started=0
flag_fixture="$fixture_dir/behavior-flags"
mkdir "$out/.flag-fixtures"
cp "$source_dir/behavior_flags.py" "$out/.flag-fixtures/"
corpus="https://raw.githubusercontent.com/durable-workflow/.github/$flag_corpus_revision/conformance/cross-release-replay/families/go/v0.18.0/sqlite/behavior-flags"
for state in "${flag_cases[@]}"; do
    cp "$flag_fixture/$state.checkpoint.json" "$out/.flag-fixtures/"
    curl --fail --silent --show-error --retry 2 --max-time 25 \
        "$corpus/behavior-flags@$state.json" --output "$out/.flag-fixtures/$state.history.json"
done
(cd "$out/.flag-fixtures" && sha256sum --check "$flag_fixture/SHA256SUMS")
mkdir -p "$out/cases/behavior-flags/"{predecessor,candidate}
for role in predecessor candidate; do
    reader=$predecessor
    if [[ "$role" == candidate ]]; then reader=$candidate; fi
    for state in "${flag_cases[@]}"; do
        database="flag-$role-$state"
        evidence="$out/cases/behavior-flags/$role/$state"
        start_server "$database" "$flag_server_image" "$database-import"
        run_live "$database-import" '
            python3 -B /work/.flag-fixtures/behavior_flags.py import "$4" /work/.flag-fixtures "/work/$5/fixture"
        ' "$state" "$reader"
        docker stop --time 3 "$server" >/dev/null
        server_started=0
        start_server "$database" "$flag_server_image" "$database-resume"
        run_live "$database-resume" '
            python3 -B /work/.flag-fixtures/behavior_flags.py resume "$4" /work/.flag-fixtures "/work/$5/fixture"
        ' "$state" "$reader" > "$evidence.live.json"
        docker stop --time 3 "$server" >/dev/null
        server_started=0
        docker run --rm --init --name "$prefix-$database-offline" --network none --cpus 1 --memory 512m --pids-limit 120 \
            --user "$(id -u):$(id -g)" -v "$out:/work:ro" "$go_image" \
            "/work/$reader/fixture" flag-replay "$state" "/work/.flag-fixtures/$state.history.json" > "$evidence.offline.json"
        printf '%s %s live restart and offline replay passed\n' "$role" "$state"
    done
done

jq -n --arg server "$server_image" --arg toolchain "$go_image" \
    --arg flag_server "$flag_server_image" --arg flag_corpus "$flag_corpus_revision" \
    --arg future_server "$future_server_image" \
    --slurpfile predecessor "$out/$predecessor/identity.json" --slurpfile candidate "$out/$candidate/identity.json" '
    {schema_version:11, server_image:$server, extended_server_image:$flag_server, futures_server_image:$future_server,
      toolchain_image:$toolchain, predecessor:$predecessor[0],
      candidate:$candidate[0], families:$ARGS.positional,
      offline_replay:"passed", live_restart:"passed", reordered_results_after_restart:"passed",
      behavior_flags:{server_image:$flag_server, corpus_revision:$flag_corpus,
        states:["ordinary","known","unknown"], live_restart:"passed", offline_replay:"passed",
        unknown_flag_release:"passed"}}' --args \
    "${families[@]}" "${extended_families[@]}" "${future_families[@]}" "${selection_families[@]}" \
    "${condition_families[@]}" "${timer_families[@]}" "$patch_family" "$deprecated_patch_family" > "$out/receipt.json"
