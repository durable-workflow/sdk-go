#!/usr/bin/env bash
# Run the examples from start to end, as their texts say, against a Server.
#
#   scripts/ci/examples.sh ghcr.io/durable-workflow/server@sha256:...
#
# A new example has to be added here.
set -euo pipefail
cd "$(dirname "$0")/../.."
image="${1:?the image of the Server}"

for example in examples/* integrations/laravel/examples/*; do
  case "$example" in
    examples/fullworkflow | examples/order | integrations/laravel/examples/approval) ;;
    examples/firstworkflow) ;;                         # scripts/ci/quickstart.py runs it
    integrations/laravel/examples/php-activity) ;;     # needs a Laravel PHP application
    *) echo "$example isn't run by $0" >&2; exit 1 ;;
  esac
done

work="$(mktemp -d)" server="" running=()
finish() {
  status=$?
  [ "${#running[@]}" -eq 0 ] || kill "${running[@]}" 2> /dev/null || true
  if [ "$status" -ne 0 ]; then
    tail -n 30 "$work"/*.log >&2 || true
    [ -z "$server" ] || docker logs --tail 30 "$server" >&2 || true
  fi
  [ -z "$server" ] || docker rm --force --volumes "$server" > /dev/null
  rm -rf "$work"
}
trap finish EXIT

# until_logged FILE TEXT: wait up to 90 seconds for this text of a program.
until_logged() {
  for _ in $(seq 180); do
    if grep -qF "$2" "$work/$1.log"; then return; fi
    sleep 0.5
  done
  echo "$1 never printed: $2" >&2; exit 1
}
# start NAME COMMAND...: run a program in the background, with its output in NAME.log.
start() {
  local name="$1"; shift
  "$@" > "$work/$name.log" 2>&1 &
  running+=($!)
}

server="$(docker run --detach --publish 127.0.0.1:8080:8080 --env DW_AUTH_TOKEN=dev-token \
  --env DW_WORKFLOW_TURN_ENROLLMENT=true "$image")"
curl --fail --silent --retry 60 --retry-delay 1 --retry-all-errors http://localhost:8080/api/ready > /dev/null

echo "== examples/fullworkflow"
go run ./examples/fullworkflow

echo "== examples/order: the worker crashes during the wait"
go build -o "$work/order" ./examples/order
start first "$work/order"
until_logged first "waits for tasks"
"$work/order" 1001
until_logged first "Charging for order 1001"
kill -KILL "${running[0]}"
start second "$work/order"
until_logged second "Shipping order 1001"
if grep -F "Charging" "$work/second.log"; then echo "the order was charged twice" >&2; exit 1; fi

echo "== integrations/laravel/examples/approval"
(cd integrations/laravel && go build -o "$work/approval" ./examples/approval)
start approvals env APP_ENV=local "$work/approval" durable-workflow:work
start web env APP_ENV=local "$work/approval" serve --host=127.0.0.1 --port=8094
until_logged approvals "Registered and polling"
approvals=http://127.0.0.1:8094/api/approvals
started="$(curl --fail --silent --show-error --retry 20 --retry-delay 1 --retry-connrefused -X POST "$approvals")"
run="$approvals/$(jq -er .workflow_id <<< "$started")/$(jq -er .run_id <<< "$started")"
curl --fail --silent --show-error -X POST -H 'Content-Type: application/json' -d '{"cents":1200}' "$run/amount" > /dev/null
curl --fail --silent --show-error -X POST "$run/approve" > /dev/null
result="$(curl --fail --silent --show-error "$run")"
echo "$result"
test "$result" = '{"amount":1200,"approved":true}'
echo "Every example ran."
