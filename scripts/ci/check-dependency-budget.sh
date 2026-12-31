#!/usr/bin/env bash
# Enforce the module's dependency budget.
#
# 1. The module requires no other module: the core is standard library only.
# 2. Each core package depends only on the standard library and on other core
#    packages of this module.
# 3. Once a client package exists, it imports no worker package.
set -euo pipefail

cd "${1:-.}"

module="$(go list -m)"
status=0

# Core packages: the root package, both layers of the payload codec, and the
# check of its limits.
core_dirs=(.)
[[ -d avro ]] && core_dirs+=(./avro)
[[ -d payload ]] && core_dirs+=(./payload)
[[ -d internal/framelimit ]] && core_dirs+=(./internal/framelimit)

core_paths=()
for dir in "${core_dirs[@]}"; do
  core_paths+=("$(go list "$dir")")
done

modules="$(go list -m all)"
if [[ "$modules" != "$module" ]]; then
  echo "dependency-budget: $module must not require other modules; go list -m all printed:" >&2
  printf '%s\n' "$modules" >&2
  status=1
fi

is_core() {
  local candidate="$1" path
  for path in "${core_paths[@]}"; do
    [[ "$candidate" == "$path" ]] && return 0
  done
  return 1
}

for dir in "${core_dirs[@]}"; do
  pkg="$(go list "$dir")"
  clean=1
  while IFS= read -r dep; do
    [[ -n "$dep" ]] || continue
    if ! is_core "$dep"; then
      echo "dependency-budget: core package $pkg depends on non-standard package $dep" >&2
      status=1
      clean=0
    fi
  done < <(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' "$dir")
  if [[ "$clean" == 1 ]]; then echo "dependency-budget: $pkg: standard library and core packages only"; fi
done

if [[ -d client ]]; then
  clean=1
  while IFS= read -r dep; do
    [[ -n "$dep" ]] || continue
    case "$dep" in
      "$module/worker" | "$module/worker/"* | "$module/internal/worker" | "$module/internal/worker/"*)
        echo "dependency-budget: $module/client imports worker package $dep" >&2
        status=1
        clean=0
        ;;
    esac
  done < <(go list -deps -f '{{if not .Standard}}{{.ImportPath}}{{end}}' ./client/...)
  if [[ "$clean" == 1 ]]; then echo "dependency-budget: $module/client: no worker packages"; fi
fi

exit "$status"
