#!/usr/bin/env python3
"""Build and check Go sets for the shared cross-release replay corpus.

The corpus at durable-workflow/.github keeps one set per released package
under conformance/cross-release-replay/sets. A set holds the release's
original export for each of the six shared cases, the reordered-activity
control and a manifest with the exact module, runtime, authored decisions and
terminal results. The schema is set-manifest.schema.json in that directory.

  corpus_set.py fetch CORPUS_URL DESTINATION PREDECESSOR_IDENTITY RUNTIME_VERSION IMAGE_INDEX
  corpus_set.py check-control DESTINATION REPORT_JSONL
  corpus_set.py build OUTPUT PREDECESSOR CANDIDATE RUNTIME_VERSION IMAGE_INDEX REPORT
"""

from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sys
import urllib.request

MODULE = "go.durable-workflow.com/sdk"
REGISTRY = "go-module-proxy"
PACKAGE_KEY = "durable-workflow-sdk"
BACKEND = "sqlite"
SET_SCHEMA = "durable-workflow.cross-release-replay-set.v1"
POLICY_SCHEMA = "durable-workflow.cross-release-replay.v1"
REORDER = "reorder-after-restart"
REORDER_FAMILY = "reordered-activity-results"
# The candidate authors the rollback direction of the reorder control.
REORDER_DIRECTION = "rollback"
# Go sets v0.8.1 to v0.35.0 were never retained, so v1.0.0 starts a new chain.
REBASELINE = {
    "version": "v1.0.0",
    "previous_set": "v0.8.0",
    "reason": (
        "Go v0.8.1 to v0.35.0 have no retained sets. Their release archives record activity, signal wait, "
        "condition timeout and update wait on Native 3.35.1, and from v0.21.0 version marker and saga "
        "compensation on Native 3.46.0, so no archive holds all six cases on one runtime. Go v1.0.0 records "
        "all six cases and the reorder control on Native 3.46.0 and starts a new chain."
    ),
}
SEMVER = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z.-]+))?")
SHA256 = re.compile(r"[0-9a-f]{64}")
ACTIVITY_OPTIONS = (
    "queue", "local_activity", "retry_policy", "cancellation_policy", "start_to_close_timeout",
    "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)
CHILD_OPTIONS = ("retry_policy", "parent_close_policy", "cancellation_policy", "timeout_policy")
MAX_FILE_BYTES = 4 << 20


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, document):
    Path(path).write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def version_key(version):
    match = SEMVER.fullmatch(version)
    require(match is not None, f"{version} is not a Go module version")
    major, minor, patch, prerelease = match.groups()
    return int(major), int(minor), int(patch), prerelease is None


def artifact(identity):
    require(identity.get("path") == MODULE and SHA256.fullmatch(identity.get("module_zip_sha256", "")),
            f"{identity.get('version')} has no verified module ZIP digest")
    return {"registry": REGISTRY, "package": MODULE, "version": identity["version"],
            "artifact_sha256": identity["module_zip_sha256"]}


def runtime(version, image_index):
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", image_index), "the Native image index must be a sha256 digest")
    return {"kind": "native", "backend": BACKEND, "version": version, "image_index": image_index}


def retained_predecessor_required(predecessor):
    return version_key(predecessor) >= version_key(REBASELINE["version"])


def download(url, path):
    with urllib.request.urlopen(url, timeout=25) as response:
        body = response.read(MAX_FILE_BYTES + 1)
    require(len(body) <= MAX_FILE_BYTES, f"{url} exceeds the corpus file bound")
    Path(path).write_bytes(body)


def fetch(corpus_url, destination, predecessor_identity, runtime_version, image_index):
    """Download the corpus policy and, from the re-baseline on, the retained predecessor set."""
    destination = Path(destination)
    destination.mkdir()
    download(f"{corpus_url}/manifest.json", destination / "policy.json")
    policy = read_json(destination / "policy.json")
    require(policy.get("schema") == POLICY_SCHEMA, "the corpus policy has an unexpected schema")
    identity = read_json(predecessor_identity)
    version = identity["version"]
    status = {"predecessor": version, "retained": False}
    if retained_predecessor_required(version):
        retained = destination / "predecessor"
        (retained / "controls").mkdir(parents=True)
        base = f"{corpus_url}/sets/go/{PACKAGE_KEY}/{version}/{BACKEND}"
        download(f"{base}/manifest.json", retained / "manifest.json")
        manifest = read_json(retained / "manifest.json")
        require(manifest.get("schema") == SET_SCHEMA and manifest.get("sdk") == "go"
                and manifest.get("package_key") == PACKAGE_KEY,
                "the retained predecessor manifest is not a Go set")
        require(manifest["artifact"] == artifact(identity),
                f"the retained {version} set names a different module or module ZIP")
        require(manifest["source_revision"] == identity["source_revision"],
                f"the retained {version} set names a different source revision")
        require(manifest["runtime"] == runtime(runtime_version, image_index),
                f"the retained {version} set used a different Native runtime")
        require(list(manifest["cases"]) == policy["families"], "the retained set does not hold the shared cases")
        for name, case in manifest["cases"].items():
            download(f"{base}/{name}.json", retained / f"{name}.json")
            require(digest(retained / f"{name}.json") == case["sha256"], f"retained {name} export digest differs")
        control = manifest["controls"][REORDER]
        download(f"{base}/controls/{REORDER}.json", retained / "controls" / f"{REORDER}.json")
        require(digest(retained / "controls" / f"{REORDER}.json") == control["sha256"],
                "retained reorder control digest differs")
        status.update(retained=True, manifest_sha256=digest(retained / "manifest.json"))
    else:
        require(version_key(version) < version_key(REBASELINE["version"]), "unexpected predecessor")
        status["reason"] = f"no retained Go set is required before {REBASELINE['version']}"
    write_json(destination / "predecessor.json", status)


def check_control(destination, reports):
    """Both readers must refuse the retained control with its recorded report."""
    manifest = read_json(Path(destination) / "predecessor" / "manifest.json")
    expected = manifest["controls"][REORDER]["expected"]
    observed = [json.loads(line) for line in Path(reports).read_text(encoding="utf-8").splitlines() if line]
    require(len(observed) == 2 and all(report == expected for report in observed),
            "a reader did not refuse the retained reorder control with its recorded report")


def payload_value(payload):
    require(isinstance(payload, dict) and payload.get("codec") == "avro" and isinstance(payload.get("blob"), str),
            "expected an Avro payload")
    return {"codec": "avro", "blob": payload["blob"]}


def child_arguments(export):
    payloads = export["payloads"]
    arguments = payloads["arguments"]
    blob = arguments["data"] if isinstance(arguments, dict) else arguments
    return payload_value({"codec": payloads.get("codec", arguments.get("codec")), "blob": blob})


def pick(payload, names):
    return {name: payload[name] for name in names if name in payload}


def authored_command(event, child):
    kind, payload = event["type"], event["payload"]
    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {
            "activity_type": payload["activity_type"],
            "arguments": payload_value(activity["arguments"]),
            "options": pick(activity, ACTIVITY_OPTIONS),
        }
    if kind == "TimerScheduled" and payload.get("timer_kind") != "condition_timeout":
        return "start_timer", {"delay_seconds": payload["delay_seconds"]}
    if kind == "SignalWaitOpened":
        return "open_signal_wait", {"name": payload["signal_name"], "options": pick(payload, ("timeout_seconds",))}
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {
            "name": payload["condition_key"],
            "predicate": payload["condition_definition_fingerprint"],
            "options": pick(payload, ("timeout_seconds", "condition_wait_occurrence_id",
                                      "condition_wait_resolution_clock_policy")),
        }
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {
            "marker_id": payload["change_id"], "version": payload["version"],
            "options": pick(payload, ("min_supported", "max_supported")),
        }
    if kind == "ChildWorkflowScheduled":
        require(child is not None and child["workflow"]["run_id"] == payload["child_workflow_run_id"],
                "the child export does not match the scheduled child")
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"],
            "arguments": child_arguments(child),
            "options": {"queue": child["workflow"]["queue"], **pick(payload, CHILD_OPTIONS)},
        }
    if kind == "UpdateCompleted" and "result" in payload:
        return "complete_update", {"name": payload["update_name"], "result": payload_value(payload["result"])}
    if kind == "ConditionWaitSatisfied" and payload.get("task", {}).get("type") == "workflow":
        return "resolve_condition_wait", {"satisfied": True, "options": {}}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": payload_value(payload["output"])}
    return None


def decision_record(export, checkpoint, child=None):
    """Group authored commands by the workflow task that recorded them."""
    require(export.get("history_complete") is True, "the retained export is incomplete")
    boundaries, decisions, terminal = {}, {}, None
    for event in export["history_events"]:
        sequence = event["sequence"]
        task = event["payload"].get("task") or {}
        boundary = boundaries.setdefault(task["id"], sequence - 1) if task.get("id") else sequence - 1
        if command := authored_command(event, child):
            command_type, authored = command
            decisions.setdefault(boundary, []).append({
                "sequence": event["payload"].get("sequence"), "command_type": command_type, "authored": authored,
            })
        if event["type"] == "WorkflowCompleted":
            terminal = {"status": "completed", "result": payload_value(event["payload"]["output"])}
    sequences = sorted(decisions)
    require(terminal is not None and sequences and sequences[0] < checkpoint <= sequences[-1],
            "the export needs decisions before and from the checkpoint and a terminal result")
    return {
        "checkpoint_history_sequence": checkpoint,
        "decisions": [{"index": index, "history_sequence": boundary, "commands": decisions[boundary]}
                      for index, boundary in enumerate(sequences, start=1)],
        "terminal": terminal,
    }


def build(output, predecessor, candidate, runtime_version, image_index, report):
    """Assemble the candidate's set from a passing installed replay."""
    output = Path(output)
    policy = read_json(output / ".corpus" / "policy.json")
    status = read_json(output / ".corpus" / "predecessor.json")
    candidate_identity = read_json(output / candidate / "identity.json")
    predecessor_identity = read_json(output / predecessor / "identity.json")
    require(candidate_identity["version"] == candidate and predecessor_identity["version"] == predecessor,
            "the set is built from a published module pair")
    destination = output / "set"
    (destination / "controls").mkdir(parents=True)
    cases = {}
    for family in policy["families"]:
        source = output / "cases" / family
        child = source / "candidate.child.history.json"
        name = f"{family}.json"
        shutil.copyfile(source / "candidate.history.json", destination / name)
        record = decision_record(
            read_json(destination / name),
            read_json(source / "candidate.checkpoint.json")["checkpoint_history_sequence"],
            read_json(child) if child.exists() else None,
        )
        cases[family] = {"golden_family": policy["golden_family"][family], "variant": "default",
                         "sha256": digest(destination / name), **record}
    control = destination / "controls" / f"{REORDER}.json"
    shutil.copyfile(output / "cases" / REORDER_FAMILY / f"{REORDER_DIRECTION}.reordered.json", control)
    manifest = {
        "schema": SET_SCHEMA,
        "sdk": "go",
        "package_key": PACKAGE_KEY,
        "artifact": artifact(candidate_identity),
        "source_revision": candidate_identity["source_revision"],
        "predecessor": artifact(predecessor_identity) if status["retained"] else None,
        "runtime": runtime(runtime_version, image_index),
        "cases": cases,
        "controls": {REORDER: {"sha256": digest(control), "expected": read_json(report)}},
    }
    if not status["retained"]:
        require(candidate == REBASELINE["version"],
                f"{candidate} needs the retained {predecessor} set; only {REBASELINE['version']} restarts the chain")
        manifest["rebaseline"] = {"previous_set": REBASELINE["previous_set"], "reason": REBASELINE["reason"]}
    write_json(destination / "manifest.json", manifest)


def main(arguments):
    match arguments:
        case ["fetch", corpus_url, destination, identity, runtime_version, image_index]:
            fetch(corpus_url, destination, identity, runtime_version, image_index)
        case ["check-control", destination, reports]:
            check_control(destination, reports)
        case ["build", output, predecessor, candidate, runtime_version, image_index, report]:
            build(output, predecessor, candidate, runtime_version, image_index, report)
        case _:
            raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
