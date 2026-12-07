"""Check fixed Native checkpoints through published and candidate Go readers."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from urllib.parse import quote
from urllib.request import Request, urlopen


def expect(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(path, body=None, status=200, worker_protocol="1.24"):
    headers = {
        "Authorization": "Bearer " + os.environ["DW_AUTH_TOKEN"],
        "Content-Type": "application/json",
        "X-Namespace": "default",
    }
    if path.startswith("/api/worker/"):
        headers["X-Durable-Workflow-Protocol-Version"] = worker_protocol
    else:
        headers["X-Durable-Workflow-Control-Plane-Version"] = "2"
    data = json.dumps(body).encode() if body is not None else None
    target = os.environ["DW_ENDPOINT"] + path
    with urlopen(Request(target, headers=headers, data=data), timeout=10) as response:
        expect(response.status == status, f"{path} returned HTTP {response.status}")
        return json.load(response)


def read(path):
    return json.loads(path.read_bytes())


def export(original):
    workflow = original["workflow"]
    instance, run = (quote(workflow[name], safe="") for name in ("instance_id", "run_id"))
    return request(f"/api/workflows/{instance}/runs/{run}/history/export?schema_version=3")


def events(bundle):
    return [(event["sequence"], event["type"], event["payload"]) for event in bundle["history_events"]]


def assert_prefix(original, current):
    expect(current["workflow"]["run_id"] == original["workflow"]["run_id"], "workflow run identity changed")
    expect(events(current)[:len(events(original))] == events(original), "recorded history changed")
    for field in ("workflow_task_turns", "workflow_task_turn_inputs"):
        expect(current[field][:len(original[field])] == original[field], f"recorded {field} changed")


def finish_unknown(original, observed, golden):
    release = observed["release"]
    claim, = observed["claims"]
    expect(
        observed["callbacks"] == 0 and release["reason"] == "unsupported_sdk_behavior_flag"
        and release["outcome"] == "released" and release["recorded"] is True
        and all(release[field] == claim[field] for field in ("run_id", "task_id", "workflow_task_attempt")),
        "the unknown flag did not release its claim before invoking the workflow",
    )
    retained = export(original)
    assert_prefix(original, retained)
    expect(events(retained) == events(original), "the refusal appended a workflow outcome")
    expect(retained["workflow_task_open_turn"]["workflow_task_id"] == claim["task_id"],
           "the released turn lost its task identity")

    # This fixture reader understands the synthetic future flag. It completes
    # the leased workflow with the exact terminal payload from the golden run.
    reader_id = "fixture-compatible-flag-reader"
    reader_capability = {"supported": True, "minimum_protocol_version": "1.24"}
    manifest = {name: {"supported": False, "minimum_protocol_version": "1.18"}
                for name in ("local_activities", "worker_sessions", "sticky_execution")}
    manifest.update(workflow_task_turns=reader_capability, sdk_behavior_flags_reader=reader_capability)
    registration = request("/api/worker/register", {
        "worker_id": reader_id, "task_queue": "test", "runtime": "go",
        "supported_workflow_types": ["echo"], "supported_activity_types": [],
        "capability_manifest": manifest,
    }, status=201, worker_protocol="1.20")
    replacement = request("/api/worker/workflow-tasks/poll", {
        "worker_id": reader_id, "task_queue": "test", "poll_request_id": reader_id, "timeout_seconds": 0,
    })["task"]
    expect(
        replacement and replacement["task_id"] == claim["task_id"]
        and replacement["run_id"] == claim["run_id"]
        and replacement["workflow_task_attempt"] == claim["workflow_task_attempt"] + 1
        and replacement["workflow_task_turn"]["turn_sequence"] == claim["workflow_task_turn"]["turn_sequence"]
        and replacement["effective_sdk_behavior_flags"] == ["go.fixture-future-order"],
        "the compatible reader did not receive the original task on the next attempt",
    )
    output = {"codec": golden["payloads"]["codec"], "blob": golden["payloads"]["output"]["data"]}
    completion = request(f"/api/worker/workflow-tasks/{quote(claim['task_id'], safe='')}/complete", {
        "lease_owner": reader_id, "workflow_task_attempt": replacement["workflow_task_attempt"],
        "registration_token": registration["registration_token"],
        "commands": [{"type": "complete_workflow", "result": output}],
    })
    expect(completion["recorded"] is True, "the compatible reader did not complete the original run")
    return {"task_id": replacement["task_id"], "attempt": replacement["workflow_task_attempt"],
            "turn": replacement["workflow_task_turn"]["turn_sequence"]}


def resume(state, original, golden, fixture):
    current = export(original)
    assert_prefix(original, current)
    expect(events(current) == events(original), "restart changed the original checkpoint")
    ready, = [task["id"] for task in original["tasks"] if task["status"] == "ready"]
    reported = json.loads(subprocess.check_output([str(fixture), "flag-live", state], timeout=38))
    claims = reported["claims"]
    first = claims[0]
    expect(first["task_id"] == ready and first["run_id"] == original["workflow"]["run_id"],
           "the reader did not claim the retained task")
    if state != "ordinary":
        turns = [claim["workflow_task_turn"]["turn_sequence"] for claim in claims]
        expect(turns == ([2, 3] if state == "known" else [2]), "the reader did not preserve the recorded turn")
    if state == "unknown":
        reported["recovery"] = finish_unknown(original, reported, golden)

    final = export(original)
    assert_prefix(original, final)
    expect(final["history_complete"] and final["workflow"]["status"] == "completed",
           "the original workflow did not complete")
    expected_types = [event["type"] for event in golden["history_events"]]
    expect([event["type"] for event in final["history_events"]] == expected_types,
           "the reader changed the recorded event sequence")
    expect(final["payloads"]["output"] == golden["payloads"]["output"],
           "the reader changed the canonical output")
    delays = [event["payload"]["delay_seconds"] for event in final["history_events"]
              if event["type"] == "TimerScheduled"]
    expect(delays == [event["payload"]["delay_seconds"] for event in golden["history_events"]
                     if event["type"] == "TimerScheduled"], "the reader changed recorded timer delays")
    reported["timer_delays"] = delays
    reported["outcome"] = "matched"
    return reported


def main():
    phase, state, fixture_dir, binary = sys.argv[1:]
    directory = Path(fixture_dir)
    original = read(directory / f"{state}.checkpoint.json")
    if phase == "import":
        imported = request("/api/workflows/import/history", {"bundle": original}, status=201)
        expect(imported["status"] == "imported", "Native did not import the checkpoint")
        current = export(original)
        assert_prefix(original, current)
        expect(events(current) == events(original), "import changed the retained history")
        return
    if phase != "resume":
        raise ValueError("expected an import or resume phase")
    golden = read(directory / f"{state}.history.json")
    report = resume(state, original, golden, Path(binary))
    for kind in ("checkpoint", "history"):
        report[f"{kind}_sha256"] = hashlib.sha256((directory / f"{state}.{kind}.json").read_bytes()).hexdigest()
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
