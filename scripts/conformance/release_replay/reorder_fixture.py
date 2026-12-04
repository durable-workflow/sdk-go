"""Reorder two synthetic activity deliveries in a disposable replay database."""

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def checkpoint(case):
    return read_json(Path(f"{case}.checkpoint.json"))


def snapshot(database, copy):
    with (
        closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as source,
        closing(sqlite3.connect(copy)) as destination,
    ):
        source.backup(destination)


def reorder(database, case, shared):
    selected = checkpoint(case)
    bundle = read_json(Path(f"{case}.history.json"))
    if bundle["workflow"]["run_id"] != selected["run_id"]:
        raise ValueError("The original export does not identify the checkpoint run")

    completions = [event for event in bundle["history_events"] if event["type"] == "ActivityCompleted"]
    expected = [event for event in shared["history"] if event["type"] == "ActivityCompleted"]
    positions = [(event["sequence"], event["payload"]["activity_type"]) for event in completions]
    shared_positions = [(event["sequence"], event["payload"]["activity_type"]) for event in expected]
    if (len(completions) != 2 or positions != shared_positions
            or positions[-1][0] != selected["checkpoint_history_sequence"]):
        raise ValueError("The checkpoint does not contain both shared activity completions")

    results = [event["payload"]["result"] for event in completions]
    replacements = [event["payload"]["result"] for event in expected]
    if results != replacements[::-1] or results[0] == results[1]:
        raise ValueError("The original results are not the shared control's unswapped pair")

    with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=rw", uri=True)) as connection, connection:
        stored = connection.execute(
            "SELECT sequence, payload FROM workflow_history_events "
            "WHERE workflow_run_id = ? AND event_type = 'ActivityCompleted' ORDER BY sequence",
            (selected["run_id"],),
        ).fetchall()
        if len(stored) != 2:
            raise ValueError("The disposable database does not have the two checkpoint completions")

        for event, (sequence, payload), original, replacement in zip(completions, stored, results, replacements, strict=True):
            row = json.loads(payload)
            if sequence != event["sequence"] or row["result"] != original:
                raise ValueError("The persisted delivery does not match the original export")
            row["result"] = event["payload"]["result"] = replacement
            connection.execute(
                "UPDATE workflow_history_events SET payload = ? WHERE workflow_run_id = ? AND sequence = ?",
                (json.dumps(row), selected["run_id"], sequence),
            )

    # The original export is preserved with its digest. This synthetic copy
    # carries the reordered results, so the original integrity seal is invalid.
    bundle.pop("integrity", None)
    Path(f"{case}.reordered.json").write_text(json.dumps(bundle) + "\n", encoding="utf-8")


def confirm(case):
    selected = checkpoint(case)
    recorded = read_json(Path(f"{case}.reordered.json"))
    live = read_json(Path(f"{case}.live-history.json"))
    prefix = recorded["history_events"][: selected["checkpoint_history_sequence"]]
    if live["workflow"]["run_id"] != selected["run_id"] or live["history_events"] != prefix:
        raise ValueError("The live worker and offline export do not share the reordered checkpoint history")


if __name__ == "__main__":
    action, *values = sys.argv[1:]
    if action == "snapshot" and len(values) == 2:
        snapshot(*map(Path, values))
    elif action == "reorder" and len(values) >= 3:
        database, fixture, *cases = map(Path, values)
        shared = read_json(fixture)
        for case in cases:
            reorder(database, case, shared)
    elif action == "confirm" and values:
        for case in map(Path, values):
            confirm(case)
    else:
        raise SystemExit("usage: reorder_fixture.py snapshot DATABASE COPY | reorder DATABASE FIXTURE CASE... | confirm CASE...")
