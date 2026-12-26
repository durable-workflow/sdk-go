#!/usr/bin/env python3
"""Update the Server and the Go SDK while runs are open, and compare what they do.

  replay.py OUTPUT PREDECESSOR CANDIDATE [--source COMMIT]

The candidate comes from the Go module proxy or, with --source, from a commit
of this repository. OUTPUT gets receipt.json and the histories in cases/. With
a published candidate it also gets set/ for durable-workflow/.github.
"""

import argparse
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import tarfile
import time
from urllib.request import urlopen
import zipfile

HERE = Path(__file__).resolve().parent
MODULE = "go.durable-workflow.com/sdk"
GO_IMAGE = "golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5"
SERVER_IMAGE = "ghcr.io/durable-workflow/server@"
# The Server that this SDK release needs, and the one that the release before
# ran with. After a release, set the previous one to the current one.
SERVER = ("3.80.0", "sha256:8155f760d486f924efc438c82548c57f69966dcf3ae0ce2cbcb2f8450e869a37")
PREVIOUS_SERVER = ("3.79.0", "sha256:42393ce6e002282a0b77a548f76b19d808958965d630a72533511bfd454f419f")
# The commit of durable-workflow/.github that holds the predecessor's set.
CORPUS_REVISION = "63cb22734c1188233913f41d4a7a6b0b700f155e"
CORPUS = f"https://raw.githubusercontent.com/durable-workflow/.github/{CORPUS_REVISION}/conformance/cross-release-replay"
# Raise it when the workflow of a shared case changes.
FIXTURE_VERSION = 2
SWAPPED = "reorder-after-restart"
ACTIVITY_OPTIONS = (
    "queue", "local_activity", "retry_policy", "cancellation_policy", "start_to_close_timeout",
    "schedule_to_start_timeout", "schedule_to_close_timeout", "heartbeat_timeout",
)
CHILD_OPTIONS = ("retry_policy", "parent_close_policy", "cancellation_policy", "timeout_policy")


def require(condition, message):
    if not condition:
        raise SystemExit(f"Go release replay failed: {message}")


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, document):
    Path(path).write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def fetch(url):
    with urlopen(url, timeout=30) as response:
        return response.read()


def fetch_set(directory, version):
    """The predecessor's recorded set, checked against its own manifest."""
    base = f"{CORPUS}/sets/go/durable-workflow-sdk/{version}/sqlite"
    (directory / "controls").mkdir(parents=True)
    manifest = json.loads(fetch(f"{base}/manifest.json"))
    files = {f"{name}.json": case["sha256"] for name, case in manifest["cases"].items()}
    files |= {f"controls/{name}.json": control["sha256"] for name, control in manifest["controls"].items()}
    for name, expected in files.items():
        (directory / name).write_bytes(fetch(f"{base}/{name}"))
        require(digest(directory / name) == expected, f"the recorded {name} has another digest")
    return manifest


def source_module(proxy, version, commit):
    """Serve a commit to the go command as if it were published."""
    archive = subprocess.check_output(["git", "-C", HERE.parents[2], "archive", "--format=tar", commit])
    directory = proxy / MODULE / "@v"
    directory.mkdir(parents=True)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tree, \
            zipfile.ZipFile(directory / f"{version}.zip", "w", zipfile.ZIP_DEFLATED) as module:
        files = {member.name: tree.extractfile(member).read() for member in tree if member.isfile()}
        nested = tuple(name.removesuffix("go.mod") for name in files if name.endswith("/go.mod"))
        for name, content in files.items():
            if not name.startswith(nested):
                module.writestr(f"{MODULE}@{version}/{name}", content)
    (directory / f"{version}.mod").write_bytes(files["go.mod"])
    write_json(directory / f"{version}.info", {"Version": version, "Time": "2026-01-01T00:00:00Z"})
    return {"path": MODULE, "version": version, "source_revision": commit}


def published_module(work, version):
    """The published module: the go command checks it against the checksum database."""
    origin = json.loads(fetch(f"https://proxy.golang.org/{MODULE}/@v/{version}.info"))["Origin"]
    archive = work / f"{version}.zip"
    archive.write_bytes(fetch(f"https://proxy.golang.org/{MODULE}/@v/{version}.zip"))
    return {"path": MODULE, "version": version, "source_revision": origin["Hash"], "module_zip_sha256": digest(archive)}


def build(work, version, source):
    directory = work / version
    directory.mkdir()
    for name in ("main.go", "go.mod", "go.sum"):
        shutil.copyfile(HERE / name, directory / name)
    cache = work / "cache"
    cache.mkdir(exist_ok=True)
    proxy = "https://proxy.golang.org"
    environment = ["-e", "GOTOOLCHAIN=local", "-e", "GOCACHE=/work/cache/build", "-e", "GOMODCACHE=/work/cache/modules",
                   "-e", "CGO_ENABLED=0", "-e", "GOFLAGS=-modcacherw -mod=mod"]
    if source:
        proxy = f"file:///work/proxy,{proxy}"
        environment += ["-e", f"GONOSUMDB={MODULE}"]
    subprocess.run([
        "docker", "run", "--rm", "--cpus", "2", "--memory", "2g", "--user", f"{os.getuid()}:{os.getgid()}",
        "-v", f"{work}:/work", "-w", f"/work/{version}", *environment, "-e", f"GOPROXY={proxy}", GO_IMAGE,
        "sh", "-ec", f"go mod edit -require={MODULE}@{version}; go build -trimpath -o fixture .",
    ], check=True)
    return directory / "fixture"


class Server:
    """A Server whose database outlives a change to another release."""

    def __init__(self, work):
        self.name = f"{os.environ.get('DW_REPLAY_RESOURCE_PREFIX', 'dw-go-release-replay')}-{os.getpid()}"
        self.data = work / "data"
        self.data.mkdir()
        self.environment = {**os.environ, "DW_AUTH_TOKEN": secrets.token_hex(32)}

    def start(self, image):
        subprocess.run([
            "docker", "run", "-d", "--rm", "--init", "--name", self.name, "--memory", "1g",
            "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{self.data}:/data", "-p", "127.0.0.1::8080",
            "-e", "DW_AUTH_TOKEN", "-e", "DB_CONNECTION=sqlite", "-e", "DB_DATABASE=/data/server.sqlite", image,
        ], check=True, stdout=subprocess.DEVNULL, env=self.environment)
        address = subprocess.check_output(["docker", "port", self.name, "8080/tcp"], text=True).split()[0]
        self.environment["DW_ENDPOINT"] = f"http://{address}"
        for _ in range(150):
            try:
                fetch(f"http://{address}/api/ready")
                return
            except OSError:
                time.sleep(0.2)
        raise SystemExit("the Server isn't ready after 30 seconds")

    def stop(self):
        subprocess.run(["docker", "stop", "-t", "5", self.name], check=False, capture_output=True)
        while subprocess.check_output(["docker", "ps", "-aq", "--filter", f"name=^{self.name}$"]):
            time.sleep(0.2)

    def swap_results(self, directory):
        """Exchange the results of the two activities of an open run."""
        run = read_json(directory / f"{SWAPPED}.run.json")
        with sqlite3.connect(self.data / "server.sqlite") as database:
            rows = database.execute(
                "SELECT id, payload FROM workflow_history_events WHERE workflow_run_id = ? "
                "AND event_type = 'ActivityCompleted' ORDER BY sequence", (run["run_id"],)).fetchall()
            (one, left), (two, right) = ((row, json.loads(payload)) for row, payload in rows)
            left["result"], right["result"] = right["result"], left["result"]
            database.executemany("UPDATE workflow_history_events SET payload = ? WHERE id = ?",
                                 [(json.dumps(left), one), (json.dumps(right), two)])
        database.close()

    def run(self, fixture, action, directory):
        print(f"{fixture.parent.name}: {action} {directory.name}", flush=True)
        return subprocess.run([fixture, action, directory], check=True, env=self.environment, text=True,
                              stdout=subprocess.PIPE).stdout


def value(payload):
    return {"codec": payload["codec"], "blob": payload["blob"]}


def command(event, child):
    """What the workflow's code asked for with this event."""
    kind, payload = event["type"], event["payload"]

    def options(source, names):
        return {name: source[name] for name in names if name in source}

    if kind == "ActivityScheduled":
        activity = payload["activity"]
        return "schedule_activity", {"activity_type": payload["activity_type"], "arguments": value(activity["arguments"]),
                                     "options": options(activity, ACTIVITY_OPTIONS)}
    if kind == "SignalWaitOpened":
        return "open_signal_wait", {"name": payload["signal_name"], "options": options(payload, ("timeout_seconds",))}
    if kind == "ConditionWaitOpened":
        return "open_condition_wait", {"name": payload["condition_key"], "predicate": payload["condition_definition_fingerprint"],
                                       "options": options(payload, ("timeout_seconds",))}
    if kind == "VersionMarkerRecorded":
        return "record_version_marker", {"marker_id": payload["change_id"], "version": payload["version"],
                                         "options": options(payload, ("min_supported", "max_supported"))}
    if kind == "ChildWorkflowScheduled":
        arguments = child["payloads"]["arguments"]
        blob = arguments["data"] if isinstance(arguments, dict) else arguments
        return "start_child_workflow", {
            "workflow_type": payload["child_workflow_type"], "arguments": {"codec": child["payloads"]["codec"], "blob": blob},
            "options": {"queue": child["workflow"]["queue"], **options(payload, CHILD_OPTIONS)}}
    if kind == "UpdateCompleted":
        return "complete_update", {"name": payload["update_name"], "result": value(payload["result"])}
    if kind == "WorkflowCompleted":
        return "complete_workflow", {"result": value(payload["output"])}
    return None


def decisions(file):
    """The commands of a finished run, by the workflow task that sent them."""
    child = file.with_name(file.name.replace(".history.", ".child."))
    child = read_json(child) if child.exists() else None
    boundaries, commands, terminal = {}, {}, None
    for event in read_json(file)["history_events"]:
        before = event["sequence"] - 1
        task = (event["payload"].get("task") or {}).get("id")
        boundary = boundaries.setdefault(task, before) if task else before
        if found := command(event, child):
            commands.setdefault(boundary, []).append(
                {"sequence": event["payload"].get("sequence"), "command_type": found[0], "authored": found[1]})
            if found[0] == "complete_workflow":
                terminal = {"status": "completed", "result": found[1]["result"]}
    require(terminal, f"{file.name} doesn't end the run")
    return {
        "checkpoint_history_sequence": read_json(file.with_name(file.name.replace(".history.", ".run.")))["checkpoint_history_sequence"],
        "decisions": [{"index": index, "history_sequence": boundary, "commands": commands[boundary]}
                      for index, boundary in enumerate(sorted(commands), start=1)],
        "terminal": terminal,
    }


def authored(record):
    """The commands without their options, for which replay uses the recorded ones."""
    return [(entry["command_type"], entry["sequence"], {name: part for name, part in entry["authored"].items() if name != "options"})
            for decision in record["decisions"] for entry in decision["commands"]]


def replay_swapped(fixture, file):
    return subprocess.check_output([fixture, "replay", SWAPPED, file], text=True)


def write_set(output, runs, recorded, candidate, report):
    policy = json.loads(fetch(f"{CORPUS}/manifest.json"))
    (output / "controls").mkdir(parents=True)
    cases = {}
    for name in policy["families"]:
        shutil.copyfile(runs / f"{name}.history.json", output / f"{name}.json")
        cases[name] = {"golden_family": policy["golden_family"][name], "variant": "default",
                       "sha256": digest(output / f"{name}.json"), **decisions(runs / f"{name}.history.json")}
    control = output / "controls" / f"{SWAPPED}.json"
    shutil.copyfile(runs / f"{SWAPPED}.json", control)
    write_json(output / "manifest.json", {
        "schema": recorded["schema"], "sdk": "go", "package_key": recorded["package_key"],
        "artifact": {**recorded["artifact"], "version": candidate["version"], "artifact_sha256": candidate["module_zip_sha256"]},
        "source_revision": candidate["source_revision"], "predecessor": recorded["artifact"],
        "fixture_version": FIXTURE_VERSION,
        "runtime": {"kind": "native", "backend": "sqlite", "version": SERVER[0], "image_index": SERVER[1]},
        "cases": cases, "controls": {SWAPPED: {"sha256": digest(control), "expected": report}},
    })
    return digest(output / "manifest.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("output", type=Path)
    parser.add_argument("predecessor")
    parser.add_argument("candidate")
    parser.add_argument("--source", metavar="COMMIT")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir()
    work = output / "work"
    work.mkdir()

    recorded = fetch_set(work / "set", args.predecessor)
    predecessor = published_module(work, args.predecessor)
    require(predecessor["module_zip_sha256"] == recorded["artifact"]["artifact_sha256"]
            and predecessor["source_revision"] == recorded["source_revision"], "the recorded set belongs to another module")
    candidate = source_module(work / "proxy", args.candidate, args.source) if args.source else published_module(work, args.candidate)
    old, new = build(work, args.predecessor, False), build(work, args.candidate, bool(args.source))

    cases = output / "cases"
    previous, upgraded, current = (cases / name for name in ("previous", "upgraded", "current"))
    for directory in (previous, upgraded, current):
        directory.mkdir(parents=True)
    # The second image is for a trial with a Server that isn't published.
    images = SERVER_IMAGE + PREVIOUS_SERVER[1], os.environ.get("DW_REPLAY_SERVER_IMAGE", SERVER_IMAGE + SERVER[1])
    server = Server(work)
    try:
        server.start(images[0])
        server.run(old, "leave", previous)
        server.swap_results(previous)
        server.run(old, "finish", previous)
        server.run(old, "leave", upgraded)
        server.stop()
        server.swap_results(upgraded)
        server.start(images[1])
        reports = [server.run(new, "finish", upgraded)]
        server.run(new, "leave", current)
        server.stop()
        server.swap_results(current)
        server.start(images[1])
        reports.append(server.run(new, "finish", current))
    finally:
        server.stop()

    for directory in (previous, upgraded, current):
        for file in sorted(directory.glob("*.history.json")):
            subprocess.run([new, "replay", file.name.removesuffix(".history.json"), file], check=True)
        history = read_json(directory / "ordered.history.json")
        one, two = (event["payload"] for event in history["history_events"] if event["type"] == "ActivityCompleted")
        one["result"], two["result"] = two["result"], one["result"]
        del history["integrity"]
        write_json(directory / f"{SWAPPED}.json", history)
        reports.append(replay_swapped(new, directory / f"{SWAPPED}.json"))
    for name in recorded["cases"]:
        # Version 1 recorded a staged patch, which staged_patch_claim_test.go covers.
        if name != "version-marker" or recorded.get("fixture_version", 1) == FIXTURE_VERSION:
            subprocess.run([new, "replay", name, work / "set" / f"{name}.json"], check=True)
        want = authored(decisions(previous / f"{name}.history.json"))
        for directory in (upgraded, current):
            require(authored(decisions(directory / f"{name}.history.json")) == want, f"{directory.name} {name} sent other commands")
    reports.append(replay_swapped(new, work / "set" / "controls" / f"{SWAPPED}.json"))
    expected = recorded["controls"][SWAPPED]["expected"]
    require(all(json.loads(report) == expected for report in reports), f"swapped results: {reports}")

    receipt = {
        "schema_version": 13, "result": "passed", "predecessor": predecessor, "candidate": candidate,
        "servers": [PREVIOUS_SERVER[0], SERVER[0]], "images": images, "corpus_revision": CORPUS_REVISION,
        "cases": sorted(file.name.removesuffix(".history.json") for file in upgraded.glob("*.history.json")),
    }
    if not args.source:
        receipt["set_manifest_sha256"] = write_set(output / "set", current, recorded, candidate, expected)
    write_json(output / "receipt.json", receipt)
    shutil.rmtree(work)
    print("Every run went on after the update, and every history replays.")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"Go release replay failed: {' '.join(map(str, error.cmd[:3]))}") from None
