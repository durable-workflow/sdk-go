#!/usr/bin/env python3
"""Verify exact hosted replay evidence and optionally publish a Go preview."""

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import tarfile
import tempfile


REPOSITORY = "durable-workflow/sdk-go"
API = f"repos/{REPOSITORY}"
MODULE = "go.durable-workflow.com/sdk"
WORKFLOW = ".github/workflows/release-replay.yml"
ARTIFACT = "go-release-replay.tar.gz"
FAMILIES = ["single-activity", "signal-wait", "condition-timeout", "update-wait"]
MAX_ARCHIVE_BYTES = 16 * 1024 * 1024
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
COMMIT = re.compile(r"[0-9a-f]{40}")
CHECKSUM = re.compile(r"h1:[A-Za-z0-9+/]{43}=")
IMAGE = re.compile(r"ghcr\.io/durable-workflow/server@sha256:[0-9a-f]{64}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def api(endpoint, *options):
    raw = subprocess.check_output(["gh", "api", *options, f"{API}/{endpoint}"])
    return json.loads(raw)


def tag_commit(tag):
    target = api(f"git/ref/tags/{tag}")["object"]
    if target["type"] == "tag":
        target = api(f"git/tags/{target['sha']}")["object"]
    require(target["type"] == "commit" and COMMIT.fullmatch(target["sha"]),
            f"{tag} does not resolve to a commit")
    return target["sha"]


def is_ancestor(older, newer):
    if older == newer:
        return True
    comparison = api(f"compare/{older}...{newer}?per_page=1")
    return comparison["merge_base_commit"]["sha"] == older and comparison["status"] == "ahead"


def published_versions():
    versions = {}
    for page in api("releases?per_page=100", "--paginate", "--slurp"):
        for release in page:
            tag = release["tag_name"]
            match = VERSION.fullmatch(tag)
            if match and not release["draft"] and release["published_at"]:
                versions[tuple(map(int, match.groups()))] = tag
    return versions


def read_receipt(path):
    files = set()
    seen = set()
    size = 0
    receipt = None
    with tarfile.open(path, "r|gz") as archive:
        for member in archive:
            name = PurePosixPath(member.name)
            require(not name.is_absolute() and ".." not in name.parts and name not in seen
                    and (name == PurePosixPath("receipt.json") or name.parts[:1] == ("cases",))
                    and (member.isfile() or member.isdir()),
                    "the replay archive contains an unexpected entry")
            seen.add(name)
            size += member.size
            require(size <= MAX_ARCHIVE_BYTES and len(seen) <= 512, "the replay archive exceeds its size bound")
            if member.isfile():
                files.add(name.as_posix())
            if name == PurePosixPath("receipt.json"):
                require(member.isfile() and 0 < member.size <= 16384, "the replay receipt has an invalid size")
                receipt = json.load(archive.extractfile(member))
    evidence_files = {
        f"cases/{family}/{direction}.{kind}.json"
        for family in FAMILIES
        for direction in ("predecessor", "candidate", "upgrade", "rollback")
        for kind in ("checkpoint", "history", "result")
    }
    reorder = "cases/reordered-activity-results"
    evidence_files.update(f"{reorder}/{direction}.live-report.json" for direction in ("upgrade", "rollback"))
    evidence_files.add(f"{reorder}/offline-reports.jsonl")
    require(evidence_files.issubset(files), "the replay archive is missing required case evidence")
    require(isinstance(receipt, dict) and receipt.get("families") == FAMILIES
            and all(receipt.get(key) == "passed" for key in (
                "live_restart", "offline_replay", "reordered_results_after_restart"
            )) and IMAGE.fullmatch(receipt.get("server_image", "")),
            "the replay receipt does not show every required result on a pinned Native image")
    return receipt


def verify_run(run_id, workflow_id, path):
    endpoint = f"actions/runs/{run_id}"
    run = api(endpoint)
    require(run["workflow_id"] == workflow_id and run["path"] == WORKFLOW
            and run["event"] == "workflow_dispatch" and run["head_branch"] == "main"
            and run["repository"]["full_name"] == REPOSITORY
            and run["head_repository"]["full_name"] == REPOSITORY
            and run["status"] == "completed" and run["conclusion"] == "success"
            and COMMIT.fullmatch(run["head_sha"]),
            f"run {run_id} is not a successful replay from this repository's main branch")
    attempt = run["run_attempt"]
    job_page = api(f"{endpoint}/attempts/{attempt}/jobs?per_page=100")
    jobs = job_page["jobs"]
    replay = [job for job in jobs if job["name"] == "Qualify Go release replay"]
    require(job_page["total_count"] == len(jobs) and len(replay) == 1 and replay[0]["conclusion"] == "success",
            f"run {run_id} did not execute the replay job successfully")

    artifact_page = api(f"{endpoint}/artifacts?per_page=100")
    artifacts = artifact_page["artifacts"]
    matching = [artifact for artifact in artifacts if artifact["name"] == ARTIFACT and not artifact["expired"]]
    require(artifact_page["total_count"] == len(artifacts) and len(matching) == 1,
            f"run {run_id} must have one retained replay archive")
    artifact = matching[0]
    require(replay[0]["started_at"] <= artifact["created_at"] <= replay[0]["completed_at"]
            and artifact["workflow_run"]["id"] == run_id
            and artifact["workflow_run"]["head_sha"] == run["head_sha"]
            and 0 < artifact["size_in_bytes"] <= MAX_ARCHIVE_BYTES,
            f"run {run_id} has an archive outside the successful job")
    with path.open("wb") as output:
        subprocess.run(["gh", "api", "--allow-escape-sequences",
                        f"{API}/actions/artifacts/{artifact['id']}/zip"], stdout=output, check=True)
    require(path.stat().st_size == artifact["size_in_bytes"]
            and "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest() == artifact["digest"],
            f"run {run_id} has a replay archive digest mismatch")
    receipt = read_receipt(path)
    return run, receipt, artifact["digest"]


def module_identity(identity, tag, commit):
    require(isinstance(identity, dict) and identity.get("path") == MODULE and identity.get("version") == tag
            and identity.get("source_revision") == commit
            and CHECKSUM.fullmatch(identity.get("checksum", "")),
            f"the replay did not use published {MODULE}@{tag} from {commit}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="core Go preview tag, for example v0.4.0")
    parser.add_argument("--source-run", required=True, type=int)
    parser.add_argument("--installed-run", type=int, help="omit for a read-only check before tagging")
    parser.add_argument("--publish-notes", type=Path, help="publish the verified pair with these release notes")
    parser.add_argument("--asset", action="append", type=Path, default=[], help="additional release evidence")
    args = parser.parse_args()
    match = VERSION.fullmatch(args.tag)
    if not match or args.source_run < 1 or (args.installed_run is not None and args.installed_run < 1):
        parser.error("use a core vX.Y.Z tag and positive run IDs")
    if (args.publish_notes or args.asset) and not (args.installed_run and args.publish_notes):
        parser.error("publication requires both runs and --publish-notes")
    if args.installed_run == args.source_run:
        parser.error("source and installed-module runs must be distinct")

    version = tuple(map(int, match.groups()))
    releases = published_versions()
    earlier = [entry for entry in releases if entry < version]
    require(earlier, "the successive-release gate needs a published core predecessor")
    predecessor = releases[max(earlier)]
    prior_commit = tag_commit(predecessor)
    branch = api("branches/main")
    require(branch["protected"], "main is not protected")
    main_commit = branch["commit"]["sha"]
    commit = tag_commit(args.tag) if args.installed_run else main_commit
    require(COMMIT.fullmatch(commit) and is_ancestor(commit, main_commit),
            "the candidate commit is outside protected main")
    workflow_id = api(f"actions/workflows/{WORKFLOW.rsplit('/', 1)[1]}")["id"]

    with tempfile.TemporaryDirectory(prefix="go-release-replay-") as directory:
        destination = Path(directory)
        source_run, source, source_digest = verify_run(args.source_run, workflow_id, destination / "source.tar.gz")
        require(source_run["head_sha"] == commit and source["candidate"] == {"path": MODULE, "source_revision": commit},
                "the source replay is not built from the exact candidate commit")
        module_identity(source["predecessor"], predecessor, prior_commit)
        summary = {"tag": args.tag, "candidate": commit, "predecessor": source["predecessor"],
                   "source_run": args.source_run, "source_archive": source_digest}
        if not args.installed_run:
            print(json.dumps(summary))
            return

        asset = destination / f"go-replay-{predecessor}-{args.tag}.tar.gz"
        installed_run, installed, installed_digest = verify_run(args.installed_run, workflow_id, asset)
        require(is_ancestor(commit, installed_run["head_sha"]) and is_ancestor(installed_run["head_sha"], main_commit),
                "the installed replay did not run on protected main at or after the candidate commit")
        module_identity(installed["candidate"], args.tag, commit)
        require(installed["predecessor"] == source["predecessor"] and installed["server_image"] == source["server_image"],
                "source and installed replay used different predecessors or Native images")
        summary.update(installed_run=args.installed_run, installed_archive=installed_digest,
                       candidate_checksum=installed["candidate"]["checksum"], native_image=installed["server_image"])

        if args.publish_notes:
            notes = args.publish_notes.resolve(strict=True)
            extra_assets = [file.resolve(strict=True) for file in args.asset]
            require(notes.is_file() and all(file.is_file() for file in extra_assets),
                    "release notes and assets must be files")
            require(max(published_versions()) == max(earlier), "the latest core release changed during verification")
            require(tag_commit(args.tag) == commit and tag_commit(predecessor) == prior_commit,
                    "a release tag changed during verification")
            for run in (source_run, installed_run):
                current = api(f"actions/runs/{run['id']}")
                require(current["run_attempt"] == run["run_attempt"] and current["conclusion"] == "success",
                        "a verified run changed during verification")
            subprocess.run(["gh", "release", "create", args.tag, "--repo", REPOSITORY, "--verify-tag",
                            "--prerelease", "--latest=false", "--title", f"Go SDK {args.tag} preview",
                            "--notes-file", str(notes), str(asset), *map(str, extra_assets)], check=True)
        print(json.dumps(summary))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, tarfile.TarError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Go release refused: {error}") from None
