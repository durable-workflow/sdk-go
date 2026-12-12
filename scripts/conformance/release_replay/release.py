#!/usr/bin/env python3
"""Verify exact hosted replay evidence, then tag or publish a Go core release.

A core tag is created only by --create-tag, after the cross-release source
replay passed on the exact protected-main commit. The tag gate workflow runs
--check-tag on every pushed core tag and fails when that evidence is missing.

Release candidates (vX.Y.Z-rc.N) follow the same gate. A candidate is never a
replay predecessor: every release, candidate or final, replays against the
latest published final release below it.
"""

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
BASE_FAMILIES = ["single-activity", "signal-wait", "condition-timeout", "update-wait"]
TRACKED_FAMILIES = BASE_FAMILIES + ["version-marker", "saga-compensation"]
CONTINUATION_FAMILIES = TRACKED_FAMILIES + ["continue-as-new"]
JOIN_FAMILIES = ["activity-future-join", "activity-future-join-untracked"]
TRACKED_FUTURE_FAMILIES = ["activity-future-join", "activity-future-retry", "activity-future-failure"]
FUTURE_FAMILIES = TRACKED_FUTURE_FAMILIES + [f"{family}-untracked" for family in TRACKED_FUTURE_FAMILIES]
SELECTION_FAMILIES = ["select-activity", "select-timer", "select-activity-untracked", "select-timer-untracked"]
CONDITION_FAMILIES = ["parallel-condition", "parallel-condition-untracked"]
TIMER_FAMILIES = ["parallel-timer", "parallel-timer-untracked"]
STAGED_PATCH_FAMILY = "staged-patch-legacy"
DEPRECATED_PATCH_FAMILY = "deprecated-patch"
TIMER_RECEIPT_FAMILIES = CONTINUATION_FAMILIES + FUTURE_FAMILIES + SELECTION_FAMILIES + CONDITION_FAMILIES + TIMER_FAMILIES
STAGED_PATCH_RECEIPT_FAMILIES = TIMER_RECEIPT_FAMILIES + [STAGED_PATCH_FAMILY]
FAMILIES_BY_SCHEMA = {3: TRACKED_FAMILIES, 4: CONTINUATION_FAMILIES,
                      5: CONTINUATION_FAMILIES + JOIN_FAMILIES, 6: CONTINUATION_FAMILIES + FUTURE_FAMILIES,
                      7: CONTINUATION_FAMILIES + FUTURE_FAMILIES + SELECTION_FAMILIES,
                      8: CONTINUATION_FAMILIES + FUTURE_FAMILIES + SELECTION_FAMILIES + CONDITION_FAMILIES,
                      9: TIMER_RECEIPT_FAMILIES, 10: STAGED_PATCH_RECEIPT_FAMILIES,
                      11: STAGED_PATCH_RECEIPT_FAMILIES + [DEPRECATED_PATCH_FAMILY],
                      12: STAGED_PATCH_RECEIPT_FAMILIES + [DEPRECATED_PATCH_FAMILY]}
DIRECTIONS = ("predecessor", "candidate", "upgrade", "rollback")
CURRENT_RECEIPT_SCHEMA = 12
FLAG_STATES = {"ordinary": [], "known": [1, 2], "unknown": [1]}
FLAG_READERS = ("predecessor", "candidate")
FLAG_EVIDENCE = {
    f"cases/behavior-flags/{reader}/{state}.{mode}.json"
    for reader in FLAG_READERS for state in FLAG_STATES for mode in ("live", "offline")
}
MAX_ARCHIVE_BYTES = 16 * 1024 * 1024
# Receipt version 12 adds the shared corpus set for a published candidate.
SET_SCHEMA = 12
SET_CASES = TRACKED_FAMILIES
SET_FILES = {f"set/{case}.json" for case in SET_CASES} | {"set/controls/reorder-after-restart.json", "set/manifest.json"}
SHA256 = re.compile(r"[0-9a-f]{64}")
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-rc\.([1-9][0-9]*))?")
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
    """Published final core releases by version. Release candidates are left out."""
    versions = {}
    for page in api("releases?per_page=100", "--paginate", "--slurp"):
        for release in page:
            tag = release["tag_name"]
            match = VERSION.fullmatch(tag)
            if match and match.group(4) is None and not release["draft"] and release["published_at"]:
                versions[tuple(map(int, match.groups()[:3]))] = tag
    return versions


def release_presentation(tag):
    """The GitHub release title and flags for a verified core tag."""
    match = VERSION.fullmatch(tag)
    require(match is not None, f"{tag} is not a core release tag")
    if match.group(4) is not None:
        return f"Go SDK {tag} release candidate", ["--prerelease", "--latest=false"]
    if match.group(1) == "0":
        return f"Go SDK {tag} preview", ["--prerelease", "--latest=false"]
    return f"Go SDK {tag}", ["--latest"]


def verify_flag_release(live, claims):
    release, recovery = live.get("release"), live.get("recovery")
    require(len(claims) == 1 and isinstance(release, dict) and isinstance(recovery, dict),
            "the unknown flag is missing its release and recovery records")
    task = claims[0]
    require(isinstance(task, dict) and isinstance(task.get("workflow_task_turn"), dict)
            and task["workflow_task_turn"].get("turn_sequence") == 2
            and isinstance(task.get("workflow_task_attempt"), int) and task["workflow_task_attempt"] > 0
            and task.get("task_id") and task.get("run_id")
            and all(release.get(key) == task[key] for key in ("task_id", "run_id", "workflow_task_attempt"))
            and release.get("outcome") == "released" and release.get("recorded") is True
            and release.get("reason") == "unsupported_sdk_behavior_flag"
            and recovery.get("task_id") == task["task_id"]
            and recovery.get("attempt") == task["workflow_task_attempt"] + 1 and recovery.get("turn") == 2,
            "the unknown flag did not preserve the original claim through recovery")


def verify_flag_evidence(receipt, evidence):
    flags = receipt.get("behavior_flags")
    require(isinstance(flags, dict) and flags.get("states") == list(FLAG_STATES)
            and IMAGE.fullmatch(flags.get("server_image", ""))
            and COMMIT.fullmatch(flags.get("corpus_revision", ""))
            and all(flags.get(key) == "passed" for key in ("live_restart", "offline_replay", "unknown_flag_release")),
            "the replay receipt does not cover the required behavior flag states")
    require(FLAG_EVIDENCE == set(evidence), "the replay archive is missing behavior flag evidence")
    for state, delays in FLAG_STATES.items():
        verified = []
        for reader in FLAG_READERS:
            path = f"cases/behavior-flags/{reader}/{state}"
            live, cold = (evidence[f"{path}.{mode}.json"] for mode in ("live", "offline"))
            unsupported = state == "unknown"
            require(isinstance(cold, dict) and type(cold.get("callbacks")) is int
                    and cold == {"outcome": "unsupported" if unsupported else "matched",
                                 "callbacks": 0 if unsupported else 1},
                    f"unexpected offline behavior flag result for {reader} {state}")
            require(isinstance(live, dict) and live.get("outcome") == "matched" and live.get("timer_delays") == delays
                    and isinstance(live.get("claims"), list) and type(live.get("callbacks")) is int
                    and (live["callbacks"] == 0 if unsupported else live["callbacks"] > 0),
                    f"unexpected live behavior flag result for {reader} {state}")
            if unsupported:
                verify_flag_release(live, live["claims"])
            digests = tuple(live.get(f"{kind}_sha256", "") for kind in ("checkpoint", "history"))
            require(all(re.fullmatch(r"[0-9a-f]{64}", digest) for digest in digests),
                    "behavior flag evidence is missing its input digests")
            verified.append(digests)
        require(verified[0] == verified[1], "the Go readers used different behavior flag fixtures")


def read_receipt(path):
    files = set()
    seen = set()
    size = 0
    receipt = None
    flag_evidence = {}
    set_manifest = None
    with tarfile.open(path, "r|gz") as archive:
        for member in archive:
            name = PurePosixPath(member.name)
            require(not name.is_absolute() and ".." not in name.parts and name not in seen
                    and (name == PurePosixPath("receipt.json") or name.parts[:1] in (("cases",), ("set",)))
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
            if name == PurePosixPath("set/manifest.json"):
                require(member.isfile() and 0 < member.size <= 262144, "the set manifest has an invalid size")
                content = archive.extractfile(member).read()
                set_manifest = (hashlib.sha256(content).hexdigest(), json.loads(content))
            if name.as_posix() in FLAG_EVIDENCE:
                require(member.isfile() and 0 < member.size <= 16384, "invalid size for behavior flag evidence")
                flag_evidence[name.as_posix()] = json.load(archive.extractfile(member))
    require(isinstance(receipt, dict), "the replay archive is missing its receipt")
    schema_version = receipt.get("schema_version", 1)
    require(type(schema_version) is int and 1 <= schema_version <= CURRENT_RECEIPT_SCHEMA,
            "unsupported replay receipt version")
    families = FAMILIES_BY_SCHEMA.get(schema_version, BASE_FAMILIES)
    evidence_files = {
        f"cases/{family}/{direction}.{kind}.json"
        for family in families
        for direction in DIRECTIONS
        for kind in ("checkpoint", "history", "result")
    }
    if schema_version >= 4:
        evidence_files.update(f"cases/continue-as-new/{direction}.{kind}.json"
                              for direction in DIRECTIONS for kind in ("original", "prefix"))
    if schema_version >= 5:
        future_families = JOIN_FAMILIES if schema_version == 5 else FUTURE_FAMILIES
        evidence_files.update(f"cases/{family}/{direction}.prefix.json"
                              for family in future_families for direction in DIRECTIONS)
        require(IMAGE.fullmatch(receipt.get("futures_server_image", "")),
                "activity future cases need a pinned Native image")
    if schema_version >= 7:
        evidence_files.update(f"cases/{family}/{direction}.prefix.json"
                              for family in SELECTION_FAMILIES for direction in DIRECTIONS)
    if schema_version >= 8:
        evidence_files.update(f"cases/{family}/{direction}.prefix.json"
                              for family in CONDITION_FAMILIES for direction in DIRECTIONS)
    if schema_version >= 9:
        evidence_files.update(f"cases/{family}/{direction}.prefix.json"
                              for family in TIMER_FAMILIES for direction in DIRECTIONS)
    if schema_version >= 10:
        evidence_files.update(f"cases/{STAGED_PATCH_FAMILY}/{direction}.{kind}.json"
                              for direction in DIRECTIONS for kind in ("prefix", "activated.history"))
    if schema_version >= 11:
        evidence_files.update(f"cases/{family}/{direction}.prefix.json"
                              for family in ("version-marker", DEPRECATED_PATCH_FAMILY) for direction in DIRECTIONS)
    reorder = "cases/reordered-activity-results"
    evidence_files.update(f"{reorder}/{direction}.live-report.json" for direction in ("upgrade", "rollback"))
    evidence_files.add(f"{reorder}/offline-reports.jsonl")
    require(evidence_files.issubset(files), "the replay archive is missing required case evidence")
    require(receipt.get("families") == families
            and all(receipt.get(key) == "passed" for key in (
                "live_restart", "offline_replay", "reordered_results_after_restart"
            )) and IMAGE.fullmatch(receipt.get("server_image", "")),
            "the replay receipt does not show every required result on a pinned Native image")
    if schema_version >= 3:
        require(IMAGE.fullmatch(receipt.get("extended_server_image", "")),
                "tracked replay cases need a pinned Native image")
    set_files = {name for name in files if name.startswith("set/")}
    if schema_version >= SET_SCHEMA:
        verify_corpus(receipt, files, set_files, set_manifest)
    else:
        require(not set_files and "corpus" not in receipt, "a corpus set requires receipt version 12 or later")
    if schema_version >= 2:
        verify_flag_evidence(receipt, flag_evidence)
    else:
        require(not flag_evidence and "behavior_flags" not in receipt, "behavior flag evidence requires receipt version 2 or later")
    return receipt


def verify_corpus(receipt, files, set_files, set_manifest):
    """Check the shared corpus pin, the retained predecessor and any candidate set."""
    image = receipt.get("server_image")
    require(receipt.get("extended_server_image") == image
            and receipt.get("behavior_flags", {}).get("server_image") == image
            and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", receipt.get("server_version", "")),
            "the shared replay cases need one pinned Native image")
    corpus = receipt.get("corpus")
    require(isinstance(corpus, dict) and COMMIT.fullmatch(corpus.get("revision", ""))
            and corpus["revision"] == receipt["behavior_flags"].get("corpus_revision")
            and isinstance(corpus.get("predecessor_set"), dict)
            and corpus["predecessor_set"].get("predecessor") == receipt.get("predecessor", {}).get("version")
            and type(corpus["predecessor_set"].get("retained")) is bool,
            "the replay receipt does not record its shared corpus pin")
    if corpus["predecessor_set"]["retained"]:
        require(SHA256.fullmatch(corpus["predecessor_set"].get("manifest_sha256", ""))
                and "cases/reordered-activity-results/retained-reports.jsonl" in files,
                "the replay archive is missing the retained predecessor check")
    if not set_files:
        require("set_manifest_sha256" not in corpus, "the replay archive is missing its corpus set")
        return
    require(set_files == SET_FILES and set_manifest is not None
            and corpus.get("set_manifest_sha256") == set_manifest[0],
            "the replay archive has an incomplete or unrecorded corpus set")
    manifest = set_manifest[1]
    candidate = receipt.get("candidate", {})
    require(manifest.get("sdk") == "go" and list(manifest.get("cases", {})) == SET_CASES
            and manifest.get("artifact") == {"registry": "go-module-proxy", "package": MODULE,
                                             "version": candidate.get("version"),
                                             "artifact_sha256": candidate.get("module_zip_sha256")}
            and manifest.get("source_revision") == candidate.get("source_revision")
            and manifest.get("runtime", {}).get("version") == receipt["server_version"]
            and "@" + manifest.get("runtime", {}).get("image_index", "") == image[image.index("@"):]
            and (manifest.get("predecessor") is None) != corpus["predecessor_set"]["retained"],
            "the corpus set does not describe the replayed candidate")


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


def source_runs(workflow_id, commit):
    """Successful dispatched replay runs of commit, newest first."""
    page = api(f"actions/workflows/{workflow_id}/runs?head_sha={commit}&event=workflow_dispatch"
               "&status=success&per_page=100")
    return sorted((run["id"] for run in page["workflow_runs"] if run["head_sha"] == commit), reverse=True)


def verify_source(run_id, workflow_id, commit, predecessor, prior_commit, path):
    run, source, digest = verify_run(run_id, workflow_id, path)
    require(run["head_sha"] == commit and source["candidate"] == {"path": MODULE, "source_revision": commit},
            "the source replay is not built from the exact candidate commit")
    module_identity(source["predecessor"], predecessor, prior_commit)
    return run, source, digest


def tag_exists(tag):
    try:
        subprocess.run(["gh", "api", f"{API}/git/ref/tags/{tag}"], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.CalledProcessError:
        return False
    return True


def create_tag(tag, commit):
    require(not tag_exists(tag), f"{tag} already exists")
    tag_object = json.loads(subprocess.check_output([
        "gh", "api", "--method", "POST", f"{API}/git/tags", "-f", f"tag={tag}",
        "-f", f"message=Go SDK {tag}", "-f", f"object={commit}", "-f", "type=commit"]))
    require(tag_object["object"]["sha"] == commit, "the Server created the tag for another commit")
    subprocess.run(["gh", "api", "--method", "POST", f"{API}/git/refs", "-f", f"ref=refs/tags/{tag}",
                    "-f", f"sha={tag_object['sha']}"], check=True, stdout=subprocess.DEVNULL)
    require(tag_commit(tag) == commit, f"{tag} does not resolve to the verified commit")


def module_identity(identity, tag, commit):
    require(isinstance(identity, dict) and identity.get("path") == MODULE and identity.get("version") == tag
            and identity.get("source_revision") == commit
            and CHECKSUM.fullmatch(identity.get("checksum", "")),
            f"the replay did not use published {MODULE}@{tag} from {commit}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="core Go tag, for example v1.2.0 or v1.2.0-rc.1")
    parser.add_argument("--source-run", type=int, help="the source replay run of the candidate commit")
    parser.add_argument("--create-tag", action="store_true",
                        help="create the tag on protected main's head after verifying its source replay")
    parser.add_argument("--check-tag", action="store_true",
                        help="find and verify a source replay of an existing tag's commit")
    parser.add_argument("--installed-run", type=int, help="omit for a read-only check before tagging")
    parser.add_argument("--publish-notes", type=Path, help="publish the verified pair with these release notes")
    parser.add_argument("--asset", action="append", type=Path, default=[], help="additional release evidence")
    args = parser.parse_args()
    match = VERSION.fullmatch(args.tag)
    if args.check_tag:
        if args.source_run or args.create_tag or args.installed_run or args.publish_notes or args.asset:
            parser.error("--check-tag takes only the tag")
    elif args.source_run is None:
        parser.error("--source-run is required")
    if args.create_tag and (args.installed_run or args.publish_notes or args.asset):
        parser.error("--create-tag runs before the installed-module replay")
    if not match or (args.source_run is not None and args.source_run < 1) or (
            args.installed_run is not None and args.installed_run < 1):
        parser.error("use a core vX.Y.Z or vX.Y.Z-rc.N tag and positive run IDs")
    if (args.publish_notes or args.asset) and not (args.installed_run and args.publish_notes):
        parser.error("publication requires both runs and --publish-notes")
    if args.installed_run is not None and args.installed_run == args.source_run:
        parser.error("source and installed-module runs must be distinct")

    version = tuple(map(int, match.groups()[:3]))
    releases = published_versions()
    earlier = [entry for entry in releases if entry < version]
    require(earlier, "the successive-release gate needs a published core predecessor")
    predecessor = releases[max(earlier)]
    prior_commit = tag_commit(predecessor)
    branch = api("branches/main")
    require(branch["protected"], "main is not protected")
    main_commit = branch["commit"]["sha"]
    commit = tag_commit(args.tag) if args.installed_run or args.check_tag else main_commit
    require(COMMIT.fullmatch(commit) and is_ancestor(commit, main_commit),
            "the candidate commit is outside protected main")
    workflow_id = api(f"actions/workflows/{WORKFLOW.rsplit('/', 1)[1]}")["id"]

    with tempfile.TemporaryDirectory(prefix="go-release-replay-") as directory:
        destination = Path(directory)
        if args.check_tag:
            refusals = []
            for run_id in source_runs(workflow_id, commit):
                try:
                    _, source, source_digest = verify_source(run_id, workflow_id, commit, predecessor, prior_commit,
                                                             destination / f"source-{run_id}.tar.gz")
                except (ValueError, KeyError, TypeError, tarfile.TarError, OSError) as error:
                    refusals.append(f"run {run_id}: {error}")
                    continue
                print(json.dumps({"tag": args.tag, "candidate": commit, "predecessor": source["predecessor"],
                                  "source_run": run_id, "source_archive": source_digest}))
                return
            raise ValueError(f"{args.tag} points at {commit}, which has no passing cross-release replay against "
                             f"{predecessor}" + ("" if not refusals else ": " + "; ".join(refusals)))
        source_run, source, source_digest = verify_source(args.source_run, workflow_id, commit, predecessor,
                                                          prior_commit, destination / "source.tar.gz")
        summary = {"tag": args.tag, "candidate": commit, "predecessor": source["predecessor"],
                   "source_run": args.source_run, "source_archive": source_digest}
        if not args.installed_run:
            if args.create_tag:
                create_tag(args.tag, commit)
                summary["tagged"] = True
            print(json.dumps(summary))
            return

        asset = destination / f"go-replay-{predecessor}-{args.tag}.tar.gz"
        installed_run, installed, installed_digest = verify_run(args.installed_run, workflow_id, asset)
        require(is_ancestor(commit, installed_run["head_sha"]) and is_ancestor(installed_run["head_sha"], main_commit),
                "the installed replay did not run on protected main at or after the candidate commit")
        module_identity(installed["candidate"], args.tag, commit)
        require(installed["predecessor"] == source["predecessor"]
                and installed["server_image"] == source["server_image"]
                and installed.get("extended_server_image") == source.get("extended_server_image")
                and installed.get("futures_server_image") == source.get("futures_server_image")
                and installed.get("behavior_flags") == source.get("behavior_flags")
                and installed.get("server_version") == source.get("server_version")
                and installed.get("corpus", {}).get("revision") == source.get("corpus", {}).get("revision"),
                "source and installed replay used different predecessors or fixture inputs")
        summary.update(installed_run=args.installed_run, installed_archive=installed_digest,
                       candidate_checksum=installed["candidate"]["checksum"], native_image=installed["server_image"])

        if args.publish_notes:
            require(source.get("schema_version") == installed.get("schema_version") == CURRENT_RECEIPT_SCHEMA,
                    "publication requires source and installed runs to verify all current replay families")
            require("set_manifest_sha256" in installed["corpus"],
                    "publication requires the installed run's corpus set")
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
            title, flags = release_presentation(args.tag)
            subprocess.run(["gh", "release", "create", args.tag, "--repo", REPOSITORY, "--verify-tag",
                            *flags, "--title", title,
                            "--notes-file", str(notes), str(asset), *map(str, extra_assets)], check=True)
        print(json.dumps(summary))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, tarfile.TarError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Go release refused: {error}") from None
