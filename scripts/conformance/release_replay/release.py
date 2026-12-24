#!/usr/bin/env python3
"""Tag and publish a Go core release after its replay has passed.

  release.py TAG --source-run RUN --create-tag
      Tag the head of main. RUN is a "Go release replay" run of that commit.
  release.py TAG --check-tag
      Find a passing replay of the commit that the tag names.
  release.py TAG --source-run RUN --installed-run RUN --publish-notes FILE [--asset FILE]...
      Publish the GitHub release with the replay of the published module.
"""

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

REPOSITORY = "durable-workflow/sdk-go"
API = f"repos/{REPOSITORY}"
WORKFLOW = "release-replay.yml"
ARTIFACT = "go-release-replay.tar.gz"
RECEIPT_SCHEMA = 13
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def api(endpoint, *options):
    return json.loads(subprocess.check_output(["gh", "api", *options, f"{API}/{endpoint}"]))


def tag_commit(tag):
    target = api(f"git/ref/tags/{tag}")["object"]
    if target["type"] == "tag":
        target = api(f"git/tags/{target['sha']}")["object"]
    return target["sha"]


def predecessor_of(tag):
    """The latest published release below the tag."""
    versions = {}
    for page in api("releases?per_page=100", "--paginate", "--slurp"):
        for release in page:
            match = VERSION.fullmatch(release["tag_name"])
            if match and not release["draft"]:
                versions[tuple(map(int, match.groups()))] = release["tag_name"]
    earlier = [version for version in versions if version < tuple(map(int, VERSION.fullmatch(tag).groups()))]
    require(earlier, f"there is no published release before {tag}")
    return versions[max(earlier)]


def read_receipt(path):
    with tarfile.open(path, "r:gz") as archive:
        names = archive.getnames()
        require("receipt.json" in names, "the replay archive has no receipt")
        receipt = json.load(archive.extractfile("receipt.json"))
        if "set_manifest_sha256" in receipt:
            manifest = archive.extractfile("set/manifest.json").read()
            require(hashlib.sha256(manifest).hexdigest() == receipt["set_manifest_sha256"],
                    "the recorded set isn't the one of the receipt")
    require(receipt.get("schema_version") == RECEIPT_SCHEMA and receipt.get("result") == "passed" and receipt.get("cases"),
            "the replay receipt doesn't show a passing replay")
    require(all(image.startswith("ghcr.io/durable-workflow/server@sha256:") for image in receipt["images"]),
            "the replay used a Server that isn't published")
    return receipt


def verify_run(run_id, tag, predecessor, directory):
    """The receipt and the archive of a passing replay run on main."""
    run = api(f"actions/runs/{run_id}")
    require(run["path"] == f".github/workflows/{WORKFLOW}" and run["event"] == "workflow_dispatch"
            and run["head_branch"] == "main" and run["head_repository"]["full_name"] == REPOSITORY
            and run["conclusion"] == "success", f"run {run_id} isn't a passing replay of main")
    artifacts = [artifact for artifact in api(f"actions/runs/{run_id}/artifacts?per_page=100")["artifacts"]
                 if artifact["name"] == ARTIFACT and not artifact["expired"]]
    require(len(artifacts) == 1, f"run {run_id} has no replay archive")
    path = directory / f"{run_id}.tar.gz"
    with path.open("wb") as output:
        subprocess.run(["gh", "api", "--allow-escape-sequences", f"{API}/actions/artifacts/{artifacts[0]['id']}/zip"],
                       stdout=output, check=True)
    require("sha256:" + hashlib.sha256(path.read_bytes()).hexdigest() == artifacts[0]["digest"],
            f"the archive of run {run_id} has another digest")
    receipt = read_receipt(path)
    require(receipt["predecessor"]["version"] == predecessor and receipt["candidate"]["version"] == tag,
            f"run {run_id} didn't replay {predecessor} against {tag}")
    return receipt, path, run["head_sha"]


def verify_source(run_id, tag, predecessor, commit, directory):
    receipt, _, head = verify_run(run_id, tag, predecessor, directory)
    require(head == commit == receipt["candidate"]["source_revision"], f"run {run_id} didn't replay {commit}")
    return receipt


def find_source(tag, predecessor, commit, directory):
    refusals = []
    runs = api(f"actions/workflows/{WORKFLOW}/runs?head_sha={commit}&event=workflow_dispatch&status=success&per_page=100")
    for run in runs["workflow_runs"]:
        try:
            verify_source(run["id"], tag, predecessor, commit, directory)
            return run["id"]
        except (ValueError, KeyError, TypeError, tarfile.TarError) as error:
            refusals.append(f"run {run['id']}: {error}")
    raise ValueError(f"{commit} has no passing replay against {predecessor}. {'; '.join(refusals)}")


def create_tag(tag, commit):
    created = api("git/tags", "--method", "POST", "-f", f"tag={tag}", "-f", f"message=Go SDK {tag}",
                  "-f", f"object={commit}", "-f", "type=commit")
    api("git/refs", "--method", "POST", "-f", f"ref=refs/tags/{tag}", "-f", f"sha={created['sha']}")
    require(tag_commit(tag) == commit, f"{tag} doesn't name the replayed commit")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("tag")
    parser.add_argument("--source-run", type=int)
    parser.add_argument("--create-tag", action="store_true")
    parser.add_argument("--check-tag", action="store_true")
    parser.add_argument("--installed-run", type=int)
    parser.add_argument("--publish-notes", type=Path)
    parser.add_argument("--asset", action="append", type=Path, default=[])
    args = parser.parse_args()
    if not VERSION.fullmatch(args.tag):
        parser.error("expected a tag such as v1.2.0")
    if not args.check_tag and args.source_run is None:
        parser.error("--source-run is required")
    if bool(args.installed_run) != bool(args.publish_notes) or (args.create_tag and args.installed_run):
        parser.error("publish with --installed-run and --publish-notes, after --create-tag")

    predecessor = predecessor_of(args.tag)
    with tempfile.TemporaryDirectory(prefix="go-release-") as temporary:
        directory = Path(temporary)
        if args.check_tag:
            print(f"replayed in run {find_source(args.tag, predecessor, tag_commit(args.tag), directory)}")
            return
        commit = tag_commit(args.tag) if args.installed_run else api("branches/main")["commit"]["sha"]
        source = verify_source(args.source_run, args.tag, predecessor, commit, directory)
        if args.create_tag:
            create_tag(args.tag, commit)
            print(f"tagged {commit} as {args.tag}")
        if args.installed_run:
            installed, archive, _ = verify_run(args.installed_run, args.tag, predecessor, directory)
            require(installed["candidate"]["source_revision"] == commit and "set_manifest_sha256" in installed,
                    "the second run didn't replay the published module")
            require(installed["images"] == source["images"], "the two runs used different Servers")
            asset = archive.rename(directory / f"go-replay-{predecessor}-{args.tag}.tar.gz")
            subprocess.run(["gh", "release", "create", args.tag, "--repo", REPOSITORY, "--verify-tag", "--latest",
                            "--title", f"Go SDK {args.tag}", "--notes-file", args.publish_notes, asset, *args.asset], check=True)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, tarfile.TarError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Go release refused: {error}") from None
