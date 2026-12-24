#!/usr/bin/env python3
"""Verify the public Go module identity and a worker lifecycle receipt."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

MODULE = "go.durable-workflow.com/sdk"
CONTRACT_COMMIT = "6a0e1b21c558ef14ea3f81d8cd3ac66f1867955e"
VERIFIER = Path("conformance/lifecycle/check_receipts.py")
CONTRACT_FILES = {
    VERIFIER: "e8f655e993301a9fb29bee268322e29123c9e3ecda59738a2f5b1957f1a6990c",
    VERIFIER.with_name("worker-lifecycle-v1.json"): "22ccc7cb685e8a329e386f491cb2502c4a99806dedb7b64409a83d3c60b85897",
    Path("conformance/failures/failure-envelope-v1.json"): "20d4d01945448d890cac9a6761251fd304ef3fc2e095200396300bf83cb3780b",
}
NATIVE = {
    "name": "durable-workflow/server",
    "version": "3.77.1",
    "sha256": "a0e0a16f07e90571d69612c1c95263dcded04e0beee32802dc919485889fe418",
}
CASES = (
    "cancellation_latency",
    "fenced_worker_release",
    "shutdown_deregistration",
    "shutdown_expiry",
    "sigterm_drain",
    "stale_report",
    "terminal_report",
)
# A worker that negotiates provisional activity delivery runs these two cells
# in place of shutdown_deregistration and shutdown_expiry.
PROVISIONAL_CASES = ("shutdown_provisional_delivery", "shutdown_provisional_expiry")
CASE_ARGUMENTS = {case: ("--case", case) for case in (*CASES, *PROVISIONAL_CASES)}
VERSION = re.compile(
    r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
PSEUDO_VERSION = re.compile(r"[-.]\d{14}-[0-9a-f]{12}$")
GO_SUM = re.compile(r"h1:[A-Za-z0-9+/]{43}=")
HOST_PATH = re.compile(
    r"(?<![\w:/])/(?:home|Users|tmp|root|private/(?:tmp|var)|var/(?:tmp|folders|lib/jenkins)|"
    r"workspace|workspaces|mnt|runner)/|(?<!\w)[a-z]:[\\/]|file://",
    re.IGNORECASE,
)


def check_version(mode, version):
    if not VERSION.fullmatch(version):
        raise ValueError("expected an exact Go module version")
    is_pseudo = PSEUDO_VERSION.search(version) is not None
    if mode == "published" and is_pseudo:
        raise ValueError("a Go pseudo-version can only be used for source preflight")
    if mode == "source-preflight" and not is_pseudo:
        raise ValueError("source preflight requires an exact Go pseudo-version")


def download_module(version):
    if not VERSION.fullmatch(version):
        raise ValueError("expected an exact Go module version")
    with tempfile.TemporaryDirectory(prefix="sdk-go-lifecycle-") as workspace:
        root = Path(workspace)
        cache = root / "modules"
        (root / "go.mod").write_text(f"module lifecycle.invalid\n\ngo 1.26\n\nrequire {MODULE} {version}\n")
        env = {
            **os.environ,
            "GOENV": "off",
            "GOFLAGS": "",
            "GOINSECURE": "",
            "GOMODCACHE": str(cache),
            "GONOPROXY": "",
            "GONOSUMDB": "",
            "GOPRIVATE": "",
            "GOPROXY": "https://proxy.golang.org",
            "GOSUMDB": "sum.golang.org",
            "GOTOOLCHAIN": "local",
            "GOWORK": "off",
        }
        result = subprocess.run(
            ["go", "mod", "download", "-json"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=90,
        )
        if result.returncode:
            raise ValueError(f"the public Go proxy or checksum database could not verify {version}")
        identity = json.loads(result.stdout)
        if identity.get("Path") != MODULE or identity.get("Version") != version or identity.get("Error"):
            raise ValueError("Go downloaded a different module identity")
        checksum = identity.get("Sum", "")
        if not GO_SUM.fullmatch(checksum):
            raise ValueError("Go did not provide an authenticated module sum")
        archives = list((cache / "cache" / "download" / MODULE / "@v").glob("*.zip"))
        if len(archives) != 1 or archives[0].is_symlink() or str(archives[0]) != identity.get("Zip"):
            raise ValueError("Go did not download the expected ZIP into the isolated module cache")
        with archives[0].open("rb") as content:
            return checksum, hashlib.file_digest(content, "sha256").hexdigest()


def pinned_corpus(corpus):
    root = corpus.resolve(strict=True)
    git = ["git", "--no-replace-objects"]
    head = subprocess.check_output([*git, "rev-parse", "HEAD"], cwd=root, text=True, timeout=10).strip()
    if head != CONTRACT_COMMIT:
        raise ValueError(f"lifecycle corpus must be checked out at {CONTRACT_COMMIT}")
    diff = subprocess.run(
        [*git, "diff", "--quiet", "--no-ext-diff", "--no-textconv", "HEAD", "--", *map(str, CONTRACT_FILES)],
        cwd=root,
        timeout=10,
    )
    if diff.returncode:
        raise ValueError("the pinned lifecycle verifier or its fixture data has local changes")
    files = {}
    for source, digest in CONTRACT_FILES.items():
        contents = subprocess.check_output([*git, "show", f"{CONTRACT_COMMIT}:{source}"], cwd=root, timeout=10)
        if hashlib.sha256(contents).hexdigest() != digest:
            raise ValueError(f"the pinned lifecycle contract digest does not match for {source}")
        files[source] = contents
    return files


def contains_host_path(value):
    if isinstance(value, str):
        return HOST_PATH.search(value) is not None
    if isinstance(value, dict):
        return any(contains_host_path(key) or contains_host_path(item) for key, item in value.items())
    if isinstance(value, list):
        return any(map(contains_host_path, value))
    return False


def check_receipt(corpus, receipt, sdk, module_version, checksum, cases):
    document = json.loads(receipt)
    if contains_host_path(document):
        raise ValueError("receipt includes a private host path")
    if document["sdk"] != sdk:
        raise ValueError("receipt SDK identity differs from the verified Go module")
    if document["runtime"] != NATIVE:
        raise ValueError("receipt does not name the pinned published Native artifact")
    build = document.get("sdk_build")
    expected_build = {"path": MODULE, "version": module_version, "sum": checksum}
    if not isinstance(build, dict) or build.get("replace") is not None or any(
        build.get(field) != value for field, value in expected_build.items()
    ):
        raise ValueError("scenario SDK build information differs from the verified Go module")

    files = pinned_corpus(corpus)
    with tempfile.TemporaryDirectory(prefix="sdk-go-lifecycle-receipt-") as workspace:
        root = Path(workspace)
        for relative, contents in files.items():
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(contents)
        (root / "receipt.json").write_bytes(receipt)
        arguments = [argument for case in cases for argument in CASE_ARGUMENTS[case]]
        if not cases and any(case in document["cases"] for case in PROVISIONAL_CASES):
            arguments = ["--provisional-matrix"]
        subprocess.run(
            [sys.executable, "-I", str(VERIFIER), "receipt.json", *arguments],
            cwd=root,
            stdout=sys.stderr,
            check=True,
            timeout=20,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("published", "source-preflight"))
    parser.add_argument("version")
    parser.add_argument("--corpus", type=Path)
    parser.add_argument("--receipt", type=argparse.FileType("rb"))
    parser.add_argument("--case", action="append", choices=sorted(CASE_ARGUMENTS), default=[])
    args = parser.parse_args()
    if (args.corpus is None) != (args.receipt is None):
        parser.error("--corpus and --receipt must be supplied together")
    if args.case and (args.mode != "source-preflight" or args.receipt is None):
        parser.error("--case requires a source preflight receipt")
    try:
        check_version(args.mode, args.version)
        checksum, digest = download_module(args.version)
        version = args.version if args.mode == "published" else f"source-{args.version}"
        sdk = {"name": MODULE, "version": version, "sha256": digest}
        if args.receipt is not None:
            with args.receipt as receipt:
                check_receipt(args.corpus, receipt.read(), sdk, args.version, checksum, args.case)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps({"mode": args.mode, "module_version": args.version, "go_sum": checksum, "sdk": sdk}))


if __name__ == "__main__":
    main()
