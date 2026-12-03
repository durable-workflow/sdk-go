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

MODULE = "github.com/durable-workflow/sdk-go"
CONTRACT_COMMIT = "fe82fd46f1c8b10652d28a1e067d2f2a67995631"
VERIFIER = Path("conformance/lifecycle/check_receipts.py")
CONTRACT_FILES = (
    VERIFIER,
    VERIFIER.with_name("worker-lifecycle-v1.json"),
    Path("conformance/failures/failure-envelope-v1.json"),
)
VERSION = re.compile(
    r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
PSEUDO_VERSION = re.compile(r"[-.]\d{14}-[0-9a-f]{12}$")
GO_SUM = re.compile(r"h1:[A-Za-z0-9+/]{43}=")


def check_version(mode, version):
    if not VERSION.fullmatch(version):
        raise ValueError("expected an exact Go module version")
    is_pseudo = PSEUDO_VERSION.search(version) is not None
    if mode == "published" and is_pseudo:
        raise ValueError("a Go pseudo-version can only be used for source preflight")
    if mode == "source-preflight" and not is_pseudo:
        raise ValueError("source preflight requires an exact Go pseudo-version")


def download_module(version):
    with tempfile.TemporaryDirectory(prefix="sdk-go-lifecycle-") as workspace:
        cache = Path(workspace) / "modules"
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
            ["go", "mod", "download", "-json", f"{MODULE}@{version}"],
            cwd=workspace,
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
        archive = Path(identity["Zip"]).resolve(strict=True)
        if not archive.is_relative_to(cache):
            raise ValueError("Go did not download the ZIP into the isolated module cache")
        with archive.open("rb") as content:
            return checksum, hashlib.file_digest(content, "sha256").hexdigest()


def check_corpus(corpus):
    git = ["git", "-C", str(corpus)]
    head = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True, timeout=10).strip()
    if head != CONTRACT_COMMIT:
        raise ValueError(f"lifecycle corpus must be checked out at {CONTRACT_COMMIT}")
    for source in CONTRACT_FILES:
        expected = subprocess.check_output([*git, "show", f"{CONTRACT_COMMIT}:{source}"], timeout=10)
        if (corpus / source).read_bytes() != expected:
            raise ValueError("the pinned lifecycle verifier or its fixture data has local changes")


def check_receipt(corpus, receipt, sdk, cases):
    if json.loads(receipt.read_text())["sdk"] != sdk:
        raise ValueError("receipt SDK identity differs from the verified Go module")
    check_corpus(corpus)
    arguments = [part for case in cases for part in ("--case", case)]
    subprocess.run(
        [sys.executable, "-I", str(corpus / VERIFIER), str(receipt), *arguments],
        stdout=sys.stderr,
        check=True,
        timeout=20,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("published", "source-preflight"))
    parser.add_argument("version")
    parser.add_argument("--corpus", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--case", action="append", default=[], help="validate a focused source preflight")
    args = parser.parse_args()
    if bool(args.corpus) != bool(args.receipt):
        parser.error("--corpus and --receipt must be provided together")
    if args.case and (args.mode != "source-preflight" or args.receipt is None):
        parser.error("--case requires a source-preflight receipt")

    try:
        check_version(args.mode, args.version)
        checksum, digest = download_module(args.version)
        version = args.version if args.mode == "published" else f"source-{args.version}"
        sdk = {"name": MODULE, "version": version, "sha256": digest}
        if args.receipt is not None:
            check_receipt(args.corpus, args.receipt, sdk, args.case)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps({"mode": args.mode, "module_version": args.version, "go_sum": checksum, "sdk": sdk}))


if __name__ == "__main__":
    main()
