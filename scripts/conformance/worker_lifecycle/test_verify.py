import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import verify


TAG = "v0.1.0-preview.1"
SOURCE = "v0.0.0-20261203075553-d697bfce4879"
SUM = "h1:" + base64.b64encode(bytes(32)).decode()
ZIP_BYTES = b"fixture module archive"
SDK = {"name": verify.MODULE, "version": f"source-{SOURCE}", "sha256": "0" * 64}
BUILD = {"path": verify.MODULE, "version": SOURCE, "sum": SUM}


def example():
    return {
        "schema": "durable-workflow.worker-lifecycle-receipts/v1",
        "sdk": dict(SDK),
        "sdk_build": dict(BUILD),
        "runtime": dict(verify.NATIVE),
        "cases": {
            "sigterm_drain": {
                "run_id": "synthetic-run",
                "activity_id": "synthetic-activity",
                "original_attempt": {"id": "first", "owner": "worker", "number": 1, "callbacks": 1},
                "terminal_outcomes": [{
                    "run_id": "synthetic-run",
                    "activity_id": "synthetic-activity",
                    "attempt_id": "first",
                    "kind": "completed",
                }],
                "exit_status": 0,
                "new_polls_after_drain_starts": 0,
                "timeline_ms": {
                    "callback_started": 10, "sigterm": 20, "drain_started": 21,
                    "outcome_recorded": 500, "exit": 505,
                },
            },
        },
    }


class LifecycleVerifierTests(unittest.TestCase):
    def test_source_and_published_versions_are_distinct(self):
        verify.check_version("published", TAG)
        verify.check_version("source-preflight", SOURCE)
        for mode, version in (
            ("published", SOURCE),
            ("source-preflight", TAG),
            ("published", "latest"),
            ("published", "main"),
            ("published", "v0.1.0\nreplace"),
        ):
            with self.subTest(mode=mode, version=version), self.assertRaises(ValueError):
                verify.check_version(mode, version)

    def test_download_pins_public_registry_and_measures_the_archive(self):
        def download(command, *, env, cwd, **_):
            self.assertEqual(command, ["go", "mod", "download", "-json"])
            self.assertIn(f"require {verify.MODULE} {TAG}", (cwd / "go.mod").read_text())
            self.assertEqual(env["GOPROXY"], "https://proxy.golang.org")
            self.assertEqual(env["GOSUMDB"], "sum.golang.org")
            self.assertEqual(env["GONOSUMDB"], "")
            self.assertEqual(env["GOPRIVATE"], "")
            self.assertEqual(env["GOENV"], "off")
            cache = Path(env["GOMODCACHE"])
            self.assertEqual(cache.parent, cwd)
            archive = cache / "cache" / "download" / verify.MODULE / "@v" / f"{TAG}.zip"
            archive.parent.mkdir(parents=True)
            archive.write_bytes(ZIP_BYTES)
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "Path": verify.MODULE, "Version": TAG, "Sum": SUM, "Zip": str(archive),
            }))

        with patch.object(verify.subprocess, "run", side_effect=download):
            self.assertEqual(verify.download_module(TAG), (SUM, hashlib.sha256(ZIP_BYTES).hexdigest()))

    def test_download_refuses_an_alias_or_missing_module_sum(self):
        valid = {"Path": verify.MODULE, "Version": TAG, "Sum": SUM}
        for change in ({"Path": "example.com/other"}, {"Version": SOURCE}, {"Sum": ""}):
            with self.subTest(change=change), patch.object(
                verify.subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 0, json.dumps(valid | change),
                ),
            ), self.assertRaises(ValueError):
                verify.download_module(TAG)

    def test_corpus_refuses_a_different_revision_or_changed_verifier(self):
        with TemporaryDirectory() as directory:
            for head in ("0" * 40, verify.CONTRACT_COMMIT):
                with self.subTest(head=head), patch.object(
                    verify.subprocess, "check_output", return_value=head,
                ), patch.object(
                    verify.subprocess, "run", return_value=subprocess.CompletedProcess([], 1),
                ), self.assertRaises(ValueError):
                    verify.pinned_corpus(Path(directory))

    def test_pinned_corpus_refuses_bytes_with_the_wrong_digest(self):
        with TemporaryDirectory() as directory:
            corpus = Path(directory)
            with patch.object(
                verify.subprocess, "check_output",
                side_effect=[verify.CONTRACT_COMMIT, b"wrong contract bytes"],
            ) as read, patch.object(
                verify.subprocess, "run", return_value=subprocess.CompletedProcess([], 0),
            ), self.assertRaisesRegex(ValueError, "pinned lifecycle contract digest"):
                verify.pinned_corpus(corpus)
            self.assertEqual(read.call_args.args[0][:2], ["git", "--no-replace-objects"])

    def test_receipt_refuses_unverified_sdk_runtime_and_build_identity(self):
        changes = (
            ("sdk", SDK | {"sha256": "1" * 64}),
            ("runtime", verify.NATIVE | {"version": "0.0.1"}),
            ("runtime", verify.NATIVE | {"name": "some other server"}),
            ("runtime", verify.NATIVE | {"sha256": "1" * 64}),
            ("sdk_build", BUILD | {"sum": "h1:wrong"}),
            ("sdk_build", BUILD | {"version": TAG}),
            ("sdk_build", BUILD | {"version": "(devel)", "sum": ""}),
            ("sdk_build", BUILD | {"sum": ""}),
            ("sdk_build", BUILD | {"replace": {}}),
            ("sdk_build", None),
        )
        corpus = Path("fixture")
        for key, value in changes:
            receipt = json.dumps(example() | {key: value}).encode()
            with self.subTest(key=key, value=value), patch.object(
                verify, "pinned_corpus",
            ) as pinned, self.assertRaises(ValueError):
                verify.check_receipt(corpus, receipt, SDK, SOURCE, SUM, ["sigterm_drain"])
            pinned.assert_not_called()

    def test_receipt_refuses_private_paths_in_any_observation(self):
        corpus = Path("fixture")
        synthetic_roots = ("home/lab1/work", "Users/test", "tmp", "root")
        posix_paths = tuple(f"/{root}/worker" for root in synthetic_roots)
        for path in (*posix_paths, r"C:\Program Files\worker", "file://observer/test"):
            document = example()
            document["cases"]["sigterm_drain"]["original_attempt"]["owner"] = path
            receipt = json.dumps(document).encode()
            with self.subTest(path=path), patch.object(
                verify, "pinned_corpus",
            ) as pinned, self.assertRaisesRegex(ValueError, "private host path"):
                verify.check_receipt(corpus, receipt, SDK, SOURCE, SUM, ["sigterm_drain"])
            pinned.assert_not_called()

    def test_unmodified_build_identity_reaches_the_pinned_verifier(self):
        receipt = json.dumps(example()).encode()

        def check(command, *, cwd, **_):
            self.assertEqual(command[1:], ["-I", str(verify.VERIFIER), "receipt.json", "--case", "sigterm_drain"])
            self.assertEqual((cwd / verify.VERIFIER).read_bytes(), b"tracked verifier")
            self.assertEqual((cwd / "receipt.json").read_bytes(), receipt)

        with patch.object(
            verify, "pinned_corpus", return_value={verify.VERIFIER: b"tracked verifier"},
        ) as pinned, patch.object(verify.subprocess, "run", side_effect=check) as run:
            verify.check_receipt(Path("/fixture"), receipt, SDK, SOURCE, SUM, ["sigterm_drain"])
            pinned.assert_called_once_with(Path("/fixture"))
        run.assert_called_once()

    def test_a_provisional_receipt_is_checked_as_the_provisional_matrix(self):
        document = example()
        document["cases"]["shutdown_provisional_delivery"] = {}
        receipt = json.dumps(document).encode()

        def check(command, **_):
            self.assertEqual(command[1:], ["-I", str(verify.VERIFIER), "receipt.json", "--provisional-matrix"])

        with patch.object(
            verify, "pinned_corpus", return_value={verify.VERIFIER: b"tracked verifier"},
        ), patch.object(verify.subprocess, "run", side_effect=check) as run:
            verify.check_receipt(Path("/fixture"), receipt, SDK, SOURCE, SUM, [])
        run.assert_called_once()

    @unittest.skipUnless(os.environ.get("DW_GO_LIFECYCLE_TEST_CORPUS"), "provide the exact shared checkout")
    def test_real_pinned_verifier_accepts_only_valid_observations(self):
        corpus = Path(os.environ["DW_GO_LIFECYCLE_TEST_CORPUS"])
        document = example()
        verify.check_receipt(corpus, json.dumps(document).encode(), SDK, SOURCE, SUM, ["sigterm_drain"])
        invalid = copy.deepcopy(document)
        invalid["cases"]["sigterm_drain"]["new_polls_after_drain_starts"] = 1
        invalid_receipt = json.dumps(invalid).encode()
        with self.assertRaises(subprocess.CalledProcessError):
            verify.check_receipt(corpus, invalid_receipt, SDK, SOURCE, SUM, ["sigterm_drain"])


if __name__ == "__main__":
    unittest.main()
