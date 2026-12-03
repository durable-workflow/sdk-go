import base64
import hashlib
import json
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


class LifecycleVerifierTests(unittest.TestCase):
    def test_source_and_published_versions_are_distinct(self):
        verify.check_version("published", TAG)
        verify.check_version("source-preflight", SOURCE)
        for mode, version in (
            ("published", SOURCE),
            ("source-preflight", TAG),
            ("published", "latest"),
            ("published", "main"),
        ):
            with self.subTest(mode=mode, version=version), self.assertRaises(ValueError):
                verify.check_version(mode, version)

    def test_download_pins_public_registry_and_measures_the_archive(self):
        def download(command, *, env, cwd, **_):
            self.assertEqual(command[-1], f"{verify.MODULE}@{TAG}")
            self.assertEqual(env["GOPROXY"], "https://proxy.golang.org")
            self.assertEqual(env["GOSUMDB"], "sum.golang.org")
            self.assertEqual(env["GONOSUMDB"], "")
            self.assertEqual(env["GOPRIVATE"], "")
            self.assertEqual(env["GOENV"], "off")
            cache = Path(env["GOMODCACHE"])
            self.assertEqual(cache.parent, Path(cwd))
            cache.mkdir()
            archive = cache / "module.zip"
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

    def test_corpus_refuses_a_different_revision(self):
        with patch.object(
            verify.subprocess, "check_output", return_value="0" * 40,
        ), self.assertRaises(ValueError):
            verify.check_corpus(Path("/fixture"))

    def test_corpus_refuses_a_changed_verifier(self):
        with TemporaryDirectory() as directory:
            corpus = Path(directory)
            verifier = corpus / verify.VERIFIER
            verifier.parent.mkdir(parents=True)
            verifier.write_bytes(b"locally changed")
            with patch.object(
                verify.subprocess, "check_output", side_effect=[verify.CONTRACT_COMMIT, b"tracked"],
            ), self.assertRaises(ValueError):
                verify.check_corpus(corpus)

    def test_source_receipt_invokes_the_pinned_verifier_with_its_selected_case(self):
        with TemporaryDirectory() as directory:
            corpus = Path(directory)
            receipt = corpus / "receipt.json"
            sdk = {"name": verify.MODULE, "version": f"source-{SOURCE}", "sha256": "0" * 64}
            receipt.write_text(json.dumps({"sdk": sdk}))
            with patch.object(verify, "check_corpus") as check_corpus, patch.object(
                verify.subprocess, "run",
            ) as run:
                verify.check_receipt(corpus, receipt, sdk, ["sigterm_drain"])
            check_corpus.assert_called_once_with(corpus)
            self.assertEqual(run.call_args.args[0][1:], [
                "-I", str(corpus / verify.VERIFIER), str(receipt), "--case", "sigterm_drain",
            ])

    def test_receipt_refuses_another_sdk_identity_before_running_the_verifier(self):
        with TemporaryDirectory() as directory:
            receipt = Path(directory) / "receipt.json"
            sdk = {"name": verify.MODULE, "version": TAG, "sha256": "0" * 64}
            receipt.write_text(json.dumps({"sdk": sdk | {"version": f"source-{SOURCE}"}}))
            with patch.object(verify, "check_corpus") as check_corpus, self.assertRaises(ValueError):
                verify.check_receipt(Path(directory), receipt, sdk, [])
            check_corpus.assert_not_called()


if __name__ == "__main__":
    unittest.main()
