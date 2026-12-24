import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest import mock

import release

IMAGE = "ghcr.io/durable-workflow/server@sha256:" + "b" * 64


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)

    def archive(self, manifest=b"{}", **changes):
        receipt = {
            "schema_version": release.RECEIPT_SCHEMA, "result": "passed", "cases": ["scope"], "images": [IMAGE, IMAGE],
            "predecessor": {"version": "v1.0.0"}, "candidate": {"version": "v1.1.0", "source_revision": "c" * 40}, **changes,
        }
        path = self.directory / "replay.tar.gz"
        with tarfile.open(path, "w:gz") as archive:
            for name, content in (("receipt.json", json.dumps(receipt).encode()), ("set/manifest.json", manifest)):
                member = tarfile.TarInfo(name)
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
        return path

    def test_reads_a_passing_receipt(self):
        digest = hashlib.sha256(b"{}").hexdigest()
        self.assertEqual(release.read_receipt(self.archive(set_manifest_sha256=digest))["result"], "passed")

    def test_refuses_receipts_that_prove_nothing(self):
        for changes, message in (
            ({"result": "failed"}, "passing replay"), ({"cases": []}, "passing replay"), ({"schema_version": 12}, "passing replay"),
            ({"images": [IMAGE, "local:trial"]}, "isn't published"), ({"set_manifest_sha256": "0" * 64}, "recorded set"),
        ):
            with self.subTest(changes), self.assertRaisesRegex(ValueError, message):
                release.read_receipt(self.archive(**changes))

    def test_the_predecessor_is_the_latest_release_below_the_tag(self):
        tags = ["v1.9.0", "v1.10.0", "v2.0.0", "otel/v1.11.0", "v1.10.1"]
        pages = [[{"tag_name": tag, "draft": tag == "v1.10.1"} for tag in tags]]
        with mock.patch.object(release, "api", return_value=pages):
            self.assertEqual(release.predecessor_of("v1.11.0"), "v1.10.0")
            with self.assertRaisesRegex(ValueError, "no published release"):
                release.predecessor_of("v1.9.0")

    def run_api(self, archive, **changes):
        run = {"path": ".github/workflows/release-replay.yml", "event": "workflow_dispatch", "head_branch": "main",
               "head_repository": {"full_name": release.REPOSITORY}, "conclusion": "success", "head_sha": "c" * 40, **changes}
        artifact = {"id": 5, "name": release.ARTIFACT, "expired": False,
                    "digest": "sha256:" + hashlib.sha256(archive.read_bytes()).hexdigest()}
        return lambda endpoint, *options: {"artifacts": [artifact]} if "artifacts" in endpoint else run

    def verify(self, commit="c" * 40, archive_changes=None, **changes):
        archive = self.archive(**(archive_changes or {}))
        downloads = mock.patch.object(release.subprocess, "run",
                                      side_effect=lambda *_, stdout, **__: stdout.write(archive.read_bytes()))
        with mock.patch.object(release, "api", self.run_api(archive, **changes)), downloads:
            return release.verify_source(7, "v1.1.0", "v1.0.0", commit, self.directory)

    def test_accepts_the_replay_of_the_commit(self):
        self.assertEqual(self.verify()["candidate"]["version"], "v1.1.0")

    def test_refuses_other_runs(self):
        for changes in ({"conclusion": "failure"}, {"head_branch": "topic"}, {"event": "push"}, {"commit": "d" * 40},
                        {"archive_changes": {"predecessor": {"version": "v0.9.0"}}},
                        {"archive_changes": {"candidate": {"version": "v1.2.0", "source_revision": "c" * 40}}}):
            with self.subTest(changes), self.assertRaises(ValueError):
                self.verify(**changes)


if __name__ == "__main__":
    unittest.main()
