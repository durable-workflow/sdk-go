import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from release import read_receipt


class ReleaseReceiptTest(unittest.TestCase):
    def write_archive(self, *, omit=None, offline_result="passed"):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "replay.tar.gz"
        receipt = {
            "families": ["single-activity", "signal-wait", "condition-timeout", "update-wait"],
            "live_restart": "passed",
            "offline_replay": offline_result,
            "reordered_results_after_restart": "passed",
            "server_image": "ghcr.io/durable-workflow/server@sha256:" + "a" * 64,
        }
        entries = {"receipt.json": json.dumps(receipt).encode()}
        for family in receipt["families"]:
            for direction in ("predecessor", "candidate", "upgrade", "rollback"):
                for suffix in ("checkpoint.json", "history.json", "result.json"):
                    entries[f"cases/{family}/{direction}.{suffix}"] = b"{}\n"
        for name in ("upgrade.live-report.json", "rollback.live-report.json", "offline-reports.jsonl"):
            entries[f"cases/reordered-activity-results/{name}"] = b"{}\n"
        with tarfile.open(path, "w:gz") as archive:
            for name, content in entries.items():
                if name == omit:
                    continue
                member = tarfile.TarInfo(name)
                member.size = len(content)
                archive.addfile(member, io.BytesIO(content))
        return path

    def test_complete_archive_passes(self):
        self.assertEqual(read_receipt(self.write_archive())["offline_replay"], "passed")

    def test_missing_rollback_history_refuses_passing_receipt(self):
        path = self.write_archive(omit="cases/update-wait/rollback.history.json")
        with self.assertRaisesRegex(ValueError, "missing required case evidence"):
            read_receipt(path)

    def test_divergent_replay_refuses_complete_archive(self):
        path = self.write_archive(offline_result="failed")
        with self.assertRaisesRegex(ValueError, "does not show every required result"):
            read_receipt(path)


if __name__ == "__main__":
    unittest.main()
