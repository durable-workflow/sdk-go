import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from release import read_receipt


class ReleaseReceiptTest(unittest.TestCase):
    def write_archive(self, *, omit=None, offline_result="passed", schema_version=1, unknown_callbacks=0):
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
        if schema_version >= 3:
            receipt["families"] += ["version-marker", "saga-compensation"]
            receipt["extended_server_image"] = "ghcr.io/durable-workflow/server@sha256:" + "b" * 64
        if schema_version >= 4:
            receipt["families"].append("continue-as-new")
        if schema_version >= 5:
            future_families = ["activity-future-join"]
            if schema_version >= 6:
                future_families += ["activity-future-retry", "activity-future-failure"]
            receipt["families"] += future_families + [f"{family}-untracked" for family in future_families]
            receipt["futures_server_image"] = "ghcr.io/durable-workflow/server@sha256:" + "c" * 64
        if schema_version >= 7:
            receipt["families"] += ["select-activity", "select-timer", "select-activity-untracked", "select-timer-untracked"]
        if schema_version >= 8:
            receipt["families"] += ["parallel-condition", "parallel-condition-untracked"]
        if schema_version >= 9:
            receipt["families"] += ["parallel-timer", "parallel-timer-untracked"]
        if schema_version >= 10:
            receipt["families"].append("staged-patch-legacy")
        if schema_version >= 11:
            receipt["families"].append("deprecated-patch")
        entries = {"receipt.json": json.dumps(receipt).encode()}
        for family in receipt["families"]:
            for direction in ("predecessor", "candidate", "upgrade", "rollback"):
                for suffix in ("checkpoint.json", "history.json", "result.json"):
                    entries[f"cases/{family}/{direction}.{suffix}"] = b"{}\n"
                if family == "continue-as-new":
                    for suffix in ("original.json", "prefix.json"):
                        entries[f"cases/{family}/{direction}.{suffix}"] = b"{}\n"
                if family == "staged-patch-legacy":
                    for suffix in ("prefix.json", "activated.history.json"):
                        entries[f"cases/{family}/{direction}.{suffix}"] = b"{}\n"
                if schema_version >= 11 and family in ("version-marker", "deprecated-patch"):
                    entries[f"cases/{family}/{direction}.prefix.json"] = b"[]\n"
                if family.startswith(("activity-future-", "select-", "parallel-condition", "parallel-timer")):
                    entries[f"cases/{family}/{direction}.prefix.json"] = b"[]\n"
        for name in ("upgrade.live-report.json", "rollback.live-report.json", "offline-reports.jsonl"):
            entries[f"cases/reordered-activity-results/{name}"] = b"{}\n"
        if schema_version >= 2:
            states = {"ordinary": [], "known": [1, 2], "unknown": [1]}
            receipt.update(schema_version=schema_version, behavior_flags={
                "states": list(states), "corpus_revision": "a" * 40,
                "server_image": "ghcr.io/durable-workflow/server@sha256:" + "b" * 64,
                "live_restart": "passed", "offline_replay": "passed", "unknown_flag_release": "passed",
            })
            entries["receipt.json"] = json.dumps(receipt).encode()
            for state, delays in states.items():
                unknown = state == "unknown"
                claim = {"task_id": "task", "run_id": "run", "workflow_task_attempt": 1,
                         "workflow_task_turn": {"turn_sequence": 2}}
                live = {
                    "outcome": "matched", "callbacks": 0 if unknown else 1, "timer_delays": delays,
                    "checkpoint_sha256": "c" * 64, "history_sha256": "d" * 64, "claims": [claim],
                }
                if unknown:
                    live["release"] = {**claim, "reason": "unsupported_sdk_behavior_flag",
                                       "outcome": "released", "recorded": True}
                    live["recovery"] = {"task_id": "task", "turn": 2, "attempt": 2}
                cold = {"outcome": "unsupported" if unknown else "matched",
                        "callbacks": unknown_callbacks if unknown else 1}
                for role in ("predecessor", "candidate"):
                    for name, data in (("live", live), ("offline", cold)):
                        entries[f"cases/behavior-flags/{role}/{state}.{name}.json"] = json.dumps(data).encode()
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

    def test_complete_flag_archive_passes(self):
        self.assertEqual(read_receipt(self.write_archive(schema_version=2))["schema_version"], 2)

    def test_flag_archive_requires_both_readers(self):
        path = self.write_archive(schema_version=2, omit="cases/behavior-flags/predecessor/unknown.live.json")
        with self.assertRaisesRegex(ValueError, "missing behavior flag evidence"):
            read_receipt(path)

    def test_flag_archive_requires_zero_callbacks_for_unknown_flags(self):
        path = self.write_archive(schema_version=2, unknown_callbacks=1)
        with self.assertRaisesRegex(ValueError, "unexpected offline behavior flag result"):
            read_receipt(path)

    def test_missing_rollback_history_refuses_passing_receipt(self):
        path = self.write_archive(omit="cases/update-wait/rollback.history.json")
        with self.assertRaisesRegex(ValueError, "missing required case evidence"):
            read_receipt(path)

    def test_six_family_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=3))
        self.assertEqual(receipt["families"][-2:], ["version-marker", "saga-compensation"])

    def test_six_family_archive_requires_marker_and_compensation_evidence(self):
        for family in ("version-marker", "saga-compensation"):
            with self.subTest(family=family):
                path = self.write_archive(schema_version=3, omit=f"cases/{family}/rollback.history.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_continuation_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=4))
        self.assertEqual(receipt["families"][-1], "continue-as-new")

    def test_continuation_archive_requires_original_and_writer_prefix(self):
        for kind in ("original", "prefix"):
            with self.subTest(kind=kind):
                path = self.write_archive(schema_version=4, omit=f"cases/continue-as-new/rollback.{kind}.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_activity_future_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=5))
        self.assertEqual(receipt["families"][-2:], ["activity-future-join", "activity-future-join-untracked"])

    def test_activity_future_archive_requires_prefix_for_both_tracking_modes(self):
        for family in ("activity-future-join", "activity-future-join-untracked"):
            with self.subTest(family=family):
                path = self.write_archive(schema_version=5, omit=f"cases/{family}/rollback.prefix.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_activity_outcome_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=6))
        self.assertEqual(len(receipt["families"]), 13)
        self.assertIn("activity-future-retry", receipt["families"])
        self.assertIn("activity-future-failure-untracked", receipt["families"])

    def test_activity_outcome_archive_requires_retry_and_failure_prefixes(self):
        for outcome in ("retry", "failure"):
            for suffix in ("", "-untracked"):
                family = f"activity-future-{outcome}{suffix}"
                with self.subTest(family=family):
                    path = self.write_archive(schema_version=6, omit=f"cases/{family}/upgrade.prefix.json")
                    with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                        read_receipt(path)

    def test_selection_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=7))
        self.assertEqual(len(receipt["families"]), 17)
        self.assertEqual(receipt["families"][-4:],
                         ["select-activity", "select-timer", "select-activity-untracked", "select-timer-untracked"])

    def test_selection_archive_requires_each_winner_prefix(self):
        for winner in ("activity", "timer"):
            for suffix in ("", "-untracked"):
                family = f"select-{winner}{suffix}"
                with self.subTest(family=family):
                    path = self.write_archive(schema_version=7, omit=f"cases/{family}/rollback.prefix.json")
                    with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                        read_receipt(path)

    def test_parallel_condition_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=8))
        self.assertEqual(len(receipt["families"]), 19)
        self.assertEqual(receipt["families"][-2:], ["parallel-condition", "parallel-condition-untracked"])

    def test_parallel_condition_archive_requires_both_prefixes(self):
        for family in ("parallel-condition", "parallel-condition-untracked"):
            with self.subTest(family=family):
                path = self.write_archive(schema_version=8, omit=f"cases/{family}/upgrade.prefix.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_parallel_timer_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=9))
        self.assertEqual(len(receipt["families"]), 21)
        self.assertEqual(receipt["families"][-2:], ["parallel-timer", "parallel-timer-untracked"])

    def test_parallel_timer_archive_requires_both_prefixes(self):
        for family in ("parallel-timer", "parallel-timer-untracked"):
            with self.subTest(family=family):
                path = self.write_archive(schema_version=9, omit=f"cases/{family}/upgrade.prefix.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_staged_patch_archive_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=10))
        self.assertEqual(len(receipt["families"]), 22)
        self.assertEqual(receipt["families"][-1], "staged-patch-legacy")

    def test_staged_patch_archive_requires_inactive_prefix_and_activated_control(self):
        for suffix in ("prefix", "activated.history"):
            with self.subTest(suffix=suffix):
                path = self.write_archive(schema_version=10, omit=f"cases/staged-patch-legacy/rollback.{suffix}.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_deprecated_patch_archive_requires_both_writer_prefixes(self):
        receipt = read_receipt(self.write_archive(schema_version=11))
        self.assertEqual(len(receipt["families"]), 23)
        self.assertEqual(receipt["families"][-1], "deprecated-patch")
        for family in ("version-marker", "deprecated-patch"):
            with self.subTest(family=family):
                path = self.write_archive(schema_version=11, omit=f"cases/{family}/rollback.prefix.json")
                with self.assertRaisesRegex(ValueError, "missing required case evidence"):
                    read_receipt(path)

    def test_divergent_replay_refuses_complete_archive(self):
        path = self.write_archive(offline_result="failed")
        with self.assertRaisesRegex(ValueError, "does not show every required result"):
            read_receipt(path)


if __name__ == "__main__":
    unittest.main()
