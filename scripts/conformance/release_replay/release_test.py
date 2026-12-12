import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import sys
import unittest
from unittest import mock

import release
from release import read_receipt


class ReleaseReceiptTest(unittest.TestCase):
    def write_archive(self, *, omit=None, offline_result="passed", schema_version=1, unknown_callbacks=0,
                      with_set=False, retained=False, set_version="v1.0.0", extra=()):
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
        if schema_version >= 12:
            image = "ghcr.io/durable-workflow/server@sha256:" + "b" * 64
            receipt.update(server_image=image, extended_server_image=image, server_version="3.46.0",
                           predecessor={"version": "v0.35.0"},
                           candidate={"path": release.MODULE, "version": set_version, "source_revision": "e" * 40,
                                      "module_zip_sha256": "f" * 64})
            predecessor_set = {"predecessor": "v0.35.0", "retained": retained}
            if retained:
                predecessor_set["manifest_sha256"] = "1" * 64
                entries["cases/reordered-activity-results/retained-reports.jsonl"] = b"{}\n"
            receipt["corpus"] = {"revision": "a" * 40, "predecessor_set": predecessor_set}
            if with_set:
                manifest = json.dumps({
                    "sdk": "go", "cases": {case: {} for case in release.SET_CASES},
                    "artifact": {"registry": "go-module-proxy", "package": release.MODULE,
                                 "version": "v1.0.0", "artifact_sha256": "f" * 64},
                    "source_revision": "e" * 40, "predecessor": {"version": "v0.35.0"} if retained else None,
                    "runtime": {"kind": "native", "backend": "sqlite", "version": "3.46.0",
                                "image_index": "sha256:" + "b" * 64},
                }).encode()
                for name in release.SET_FILES:
                    entries[name] = b"{}\n"
                entries["set/manifest.json"] = manifest
                receipt["corpus"]["set_manifest_sha256"] = hashlib.sha256(manifest).hexdigest()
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
        entries.update(dict.fromkeys(extra, b"{}\n"))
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

    def test_corpus_archive_without_a_set_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=12))
        self.assertFalse(receipt["corpus"]["predecessor_set"]["retained"])

    def test_corpus_archive_with_a_rebaseline_set_passes(self):
        receipt = read_receipt(self.write_archive(schema_version=12, with_set=True))
        self.assertIn("set_manifest_sha256", receipt["corpus"])

    def test_corpus_archive_with_a_retained_predecessor_passes(self):
        read_receipt(self.write_archive(schema_version=12, with_set=True, retained=True))

    def test_corpus_archive_requires_the_retained_check(self):
        path = self.write_archive(schema_version=12, retained=True,
                                  omit="cases/reordered-activity-results/retained-reports.jsonl")
        with self.assertRaisesRegex(ValueError, "retained predecessor check"):
            read_receipt(path)

    def test_corpus_set_requires_every_case(self):
        path = self.write_archive(schema_version=12, with_set=True, omit="set/saga-compensation.json")
        with self.assertRaisesRegex(ValueError, "incomplete or unrecorded corpus set"):
            read_receipt(path)

    def test_corpus_set_must_describe_the_candidate(self):
        path = self.write_archive(schema_version=12, with_set=True, set_version="v1.0.1")
        with self.assertRaisesRegex(ValueError, "does not describe the replayed candidate"):
            read_receipt(path)

    def test_earlier_receipts_refuse_a_set(self):
        path = self.write_archive(schema_version=11, extra=["set/manifest.json"])
        with self.assertRaisesRegex(ValueError, "requires receipt version 12"):
            read_receipt(path)

    def test_divergent_replay_refuses_complete_archive(self):
        path = self.write_archive(offline_result="failed")
        with self.assertRaisesRegex(ValueError, "does not show every required result"):
            read_receipt(path)


COMMIT = "a" * 40
PRIOR = "b" * 40


class ReleaseTagGateTest(unittest.TestCase):
    """--create-tag and --check-tag tag only a commit with a passing source replay."""

    def run_release(self, *argv, runs=(), verify=None):
        calls = {"created": []}

        def api(endpoint, *options):
            if endpoint.startswith("releases"):
                return [[{"tag_name": "v0.33.1", "draft": False, "published_at": "2026-12-11T00:00:00Z"},
                         {"tag_name": "v0.34.0-rc.1", "draft": False, "published_at": "2026-12-11T01:00:00Z"}]]
            if endpoint == "branches/main":
                return {"protected": True, "commit": {"sha": COMMIT}}
            if endpoint.startswith("actions/workflows/") and "/runs?" in endpoint:
                self.assertIn(f"head_sha={COMMIT}", endpoint)
                return {"workflow_runs": [{"id": run, "head_sha": COMMIT} for run in runs]}
            if endpoint.startswith("actions/workflows/"):
                return {"id": 7}
            raise AssertionError(f"unexpected API call {endpoint}")

        def tag_commit(tag):
            return {"v0.33.1": PRIOR, "v0.34.0": COMMIT, "v0.34.0-rc.1": COMMIT, "v1.0.0-rc.1": COMMIT}[tag]

        def verify_source(run_id, workflow_id, commit, predecessor, prior_commit, path):
            self.assertEqual((workflow_id, commit, predecessor, prior_commit), (7, COMMIT, "v0.33.1", PRIOR))
            if verify and not verify(run_id):
                raise ValueError(f"run {run_id} failed")
            return {"id": run_id}, {"predecessor": {"version": "v0.33.1"}}, "sha256:" + "c" * 64

        with mock.patch.object(release, "api", api), mock.patch.object(release, "tag_commit", tag_commit), \
                mock.patch.object(release, "is_ancestor", lambda older, newer: True), \
                mock.patch.object(release, "verify_source", verify_source), \
                mock.patch.object(release, "create_tag", lambda tag, commit: calls["created"].append((tag, commit))), \
                mock.patch.object(sys, "argv", ["release.py", *argv]), \
                mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
            release.main()
        return calls, stdout.getvalue()

    def test_create_tag_tags_the_verified_commit(self):
        calls, output = self.run_release("v0.34.0", "--source-run", "41", "--create-tag")
        self.assertEqual(calls["created"], [("v0.34.0", COMMIT)])
        self.assertTrue(json.loads(output)["tagged"])

    def test_create_tag_refuses_a_failed_source_replay(self):
        with self.assertRaisesRegex(ValueError, "run 41 failed"):
            self.run_release("v0.34.0", "--source-run", "41", "--create-tag", verify=lambda run: False)

    def test_read_only_check_does_not_tag(self):
        calls, _ = self.run_release("v0.34.0", "--source-run", "41")
        self.assertEqual(calls["created"], [])

    def test_check_tag_accepts_any_passing_source_run(self):
        _, output = self.run_release("v0.34.0", "--check-tag", runs=(52, 51), verify=lambda run: run == 51)
        self.assertEqual(json.loads(output)["source_run"], 51)

    def test_check_tag_refuses_a_commit_without_a_passing_replay(self):
        for runs in ((), (52,)):
            with self.subTest(runs=runs), self.assertRaisesRegex(ValueError, "no passing cross-release replay"):
                self.run_release("v0.34.0", "--check-tag", runs=runs, verify=lambda run: False)

    def test_release_candidate_replays_against_the_latest_final_release(self):
        for tag in ("v0.34.0-rc.1", "v0.34.0", "v1.0.0-rc.1"):
            with self.subTest(tag=tag):
                calls, output = self.run_release(tag, "--source-run", "41", "--create-tag")
                self.assertEqual(calls["created"], [(tag, COMMIT)])
                self.assertEqual(json.loads(output)["predecessor"], {"version": "v0.33.1"})

    def test_check_tag_accepts_a_release_candidate(self):
        _, output = self.run_release("v1.0.0-rc.1", "--check-tag", runs=(51,))
        self.assertEqual(json.loads(output)["source_run"], 51)

    def test_refuses_other_prerelease_suffixes(self):
        for tag in ("v1.0.0-rc.0", "v1.0.0-beta.1", "v1.0.0-rc1", "v1.0.0-rc.01"):
            with self.subTest(tag=tag), self.assertRaises(SystemExit), \
                    mock.patch("sys.stderr", new_callable=io.StringIO):
                self.run_release(tag, "--source-run", "41")

    def test_release_presentation(self):
        self.assertEqual(release.release_presentation("v0.35.0"),
                         ("Go SDK v0.35.0 preview", ["--prerelease", "--latest=false"]))
        self.assertEqual(release.release_presentation("v1.0.0-rc.1"),
                         ("Go SDK v1.0.0-rc.1 release candidate", ["--prerelease", "--latest=false"]))
        self.assertEqual(release.release_presentation("v1.0.0"), ("Go SDK v1.0.0", ["--latest"]))
        self.assertEqual(release.release_presentation("v1.2.3"), ("Go SDK v1.2.3", ["--latest"]))

    def test_tag_modes_refuse_conflicting_arguments(self):
        for argv in (("v0.34.0", "--check-tag", "--source-run", "41"),
                     ("v0.34.0", "--create-tag", "--source-run", "41", "--installed-run", "42"),
                     ("v0.34.0", "--create-tag")):
            with self.subTest(argv=argv), self.assertRaises(SystemExit), \
                    mock.patch("sys.stderr", new_callable=io.StringIO):
                self.run_release(*argv)


if __name__ == "__main__":
    unittest.main()
