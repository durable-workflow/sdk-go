import json
from pathlib import Path
import tempfile
import unittest

import corpus_set

PAYLOAD = {"codec": "avro", "blob": "wwHioz3/VYAiNwA="}


def event(position, kind, task=None, **payload):
    if task:
        payload["task"] = {"id": task, "type": "workflow"}
    return {"sequence": position, "type": kind, "payload": payload}


def single_activity():
    return {"history_complete": True, "history_events": [
        event(1, "StartAccepted"),
        event(2, "WorkflowStarted"),
        event(3, "ActivityScheduled", "t1", sequence=1, activity_type="greet",
              activity={"arguments": PAYLOAD, "queue": "q", "local_activity": False, "status": "pending"}),
        event(4, "ActivityStarted"),
        event(5, "ActivityCompleted"),
        event(6, "WorkflowCompleted", "t2", output=PAYLOAD),
    ]}


class DecisionRecordTest(unittest.TestCase):
    def test_groups_authored_commands_by_workflow_task(self):
        record = corpus_set.decision_record(single_activity(), 5)
        self.assertEqual(record, {
            "checkpoint_history_sequence": 5,
            "decisions": [
                {"index": 1, "history_sequence": 2, "commands": [{
                    "sequence": 1, "command_type": "schedule_activity",
                    "authored": {"activity_type": "greet", "arguments": PAYLOAD,
                                 "options": {"queue": "q", "local_activity": False}},
                }]},
                {"index": 2, "history_sequence": 5, "commands": [{
                    "sequence": None, "command_type": "complete_workflow", "authored": {"result": PAYLOAD},
                }]},
            ],
            "terminal": {"status": "completed", "result": PAYLOAD},
        })

    def test_refuses_a_checkpoint_outside_the_decisions(self):
        for checkpoint in (2, 6):
            with self.subTest(checkpoint=checkpoint), self.assertRaisesRegex(ValueError, "checkpoint"):
                corpus_set.decision_record(single_activity(), checkpoint)

    def test_child_arguments_come_from_the_child_export(self):
        export = {"history_complete": True, "history_events": [
            event(2, "WorkflowStarted"),
            event(3, "ChildWorkflowScheduled", "t1", sequence=1, child_workflow_type="child",
                  child_workflow_run_id="run", parent_close_policy="abandon"),
            event(5, "ChildRunFailed"),
            event(6, "WorkflowCompleted", "t2", output=PAYLOAD),
        ]}
        child = {"workflow": {"run_id": "run", "queue": "q"},
                 "payloads": {"codec": "avro", "arguments": {"available": True, "data": PAYLOAD["blob"]}}}
        command = corpus_set.decision_record(export, 5, child)["decisions"][0]["commands"][0]
        self.assertEqual(command["authored"], {"workflow_type": "child", "arguments": PAYLOAD,
                                               "options": {"queue": "q", "parent_close_policy": "abandon"}})
        with self.assertRaisesRegex(ValueError, "child export"):
            corpus_set.decision_record(export, 5, {**child, "workflow": {"run_id": "other", "queue": "q"}})


class ChainTest(unittest.TestCase):
    def test_retained_sets_are_required_from_the_rebaseline(self):
        self.assertFalse(corpus_set.retained_predecessor_required("v0.35.0"))
        self.assertTrue(corpus_set.retained_predecessor_required("v1.0.0"))
        self.assertTrue(corpus_set.retained_predecessor_required("v1.2.3"))

    def test_only_the_rebaseline_version_may_omit_its_predecessor(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            (output / ".corpus").mkdir()
            (output / ".corpus" / "policy.json").write_text(json.dumps({"families": [], "golden_family": {}}))
            (output / ".corpus" / "predecessor.json").write_text(json.dumps({"retained": False}))
            for tag in ("v0.35.0", "v1.0.1"):
                (output / tag).mkdir()
                (output / tag / "identity.json").write_text(json.dumps({
                    "path": corpus_set.MODULE, "version": tag, "source_revision": "a" * 40,
                    "module_zip_sha256": "b" * 64}))
            control = output / "cases" / corpus_set.REORDER_FAMILY / "rollback.reordered.json"
            control.parent.mkdir(parents=True)
            control.write_text("{}")
            report = output / "report.json"
            report.write_text("{}")
            with self.assertRaisesRegex(ValueError, "needs the retained v0.35.0 set"):
                corpus_set.build(output, "v0.35.0", "v1.0.1", "3.46.0", "sha256:" + "c" * 64, report)

    def test_both_readers_must_refuse_the_retained_control(self):
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary)
            expected = {"type": "workflow_history_shape_mismatch", "history_sequence": 6,
                        "recorded": "schedule_activity", "replayed": "start_timer"}
            (destination / "predecessor").mkdir()
            (destination / "predecessor" / "manifest.json").write_text(json.dumps(
                {"controls": {corpus_set.REORDER: {"expected": expected}}}))
            reports = destination / "reports.jsonl"
            reports.write_text(json.dumps(expected) + "\n" + json.dumps(expected) + "\n")
            corpus_set.check_control(destination, reports)
            reports.write_text(json.dumps(expected) + "\n")
            with self.assertRaisesRegex(ValueError, "did not refuse"):
                corpus_set.check_control(destination, reports)


if __name__ == "__main__":
    unittest.main()
