# Go payload decode recovery

Runs the five cases of the shared
[payload decode-recovery fixture](https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
with the installed Go SDK this module requires and a published Native image:

```sh
scripts/conformance/decode_recovery/run.sh ghcr.io/durable-workflow/server:3.50.1 /tmp/decode-recovery
```

Each case writes one JSON report. A case passes when:

- the incompatible worker (or the tampered external object) produces two
  recoverable workflow-task faults on distinct tasks, with
  `consecutive_fault_count` 1 then 2 and Native's backoff between them;
- each fault records reason `payload_type_mismatch` and `failure.sequence`
  equal to the history position of the undecodable event;
- the run stays open and its committed history prefix is unchanged. For a
  signal, the two rows that the Server records when it hands out the task,
  `SignalApplied` and the step of the run's message cursor, belong to that
  prefix, and a third row fails the case;
- a compatible worker (or the restored object) completes the same run without
  repeating the settled activity, child or update; and
- the completed run's portable export replays offline with the compatible
  registry.

| Case | Undecodable event | Incompatible binding | Repair |
| --- | --- | --- | --- |
| `activity_result` | `ActivityCompleted` | `int64` for a map result | compatible worker |
| `signal_input` | `SignalReceived` | `struct{Value int64}` for a map | compatible worker |
| `update_input` | `UpdateAccepted` of an update already accepted and completed | `struct{Value map[string]string}` for a long | compatible worker |
| `child_result` | `ChildRunCompleted` | `int64` for a map result | compatible worker |
| `external_payload` | `ActivityCompleted` whose external object was altered | none | restore the object |

## Go-specific notes

- Native stores the failure's type, reason, sequence and message. Go reports
  the codec code only in the worker error, which the harness records as
  `codec_error`. A map decoded into an integer is `unsupported_value_type` in
  Go's codec vocabulary; the fixture's `value_kind_mismatch` names the same
  condition.
- Go externalizes an activity result only through a payload protector, so the
  `external_payload` case uses a `payloadcrypto` keyring. Native reports the
  altered object as `external_payload_integrity_mismatch`.
- Go signals must be declared with `RegisterSignal` to be admitted by Native's
  durable signal contract, so the signal case waits with `AwaitCondition`.
