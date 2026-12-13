# Avro JSON payloads

Status: implemented. Packages `internal/avrojson` (codec) and
`internal/transport` (routes, fallback and answers). Server
[#1598](https://github.com/durable-workflow/server/issues/1598).

Binary Avro stays the default. `client.Config.AvroJSON` and
`worker.Config.AvroJSON` opt in. With the option off, the transport behaves
exactly as before: it reads no extra discovery, converts nothing, and passes
answers through unchanged.

## Codec

`internal/avrojson` converts one payload between a single-object binary frame
and an Avro JSON datum of the fixed Value schema:

- `Datum` decodes a base64 frame with the `avro` package and writes the datum
  with fully qualified union branches, map entries in UTF-8 key order, an exact
  signed 64-bit `long`, the shortest `double` that reads back to the same bits
  (keeping `-0.0`), and `bytes` as code points U+0000 to U+00FF. It escapes
  every non-ASCII character, so its length bounds every JSON encoder's.
- `Transcode` reads Avro JSON text as the Server does: one fixed-shape datum,
  JSON whitespace only, duplicate names refused, an exact decimal `long`, a
  finite `double`, and no unpaired surrogates. It writes the canonical frame
  with `avro.EncodeBlob`.
- Both enforce the Server's bounds: 64 levels and 16,384 Values.

The tests run the Server's shared vectors,
`internal/avrojson/testdata/avro-json-value-v1.json` (26 valid, 40 invalid),
vendored byte for byte and pinned by SHA-256. Each valid vector transcodes to
its exact wire bytes, decodes back to the same datum structure and wire bytes,
and is the `avro` package's own canonical frame. Each invalid vector fails with
the Server's error name.

## Route table

The transport converts only inline `{"codec":"avro","blob":…}` envelopes that
decode to one plain Value, and only in the members a route admits, under that
route's discovery member:

| Route | Members | Discovery member |
| --- | --- | --- |
| `POST …/signal/{name}` with `request_id` | `input` | `avro_json_signal_input_v1` |
| `POST …/runs/{runId}/signal/{name}` with `request_id` | `input` | `avro_json_selected_run_signal_input_v1` |
| `POST …/signal-with-start/{name}` with `request_id` | `signal_input` | `avro_json_signal_with_start_input_v1` |
| `POST …/update/{name}` and `…/runs/{runId}/update/{name}` with `request_id` | `input` | `avro_json_update_input_v1` |
| `POST …/message-streams/{stream}/messages` with `message_id` | `input` | `avro_json_message_stream_input_v1` |
| Activity `…/complete`, `…/fail`, `…/heartbeat` | `result`, `failure.details`, `details` | `avro_json_activity_worker_input_v1` |
| Workflow-task `…/complete` and `…/cancellation-scopes/checkpoint`, activity `…/continuation/complete`, query `…/complete` | each command's payload members, the continuation `result`, `result_envelope` | `avro_json_workflow_worker_input_v1` |

The Go client has no current-run signal or message-stream route, and the Go
worker sends no checkpoint or continuation; the table covers them so the
transport matches the cross-SDK design. Start input, query arguments,
schedules, run-scoped stream items, protected frames, external references and
bare blob strings always stay binary. A datum longer than the payload limit
stays binary. A converted body may exceed the Server's limit (the workflow-task
completion limit for completions) only where its binary form already did.

## Discovery cache

Go reads `GET /api/cluster/info` per operation and had no discovery cache. With
the option on, each transport keeps one small cache of the Avro JSON members
and the payload limits:

- It is filled by the first discovery read the transport makes, its own or one
  made for another operation, such as worker registration or the command
  request key check.
- It is trusted for `transport.AvroJSONDiscoveryTTL`, one minute. The first
  request that needs it afterwards reads discovery again; a discovery read made
  for another operation also refreshes it once it is that old.
- A failed read counts as advertising nothing until the next read, unless the
  request's context ended.
- A `422 unsupported_payload_codec` marks that member unavailable until the next
  read, which makes every member available again.
- A member counts only when it is exactly `{"supported": true, "version": 1}`.

## Fallback

A `422` whose `reason` is `unsupported_payload_codec`, or a `validation_failed`
whose `message` or any `errors` or `validation_errors` entry starts with
`unsupported_payload_codec`, on a request that carried Avro JSON means the
instance that answered has the switch off. Native uses the first shape on the
activity complete and heartbeat, continuation and query routes, and the second
on control routes, activity fail and the workflow-task completion. The refusal
wrote nothing, so the transport sends the original binary body once, under the
same key or lease. A `413`, a `503` and every other refusal are returned as
before. A binary request is never resent.

## Answers

With the option on, every successful answer except discovery passes through
`avrojson.Normalize` before any SDK code reads it. It replaces each
`{"codec":"avro-json","value":…}` envelope with `{"codec":"avro","blob":…}`
and leaves every other byte of the answer as the Server sent it. An answer
without the text `avro-json` is not parsed. An envelope that isn't exactly
`codec` and `value`, or whose datum isn't a valid Value, fails the request with
`invalid_avro_json_payload`.

## Workflow-task responses

A worker lists `avro_json_workflow_task_responses_v1` at registration only
when it is opted in, has workflows, has no payload protector, and discovery
advertises the descriptor under `worker_protocol.server_capabilities`. It keeps
the registration token for this only when the reply's `server_capabilities`
advertise the descriptor and its `capabilities`, when present, list the flag.
It then sends the token on the workflow, query and update-validation polls,
`…/workflow-tasks/{id}/history`, and the workflow-task, activity-task and
continuation completions and continuation history. Go sends no
`accept_history_encoding`, so it never receives `history_events_compressed`.
It does not list `avro_json_activity_arguments_v1`, which needs provisional
activity delivery.

## Replay audit

The Server stores binary, history export holds no Avro JSON, and the worker
reads only normalized answers, so replay, the offline replayer and history
export verification see binary envelopes only. Since Native 3.55.0 the Server
writes maps in UTF-8 key order, and the normalizer writes the canonical frame.
A payload stored by a writer with another map order therefore reaches the
worker with different blob bytes when it is projected as Avro JSON. The audit
looked for comparisons of raw blob bytes:

- `sameCancellationHistoryEvent` compared a claim's earlier history pages with a
  refreshed read byte for byte. Pages are projected one by one, so the two
  reads can differ in encoding, blob bytes or, for a bare stored frame such as
  `activity.exception.details`, shape. It now compares payloads with
  `sameHistoryPayload`: inline Avro envelopes, and a bare frame against an
  envelope, compare by decoded Value; everything else compares as JSON.
- `activityStep.matches` compared the recorded `ActivityScheduled` arguments
  blob with the replayed workflow's own encoding. Go's encoder and the
  normalizer both write the canonical frame, so equal Values already matched;
  a recorded blob from a writer with another map order did not. It now falls
  back to comparing decoded Values, as the export replayer already does for
  results and failure details.
- The export replayer (`replayer.go`), `replay_payload.go`,
  `history_canonical_json.go`, `portable_replay_envelope.go` and
  `embedded_history.go` read exported or embedded histories, which are always
  binary. Their checksums and signatures cover the export bytes, which the
  normalizer never sees. Result and failure-detail comparisons there already
  fall back to decoded Values.
- External signal replay decodes the recorded `ExternalSignalRequested`
  arguments and compares Values.
- Protected signal envelopes are compared by their exact text, but protected
  frames are never converted and a protected worker never opts in.

The Go worker keeps no sticky history cache between tasks, so a cached prefix
can't disagree with a later page.
