# Avro JSON payloads

Status: implemented. Packages `internal/avrojson` (codec) and
`internal/transport` (routes, fallback and answers). Server
[#1598](https://github.com/durable-workflow/server/issues/1598); map order
[#1794](https://github.com/durable-workflow/server/issues/1794).

Binary Avro stays the default. `client.Config.AvroJSON` and
`worker.Config.AvroJSON` opt in. With the option off, the transport behaves
exactly as before: it reads no extra discovery, converts nothing, and passes
answers through unchanged.

## Codec

`internal/avrojson` converts one payload between a single-object binary frame
and an Avro JSON datum of the fixed Value schema:

- `Datum` checks a base64 frame with the `avro` package, then writes the datum
  from the frame's bytes with fully qualified union branches, map entries in
  the frame's entry order, an exact signed 64-bit `long`, the shortest
  `double` that reads back to the same bits (keeping `-0.0`), and `bytes` as
  code points U+0000 to U+00FF. It escapes every non-ASCII character, so its
  length bounds every JSON encoder's. A frame whose map repeats a key, which
  the `avro` package reads as the last value, has no Avro JSON form and stays
  binary.
- `Transcode` reads Avro JSON text as the Server does: one fixed-shape datum,
  JSON whitespace only, duplicate names refused, an exact decimal `long`, a
  finite `double`, and no unpaired surrogates. It writes the frame as it
  reads, with each map's entries in member order, and checks it with
  `avro.DecodeValue`.
- Both enforce the Server's bounds: 64 levels and 16,384 Values.

Both directions keep map order, so a frame converted to Avro JSON and back is
the same bytes, whichever writer chose the order. A Go `avro.Value` map holds
its entries in UTF-8 key order, so every frame the Go SDK encodes, and its
datum, is in key order: what changed in server#1794 is how the codec treats
maps other SDKs wrote.

The tests run the Server's shared vectors, vendored byte for byte in
`internal/avrojson/testdata` and pinned by SHA-256:

- `avro-json-value-v2.json` (28 valid, 40 invalid, server
  `e40083a24c2a14d204fa54ec99d879b805beec06`). Every valid vector transcodes to
  its exact wire bytes, and `Datum` of those bytes writes the same structure in
  the same member order, which transcodes back to the same bytes. That
  includes `nested-map-reversed` and `map-member-order-kept`, whose bytes are
  not in key order; for those two, `avro.EncodeBlob` of the decoded Value gives
  the key-order bytes of `nested-map-alternate-spelling` and
  `map-sorted-members`. Every other vector is also the `avro` package's own
  frame.
- `avro-json-value-v1.json` (26 valid, 40 invalid) still passes byte for byte
  except `nested-map-reversed`, whose v1 bytes are in key order for members
  sent in another order. For that case the test compares decoded Values and
  checks that the datum reads to v2's member-order bytes.

Each invalid vector of both files fails with the Server's error name.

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
  The workflow-task responses descriptors are read at registration instead
  (below).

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

The Server projects every stored frame with its map members in the frame's
entry order (it always did; the contracts said UTF-8 key order until
server#1794). `Transcode` writes them back in the order they arrive, so each
blob is the stored frame byte for byte, and a normalized answer is the binary
answer the same request gets with the option off.

## Workflow-task responses

A worker lists one responses flag at registration, and only when it is opted
in, has workflows and has no payload protector:

- `avro_json_workflow_task_responses_v2` when discovery advertises it under
  `worker_protocol.server_capabilities` as exactly
  `{"supported": true, "version": 2}` (Native 3.57.0 and later);
- otherwise `avro_json_workflow_task_responses_v1` when that is advertised as
  `{"supported": true, "version": 1}` (Native 3.55.0 to 3.56.0).

It keeps the registration token for this only when the reply's
`server_capabilities` advertise the descriptor of the flag it offered, with the
same version, and its `capabilities`, when present, list that flag.
It then sends the token on the workflow, query and update-validation polls,
`…/workflow-tasks/{id}/history`, and the workflow-task, activity-task and
continuation completions and continuation history. Go sends no
`accept_history_encoding`, so it never receives `history_events_compressed`.
A worker with activities that offers provisional activity delivery
(`activity_delivery_release_v1`) also offers `avro_json_activity_arguments_v2`,
or `_v1` when only version 1 is advertised. It keeps it only when the reply
confirms both the delivery descriptor and the arguments descriptor with the
offered version, and then sends the token on activity polls. The projection
has always written each map in the stored binary's order, so either version
converts back to the stored frame.

### Map order and the v1 fallback (server#1794)

Native 3.53.0 to 3.56.0 stored every Avro JSON input map in UTF-8 key order,
while binary input kept the writer's order. A worker that writes maps in
insertion order could then read its own side-effect or local-activity result
back in another order on replay, so the PHP and Python SDKs list only `_v2`.
The `_v2` descriptor promises the stored order both ways.

The Go worker keeps `_v1` as the fallback for a Server that advertises only
version 1:

- Every map the Go SDK writes is an `avro.Value`, which holds its entries in
  UTF-8 key order. The old ingress sort leaves those frames unchanged, so a
  side effect, local activity, activity result or signal written by Go is
  stored with the same bytes in either encoding, and Go code reads maps as
  unordered Go maps and structs.
- The projection never sorted: 3.55.0 and 3.56.0 already wrote members in the
  stored entry order. With the normalizer keeping member order, a `_v1` answer
  gives the worker exactly the frames a binary answer gives, including maps
  that a PHP or Python writer stored in another order.

So a Go worker sees the same bytes with Avro JSON responses on a `_v1` Server
as with the option off, and the fallback costs nothing. Go has no strict
JSON-only mode, so the `409 avro_json_strict_unavailable` path does not
apply.

Retries keep the first order: workflow-task completion digests and stream
message identities compare stored bytes from server#1794 on. The Go SDK
encodes the same Value to the same frame and the same datum every time, and a
`422` binary resend follows a refusal that wrote nothing, so a retry never
changes a map's order.

## Replay audit

The Server stores binary, history export holds no Avro JSON, and the worker
reads only normalized answers, so replay, the offline replayer and history
export verification see binary envelopes only. Up to v1.2.0 the normalizer
wrote each map in UTF-8 key order, so a payload stored by a writer with another
map order reached the worker with different blob bytes when it was projected
as Avro JSON. From server#1794 on the normalizer keeps member order and the
blob is the stored frame, which removes that difference. The comparisons below
stay value-based, because histories recorded by other writers and pages read
before and after a Server switch change can still spell equal Values
differently. The audit looked for comparisons of raw blob bytes:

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
- `acceptClaimedSignal` compares the poll's `signal_arguments` blob with the
  `SignalReceived` arguments blob byte for byte. The two can arrive in
  different answers, a poll and a history page. With the member-order
  normalizer both are the stored frame whatever each answer's encoding, so a
  signal that a PHP or Python client sent with an unsorted map matches; with a
  key-order normalizer, one Avro JSON copy and one binary copy of that signal
  would differ.

With `worker.Config.StickyExecution`, the worker keeps a run's history
between tasks and joins it to the next claim's newer events. The cache holds
events as the normalizer left them, the stored frames, so a cached prefix
compares with a later page exactly as two pages of one read do.
