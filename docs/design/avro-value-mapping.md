# Avro Value codec and Go mapping

Status: prototype. Package `github.com/durable-workflow/sdk-go/avro`.

## Wire format

Every payload is one datum of the fixed `durable_workflow.protocol.Value`
schema (`schema/durable_workflow.protocol.Value.v1.avsc`) in an Avro
single-object frame: `C3 01`, the CRC-64-AVRO fingerprint `e2a33dff55802237`,
then the datum. Payload envelopes carry the frame as strict standard base64.

The codec is hand-written against the Avro specification and uses only the
standard library. The tests check it against the shared golden vectors in
`schema/avro-value-v1-golden.json`, an unmodified copy of the shared fixture:

- every golden case encodes to the fixture bytes exactly, decodes to the
  expected value and re-encodes to the same bytes;
- the same cases built from plain Go values produce the same bytes;
- every alternate map order decodes to the same value and re-encodes to the
  sorted order;
- every malformed frame fails with the fixture's error code.

The tests also recompute the schema fingerprint from the parsing canonical form
and check that `SchemaJSON` equals the published schema file.

### Encoding

- Arrays and maps are written as one block followed by the end marker. Empty
  arrays and maps are the end marker alone.
- Map entries are written in sorted key order (byte order of the UTF-8 keys),
  so equal values always produce identical bytes.
- NaN and infinities fail with `non_finite_float`. Strings and map keys that
  are not valid UTF-8 fail with `invalid_utf8_string`.

### Decoding

- A frame must have the magic, a known fingerprint and exactly one datum with
  no trailing bytes. Anything else fails with `invalid_payload_framing`, except
  an unknown fingerprint (`unsupported_payload_schema`) and the protected Value
  fingerprint (`payload_envelope_unsupported`).
- Booleans must be the byte 0 or 1. Longs must fit in 64 bits. Doubles must be
  finite. Strings and map keys must be valid UTF-8.
- Negative block counts carry a byte size. The decoder bounds reads to that
  size and requires the listed items to consume it exactly.
- A repeated map key keeps its last value, as the Python and Rust readers do.
- Declared lengths and block counts are checked against the remaining input
  before anything is allocated.
- Arrays and maps may nest at most `MaxDepth` (1024) levels, on encode and
  decode, to bound stack use on hostile input. This is an implementation limit
  of the Go codec, not a contract rule.

## Go mapping

| Go value | Wire | Rule |
| --- | --- | --- |
| `bool`, `string` | boolean, string | Invalid UTF-8 is refused (`invalid_utf8_string`); binary data uses `[]byte` |
| `int` to `int64`, `uint8` to `uint32` | long | Exact |
| `uint`, `uint64` | long | Values above `math.MaxInt64` are refused (`integer_overflow`), never wrapped |
| `float32`, `float64` | double | NaN and infinities are refused (`non_finite_float`); negative zero is preserved |
| `[]byte` | bytes | Bytes never become strings. A nil `[]byte` is refused; see TODO 1 |
| slices and arrays | array | A nil slice is null and an empty slice is `[]` |
| `map[K]T` with a string-kind `K` | map | Keys are written in sorted order. Other key types are refused (`invalid_map_key`); keys are never stringified |
| structs | map | Keys come from `json` tags with encoding/json's field rules |
| `time.Time` | string | RFC 3339 with the value's offset and nanoseconds (`time.RFC3339Nano`). Offsets with a seconds component are refused because the representation would change the instant. |
| `time.Duration` | none | Refused; see TODO 2 |
| `any` on decode | null, bool, int64, float64, string, bytes, list, map | Integers decode as `int64`, never `float64` |

Struct fields follow encoding/json: the `json` tag name or the Go field name,
`-` skips a field, `omitempty` and `omitzero` are honoured, including a field's
`IsZero() bool` method for `omitzero`. Unexported fields
are skipped, and fields of untagged embedded structs are promoted with the same
conflict rules. The `,string` tag option is refused because it would change the
value's Avro type. Decoding tolerates map keys with no matching field;
`Value.DecodeStrict` refuses them (`unknown_field`) for tests.

A nil map is null and an empty map is `{}`, as in encoding/json. Nil pointers
and nil interfaces are null. A `Value` maps to itself.

### Implementation choices to review

These follow from the mapping above or keep the codec fail-closed. They are not
cross-SDK rules and can change before a release without affecting wire bytes.

- Types that implement `json.Marshaler`, `json.Unmarshaler`,
  `encoding.TextMarshaler` or `encoding.TextUnmarshaler` (other than
  `time.Time`) are refused, because the field-by-field mapping would silently
  differ from the type's own encoding. Convert them explicitly.
- `uintptr`, complex numbers, channels and functions are refused
  (`unsupported_value_type`).
- Decoding is strict about types: a long decodes into a float only when the
  conversion is exact, a double never decodes into an integer, null decodes
  only into pointers, slices, maps and interfaces, Go arrays need an array of
  the same length, and struct fields match map keys exactly (not
  case-insensitively).
- `time.Time` decodes from any RFC 3339 string with an offset. Strings without
  an offset are refused.

## TODO decisions

These need a cross-SDK rule in the polyglot codec contract, with fixtures,
before the Go mapping can choose
([durable-workflow/workflow#1380](https://github.com/durable-workflow/workflow/issues/1380)). Until then the codec refuses the value in
both directions rather than record bytes that a later rule might contradict.

1. **Nil versus empty `[]byte`.** An empty non-nil `[]byte` encodes as empty
   bytes. A nil `[]byte` is refused when encoding, and null is refused when
   decoding into a `[]byte`, with `unsupported_value_type`. The choice is
   whether a nil `[]byte` becomes null (as nil slices do) or empty bytes (so
   bytes are never null), and what PHP and Python send for an absent binary
   value.
2. **`time.Duration`.** Refused in both directions with
   `unsupported_value_type`. Without this check a `time.Duration` would encode
   as a long holding nanoseconds, which no other SDK reads as a duration. The
   choice is a wire form that Python `timedelta`, PHP intervals and Rust
   durations share (for example a long in a fixed unit, or an ISO 8601
   duration string).

## Remaining contract-proof work

- Add the Go mappings and refusals above to the polyglot codec contract
  (durable-workflow/workflow#1380), with fixtures for uint64, non-finite floats, nil and empty values, sorted keys,
  integer-like keys and time strings.
- Add a `go` binding to the regression-corpus policy schema, then add this
  repository's `regression-corpus-policy.json` with the golden vectors and
  `testdata/codec-regressions/`.
- Record the neutrality thought experiment for the worker-protocol subset v0
  uses.
