package avrojson

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/avro"
)

const (
	vectorFile   = "testdata/avro-json-value-v1.json"
	vectorSource = "dadc8e016634b5acc52d6dfe80f44b8ab234a5e8"
	vectorSHA256 = "4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f"
)

type vectorDocument struct {
	Schema   string `json:"fixture_schema"`
	Protocol struct {
		Codec       string `json:"codec"`
		Fingerprint string `json:"fingerprint"`
	} `json:"protocol"`
	Valid []struct {
		ID       string `json:"id"`
		AvroJSON string `json:"avro_json"`
		Wire     string `json:"wire_base64"`
	} `json:"valid"`
	Invalid []struct {
		ID       string `json:"id"`
		AvroJSON string `json:"avro_json"`
		Error    string `json:"error"`
	} `json:"invalid"`
}

func readVectors(t *testing.T) vectorDocument {
	t.Helper()
	raw, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	var document vectorDocument
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	return document
}

func TestVendoredVectorsArePinned(t *testing.T) {
	raw, err := os.ReadFile(vectorFile)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if got := hex.EncodeToString(sum[:]); got != vectorSHA256 || len(vectorSource) != 40 {
		t.Fatalf("vendored vectors sha256 = %s, want %s from server %s", got, vectorSHA256, vectorSource)
	}
	readme, err := os.ReadFile("testdata/README.md")
	if err != nil || !bytes.Contains(readme, []byte(vectorSHA256)) || !bytes.Contains(readme, []byte(vectorSource)) {
		t.Fatalf("testdata/README.md must record the source commit and digest: %v", err)
	}
	document := readVectors(t)
	if document.Schema != "durable-workflow.server-parity-avro-json-value/v1" || document.Protocol.Codec != "avro" ||
		document.Protocol.Fingerprint != hex.EncodeToString(avro.SchemaFingerprint[:]) {
		t.Fatalf("unexpected vector identity: %+v", document.Protocol)
	}
	if len(document.Valid) != 26 || len(document.Invalid) != 40 {
		t.Fatalf("vectors = %d valid, %d invalid; want 26 and 40", len(document.Valid), len(document.Invalid))
	}
}

func TestValidVectorsConvertBothWays(t *testing.T) {
	for _, vector := range readVectors(t).Valid {
		t.Run(vector.ID, func(t *testing.T) {
			// Avro JSON text -> the exact canonical wire bytes, as the Server reads it.
			blob, err := Transcode([]byte(vector.AvroJSON), 0)
			if err != nil || blob != vector.Wire {
				t.Fatalf("Transcode = %q, %v; want %q", blob, err, vector.Wire)
			}
			// Wire bytes -> a datum with the same structure, which reads back
			// to the same bytes.
			datum, err := Datum(vector.Wire)
			if err != nil {
				t.Fatal(err)
			}
			if !sameDatum(t, datum, []byte(vector.AvroJSON)) {
				t.Fatalf("Datum = %s; want the structure of %s", datum, vector.AvroJSON)
			}
			for _, c := range datum {
				if c >= 0x80 {
					t.Fatalf("Datum wrote a non-ASCII byte: %s", datum)
				}
			}
			again, err := Transcode(datum, 0)
			if err != nil || again != vector.Wire {
				t.Fatalf("Transcode(Datum) = %q, %v; want %q", again, err, vector.Wire)
			}
			// The Value codec agrees: the vector is the SDK's own canonical frame.
			value, err := avro.DecodeBlob(vector.Wire)
			if err != nil {
				t.Fatal(err)
			}
			if encoded, err := avro.EncodeBlob(value); err != nil || encoded != vector.Wire {
				t.Fatalf("avro.EncodeBlob = %q, %v; want %q", encoded, err, vector.Wire)
			}
		})
	}
}

// sameDatum compares two datums structurally. Doubles compare by bits, so a
// double spelled as an integer matches and -0.0 keeps its sign.
func sameDatum(t *testing.T, left, right []byte) bool {
	t.Helper()
	decode := func(raw []byte) any {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	return sameJSON(decode(left), decode(right), "")
}

func sameJSON(left, right any, field string) bool {
	switch l := left.(type) {
	case map[string]any:
		r, ok := right.(map[string]any)
		if !ok || len(l) != len(r) {
			return false
		}
		for key, value := range l {
			other, ok := r[key]
			if !ok || !sameJSON(value, other, key) {
				return false
			}
		}
		return true
	case []any:
		r, ok := right.([]any)
		if !ok || len(l) != len(r) {
			return false
		}
		for i := range l {
			if !sameJSON(l[i], r[i], field) {
				return false
			}
		}
		return true
	case json.Number:
		r, ok := right.(json.Number)
		if !ok {
			return false
		}
		if field == "double" {
			lf, lerr := l.Float64()
			rf, rerr := r.Float64()
			return lerr == nil && rerr == nil && math.Float64bits(lf) == math.Float64bits(rf)
		}
		return l == r || (l == "-0" && r == "0") || (l == "0" && r == "-0")
	default:
		return left == right
	}
}

func TestInvalidVectorsAreRefusedWithTheServersError(t *testing.T) {
	for _, vector := range readVectors(t).Invalid {
		t.Run(vector.ID, func(t *testing.T) {
			_, err := Transcode([]byte(vector.AvroJSON), 0)
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != vector.Error {
				t.Fatalf("Transcode error = %v; want %s", err, vector.Error)
			}
		})
	}
}

func nested(levels int) avro.Value {
	value := avro.Null()
	for range levels {
		value = avro.Array(value)
	}
	return value
}

func blobOf(t *testing.T, value avro.Value) string {
	t.Helper()
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

func refusalCode(err error) string {
	var refusal *Error
	if errors.As(err, &refusal) {
		return refusal.Code
	}
	return ""
}

func TestTheCodecKeepsTheServersBounds(t *testing.T) {
	if _, err := Datum(blobOf(t, nested(MaxDepth+1))); refusalCode(err) != "depth_limit" {
		t.Fatalf("65 levels: %v", err)
	}
	deepest, err := Datum(blobOf(t, nested(MaxDepth)))
	if err != nil {
		t.Fatal(err)
	}
	if blob, err := Transcode(deepest, 0); err != nil || blob != blobOf(t, nested(MaxDepth)) {
		t.Fatalf("64 levels: %q, %v", blob, err)
	}
	deeper := append(append([]byte(`{"value":{"durable_workflow.protocol.ArrayValue":{"items":[`), deepest...), "]}}}"...)
	if _, err := Transcode(deeper, 0); refusalCode(err) != "depth_limit" {
		t.Fatalf("65 levels as text: %v", err)
	}
	items := make([]avro.Value, MaxValues)
	if _, err := Datum(blobOf(t, avro.Array(items...))); refusalCode(err) != "value_limit" {
		t.Fatalf("16,385 values: %v", err)
	}
	if _, err := Datum(blobOf(t, avro.Array(items[1:]...))); err != nil {
		t.Fatalf("16,384 values: %v", err)
	}
	const null = `{"value":null}`
	many := `{"value":{"durable_workflow.protocol.ArrayValue":{"items":[` + strings.Repeat(null+",", MaxValues-1) + null + `]}}}`
	if _, err := Transcode([]byte(many), 0); refusalCode(err) != "value_limit" {
		t.Fatalf("16,385 values as text: %v", err)
	}
	if _, err := Transcode([]byte(`{"value":null}`), 8); refusalCode(err) != "input_size" {
		t.Fatalf("input size: %v", err)
	}
	// The 14-byte datum's base64 frame is 16 bytes.
	if _, err := Transcode([]byte(`{"value":null}`), 14); refusalCode(err) != "output_size" {
		t.Fatalf("output size: %v", err)
	}
}

func TestFramesThatAreNotOnePlainValueAreRefused(t *testing.T) {
	frame, err := avro.EncodeValue(avro.Double(1.5))
	if err != nil {
		t.Fatal(err)
	}
	nan := append(append([]byte{}, frame[:len(frame)-8]...), 0, 0, 0, 0, 0, 0, 0xf8, 0x7f)
	protected := append([]byte{0xc3, 0x01}, append([]byte{0x0b, 0xa7, 0x0c, 0x3f, 0xd6, 0xc3, 0x11, 0xca}, 0)...)
	truncated := base64.StdEncoding.EncodeToString(frame[:len(frame)-4])
	for _, blob := range []string{
		base64.StdEncoding.EncodeToString(nan), base64.StdEncoding.EncodeToString(protected), "not base64", truncated, "",
	} {
		if datum, err := Datum(blob); err == nil {
			t.Fatalf("Datum(%q) = %s; want an error", blob, datum)
		}
	}
}

func TestMapsAreWrittenInUTF8KeyOrder(t *testing.T) {
	value := avro.Map(map[string]avro.Value{
		"é": avro.Long(1), "b": avro.Array(avro.Null(), avro.Map(nil)), "01": avro.Double(2.5),
		"a": avro.Bytes([]byte{0, 0xff}), "😀": avro.String("<&>"),
	})
	datum, err := Datum(blobOf(t, value))
	if err != nil {
		t.Fatal(err)
	}
	want := `{"value":{"durable_workflow.protocol.MapValue":{"entries":{` +
		`"01":{"value":{"durable_workflow.protocol.DoubleValue":{"double":2.5}}},` +
		`"a":{"value":{"durable_workflow.protocol.BytesValue":{"bytes":"\u0000\u00ff"}}},` +
		`"b":{"value":{"durable_workflow.protocol.ArrayValue":{"items":[{"value":null},{"value":{"durable_workflow.protocol.MapValue":{"entries":{}}}}]}}},` +
		`"\u00e9":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},` +
		`"\ud83d\ude00":{"value":{"durable_workflow.protocol.StringValue":{"string":"<&>"}}}}}}}`
	if string(datum) != want {
		t.Fatalf("Datum =\n%s\nwant\n%s", datum, want)
	}
	// Any member order reads back to the one canonical frame.
	reordered := `{"value":{"durable_workflow.protocol.MapValue":{"entries":{` +
		`"😀":{"value":{"durable_workflow.protocol.StringValue":{"string":"<&>"}}},` +
		`"é":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},` +
		`"b":{"value":{"durable_workflow.protocol.ArrayValue":{"items":[{"value":null},{"value":{"durable_workflow.protocol.MapValue":{"entries":{}}}}]}}},` +
		`"a":{"value":{"durable_workflow.protocol.BytesValue":{"bytes":"\u0000ÿ"}}},` +
		`"01":{"value":{"durable_workflow.protocol.DoubleValue":{"double":25e-1}}}}}}}`
	if blob, err := Transcode([]byte(reordered), 0); err != nil || blob != blobOf(t, value) {
		t.Fatalf("Transcode(reordered) = %q, %v", blob, err)
	}
}

func TestDoublesKeepTheirBits(t *testing.T) {
	for _, f := range []float64{0, math.Copysign(0, -1), 7, -1.25, 1e21, 1e-7, math.MaxFloat64, math.SmallestNonzeroFloat64, 1234567} {
		blob := blobOf(t, avro.Double(f))
		datum, err := Datum(blob)
		if err != nil {
			t.Fatal(err)
		}
		if again, err := Transcode(datum, 0); err != nil || again != blob {
			t.Fatalf("%v: Transcode(%s) = %q, %v", f, datum, again, err)
		}
	}
	// An underflow reads as a signed zero, as the Server's reader does.
	blob, err := Transcode([]byte(`{"value":{"durable_workflow.protocol.DoubleValue":{"double":-1e-400}}}`), 0)
	if err != nil || blob != blobOf(t, avro.Double(math.Copysign(0, -1))) {
		t.Fatalf("underflow = %q, %v", blob, err)
	}
}

func TestStringEscapes(t *testing.T) {
	for text, want := range map[string]string{
		`"\"\\\/\b\f\n\r\t\u0041\u00e9\uD83D\uDE00"`: "\"\\/\b\f\n\r\tAé😀",
	} {
		datum := `{"value":{"durable_workflow.protocol.StringValue":{"string":` + text + `}}}`
		blob, err := Transcode([]byte(datum), 0)
		if err != nil || blob != blobOf(t, avro.String(want)) {
			t.Fatalf("Transcode(%s) = %q, %v", datum, blob, err)
		}
	}
	for _, text := range []string{`"\x"`, `"\u12"`, `"\ud800A"`, `"\ud800x"`, "\"\xff\"", `"open`, `"\`} {
		datum := `{"value":{"durable_workflow.protocol.StringValue":{"string":` + text + `}}}`
		if _, err := Transcode([]byte(datum), 0); refusalCode(err) != "invalid_datum" {
			t.Fatalf("Transcode(%q) error = %v; want invalid_datum", datum, err)
		}
	}
}
