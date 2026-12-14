package avrojson

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"slices"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/avro"
)

// vectorSet is one vendored copy of the Server's shared vectors.
type vectorSet struct {
	file, source, sha256, schema string
	valid                        int
}

var (
	vectorsV1 = vectorSet{
		file:   "testdata/avro-json-value-v1.json",
		source: "dadc8e016634b5acc52d6dfe80f44b8ab234a5e8",
		sha256: "4e92cd40b63e946b6761ea5ca8fc85257ebe92df7af665e1e52f803b1e7e606f",
		schema: "durable-workflow.server-parity-avro-json-value/v1",
		valid:  26,
	}
	vectorsV2 = vectorSet{
		file:   "testdata/avro-json-value-v2.json",
		source: "e40083a24c2a14d204fa54ec99d879b805beec06",
		sha256: "974c20d169f5c5927df2ef8f7da0d8cb62e35c403a589b6d3329d467e5361626",
		schema: "durable-workflow.server-parity-avro-json-value/v2",
		valid:  28,
	}
	vectorSets = []vectorSet{vectorsV1, vectorsV2}
)

// memberOrderV2 lists the v2 vectors whose bytes keep a map's members in an
// order other than UTF-8 key order, with the v2 vector that holds the same
// Value in key order.
var memberOrderV2 = map[string]string{
	"nested-map-reversed":   "nested-map-alternate-spelling",
	"map-member-order-kept": "map-sorted-members",
}

type vectorCase struct {
	ID       string `json:"id"`
	AvroJSON string `json:"avro_json"`
	Wire     string `json:"wire_base64"`
}

type vectorDocument struct {
	Schema   string `json:"fixture_schema"`
	Protocol struct {
		Codec       string `json:"codec"`
		Fingerprint string `json:"fingerprint"`
	} `json:"protocol"`
	Valid   []vectorCase `json:"valid"`
	Invalid []struct {
		ID       string `json:"id"`
		AvroJSON string `json:"avro_json"`
		Error    string `json:"error"`
	} `json:"invalid"`
}

func readVectors(t *testing.T, set vectorSet) vectorDocument {
	t.Helper()
	raw, err := os.ReadFile(set.file)
	if err != nil {
		t.Fatal(err)
	}
	var document vectorDocument
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	return document
}

func validVector(t *testing.T, set vectorSet, id string) vectorCase {
	t.Helper()
	for _, vector := range readVectors(t, set).Valid {
		if vector.ID == id {
			return vector
		}
	}
	t.Fatalf("%s has no valid vector %s", set.file, id)
	return vectorCase{}
}

func TestVendoredVectorsArePinned(t *testing.T) {
	readme, err := os.ReadFile("testdata/README.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, set := range vectorSets {
		raw, err := os.ReadFile(set.file)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		if got := hex.EncodeToString(sum[:]); got != set.sha256 || len(set.source) != 40 {
			t.Fatalf("vendored %s sha256 = %s, want %s from server %s", set.file, got, set.sha256, set.source)
		}
		if !bytes.Contains(readme, []byte(set.sha256)) || !bytes.Contains(readme, []byte(set.source)) {
			t.Fatalf("testdata/README.md must record the source commit and digest of %s", set.file)
		}
		document := readVectors(t, set)
		if document.Schema != set.schema || document.Protocol.Codec != "avro" ||
			document.Protocol.Fingerprint != hex.EncodeToString(avro.SchemaFingerprint[:]) {
			t.Fatalf("unexpected vector identity in %s: %s %+v", set.file, document.Schema, document.Protocol)
		}
		if len(document.Valid) != set.valid || len(document.Invalid) != 40 {
			t.Fatalf("%s = %d valid, %d invalid; want %d and 40", set.file, len(document.Valid), len(document.Invalid), set.valid)
		}
	}
}

// TestV2VectorsConvertBothWaysByteForByte checks the codec against the
// member-order vectors in both directions: every datum reads to its exact
// wire bytes, and every frame writes a datum in its own entry order that
// reads back to the same bytes.
func TestV2VectorsConvertBothWaysByteForByte(t *testing.T) {
	for _, vector := range readVectors(t, vectorsV2).Valid {
		t.Run(vector.ID, func(t *testing.T) {
			checkVectorBothWays(t, vector)
			// The Value codec agrees on the Value. It writes Go's own map
			// order, UTF-8 key order, which is the vector's bytes unless the
			// vector pins another member order.
			value, err := avro.DecodeBlob(vector.Wire)
			if err != nil {
				t.Fatal(err)
			}
			want := vector.Wire
			if sorted, ok := memberOrderV2[vector.ID]; ok {
				want = validVector(t, vectorsV2, sorted).Wire
				if want == vector.Wire {
					t.Fatalf("%s pins the same bytes as %s", vector.ID, sorted)
				}
				if other, err := avro.DecodeBlob(want); err != nil || !other.Equal(value) {
					t.Fatalf("%s and %s hold different Values: %v", vector.ID, sorted, err)
				}
			}
			if encoded, err := avro.EncodeBlob(value); err != nil || encoded != want {
				t.Fatalf("avro.EncodeBlob = %q, %v; want %q", encoded, err, want)
			}
		})
	}
}

// TestV1VectorsStillDecodeEqual keeps the v1 file: every valid datum reads to
// its v1 bytes, except nested-map-reversed. v1 pins UTF-8 key order bytes for
// members sent in another order; the codec keeps member order, so that one
// case compares decoded Values and reads to v2's member-order bytes.
func TestV1VectorsStillDecodeEqual(t *testing.T) {
	for _, vector := range readVectors(t, vectorsV1).Valid {
		t.Run(vector.ID, func(t *testing.T) {
			if vector.ID != "nested-map-reversed" {
				checkVectorBothWays(t, vector)
				return
			}
			blob, err := Transcode([]byte(vector.AvroJSON), 0)
			if err != nil {
				t.Fatal(err)
			}
			if blob == vector.Wire {
				t.Fatal("v1 nested-map-reversed read to its key-order bytes")
			}
			if v2 := validVector(t, vectorsV2, vector.ID); blob != v2.Wire {
				t.Fatalf("Transcode = %q; want v2's member-order bytes %q", blob, v2.Wire)
			}
			got, err := avro.DecodeBlob(blob)
			if err != nil {
				t.Fatal(err)
			}
			want, err := avro.DecodeBlob(vector.Wire)
			if err != nil || !got.Equal(want) {
				t.Fatalf("decoded Value differs from v1's: %v", err)
			}
			if encoded, err := avro.EncodeBlob(got); err != nil || encoded != vector.Wire {
				t.Fatalf("avro.EncodeBlob = %q, %v; want v1's key-order bytes %q", encoded, err, vector.Wire)
			}
		})
	}
}

func checkVectorBothWays(t *testing.T, vector vectorCase) {
	t.Helper()
	// Avro JSON text -> the exact wire bytes, as the Server reads it.
	blob, err := Transcode([]byte(vector.AvroJSON), 0)
	if err != nil || blob != vector.Wire {
		t.Fatalf("Transcode = %q, %v; want %q", blob, err, vector.Wire)
	}
	// Wire bytes -> a datum with the same structure and member order,
	// which reads back to the same bytes.
	datum, err := Datum(vector.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if !sameDatum(t, datum, []byte(vector.AvroJSON)) {
		t.Fatalf("Datum = %s; want the structure of %s", datum, vector.AvroJSON)
	}
	if got, want := memberOrder(t, datum), memberOrder(t, []byte(vector.AvroJSON)); !slices.Equal(got, want) {
		t.Fatalf("Datum member order = %q; want %q", got, want)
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
}

// memberOrder lists every object member name of a JSON text in document
// order.
func memberOrder(t *testing.T, raw []byte) []string {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var names []string
	var inObject []bool
	expectName := false
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		switch token {
		case json.Delim('{'):
			inObject = append(inObject, true)
			expectName = true
			continue
		case json.Delim('['):
			inObject = append(inObject, false)
			expectName = false
			continue
		case json.Delim('}'), json.Delim(']'):
			inObject = inObject[:len(inObject)-1]
		default:
			if expectName {
				names = append(names, token.(string))
				expectName = false
				continue
			}
		}
		expectName = len(inObject) > 0 && inObject[len(inObject)-1]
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
	for _, set := range vectorSets {
		for _, vector := range readVectors(t, set).Invalid {
			t.Run(path.Base(set.file)+"/"+vector.ID, func(t *testing.T) {
				_, err := Transcode([]byte(vector.AvroJSON), 0)
				var refusal *Error
				if !errors.As(err, &refusal) || refusal.Code != vector.Error {
					t.Fatalf("Transcode error = %v; want %s", err, vector.Error)
				}
			})
		}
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

func TestGoMapsAreWrittenInUTF8KeyOrder(t *testing.T) {
	// A Go map Value holds its entries in UTF-8 key order, so its frame and
	// datum do too.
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
	if blob, err := Transcode(datum, 0); err != nil || blob != blobOf(t, value) {
		t.Fatalf("Transcode(Datum) = %q, %v", blob, err)
	}
}

func TestMapsKeepTheirMemberOrderBothWays(t *testing.T) {
	// Another writer, such as a Python or PHP worker, sends the members in
	// its own order, and the Server stores and projects them in that order.
	reordered := `{"value":{"durable_workflow.protocol.MapValue":{"entries":{` +
		`"😀":{"value":{"durable_workflow.protocol.StringValue":{"string":"<&>"}}},` +
		`"é":{"value":{"durable_workflow.protocol.LongValue":{"long":1}}},` +
		`"b":{"value":{"durable_workflow.protocol.ArrayValue":{"items":[{"value":null},{"value":{"durable_workflow.protocol.MapValue":{"entries":{` +
		`"z":{"value":null},"y":{"value":null}}}}}]}}},` +
		`"a":{"value":{"durable_workflow.protocol.BytesValue":{"bytes":"\u0000ÿ"}}},` +
		`"01":{"value":{"durable_workflow.protocol.DoubleValue":{"double":25e-1}}}}}}}`
	blob, err := Transcode([]byte(reordered), 0)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := base64.StdEncoding.DecodeString(blob)
	if err != nil {
		t.Fatal(err)
	}
	// The frame holds the entries in member order, at every depth.
	keys := []string{"😀", "é", "b", "z", "y", "a", "01"}
	at := 0
	for _, key := range keys {
		next := bytes.Index(frame[at:], []byte(key))
		if next < 0 {
			t.Fatalf("frame %x lacks %q after offset %d", frame, key, at)
		}
		at += next + len(key)
	}
	decoded, err := avro.DecodeValue(frame)
	if err != nil {
		t.Fatal(err)
	}
	nestedMap := avro.Map(map[string]avro.Value{"z": avro.Null(), "y": avro.Null()})
	want := avro.Map(map[string]avro.Value{
		"é": avro.Long(1), "b": avro.Array(avro.Null(), nestedMap), "01": avro.Double(2.5),
		"a": avro.Bytes([]byte{0, 0xff}), "😀": avro.String("<&>"),
	})
	if !decoded.Equal(want) || blob == blobOf(t, want) {
		t.Fatalf("Transcode(reordered) = %q; want %v in member order", blob, want)
	}
	// The datum of that frame keeps the order and reads back to the bytes.
	datum, err := Datum(blob)
	if err != nil {
		t.Fatal(err)
	}
	if got := memberOrder(t, datum); !slices.Equal(got, memberOrder(t, []byte(reordered))) {
		t.Fatalf("Datum member order = %q", got)
	}
	if again, err := Transcode(datum, 0); err != nil || again != blob {
		t.Fatalf("Transcode(Datum) = %q, %v; want %q", again, err, blob)
	}
}

func TestFramesThatRepeatAMapKeyStayBinary(t *testing.T) {
	// One block with the key "a" twice: the Value codec keeps the last value,
	// but no Avro JSON datum can hold the repeated member.
	frame := append(append([]byte{0xc3, 0x01}, avro.SchemaFingerprint[:]...), 0x0e, 0x04, 0x02, 'a', 0x00, 0x02, 'a', 0x00, 0x00)
	blob := base64.StdEncoding.EncodeToString(frame)
	if _, err := avro.DecodeBlob(blob); err != nil {
		t.Fatalf("the Value codec refused the frame: %v", err)
	}
	if datum, err := Datum(blob); refusalCode(err) != "duplicate_map_key" {
		t.Fatalf("Datum = %s, %v; want duplicate_map_key", datum, err)
	}
}

func TestFramesWithSizedBlocksConvert(t *testing.T) {
	// A negative block count carries the block's byte size, as the Avro
	// specification allows; the datum does not depend on the block layout.
	entry := []byte{0x02, 'b', 0x04, 0x02}
	frame := append(append([]byte{0xc3, 0x01}, avro.SchemaFingerprint[:]...), 0x0e, 0x01, byte(len(entry)<<1))
	frame = append(append(frame, entry...), 0x02, 0x02, 'a', 0x04, 0x04, 0x00)
	datum, err := Datum(base64.StdEncoding.EncodeToString(frame))
	if err != nil {
		t.Fatal(err)
	}
	want := validVector(t, vectorsV2, "map-member-order-kept")
	if string(datum) != want.AvroJSON {
		t.Fatalf("Datum = %s; want %s", datum, want.AvroJSON)
	}
	if blob, err := Transcode(datum, 0); err != nil || blob != want.Wire {
		t.Fatalf("Transcode(Datum) = %q, %v; want %q", blob, err, want.Wire)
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
