package avro

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The shared golden vectors and schema are vendored unmodified in schema/,
// exactly as in the Python and Rust SDKs.
var (
	goldenPath = filepath.Join("..", "schema", "avro-value-v1-golden.json")
	schemaPath = filepath.Join("..", "schema", "durable_workflow.protocol.Value.v1.avsc")
)

type goldenFixture struct {
	Schema         string       `json:"schema"`
	Fingerprint    string       `json:"fingerprint"`
	MagicHex       string       `json:"magic_hex"`
	Cases          []goldenCase `json:"cases"`
	AlternateOrder []struct {
		Name       string   `json:"name"`
		WireBase64 []string `json:"wire_base64"`
	} `json:"alternate_map_orders"`
	MalformedFrames []struct {
		Name       string `json:"name"`
		Error      string `json:"error"`
		WireBase64 string `json:"wire_base64"`
	} `json:"malformed_frames"`
}

type goldenCase struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	WireBase64 string `json:"wire_base64"`
}

func loadGolden(t *testing.T) goldenFixture {
	t.Helper()
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var fixture goldenFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("parse golden vectors: %v", err)
	}
	return fixture
}

// goldenValues are the values each shared golden case encodes, the same
// table the Python and Rust SDK tests use.
var goldenValues = map[string]Value{
	"null":          Null(),
	"boolean_false": Bool(false),
	"boolean_true":  Bool(true),
	"long_min":      Long(math.MinInt64),
	"long_max":      Long(math.MaxInt64),
	"long_7":        Long(7),
	"double_7":      Double(7),
	"negative_zero": Double(math.Copysign(0, -1)),
	"bytes_00ff":    Bytes([]byte{0x00, 0xff}),
	"string_utf8":   String("héllo"),
	"array":         Array(Null(), Bool(true), Long(7), Double(7), Bytes([]byte{0x00, 0xff}), String("text")),
	"map":           Map(map[string]Value{"a": Long(1), "b": Array(Bool(false))}),
	"map_empty":     Map(nil),
	"map_key_0":     Map(map[string]Value{"0": String("zero")}),
	"map_keys_0_1":  Map(map[string]Value{"0": String("zero"), "1": String("one")}),
	"nested": Map(map[string]Value{"items": Array(
		Map(map[string]Value{"enabled": Bool(true)}),
		Bytes([]byte("bytes")),
		Double(-2.5),
	)}),
}

// goldenGoValues are plain Go values that must map to the same bytes.
var goldenGoValues = map[string]any{
	"null":          nil,
	"boolean_false": false,
	"boolean_true":  true,
	"long_min":      int64(math.MinInt64),
	"long_max":      uint64(math.MaxInt64),
	"long_7":        7,
	"double_7":      7.0,
	"negative_zero": math.Copysign(0, -1),
	"bytes_00ff":    []byte{0x00, 0xff},
	"string_utf8":   "héllo",
	"array":         []any{nil, true, int8(7), float32(7), []byte{0x00, 0xff}, "text"},
	"map":           map[string]any{"b": []bool{false}, "a": uint8(1)},
	"map_empty":     map[string]int{},
	"map_key_0":     map[string]string{"0": "zero"},
	"map_keys_0_1":  map[string]string{"1": "one", "0": "zero"},
	"nested": struct {
		Items []any `json:"items"`
	}{Items: []any{struct {
		Enabled bool `json:"enabled"`
	}{true}, []byte("bytes"), -2.5}},
}

func TestGoldenFixtureIdentity(t *testing.T) {
	fixture := loadGolden(t)
	if fixture.Schema != "durable_workflow.protocol.Value" {
		t.Fatalf("schema = %q", fixture.Schema)
	}
	if fixture.Fingerprint != hex.EncodeToString(SchemaFingerprint[:]) {
		t.Fatalf("fixture fingerprint %s, codec %x", fixture.Fingerprint, SchemaFingerprint)
	}
	if fixture.MagicHex != hex.EncodeToString(singleObjectMagic[:]) {
		t.Fatalf("fixture magic %s, codec %x", fixture.MagicHex, singleObjectMagic)
	}
	published, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(published)) != SchemaJSON {
		t.Fatal("SchemaJSON differs from the published schema file")
	}
}

// TestGoldenSchemaFingerprint recomputes the CRC-64-AVRO (Rabin) fingerprint
// of the schema's parsing canonical form.
func TestGoldenSchemaFingerprint(t *testing.T) {
	const canonical = `{"name":"durable_workflow.protocol.Value","type":"record","fields":[{"name":"value","type":["null",` +
		`{"name":"durable_workflow.protocol.BooleanValue","type":"record","fields":[{"name":"boolean","type":"boolean"}]},` +
		`{"name":"durable_workflow.protocol.LongValue","type":"record","fields":[{"name":"long","type":"long"}]},` +
		`{"name":"durable_workflow.protocol.DoubleValue","type":"record","fields":[{"name":"double","type":"double"}]},` +
		`{"name":"durable_workflow.protocol.BytesValue","type":"record","fields":[{"name":"bytes","type":"bytes"}]},` +
		`{"name":"durable_workflow.protocol.StringValue","type":"record","fields":[{"name":"string","type":"string"}]},` +
		`{"name":"durable_workflow.protocol.ArrayValue","type":"record","fields":[{"name":"items","type":{"type":"array","items":"durable_workflow.protocol.Value"}}]},` +
		`{"name":"durable_workflow.protocol.MapValue","type":"record","fields":[{"name":"entries","type":{"type":"map","values":"durable_workflow.protocol.Value"}}]}]}]}`
	const empty = 0xc15d213aa4d7a795
	var table [256]uint64
	for i := range table {
		fp := uint64(i)
		for range 8 {
			fp = (fp >> 1) ^ (empty & -(fp & 1))
		}
		table[i] = fp
	}
	fp := uint64(empty)
	for _, b := range []byte(canonical) {
		fp = (fp >> 8) ^ table[byte(fp)^b]
	}
	var got [8]byte
	binary.LittleEndian.PutUint64(got[:], fp)
	if got != SchemaFingerprint {
		t.Fatalf("Rabin fingerprint %x, want %x", got, SchemaFingerprint)
	}
}

func TestGoldenCasesByteForByte(t *testing.T) {
	fixture := loadGolden(t)
	if len(fixture.Cases) != len(goldenValues) {
		t.Fatalf("fixture has %d cases, test table has %d", len(fixture.Cases), len(goldenValues))
	}
	for _, c := range fixture.Cases {
		t.Run(c.Name, func(t *testing.T) {
			want, err := base64.StdEncoding.DecodeString(c.WireBase64)
			if err != nil {
				t.Fatal(err)
			}
			value, ok := goldenValues[c.Name]
			if !ok {
				t.Fatalf("no expected value for golden case %q", c.Name)
			}
			if value.Kind().String() != c.Kind {
				t.Fatalf("kind %s, fixture %s", value.Kind(), c.Kind)
			}

			got, err := EncodeValue(value)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("encode:\n got %x\nwant %x", got, want)
			}
			blob, err := EncodeBlob(value)
			if err != nil || blob != c.WireBase64 {
				t.Fatalf("blob %q (%v), want %q", blob, err, c.WireBase64)
			}

			decoded, err := DecodeBlob(c.WireBase64)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !decoded.Equal(value) {
				t.Fatalf("decoded %#v, want %#v", decoded, value)
			}
			again, err := EncodeValue(decoded)
			if err != nil || !bytes.Equal(again, want) {
				t.Fatalf("re-encode %x (%v), want %x", again, err, want)
			}
		})
	}
}

func TestGoldenGoValuesByteForByte(t *testing.T) {
	fixture := loadGolden(t)
	for _, c := range fixture.Cases {
		t.Run(c.Name, func(t *testing.T) {
			goValue, ok := goldenGoValues[c.Name]
			if !ok {
				t.Fatalf("no Go value for golden case %q", c.Name)
			}
			got, err := Marshal(goValue)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			want, _ := base64.StdEncoding.DecodeString(c.WireBase64)
			if !bytes.Equal(got, want) {
				t.Fatalf("marshal:\n got %x\nwant %x", got, want)
			}
		})
	}
}

func TestGoldenAlternateMapOrders(t *testing.T) {
	fixture := loadGolden(t)
	want := Map(map[string]Value{
		"outer": Array(Map(map[string]Value{"left": Long(1), "right": Bytes([]byte("x"))})),
		"tail":  String("done"),
	})
	if len(fixture.AlternateOrder) == 0 {
		t.Fatal("fixture has no alternate map orders")
	}
	for _, group := range fixture.AlternateOrder {
		for i, blob := range group.WireBase64 {
			decoded, err := DecodeBlob(blob)
			if err != nil {
				t.Fatalf("%s[%d]: %v", group.Name, i, err)
			}
			if !decoded.Equal(want) {
				t.Fatalf("%s[%d]: decoded %#v", group.Name, i, decoded)
			}
			// Re-encoding always yields the sorted order, which is the
			// fixture's first variant.
			again, err := EncodeBlob(decoded)
			if err != nil || again != group.WireBase64[0] {
				t.Fatalf("%s[%d]: re-encoded %q (%v), want %q", group.Name, i, again, err, group.WireBase64[0])
			}
		}
	}
}

func TestGoldenMalformedFrames(t *testing.T) {
	fixture := loadGolden(t)
	if len(fixture.MalformedFrames) == 0 {
		t.Fatal("fixture has no malformed frames")
	}
	for _, c := range fixture.MalformedFrames {
		t.Run(c.Name, func(t *testing.T) {
			_, err := DecodeBlob(c.WireBase64)
			var codecErr *Error
			if !errors.As(err, &codecErr) {
				t.Fatalf("error %v, want %s", err, c.Error)
			}
			if string(codecErr.Code) != c.Error {
				t.Fatalf("code %s (%v), want %s", codecErr.Code, err, c.Error)
			}
			if !strings.HasPrefix(err.Error(), c.Error+":") {
				t.Fatalf("message %q does not start with %s", err, c.Error)
			}
		})
	}
}
