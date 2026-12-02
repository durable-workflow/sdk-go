package avro

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

// codecRegressionDir holds the durable-workflow.codec-regression/v1 fixtures
// bound to this binding (CONTRIBUTING.md, regression-corpus-policy.json).
var codecRegressionDir = filepath.Join("..", "testdata", "codec-regressions")

type codecRegression struct {
	Schema        string          `json:"$schema"`
	FixtureSchema string          `json:"fixture_schema"`
	ID            string          `json:"id"`
	Bindings      []string        `json:"bindings"`
	Value         json.RawMessage `json:"value"`
	Protocol      struct {
		Codec       string `json:"codec"`
		Schema      string `json:"schema"`
		Version     string `json:"version"`
		Fingerprint string `json:"fingerprint"`
	} `json:"protocol"`
	Framing struct {
		Encoding   string  `json:"encoding"`
		WireBase64 *string `json:"wire_base64"`
	} `json:"framing"`
	FailurePolicy struct {
		Operation string  `json:"operation"`
		Error     *string `json:"error"`
	} `json:"failure_policy"`
}

// TestCodecRegressionCorpus runs every checked-in codec regression fixture
// that the wire layer can execute on its own. Fixtures whose value is a Go
// mapping input rather than a tagged Avro value are also run by the mapping
// test that builds that input.
func TestCodecRegressionCorpus(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(codecRegressionDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatalf("no codec regression fixtures in %s", codecRegressionDir)
	}
	seen := map[string]string{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var fixture codecRegression
		if err := json.Unmarshal(data, &fixture); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if previous, dup := seen[fixture.ID]; dup {
			t.Fatalf("fixture id %q appears in %s and %s", fixture.ID, previous, path)
		}
		seen[fixture.ID] = path
		t.Run(fixture.ID, func(t *testing.T) {
			checkCodecRegression(t, fixture)
		})
	}
}

func checkCodecRegression(t *testing.T, f codecRegression) {
	if f.FixtureSchema != "durable-workflow.codec-regression/v1" {
		t.Fatalf("fixture_schema %q", f.FixtureSchema)
	}
	if !slices.Contains(f.Bindings, "go") {
		t.Fatalf("bindings %v do not include go", f.Bindings)
	}
	p := f.Protocol
	if p.Codec != "avro" || p.Schema != "durable_workflow.protocol.Value" || p.Version != "1" ||
		p.Fingerprint != hex.EncodeToString(SchemaFingerprint[:]) {
		t.Fatalf("protocol %+v is not the Avro Value schema v1", p)
	}
	if f.Framing.Encoding != "avro-single-object" {
		t.Fatalf("framing encoding %q", f.Framing.Encoding)
	}
	tagged, isTagged := parseTaggedValue(t, f.Value)

	switch f.FailurePolicy.Operation {
	case "decode_reject":
		if f.Framing.WireBase64 == nil || f.FailurePolicy.Error == nil {
			t.Fatal("decode_reject needs wire_base64 and error")
		}
		value, err := DecodeBlob(*f.Framing.WireBase64)
		var codecErr *Error
		if !errors.As(err, &codecErr) {
			t.Fatalf("decode accepted the frame as %#v (err %v); want %s", value.Interface(), err, *f.FailurePolicy.Error)
		}
		if string(codecErr.Code) != *f.FailurePolicy.Error {
			t.Fatalf("decode error %v, want %s", err, *f.FailurePolicy.Error)
		}
	case "round_trip":
		if f.Framing.WireBase64 == nil {
			t.Fatal("round_trip needs wire_base64")
		}
		wire := *f.Framing.WireBase64
		decoded, err := DecodeBlob(wire)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		again, err := EncodeBlob(decoded)
		if err != nil || again != wire {
			t.Fatalf("re-encode %q (%v), want %q", again, err, wire)
		}
		if isTagged {
			if !decoded.Equal(tagged) {
				t.Fatalf("decoded %#v, want %#v", decoded.Interface(), tagged.Interface())
			}
			if encoded, err := EncodeBlob(tagged); err != nil || encoded != wire {
				t.Fatalf("encode %q (%v), want %q", encoded, err, wire)
			}
		}
	case "encode_reject":
		if f.FailurePolicy.Error == nil {
			t.Fatal("encode_reject needs error")
		}
		if isTagged {
			_, err := EncodeValue(tagged)
			requireCode(t, err, Code(*f.FailurePolicy.Error))
		}
	default:
		t.Fatalf("unsupported failure_policy operation %q", f.FailurePolicy.Operation)
	}
}

// parseTaggedValue reads the shared tagged value form ({"type": "long",
// "value": "7"}, {"type": "array", "items": [...]}, ...). It reports false for
// a Go-specific value description, such as a struct or time input.
func parseTaggedValue(t *testing.T, raw json.RawMessage) (Value, bool) {
	t.Helper()
	var node struct {
		Type    string            `json:"type"`
		Value   json.RawMessage   `json:"value"`
		Base64  string            `json:"base64"`
		Items   []json.RawMessage `json:"items"`
		Entries []struct {
			Key   string          `json:"key"`
			Value json.RawMessage `json:"value"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(raw, &node); err != nil {
		t.Fatalf("tagged value: %v", err)
	}
	text := func() string {
		var s string
		if err := json.Unmarshal(node.Value, &s); err != nil {
			t.Fatalf("%s value must be a JSON string: %v", node.Type, err)
		}
		return s
	}
	switch node.Type {
	case "null":
		return Null(), true
	case "boolean":
		var b bool
		if err := json.Unmarshal(node.Value, &b); err != nil {
			t.Fatalf("boolean value: %v", err)
		}
		return Bool(b), true
	case "long":
		n, err := strconv.ParseInt(text(), 10, 64)
		if err != nil {
			t.Fatalf("long value: %v", err)
		}
		return Long(n), true
	case "double":
		f, err := strconv.ParseFloat(text(), 64)
		if err != nil {
			t.Fatalf("double value: %v", err)
		}
		return Double(f), true
	case "bytes":
		b, err := base64.StdEncoding.DecodeString(node.Base64)
		if err != nil {
			t.Fatalf("bytes value: %v", err)
		}
		return Bytes(b), true
	case "string":
		return String(text()), true
	case "array":
		items := make([]Value, 0, len(node.Items))
		for _, item := range node.Items {
			v, ok := parseTaggedValue(t, item)
			if !ok {
				return Value{}, false
			}
			items = append(items, v)
		}
		return Array(items...), true
	case "map":
		entries := make(map[string]Value, len(node.Entries))
		for _, e := range node.Entries {
			v, ok := parseTaggedValue(t, e.Value)
			if !ok {
				return Value{}, false
			}
			entries[e.Key] = v
		}
		return Map(entries), true
	default:
		return Value{}, false
	}
}
