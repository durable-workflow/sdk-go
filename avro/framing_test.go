package avro

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// The shared framing vectors are vendored unmodified in schema/ from
// https://github.com/durable-workflow/.github/blob/main/conformance/payloads/avro-value-framing-v1.json.
var framingPath = filepath.Join("..", "schema", "avro-value-framing-v1.json")

type framingFixture struct {
	FixtureSchema string `json:"fixture_schema"`
	Valid         []struct {
		ID         string `json:"id"`
		WireBase64 string `json:"wire_base64"`
	} `json:"valid"`
	Invalid []struct {
		ID         string `json:"id"`
		WireBase64 string `json:"wire_base64"`
		Error      string `json:"error"`
		Cause      string `json:"cause"`
	} `json:"invalid"`
}

func loadFraming(t *testing.T) framingFixture {
	t.Helper()
	data, err := os.ReadFile(framingPath)
	if err != nil {
		t.Fatalf("read framing vectors: %v", err)
	}
	var fixture framingFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("parse framing vectors: %v", err)
	}
	if fixture.FixtureSchema != "durable-workflow.avro-value-framing/v1" || len(fixture.Valid) == 0 || len(fixture.Invalid) == 0 {
		t.Fatalf("unexpected framing vectors %q", fixture.FixtureSchema)
	}
	return fixture
}

func TestFramingVectorsDecodeOnlyCompleteCanonicalFrames(t *testing.T) {
	fixture := loadFraming(t)
	for _, c := range fixture.Valid {
		value, err := DecodeBlob(c.WireBase64)
		if err != nil {
			t.Fatalf("%s: %v", c.ID, err)
		}
		blob, err := EncodeBlob(value)
		if err != nil || blob != c.WireBase64 {
			t.Fatalf("%s re-encodes to %q, %v", c.ID, blob, err)
		}
	}
	causes := map[string]bool{}
	for _, c := range fixture.Invalid {
		causes[c.Cause] = true
		value, err := DecodeBlob(c.WireBase64)
		var codecError *Error
		if !errors.As(err, &codecError) || string(codecError.Code) != c.Error {
			t.Fatalf("%s decoded to %v with error %v; want %s", c.ID, value, err, c.Error)
		}
	}
	for _, cause := range []string{"trailing_bytes", "truncated", "base64_text"} {
		if !causes[cause] {
			t.Fatalf("framing vectors have no %s case", cause)
		}
	}
}
