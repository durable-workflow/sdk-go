package avrojson

import (
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/avro"
)

func TestNormalizeReplacesOnlyAvroJSONEnvelopes(t *testing.T) {
	value := avro.Map(map[string]avro.Value{"é": avro.Long(1), "b": avro.Double(-0.5), "a": avro.Bytes([]byte{0, 0xff})})
	canonical := blobOf(t, value)
	datum, err := Datum(canonical)
	if err != nil {
		t.Fatal(err)
	}
	// The Server may write members in any order and with whitespace.
	envelope := `{ "value" : ` + string(datum) + `, "codec":"avro-json" }`
	binary := `{"codec":"avro","blob":"` + blobOf(t, avro.String("kept")) + `"}`
	answer := `{"task":{"arguments":` + envelope + `,"note":"avro-json is plain text here","n":1.50,` +
		`"history_events":[{"payload":{"result":` + envelope + `,"other":` + binary + `}},{"payload":{"codec":"avro-json-like"}}]}}`
	normalized, count, err := Normalize([]byte(answer))
	if err != nil || count != 2 {
		t.Fatalf("Normalize = %d envelopes, %v", count, err)
	}
	replaced := `{"codec":"avro","blob":"` + canonical + `"}`
	want := strings.ReplaceAll(answer, envelope, replaced)
	if string(normalized) != want {
		t.Fatalf("Normalize =\n%s\nwant\n%s", normalized, want)
	}
}

func TestNormalizeKeepsAnswersWithoutEnvelopes(t *testing.T) {
	for _, answer := range []string{
		`{"task":null}`,
		`{"message":"avro-json"}`,
		`[{"codec":"avro","blob":"wwHioz3/VYAiNwA="}, "avro-json"]`,
		`{"codec":{"avro-json":true}}`,
	} {
		normalized, count, err := Normalize([]byte(answer))
		if err != nil || count != 0 || string(normalized) != answer {
			t.Fatalf("Normalize(%s) = %s, %d, %v", answer, normalized, count, err)
		}
	}
}

func TestNormalizeReplacesTheOutermostEnvelope(t *testing.T) {
	// A map datum can hold a member named codec; the outer envelope is
	// converted whole.
	value := avro.Map(map[string]avro.Value{"codec": avro.String("avro-json")})
	datum, err := Datum(blobOf(t, value))
	if err != nil {
		t.Fatal(err)
	}
	normalized, count, err := Normalize([]byte(`[{"codec":"avro-json","value":` + string(datum) + `}]`))
	if err != nil || count != 1 || string(normalized) != `[{"codec":"avro","blob":"`+blobOf(t, value)+`"}]` {
		t.Fatalf("Normalize = %s, %d, %v", normalized, count, err)
	}
}

func TestNormalizeRefusesInvalidEnvelopes(t *testing.T) {
	for _, answer := range []string{
		`{"codec":"avro-json"}`,
		`{"codec":"avro-json","value":{"value":null},"blob":"x"}`,
		`{"codec":"avro-json","value":{"value":7}}`,
		`{"codec":"avro-json","value":{"value":{"durable_workflow.protocol.MapValue":{"entries":{"x":{"value":null},"x":{"value":null}}}}}}`,
		`{"codec":"avro-json","codec":"avro-json","value":{"value":null}}`,
		`{"codec":"avro-json","value":{"value":null}} {}`,
		`{"codec":"avro-json","value":`,
	} {
		if normalized, _, err := Normalize([]byte(answer)); err == nil {
			t.Fatalf("Normalize(%s) = %s; want an error", answer, normalized)
		}
	}
}

func TestNormalizeGivesTheStoredFrames(t *testing.T) {
	// The Server projects each stored frame with its maps in entry order. A
	// map another SDK wrote out of key order converts back to that frame, so
	// the normalized answer is the binary answer byte for byte.
	for _, set := range vectorSets {
		for _, vector := range readVectors(t, set).Valid {
			if set == vectorsV1 && vector.ID == "nested-map-reversed" {
				// v1 pins key-order bytes for members sent in another order.
				continue
			}
			projected := `{"task":{"signal_arguments":{"codec":"avro-json","value":` + vector.AvroJSON + `},"n":1}}`
			binary := `{"task":{"signal_arguments":{"codec":"avro","blob":"` + vector.Wire + `"},"n":1}}`
			normalized, count, err := Normalize([]byte(projected))
			if err != nil || count != 1 || string(normalized) != binary {
				t.Fatalf("%s %s: Normalize = %s, %d, %v; want %s", set.file, vector.ID, normalized, count, err, binary)
			}
		}
	}
}
