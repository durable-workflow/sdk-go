package failure

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk"
)

const causesFixturePath = "../../../testdata/failures/activity-failure-causes-v1.json"

type causesFixture struct {
	Causes       json.RawMessage `json:"causes"`
	EncodedBytes int             `json:"encoded_causes_bytes"`
}

func v1() Bounds {
	return ParseBounds(json.RawMessage(`{"version":1,"max_causes":8,"max_encoded_bytes":16384,"max_type_bytes":128,"max_message_bytes":2048}`))
}

func readCausesFixture(t *testing.T) (causesFixture, []Cause) {
	t.Helper()
	raw, err := os.ReadFile(causesFixturePath)
	if err != nil {
		t.Fatal(err)
	}
	var fixture causesFixture
	var causes []Cause
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(fixture.Causes, &causes); err != nil || len(causes) != 2 {
		t.Fatalf("fixture causes: %v", err)
	}
	return fixture, causes
}

// serverEncoding is the compact JSON the Server measures, built
// independently of EncodedSize: Go's encoder without HTML escaping, with
// U+2028 and U+2029 restored to literal text.
func serverEncoding(t *testing.T, list []Cause) []byte {
	t.Helper()
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(list); err != nil {
		t.Fatal(err)
	}
	encoded := bytes.TrimSuffix(buffer.Bytes(), []byte("\n"))
	encoded = bytes.ReplaceAll(encoded, []byte(`\u2028`), []byte("\u2028"))
	return bytes.ReplaceAll(encoded, []byte(`\u2029`), []byte("\u2029"))
}

func listSize(list []Cause) int {
	size := len("[]")
	for i, cause := range list {
		if i > 0 {
			size++
		}
		size += EncodedSize(cause)
	}
	return size
}

func TestTheSharedTwoCauseVectorIsSentWholeAt173Bytes(t *testing.T) {
	fixture, causes := readCausesFixture(t)
	list := Bound(causes, v1())
	if !reflect.DeepEqual(list, causes) {
		t.Fatalf("bounded list = %#v", list)
	}
	encoded := serverEncoding(t, list)
	if fixture.EncodedBytes != 173 || listSize(list) != 173 || len(encoded) != 173 {
		t.Fatalf("fixture %d, measured %d, encoded %d bytes; want 173", fixture.EncodedBytes, listSize(list), len(encoded))
	}
	if !bytes.Equal(encoded, compact(t, fixture.Causes)) {
		t.Fatalf("encoded list %s differs from the fixture", encoded)
	}
}

func compact(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, raw); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func TestEncodedSizeMatchesTheServerMeasurement(t *testing.T) {
	for _, text := range []string{
		"plain", `quote " and \ backslash`, "\b\f\n\r\t", "\x00\x01\x1f\x7f", "<&> stay literal",
		"solidus / stays literal", "line\u2028para\u2029sep", "caf\u00e9 \u8d26\u672c \U0001f600", "\ufffd",
	} {
		list := []Cause{{Type: "t", Message: text}}
		if got, want := listSize(list), len(serverEncoding(t, list)); got != want {
			t.Errorf("%q measured %d bytes, the Server encoding has %d", text, got, want)
		}
	}
}

func TestPortableChainMapsConsecutiveCausesBelowTheReportedLayer(t *testing.T) {
	_, causes := readCausesFixture(t)
	inner := &durableworkflow.FailureCause{Type: causes[1].Type, Message: causes[1].Message, Cause: errors.New("not portable")}
	outer := &durableworkflow.FailureCause{Type: causes[0].Type, Message: causes[0].Message, Cause: inner}
	reported := &durableworkflow.ApplicationError{Type: "ledger.limit_exceeded", Message: "The ledger limit was exceeded", Cause: outer}

	for name, err := range map[string]error{
		"direct":           reported,
		"wrapped report":   fmt.Errorf("activity: %w", reported),
		"classified outer": &durableworkflow.ApplicationError{Type: "outer", Message: "outer", Cause: reported},
		"joined report":    errors.Join(errors.New("other"), reported),
	} {
		if got := PortableChain(err); !reflect.DeepEqual(got, causes) {
			t.Errorf("%s: chain = %#v", name, got)
		}
	}

	// The reported layer is the innermost ApplicationError, so causes above
	// it are not part of its chain.
	below := &durableworkflow.ApplicationError{Type: "inner", Message: "inner"}
	above := &durableworkflow.ApplicationError{Type: "outer", Message: "outer",
		Cause: &durableworkflow.FailureCause{Type: "t", Message: "m", Cause: below}}
	if got := PortableChain(above); got != nil {
		t.Errorf("causes above the reported layer = %#v", got)
	}

	for name, cause := range map[string]error{
		"no cause":        nil,
		"plain error":     errors.New("plain"),
		"fmt wrapper":     fmt.Errorf("wrap: %w", outer),
		"errors.Join":     errors.Join(outer),
		"multiple %w":     fmt.Errorf("%w %w", outer, inner),
		"typed nil cause": (*durableworkflow.FailureCause)(nil),
	} {
		err := &durableworkflow.ApplicationError{Type: "t", Message: "m", Cause: cause}
		if got := PortableChain(err); got != nil {
			t.Errorf("%s: chain = %#v, want none", name, got)
		}
	}

	// A multiple unwrap below a cause ends the list after that cause.
	first := &durableworkflow.FailureCause{Type: "a", Message: "1", Cause: errors.Join(inner)}
	if got := PortableChain(&durableworkflow.ApplicationError{Type: "t", Message: "m", Cause: first}); !reflect.DeepEqual(got, []Cause{{"a", "1"}}) {
		t.Errorf("join below a cause: chain = %#v", got)
	}

	if got := PortableChain(errors.New("unclassified")); got != nil {
		t.Errorf("unclassified error: chain = %#v", got)
	}
}

func TestParseBoundsRequiresVersionOneAndPositiveIntegerBounds(t *testing.T) {
	valid := `{"version":1,"max_causes":8,"max_encoded_bytes":16384,"max_type_bytes":128,"max_message_bytes":2048}`
	if got := ParseBounds(json.RawMessage(valid)); got != (Bounds{8, 16384, 128, 2048}) || !got.Enabled() {
		t.Fatalf("v1 descriptor = %+v", got)
	}
	for _, raw := range []string{
		``, `null`, `true`, `[]`, `{}`, `"v1"`,
		strings.Replace(valid, `"version":1`, `"version":2`, 1),
		strings.Replace(valid, `"version":1`, `"version":"1"`, 1),
		strings.Replace(valid, `"version":1`, `"version":1.0`, 1),
		strings.Replace(valid, `"version":1`, `"version":1e0`, 1),
		strings.Replace(valid, `"max_causes":8`, `"max_causes":0`, 1),
		strings.Replace(valid, `"max_encoded_bytes":16384`, `"max_encoded_bytes":-1`, 1),
		strings.Replace(valid, `"max_type_bytes":128`, `"max_type_bytes":"128"`, 1),
		strings.Replace(valid, `"max_message_bytes":2048`, `"max_message_bytes":null`, 1),
		strings.Replace(valid, `"max_message_bytes":2048`, `"max_message_bytes":2048.5`, 1),
		strings.Replace(valid, `,"max_causes":8`, ``, 1),
	} {
		if got := ParseBounds(json.RawMessage(raw)); got.Enabled() || got != (Bounds{}) {
			t.Errorf("descriptor %s enabled %+v", raw, got)
		}
	}
	narrow := `{"version":1,"max_causes":2,"max_encoded_bytes":100,"max_type_bytes":10,"max_message_bytes":20}`
	if got := ParseBounds(json.RawMessage(narrow)); got != (Bounds{2, 100, 10, 20}) {
		t.Errorf("narrowed descriptor = %+v", got)
	}
	wide := `{"version":1,"max_causes":80,"max_encoded_bytes":163840,"max_type_bytes":99999999999999999999,"max_message_bytes":20480}`
	if got := ParseBounds(json.RawMessage(wide)); got != (Bounds{8, 16384, 128, 2048}) {
		t.Errorf("a descriptor raised the v1 bounds: %+v", got)
	}
}

func TestBoundKeepsTheLongestAdmissiblePrefix(t *testing.T) {
	ok := func(n int) Cause { return Cause{Type: fmt.Sprintf("t%d", n), Message: fmt.Sprintf("m%d", n)} }
	nine := make([]Cause, 9)
	for i := range nine {
		nine[i] = ok(i)
	}
	if got := Bound(nine, v1()); len(got) != 8 || !reflect.DeepEqual(got, nine[:8]) {
		t.Fatalf("nine causes kept %d", len(got))
	}
	if got := Bound(nine, Bounds{}); got != nil {
		t.Fatalf("no descriptor kept %#v", got)
	}
}

func TestBoundStopsAtTheFirstCauseTheServerWouldRefuse(t *testing.T) {
	ok := func(n int) Cause { return Cause{Type: fmt.Sprintf("t%d", n), Message: fmt.Sprintf("m%d", n)} }
	for name, bad := range map[string]Cause{
		"empty type":                 {Type: "", Message: "m"},
		"empty message":              {Type: "t", Message: ""},
		"ascii whitespace":           {Type: " \t\r\n\v\f", Message: "m"},
		"laravel invisible set":      {Type: "t", Message: "\ufeff\u3000\u200b\u2800\u3164\U000e0020\u00ad"},
		"musical symbol filler":      {Type: "\U0001d159\U0001d173", Message: "m"},
		"nul":                        {Type: "t", Message: "a\x00b"},
		"invalid UTF-8":              {Type: "t", Message: "bad \xff byte"},
		"type over 128 bytes":        {Type: strings.Repeat("t", 129), Message: "m"},
		"message over 2048 bytes":    {Type: "t", Message: strings.Repeat("\u00e9", 1025)},
		"type of multibyte overflow": {Type: strings.Repeat("\u8d26", 43), Message: "m"},
	} {
		chain := []Cause{ok(0), bad, ok(2)}
		if got := Bound(chain, v1()); !reflect.DeepEqual(got, []Cause{ok(0)}) {
			t.Errorf("%s: kept %#v", name, got)
		}
		if got := Bound([]Cause{bad}, v1()); got != nil {
			t.Errorf("%s alone: kept %#v, want no list", name, got)
		}
	}
}

func TestBoundKeepsAdmissibleStringsExactly(t *testing.T) {
	// Whitespace outside the Server's set is content, and outer whitespace
	// is preserved exactly at the byte limits.
	for _, kept := range []Cause{
		{Type: strings.Repeat("t", 128), Message: " " + strings.Repeat("\u00e9", 1023) + " "},
		{Type: "\u180f", Message: "\u3001"},
		{Type: "t", Message: "\u0080"},
	} {
		if got := Bound([]Cause{kept}, v1()); !reflect.DeepEqual(got, []Cause{kept}) {
			t.Errorf("%q was not kept exactly: %#v", kept, got)
		}
	}
}

func TestBoundStopsBeforeTheEncodedSizeLimit(t *testing.T) {
	// Eight maximal messages exceed 16 KiB, so the list stops before the
	// cause that would cross the bound.
	large := make([]Cause, 8)
	for i := range large {
		large[i] = Cause{Type: fmt.Sprintf("t%d", i), Message: strings.Repeat("m", 2048)}
	}
	got := Bound(large, v1())
	if len(got) != 7 || listSize(got) > 16384 || listSize(large) <= 16384 {
		t.Fatalf("large list kept %d causes, %d bytes", len(got), listSize(got))
	}

	// Escapes count: a message of quotes doubles in size.
	tight := v1()
	tight.MaxEncodedBytes = 40
	if got := Bound([]Cause{{Type: "t", Message: strings.Repeat(`"`, 7)}}, tight); got != nil {
		t.Errorf("40-byte bound kept %#v", got)
	}
	if got := Bound([]Cause{{Type: "t", Message: strings.Repeat(`"`, 6) + "x"}}, tight); len(got) != 1 || listSize(got) != 40 {
		t.Errorf("a list of exactly 40 bytes was not kept: %#v", got)
	}
	if got := Bound(nil, v1()); got != nil {
		t.Errorf("an empty chain produced %#v", got)
	}
}

func TestCausesNeverChangeTheReportedFailure(t *testing.T) {
	_, causes := readCausesFixture(t)
	plain := &durableworkflow.ApplicationError{
		Type: "ledger.limit_exceeded", Message: "The ledger limit was exceeded", Details: int64(7),
	}
	chained := *plain
	chained.Cause = &durableworkflow.FailureCause{Type: causes[0].Type, Message: causes[0].Message,
		Cause: &durableworkflow.FailureCause{Type: causes[1].Type, Message: causes[1].Message}}
	want, _, err := ReportApplication(plain)
	if err != nil {
		t.Fatal(err)
	}
	got, classified, err := ReportApplication(&chained)
	if err != nil || !classified || !reflect.DeepEqual(got, want) || got.NonRetryable ||
		got.Details == nil || got.Details.Blob != "wwHioz3/VYAiNwQO" {
		t.Fatalf("chained report = %#v, want %#v", got, want)
	}
	// A cause is not an ApplicationError, so it never classifies a failure.
	if classified, _ := ClassifyApplication(chained.Cause); classified != nil {
		t.Fatalf("a FailureCause classified as %#v", classified)
	}
}
