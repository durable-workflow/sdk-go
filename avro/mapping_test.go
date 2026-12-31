package avro

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func mustValueOf(t *testing.T, v any) Value {
	t.Helper()
	value, err := ValueOf(v)
	if err != nil {
		t.Fatalf("ValueOf(%#v): %v", v, err)
	}
	return value
}

func checkMappingRegression(t *testing.T, name string, input any) {
	t.Helper()
	var fixture struct {
		Framing struct {
			WireBase64 string `json:"wire_base64"`
		} `json:"framing"`
		FailurePolicy struct {
			Error Code `json:"error"`
		} `json:"failure_policy"`
	}
	path := filepath.Join("..", "testdata", "codec-regressions", name+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	frame, err := Marshal(input)
	if fixture.FailurePolicy.Error != "" {
		requireCode(t, err, fixture.FailurePolicy.Error)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := base64.StdEncoding.EncodeToString(frame); got != fixture.Framing.WireBase64 {
		t.Errorf("wire frame = %q, want %q", got, fixture.Framing.WireBase64)
	}
}

func TestMappingStringsRefuseInvalidUTF8(t *testing.T) {
	type label string
	if got := mustValueOf(t, label("ok")); !got.Equal(String("ok")) {
		t.Fatalf("named string: %#v", got)
	}
	_, err := ValueOf("\xc3\x28")
	requireCode(t, err, CodeInvalidUTF8String)
	_, err = ValueOf(map[string]int{"\xff": 1})
	requireCode(t, err, CodeInvalidUTF8String)
	if got := mustValueOf(t, []byte("\xc3\x28")); got.Kind() != KindBytes {
		t.Fatalf("binary data must stay bytes, got %s", got.Kind())
	}
}

func TestMappingIntegersAreExact(t *testing.T) {
	cases := []struct {
		in   any
		want int64
	}{
		{int(-1), -1}, {int8(math.MinInt8), math.MinInt8}, {int16(math.MaxInt16), math.MaxInt16},
		{int32(math.MinInt32), math.MinInt32}, {int64(math.MinInt64), math.MinInt64},
		{uint8(math.MaxUint8), math.MaxUint8}, {uint16(math.MaxUint16), math.MaxUint16},
		{uint32(math.MaxUint32), math.MaxUint32}, {uint(42), 42}, {uint64(math.MaxInt64), math.MaxInt64},
	}
	for _, c := range cases {
		if got := mustValueOf(t, c.in); !got.Equal(Long(c.want)) {
			t.Errorf("%T(%v) -> %#v", c.in, c.in, got)
		}
	}
	for _, in := range []any{uint64(math.MaxInt64) + 1, uint64(math.MaxUint64), uint(math.MaxUint64)} {
		_, err := ValueOf(in)
		requireCode(t, err, CodeIntegerOverflow)
	}
	_, err := ValueOf(uintptr(1))
	requireCode(t, err, CodeUnsupportedValueType)
}

func TestMappingFloats(t *testing.T) {
	for _, in := range []any{math.NaN(), math.Inf(1), math.Inf(-1), float32(math.Inf(1))} {
		_, err := ValueOf(in)
		requireCode(t, err, CodeNonFiniteFloat)
	}
	negZero := math.Copysign(0, -1)
	data, err := Marshal(negZero)
	if err != nil {
		t.Fatal(err)
	}
	var back float64
	if err := Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if !math.Signbit(back) || back != 0 {
		t.Fatalf("negative zero became %v", back)
	}
	if got := mustValueOf(t, float32(0.5)); !got.Equal(Double(0.5)) {
		t.Fatalf("float32: %#v", got)
	}
}

func TestMappingBytesStayDistinctFromStrings(t *testing.T) {
	type blob []byte
	if got := mustValueOf(t, blob{1}); !got.Equal(Bytes([]byte{1})) {
		t.Fatalf("named []byte: %#v", got)
	}
	if got := mustValueOf(t, []byte{}); !got.Equal(Bytes(nil)) {
		t.Fatalf("empty []byte: %#v", got)
	}
	var s string
	requireCode(t, Bytes([]byte("x")).Decode(&s), CodeUnsupportedValueType)
	var b []byte
	requireCode(t, String("x").Decode(&b), CodeUnsupportedValueType)
	if err := Bytes([]byte("x")).Decode(&b); err != nil || string(b) != "x" {
		t.Fatalf("decode bytes: %q %v", b, err)
	}
	var named blob
	if err := Bytes(nil).Decode(&named); err != nil || named == nil || len(named) != 0 {
		t.Fatalf("decode empty bytes: %#v %v", named, err)
	}
	// An array of bytes is an array of longs, as in encoding/json.
	if got := mustValueOf(t, [2]byte{1, 2}); !got.Equal(Array(Long(1), Long(2))) {
		t.Fatalf("[2]byte: %#v", got)
	}
}

func TestMappingDistinguishesNilAndEmptyBytes(t *testing.T) {
	type blob []byte
	for _, input := range []any{[]byte(nil), blob(nil)} {
		if got := mustValueOf(t, input); !got.IsNull() {
			t.Errorf("nil %T encoded as %s", input, got.Kind())
		}
	}
	type payload struct {
		Data blob `json:"data"`
	}
	got := mustValueOf(t, payload{})
	if value, ok := got.Lookup("data"); !ok || !value.IsNull() {
		t.Errorf("nil bytes in struct encoded as %#v", got.Interface())
	}

	output := payload{Data: blob{1}}
	if err := got.Decode(&output); err != nil || output.Data != nil {
		t.Fatalf("null left bytes as %#v (%v)", output.Data, err)
	}
	checkMappingRegression(t, "avro-value-v1-empty-bytes", blob{})
}

func TestMappingDurationRequiresExplicitConversion(t *testing.T) {
	_, err := ValueOf(time.Second)
	requireCode(t, err, CodeUnsupportedValueType)
	_, err = ValueOf(struct{ Timeout time.Duration }{time.Second})
	requireCode(t, err, CodeUnsupportedValueType)
	var d time.Duration
	requireCode(t, Long(1).Decode(&d), CodeUnsupportedValueType)
}

func TestMappingNilAndEmptyCollections(t *testing.T) {
	cases := []struct {
		in   any
		want Value
	}{
		{[]int(nil), Null()},
		{[]int{}, Array()},
		{map[string]int(nil), Null()},
		{map[string]int{}, Map(nil)},
		{(*int)(nil), Null()},
		{[0]int{}, Array()},
	}
	for _, c := range cases {
		if got := mustValueOf(t, c.in); !got.Equal(c.want) {
			t.Errorf("%#v -> %#v, want %#v", c.in, got, c.want)
		}
	}

	ints := []int{1}
	if err := Null().Decode(&ints); err != nil || ints != nil {
		t.Fatalf("null into slice: %v %v", ints, err)
	}
	if err := Array().Decode(&ints); err != nil || ints == nil || len(ints) != 0 {
		t.Fatalf("[] into slice: %#v %v", ints, err)
	}
	m := map[string]int{"a": 1}
	if err := Null().Decode(&m); err != nil || m != nil {
		t.Fatalf("null into map: %v %v", m, err)
	}
}

func TestMappingMapKeysAreSortedAndStringOnly(t *testing.T) {
	in := map[string]int{}
	for _, k := range strings.Fields("q w e r t y u i o p a s d f g h j k l z x c v b n m é Z 0 10 9") {
		in[k] = len(k)
	}
	first, err := Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		again, err := Marshal(in)
		if err != nil || string(again) != string(first) {
			t.Fatal("map encoding is not deterministic")
		}
	}
	value, _ := DecodeValue(first)
	entries, _ := value.Entries()
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			t.Fatalf("keys out of order: %q before %q", entries[i-1].Key, entries[i].Key)
		}
	}

	type key string
	if got := mustValueOf(t, map[key]bool{"b": true, "a": false}); got.Len() != 2 {
		t.Fatalf("named string keys: %#v", got)
	}
	for _, in := range []any{map[int]string{1: "one"}, map[bool]int{}, map[[1]string]int{}} {
		_, err := ValueOf(in)
		requireCode(t, err, CodeInvalidMapKey)
	}
	var out map[int]string
	requireCode(t, Map(nil).Decode(&out), CodeInvalidMapKey)
}

type Base struct {
	ID     string `json:"id"`
	Shared string
}

type hidden struct {
	Promoted int `json:"promoted"`
}

type Order struct {
	Base
	*hidden
	Name     string            `json:"name"`
	Note     string            `json:"note,omitempty"`
	Skipped  string            `json:"-"`
	Dash     string            `json:"-,"`
	Total    int64             `json:"total"`
	When     time.Time         `json:"when,omitzero"`
	Tags     []string          `json:"tags"`
	Attrs    map[string]string `json:"attrs,omitempty"`
	Shared   string            `json:"shared"`
	internal string
}

func TestMappingStructsUseJSONTags(t *testing.T) {
	order := Order{
		Base:     Base{ID: "o-1", Shared: "base"},
		Name:     "book",
		Skipped:  "x",
		Dash:     "dash",
		Total:    3,
		Shared:   "top",
		internal: "secret",
	}
	got := mustValueOf(t, order)
	want := Map(map[string]Value{
		"id":     String("o-1"),
		"Shared": String("base"),
		"name":   String("book"),
		"-":      String("dash"),
		"total":  Long(3),
		"tags":   Null(),
		"shared": String("top"),
	})
	if !got.Equal(want) {
		t.Fatalf("got %#v\nwant %#v", got.Interface(), want.Interface())
	}

	var back Order
	if err := got.Decode(&back); err != nil {
		t.Fatal(err)
	}
	order.Skipped, order.internal = "", ""
	if !reflect.DeepEqual(back, order) {
		t.Fatalf("round trip:\n got %#v\nwant %#v", back, order)
	}

	withPromoted := mustValueOf(t, Order{hidden: &hidden{Promoted: 7}})
	if v, ok := withPromoted.Lookup("promoted"); !ok || !v.Equal(Long(7)) {
		t.Fatalf("promoted field: %#v", withPromoted.Interface())
	}
}

func TestMappingStructDecodeUnknownFields(t *testing.T) {
	type small struct {
		Name string `json:"name"`
	}
	value := Map(map[string]Value{"name": String("a"), "extra": Long(1)})
	var out small
	if err := value.Decode(&out); err != nil || out.Name != "a" {
		t.Fatalf("tolerant decode: %#v %v", out, err)
	}
	err := value.DecodeStrict(&out)
	requireCode(t, err, CodeUnknownField)
	if !strings.Contains(err.Error(), ".extra") {
		t.Fatalf("error %q does not name the key", err)
	}
	// Keys match exactly, not case-insensitively.
	requireCode(t, Map(map[string]Value{"Name": String("a")}).DecodeStrict(&out), CodeUnknownField)
}

func TestMappingStructFieldConflicts(t *testing.T) {
	type A struct{ X, Y int }
	type B struct {
		X int
		Y int `json:"Y"`
	}
	type both struct {
		A
		B
	}
	got := mustValueOf(t, both{A{1, 2}, B{3, 4}})
	if want := Map(map[string]Value{"Y": Long(4)}); !got.Equal(want) {
		t.Fatalf("conflicts: %#v", got.Interface())
	}
}

func TestMappingRepeatedEmbeddedTypeConflict(t *testing.T) {
	type Leaf struct{ Amount int }
	type Left struct{ Leaf }
	type Right struct{ Leaf }
	type Invoice struct {
		Left
		Right
		Currency string `json:"currency"`
	}
	invoice := Invoice{Left{Leaf{10}}, Right{Leaf{20}}, "USD"}
	checkMappingRegression(t, "go-ambiguous-embedded-field", invoice)
	input := Map(map[string]Value{"Amount": Long(42)})
	if err := input.Decode(&invoice); err != nil {
		t.Fatal(err)
	}
	if invoice.Left.Amount != 10 || invoice.Right.Amount != 20 {
		t.Errorf("ambiguous field was decoded: %+v", invoice)
	}
	requireCode(t, input.DecodeStrict(&invoice), CodeUnknownField)
}

type amountWithZero int

func (a amountWithZero) IsZero() bool { return a == -1 }

type pointerAmountWithZero int

func (a *pointerAmountWithZero) IsZero() bool { return *a == -1 }

func TestMappingStructOmitZeroMethod(t *testing.T) {
	type zeroTester interface{ IsZero() bool }
	type Invoice struct {
		Amount  amountWithZero         `json:"amount,omitzero"`
		Total   pointerAmountWithZero  `json:"total,omitzero"`
		Balance *pointerAmountWithZero `json:"balance,omitzero"`
		Deposit zeroTester             `json:"deposit,omitzero"`
		Code    string                 `json:"code"`
	}
	var nilAmount *pointerAmountWithZero
	invoice := Invoice{Amount: -1, Total: -1, Deposit: nilAmount, Code: "USD"}
	checkMappingRegression(t, "go-omitzero-method", invoice)
	amount := pointerAmountWithZero(0)
	invoice = Invoice{Balance: &amount, Deposit: amountWithZero(0), Code: "USD"}
	want := Map(map[string]Value{
		"amount": Long(0), "total": Long(0), "balance": Long(0), "deposit": Long(0), "code": String("USD"),
	})
	if got := mustValueOf(t, &invoice); !got.Equal(want) {
		t.Errorf("IsZero method must decide even for a Go zero value: %#v", got.Interface())
	}
}

func TestMappingStructStringOptionIsRefused(t *testing.T) {
	type quoted struct {
		N int `json:"n,string"`
	}
	_, err := ValueOf(quoted{})
	requireCode(t, err, CodeUnsupportedValueType)
	requireCode(t, Map(nil).Decode(&quoted{}), CodeUnsupportedValueType)
}

func TestMappingEmbeddedPointerAllocation(t *testing.T) {
	type Inner struct{ V int }
	type outer struct{ *Inner }
	var out outer
	if err := Map(map[string]Value{"V": Long(5)}).Decode(&out); err != nil || out.Inner == nil || out.V != 5 {
		t.Fatalf("embedded pointer: %#v %v", out, err)
	}
	var hiddenOuter Order
	err := Map(map[string]Value{"promoted": Long(1)}).Decode(&hiddenOuter)
	requireCode(t, err, CodeUnsupportedValueType)
}

func TestMappingTime(t *testing.T) {
	zone := time.FixedZone("", 5*3600+30*60)
	when := time.Date(2026, 12, 2, 10, 4, 5, 123456789, zone)
	if got := mustValueOf(t, when); !got.Equal(String("2026-12-02T10:04:05.123456789+05:30")) {
		t.Fatalf("time: %#v", got)
	}
	if got := mustValueOf(t, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)); !got.Equal(String("2026-01-02T03:04:05Z")) {
		t.Fatalf("utc time: %#v", got)
	}
	var back time.Time
	if err := String("2026-12-02T10:04:05.123456789+05:30").Decode(&back); err != nil || !back.Equal(when) {
		t.Fatalf("decode time: %v %v", back, err)
	}
	if _, offset := back.Zone(); offset != 5*3600+30*60 {
		t.Fatalf("offset %d", offset)
	}
	requireCode(t, String("2026-12-02T10:04:05").Decode(&back), CodeUnsupportedValueType)
	requireCode(t, Long(0).Decode(&back), CodeUnsupportedValueType)
	_, err := ValueOf(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))
	requireCode(t, err, CodeUnsupportedValueType)
}

func TestMappingTimeRefusesSubMinuteOffset(t *testing.T) {
	for _, offset := range []int{9*60 + 21, -9*60 - 21} {
		when := time.Date(1900, 1, 1, 12, 0, 0, 0, time.FixedZone("historic", offset))
		checkMappingRegression(t, "go-time-subminute-offset", when)
	}
}

func TestMappingAnyDecodesIntegersAsInt64(t *testing.T) {
	value := Map(map[string]Value{
		"n": Long(7), "f": Double(7), "s": String("x"), "b": Bytes([]byte{1}),
		"t": Bool(true), "z": Null(), "a": Array(Long(math.MaxInt64)),
	})
	var out any
	if err := value.Decode(&out); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"n": int64(7), "f": 7.0, "s": "x", "b": []byte{1},
		"t": true, "z": nil, "a": []any{int64(math.MaxInt64)},
	}
	if !reflect.DeepEqual(out, want) {
		t.Fatalf("got %#v", out)
	}
	if err := Null().Decode(&out); err != nil || out != nil {
		t.Fatalf("null into any: %v %v", out, err)
	}
	var stringer interface{ String() string }
	requireCode(t, Long(1).Decode(&stringer), CodeUnsupportedValueType)
}

func TestMappingDecodeNumbers(t *testing.T) {
	var i8 int8
	requireCode(t, Long(128).Decode(&i8), CodeIntegerOverflow)
	var u uint
	requireCode(t, Long(-1).Decode(&u), CodeIntegerOverflow)
	var u8 uint8
	requireCode(t, Long(256).Decode(&u8), CodeIntegerOverflow)
	if err := Long(255).Decode(&u8); err != nil || u8 != 255 {
		t.Fatal("uint8")
	}
	requireCode(t, Double(1).Decode(&i8), CodeUnsupportedValueType)

	var f64 float64
	if err := Long(1 << 53).Decode(&f64); err != nil || f64 != 1<<53 {
		t.Fatalf("exact long into float64: %v", err)
	}
	requireCode(t, Long(1<<53+1).Decode(&f64), CodeUnsupportedValueType)
	requireCode(t, Long(math.MaxInt64).Decode(&f64), CodeUnsupportedValueType)
	var f32 float32
	requireCode(t, Long(1<<24+1).Decode(&f32), CodeUnsupportedValueType)
	requireCode(t, Double(math.MaxFloat64).Decode(&f32), CodeUnsupportedValueType)
	requireCode(t, String("1").Decode(&f32), CodeUnsupportedValueType)
	if err := Double(0.25).Decode(&f32); err != nil || f32 != 0.25 {
		t.Fatal("float32")
	}
}

func TestMappingDecodeMismatchesAndTargets(t *testing.T) {
	var b bool
	requireCode(t, Long(1).Decode(&b), CodeUnsupportedValueType)
	requireCode(t, Null().Decode(&b), CodeUnsupportedValueType)
	var s string
	requireCode(t, Long(1).Decode(&s), CodeUnsupportedValueType)
	requireCode(t, Long(1).Decode(s), CodeUnsupportedValueType)
	requireCode(t, Long(1).Decode(nil), CodeUnsupportedValueType)
	requireCode(t, Long(1).Decode((*int)(nil)), CodeUnsupportedValueType)

	var arr [2]int
	requireCode(t, Array(Long(1)).Decode(&arr), CodeUnsupportedValueType)
	requireCode(t, Long(1).Decode(&arr), CodeUnsupportedValueType)
	if err := Array(Long(1), Long(2)).Decode(&arr); err != nil || arr != [2]int{1, 2} {
		t.Fatal("array")
	}
	requireCode(t, Array(String("x"), Long(2)).Decode(&arr), CodeUnsupportedValueType)
	var ints []int
	requireCode(t, Map(nil).Decode(&ints), CodeUnsupportedValueType)
	requireCode(t, Array(String("x")).Decode(&ints), CodeUnsupportedValueType)
	var m map[string]int
	requireCode(t, Array().Decode(&m), CodeUnsupportedValueType)
	requireCode(t, Map(map[string]Value{"a": String("x")}).Decode(&m), CodeUnsupportedValueType)
	var st struct{ A int }
	requireCode(t, Array().Decode(&st), CodeUnsupportedValueType)
	requireCode(t, Map(map[string]Value{"A": String("x")}).Decode(&st), CodeUnsupportedValueType)
	var ch chan int
	requireCode(t, Null().Decode(&ch), CodeUnsupportedValueType)

	var p *int
	if err := Long(4).Decode(&p); err != nil || p == nil || *p != 4 {
		t.Fatal("pointer allocation")
	}
	if err := Null().Decode(&p); err != nil || p != nil {
		t.Fatal("null into pointer")
	}
	var v Value
	if err := Long(4).Decode(&v); err != nil || !v.Equal(Long(4)) {
		t.Fatal("into Value")
	}
}

func TestMappingRefusesCustomEncodings(t *testing.T) {
	_, err := ValueOf(big.NewInt(1))
	requireCode(t, err, CodeUnsupportedValueType)
	type stamp struct{ time.Time }
	_, err = ValueOf(stamp{})
	requireCode(t, err, CodeUnsupportedValueType)
	var n big.Int
	requireCode(t, Long(1).Decode(&n), CodeUnsupportedValueType)
	for _, in := range []any{make(chan int), func() {}, complex(1, 2)} {
		_, err := ValueOf(in)
		requireCode(t, err, CodeUnsupportedValueType)
	}
}

func TestMappingValuesAndInterfaces(t *testing.T) {
	inner := Array(Long(1))
	if got := mustValueOf(t, inner); !got.Equal(inner) {
		t.Fatal("Value maps to itself")
	}
	if got := mustValueOf(t, &inner); !got.Equal(inner) {
		t.Fatal("*Value maps to its Value")
	}
	if got := mustValueOf(t, []any{inner, nil}); !got.Equal(Array(inner, Null())) {
		t.Fatalf("interfaces: %#v", got)
	}
}

func TestMappingRefusesPointerCycles(t *testing.T) {
	type node struct{ Next *node }
	n := &node{}
	n.Next = n
	_, err := ValueOf(n)
	requireCode(t, err, CodeUnsupportedValueType)
	_, err = Marshal(n)
	requireCode(t, err, CodeUnsupportedValueType)
}

func TestUnmarshalReportsFramingErrors(t *testing.T) {
	var out any
	requireCode(t, Unmarshal([]byte{0xc3}, &out), CodeInvalidPayloadFraming)
	data, err := Marshal(map[string]any{"n": 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := Unmarshal(data, &out); err != nil || !reflect.DeepEqual(out, map[string]any{"n": int64(1)}) {
		t.Fatalf("unmarshal: %#v %v", out, err)
	}
}

// An application's nested any values reach the same depth as the codec.
func TestValueOfCountsOnlyArraysAndMapsAsLevels(t *testing.T) {
	nested := func(levels int, around func(any) any) any {
		var value any
		for range levels {
			value = around(value)
		}
		return value
	}
	for name, around := range map[string]func(any) any{
		"maps":     func(value any) any { return map[string]any{"k": value} },
		"lists":    func(value any) any { return []any{value} },
		"pointers": func(value any) any { return &[]any{&value} },
	} {
		if _, err := Marshal(nested(MaxDepth, around)); err != nil {
			t.Errorf("%s: %d levels are refused: %.200v", name, MaxDepth, err)
		}
		_, err := Marshal(nested(MaxDepth+1, around))
		requireCode(t, err, CodeUnsupportedValueType)
	}

	var itself any
	itself = &itself
	_, err := Marshal(itself)
	requireCode(t, err, CodeUnsupportedValueType)
}
