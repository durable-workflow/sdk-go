package avro

import (
	"bytes"
	"encoding/base64"
	"errors"
	"math"
	"strings"
	"testing"
)

func frame(datum ...byte) []byte {
	out := append([]byte{}, singleObjectMagic[:]...)
	out = append(out, SchemaFingerprint[:]...)
	return append(out, datum...)
}

func requireCode(t *testing.T, err error, code Code) {
	t.Helper()
	if !errors.Is(err, &Error{Code: code}) {
		t.Fatalf("error %v, want code %s", err, code)
	}
}

func TestDecodeAcceptsNegativeBlockCounts(t *testing.T) {
	// An array block of -2 items with its byte size, then the end marker.
	got, err := DecodeValue(frame(0x0c, 0x03, 0x08, 0x04, 0x02, 0x04, 0x04, 0x00))
	if err != nil {
		t.Fatal(err)
	}
	if want := Array(Long(1), Long(2)); !got.Equal(want) {
		t.Fatalf("decoded %#v", got)
	}
	// A map split across two blocks; the second declares its 4-byte size.
	got, err = DecodeValue(frame(0x0e, 0x02, 0x02, 'b', 0x00, 0x01, 0x08, 0x02, 'a', 0x02, 0x01, 0x00))
	if err != nil {
		t.Fatal(err)
	}
	if want := Map(map[string]Value{"a": Bool(true), "b": Null()}); !got.Equal(want) {
		t.Fatalf("decoded %#v", got)
	}
}

// A negative block count carries the block's byte size, which must equal the
// bytes the block's items use.
func TestDecodeEnforcesDeclaredBlockSize(t *testing.T) {
	accepted := map[string]struct {
		data []byte
		want Value
	}{
		"exact array block": {frame(0x0c, 0x01, 0x02, 0x00, 0x00), Array(Null())},
		"exact map block":   {frame(0x0e, 0x01, 0x06, 0x02, 'k', 0x00, 0x00), Map(map[string]Value{"k": Null()})},
		"exact nested blocks": {
			frame(0x0c, 0x01, 0x0a, 0x0c, 0x01, 0x02, 0x00, 0x00, 0x00),
			Array(Array(Null())),
		},
		"exact map in array block": {
			frame(0x0c, 0x01, 0x0e, 0x0e, 0x01, 0x06, 0x02, 'k', 0x00, 0x00, 0x00),
			Array(Map(map[string]Value{"k": Null()})),
		},
	}
	for name, c := range accepted {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeValue(c.data)
			if err != nil {
				t.Fatal(err)
			}
			if !got.Equal(c.want) {
				t.Fatalf("decoded %#v", got)
			}
		})
	}

	refused := map[string][]byte{
		"array declares 0 bytes, uses 1":       frame(0x0c, 0x01, 0x00, 0x00, 0x00),
		"array declares 10 bytes past the end": frame(0x0c, 0x01, 0x14, 0x00, 0x00),
		"array declares 2 bytes, uses 1":       frame(0x0c, 0x01, 0x04, 0x00, 0x00, 0x00, 0x00),
		"array declares size far past the end": frame(0x0c, 0x01, 0xfe, 0xff, 0xff, 0xff, 0x0f, 0x00, 0x00),
		"map declares 0 bytes, uses 3":         frame(0x0e, 0x01, 0x00, 0x02, 'k', 0x00, 0x00),
		"map declares 2 bytes, uses 3":         frame(0x0e, 0x01, 0x04, 0x02, 'k', 0x00, 0x00),
		"map declares 10 bytes past the end":   frame(0x0e, 0x01, 0x14, 0x02, 'k', 0x00, 0x00),
		"nested inner block size wrong":        frame(0x0c, 0x01, 0x0a, 0x0c, 0x01, 0x00, 0x00, 0x00, 0x00),
		"nested outer block size wrong":        frame(0x0c, 0x01, 0x08, 0x0c, 0x01, 0x02, 0x00, 0x00, 0x00),
		"nested map block size wrong":          frame(0x0c, 0x01, 0x0e, 0x0e, 0x01, 0x04, 0x02, 'k', 0x00, 0x00, 0x00),
		"second block size wrong":              frame(0x0c, 0x01, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00),
	}
	for name, data := range refused {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeValue(data)
			requireCode(t, err, CodeInvalidPayloadFraming)
		})
	}
}

func TestDecodeRepeatedMapKeyKeepsLastValue(t *testing.T) {
	got, err := DecodeValue(frame(0x0e, 0x04, 0x02, 'k', 0x04, 0x02, 0x02, 'k', 0x04, 0x04, 0x00))
	if err != nil {
		t.Fatal(err)
	}
	if want := Map(map[string]Value{"k": Long(2)}); !got.Equal(want) {
		t.Fatalf("decoded %#v", got)
	}
}

func TestDecodeRefusesMalformedDatums(t *testing.T) {
	cases := map[string][]byte{
		"boolean byte 2":          frame(0x02, 0x02),
		"long over 64 bits":       frame(0x04, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02),
		"long over 10 bytes":      frame(0x04, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00),
		"negative bytes length":   frame(0x08, 0x01),
		"bytes length past end":   frame(0x08, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f),
		"array count past end":    frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0x0f),
		"array min block count":   frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
		"negative block size":     frame(0x0c, 0x01, 0x01, 0x00, 0x00),
		"truncated block size":    frame(0x0c, 0x01),
		"invalid utf-8 map key":   frame(0x0e, 0x02, 0x02, 0xff, 0x00, 0x00),
		"negative branch":         frame(0x01),
		"truncated map value":     frame(0x0e, 0x02, 0x02, 'k'),
		"truncated nested string": frame(0x0c, 0x02, 0x0a, 0x04, 'a'),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeValue(data)
			requireCode(t, err, CodeInvalidPayloadFraming)
		})
	}
}

func TestDecodeRefusesUnknownAndProtectedFingerprints(t *testing.T) {
	protected := append([]byte{0xc3, 0x01}, protectedValueFingerprint[:]...)
	_, err := DecodeValue(append(protected, 0x00))
	requireCode(t, err, CodePayloadEnvelopeUnsupported)

	other := frame(0x00)
	other[9] ^= 0xff
	_, err = DecodeValue(other)
	requireCode(t, err, CodeUnsupportedPayloadSchema)
	if !strings.Contains(err.Error(), "e2a33dff558022c8") {
		t.Fatalf("message %q does not name the fingerprint", err)
	}
}

func TestDecodeBlobRefusesNonStrictBase64(t *testing.T) {
	for _, blob := range []string{"wwHioz3/VYAiNwA", "wwHi oz3/VYAiNwA=", `{"value":null}`, "wwHioz3_VYAiNwA="} {
		_, err := DecodeBlob(blob)
		requireCode(t, err, CodeInvalidPayloadFraming)
	}
}

func TestNestingLimit(t *testing.T) {
	deep := Null()
	for range MaxDepth {
		deep = Array(deep)
	}
	data, err := EncodeValue(deep)
	if err != nil {
		t.Fatalf("encode at the limit: %v", err)
	}
	if _, err := DecodeValue(data); err != nil {
		t.Fatalf("decode at the limit: %v", err)
	}
	_, err = EncodeValue(Map(map[string]Value{"k": deep}))
	requireCode(t, err, CodeUnsupportedValueType)

	tooDeep := frame(bytes.Repeat([]byte{0x0c, 0x02}, MaxDepth+1)...)
	tooDeep = append(tooDeep, 0x00)
	tooDeep = append(tooDeep, bytes.Repeat([]byte{0x00}, MaxDepth+1)...)
	_, err = DecodeValue(tooDeep)
	requireCode(t, err, CodeInvalidPayloadFraming)
}

func TestEncodeRefusesInvalidValues(t *testing.T) {
	_, err := EncodeValue(Double(math.NaN()))
	requireCode(t, err, CodeNonFiniteFloat)
	_, err = EncodeValue(Array(Double(math.Inf(-1))))
	requireCode(t, err, CodeNonFiniteFloat)
	_, err = EncodeValue(String("\xff"))
	requireCode(t, err, CodeInvalidUTF8String)
	_, err = EncodeValue(Map(map[string]Value{"\xfe": Null()}))
	requireCode(t, err, CodeInvalidUTF8String)
	_, err = EncodeValue(Value{kind: 9})
	requireCode(t, err, CodeUnsupportedValueType)
	_, err = EncodeBlob(Double(math.Inf(1)))
	requireCode(t, err, CodeNonFiniteFloat)
}

func TestErrorFormatting(t *testing.T) {
	_, err := EncodeValue(Map(map[string]Value{"items": Array(Null(), String("\xff"))}))
	if got := err.Error(); got != "invalid_utf8_string: .items[1]: Avro Value strings must be valid UTF-8; use []byte for binary data" {
		t.Fatalf("error %q", got)
	}
	if errors.Is(err, &Error{Code: CodeNonFiniteFloat}) || errors.Is(err, errors.New("x")) {
		t.Fatal("Is matched a different error")
	}
}

func TestValueAccessors(t *testing.T) {
	m := Map(map[string]Value{"b": Long(2), "a": Long(1)})
	if m.Len() != 2 || Null().Len() != 0 || Array(Null()).Len() != 1 {
		t.Fatal("Len")
	}
	entries, ok := m.Entries()
	if !ok || entries[0].Key != "a" || entries[1].Key != "b" {
		t.Fatalf("entries %v", entries)
	}
	if v, ok := m.Lookup("b"); !ok || !v.Equal(Long(2)) {
		t.Fatal("Lookup b")
	}
	if _, ok := m.Lookup("c"); ok {
		t.Fatal("Lookup c")
	}
	if _, ok := Null().Lookup("a"); ok {
		t.Fatal("Lookup on null")
	}
	if b, ok := Bool(true).AsBool(); !ok || !b {
		t.Fatal("AsBool")
	}
	if n, ok := Long(-3).AsLong(); !ok || n != -3 {
		t.Fatal("AsLong")
	}
	if f, ok := Double(1.5).AsDouble(); !ok || f != 1.5 {
		t.Fatal("AsDouble")
	}
	if b, ok := Bytes(nil).AsBytes(); !ok || b == nil || len(b) != 0 {
		t.Fatal("AsBytes of empty bytes")
	}
	if _, ok := String("x").AsBytes(); ok {
		t.Fatal("AsBytes of string")
	}
	if s, ok := String("x").AsString(); !ok || s != "x" {
		t.Fatal("AsString")
	}
	if _, ok := Bytes([]byte("x")).AsString(); ok {
		t.Fatal("AsString of bytes")
	}
	items, ok := Array(Long(1)).Items()
	if !ok || len(items) != 1 {
		t.Fatal("Items")
	}
	if _, ok := m.Items(); ok {
		t.Fatal("Items of map")
	}
	if _, ok := Null().Entries(); ok {
		t.Fatal("Entries of null")
	}
	if !Null().IsNull() || Long(0).IsNull() {
		t.Fatal("IsNull")
	}
	if Kind(42).String() != "invalid" || KindMap.String() != "map" {
		t.Fatal("Kind.String")
	}
}

func TestValueEqual(t *testing.T) {
	negZero := math.Copysign(0, -1)
	pairs := []struct {
		a, b  Value
		equal bool
	}{
		{Null(), Null(), true},
		{Bool(true), Bool(false), false},
		{Long(1), Double(1), false},
		{Double(0), Double(negZero), false},
		{Bytes([]byte("a")), String("a"), false},
		{Array(Long(1)), Array(Long(1)), true},
		{Array(Long(1)), Array(Long(2)), false},
		{Map(map[string]Value{"a": Null()}), Map(map[string]Value{"b": Null()}), false},
		{Value{kind: 9}, Value{kind: 9}, false},
	}
	for i, p := range pairs {
		if p.a.Equal(p.b) != p.equal {
			t.Errorf("pair %d: Equal = %v", i, !p.equal)
		}
	}
}

func TestConstructorsCopyInputs(t *testing.T) {
	raw := []byte{1, 2}
	b := Bytes(raw)
	raw[0] = 9
	if got, _ := b.AsBytes(); got[0] != 1 {
		t.Fatal("Bytes kept a reference to its input")
	}
	items := []Value{Long(1)}
	a := Array(items...)
	items[0] = Long(2)
	if got, _ := a.Items(); !got[0].Equal(Long(1)) {
		t.Fatal("Array kept a reference to its input")
	}
}

func FuzzDecodeValue(f *testing.F) {
	for _, value := range goldenValues {
		data, err := EncodeValue(value)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Add(frame(0x0c, 0x03, 0x08, 0x04, 0x02, 0x04, 0x04, 0x00))
	f.Fuzz(func(t *testing.T, data []byte) {
		value, err := DecodeValue(data)
		if err != nil {
			var codecErr *Error
			if !errors.As(err, &codecErr) {
				t.Fatalf("non-codec error %T: %v", err, err)
			}
			return
		}
		again, err := EncodeValue(value)
		if err != nil {
			t.Fatalf("decoded value does not re-encode: %v", err)
		}
		roundTrip, err := DecodeValue(again)
		if err != nil || !roundTrip.Equal(value) {
			t.Fatalf("canonical re-encoding %x does not round-trip: %v", again, err)
		}
		blob := base64.StdEncoding.EncodeToString(again)
		if fromBlob, err := DecodeBlob(blob); err != nil || !fromBlob.Equal(value) {
			t.Fatalf("blob round trip: %v", err)
		}
	})
}
