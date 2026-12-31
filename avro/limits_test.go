package avro

import (
	"bytes"
	"encoding/base64"
	"math"
	"runtime"
	"slices"
	"testing"
)

// nullArrayFrame returns the frame of an array of n nulls in one block.
func nullArrayFrame(n int) []byte {
	data := frame(0x0c)
	data = appendLong(data, int64(n))
	data = append(data, bytes.Repeat([]byte{0x00}, n)...)
	return append(data, 0x00)
}

// nestedArrayFrame returns the frame of levels arrays, each holding the next,
// around a null.
func nestedArrayFrame(levels int) []byte {
	data := frame(bytes.Repeat([]byte{0x0c, 0x02}, levels)...)
	data = append(data, 0x00)
	return append(data, bytes.Repeat([]byte{0x00}, levels)...)
}

func TestDecodeOptionsDefaults(t *testing.T) {
	for _, o := range []DecodeOptions{{}, {MaxValues: -1, MaxDepth: -1}, {MaxDepth: MaxDepth + 1}} {
		if o.maxValues() != DefaultMaxValues || o.maxDepth() != MaxDepth {
			t.Fatalf("%+v selects %d values and depth %d", o, o.maxValues(), o.maxDepth())
		}
	}
	if DefaultMaxValues != 1_048_576 || MaxDepth != 1024 {
		t.Fatalf("defaults changed: %d values, depth %d; every SDK must share them", DefaultMaxValues, MaxDepth)
	}
}

// Each Value counts once, whatever its kind, and so does each map key.
func TestDecodeValueLimitCountsValuesAndKeys(t *testing.T) {
	cases := map[string]struct {
		value Value
		count int
	}{
		"scalar":        {Long(7), 1},
		"empty array":   {Array(), 1},
		"array":         {Array(Null(), Bool(true), String("s")), 4},
		"map":           {Map(map[string]Value{"a": Null(), "b": Long(1)}), 5},
		"nested":        {Array(Map(map[string]Value{"k": Array(Null())}), Bytes(nil)), 6},
		"empty map":     {Map(nil), 1},
		"map of arrays": {Map(map[string]Value{"a": Array(), "b": Array(Long(1), Long(2))}), 7},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			data, err := EncodeValue(c.value)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeOptions{MaxValues: c.count}.DecodeValue(data)
			if err != nil || !got.Equal(c.value) {
				t.Fatalf("at the limit of %d: %v", c.count, err)
			}
			_, err = DecodeOptions{MaxValues: c.count - 1}.DecodeValue(data)
			if c.count == 1 {
				// A limit of zero selects the default.
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			requireCode(t, err, CodeValueLimitExceeded)
		})
	}
}

// A repeated map key still counts each decoded key and value.
func TestDecodeValueLimitCountsRepeatedMapKeys(t *testing.T) {
	data := frame(0x0e, 0x04, 0x02, 'k', 0x04, 0x02, 0x02, 'k', 0x04, 0x04, 0x00)
	if _, err := (DecodeOptions{MaxValues: 5}).DecodeValue(data); err != nil {
		t.Fatal(err)
	}
	_, err := DecodeOptions{MaxValues: 4}.DecodeValue(data)
	requireCode(t, err, CodeValueLimitExceeded)
}

// Arrays up to the default limit still decode; one more value is refused.
func TestDecodeValueDefaultLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("decodes a million values")
	}
	// The array itself is one value, so it may hold one item fewer.
	largest := nullArrayFrame(DefaultMaxValues - 1)
	value, err := DecodeValue(largest)
	if err != nil {
		t.Fatalf("decode at the default limit: %v", err)
	}
	if value.Len() != DefaultMaxValues-1 {
		t.Fatalf("decoded %d items", value.Len())
	}
	_, err = DecodeValue(nullArrayFrame(DefaultMaxValues))
	requireCode(t, err, CodeValueLimitExceeded)
	_, err = DecodeBlob(base64.StdEncoding.EncodeToString(nullArrayFrame(DefaultMaxValues)))
	requireCode(t, err, CodeValueLimitExceeded)
	var out []any
	requireCode(t, Unmarshal(nullArrayFrame(DefaultMaxValues), &out), CodeValueLimitExceeded)
	// Raising the limit admits the larger frame.
	if _, err := (DecodeOptions{MaxValues: DefaultMaxValues + 1}).DecodeValue(nullArrayFrame(DefaultMaxValues)); err != nil {
		t.Fatal(err)
	}
}

// A small frame cannot declare millions of items: each one needs a byte, so
// the block count check refuses the frame before any item is decoded, and the
// value limit stops a frame that spends a byte on every item.
func TestDecodeRefusesManyCheapItems(t *testing.T) {
	_, err := DecodeValue(frame(0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00)) // 1,000,000 nulls declared, one present
	requireCode(t, err, CodeBlockCountExceedsInput)

	// Many small blocks of nulls, each honest, add up past the limit.
	data := frame(0x0c)
	for range 64 {
		data = append(data, 0x02, 0x00)
	}
	data = append(data, 0x00)
	_, err = DecodeOptions{MaxValues: 64}.DecodeValue(data)
	requireCode(t, err, CodeValueLimitExceeded)
	if _, err := (DecodeOptions{MaxValues: 65}).DecodeValue(data); err != nil {
		t.Fatal(err)
	}
}

// The value count belongs to one decode call, not to the options or the
// process.
func TestDecodeValueLimitIsPerCall(t *testing.T) {
	options := DecodeOptions{MaxValues: 4}
	data := nullArrayFrame(3)
	for range 3 {
		if _, err := options.DecodeValue(data); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDecodeRefusesBlockCountBeyondInput(t *testing.T) {
	cases := map[string][]byte{
		"array count past end":                frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0x0f),
		"array count one past end":            frame(0x0c, 0x06, 0x00, 0x00),
		"map count past end":                  frame(0x0e, 0x80, 0x89, 0x7a, 0x00, 0x00, 0x00),
		"max int64 array count":               frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
		"negative count past declared bytes":  frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0x0f, 0x00, 0x00),
		"second block count past end":         frame(0x0c, 0x02, 0x00, 0x80, 0x89, 0x7a, 0x00),
		"nested count past end":               frame(0x0c, 0x02, 0x0c, 0x80, 0x89, 0x7a, 0x00, 0x00),
		"negative max int64 with size in end": frame(0x0c, 0xfd, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x02, 0x00, 0x00),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeValue(data)
			requireCode(t, err, CodeBlockCountExceedsInput)
		})
	}
}

// Counts that cannot be read as a block count are framing errors.
func TestDecodeRefusesInvalidBlockCounts(t *testing.T) {
	cases := map[string][]byte{
		"min int64 array count":     frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
		"min int64 map count":       frame(0x0e, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01),
		"count over 64 bits":        frame(0x0c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02),
		"count over 10 bytes":       frame(0x0c, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00),
		"block size over 64 bits":   frame(0x0c, 0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02),
		"max int64 block size":      frame(0x0c, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x00, 0x00),
		"negative block size":       frame(0x0c, 0x01, 0x01, 0x00, 0x00),
		"truncated count":           frame(0x0c, 0x80),
		"block size past remaining": frame(0x0c, 0x01, 0x14, 0x00, 0x00),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeValue(data)
			requireCode(t, err, CodeInvalidPayloadFraming)
		})
	}
}

// A hostile block count is refused before it drives any allocation.
func TestDecodeBlockCountRefusalDoesNotAllocate(t *testing.T) {
	data := frame(0x0c, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range 100 {
		if _, err := DecodeValue(data); err == nil {
			t.Fatal("decode accepted a count of math.MaxInt64")
		}
	}
	runtime.ReadMemStats(&after)
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
		t.Fatalf("100 refusals allocated %d bytes", grown)
	}
}

func TestDecodeDepthLimitIsConfigurable(t *testing.T) {
	if _, err := DecodeValue(nestedArrayFrame(MaxDepth)); err != nil {
		t.Fatalf("default limit refuses %d levels: %v", MaxDepth, err)
	}
	_, err := DecodeValue(nestedArrayFrame(MaxDepth + 1))
	requireCode(t, err, CodeInvalidPayloadFraming)

	// The Server's Avro JSON limit.
	server := DecodeOptions{MaxDepth: 64}
	if _, err := server.DecodeValue(nestedArrayFrame(64)); err != nil {
		t.Fatalf("limit 64 refuses 64 levels: %v", err)
	}
	_, err = server.DecodeValue(nestedArrayFrame(65))
	requireCode(t, err, CodeInvalidPayloadFraming)
	deepMap := frame(0x0e, 0x02, 0x02, 'k', 0x0e, 0x02, 0x02, 'k', 0x00, 0x00, 0x00)
	if _, err := (DecodeOptions{MaxDepth: 2}).DecodeValue(deepMap); err != nil {
		t.Fatal(err)
	}
	_, err = DecodeOptions{MaxDepth: 1}.DecodeValue(deepMap)
	requireCode(t, err, CodeInvalidPayloadFraming)

	// The limit can't be raised past what the encoder writes.
	_, err = DecodeOptions{MaxDepth: 2 * MaxDepth}.DecodeValue(nestedArrayFrame(MaxDepth + 1))
	requireCode(t, err, CodeInvalidPayloadFraming)
}

// The value limit holds for values that nest instead of growing one array.
func TestDecodeValueLimitCountsNestedValues(t *testing.T) {
	_, err := DecodeOptions{MaxValues: 100}.DecodeValue(nestedArrayFrame(100))
	requireCode(t, err, CodeValueLimitExceeded)
	if _, err := (DecodeOptions{MaxValues: 101}).DecodeValue(nestedArrayFrame(100)); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeOptionsDecodeBlobAndUnmarshal(t *testing.T) {
	data := nullArrayFrame(3)
	blob := base64.StdEncoding.EncodeToString(data)
	tight := DecodeOptions{MaxValues: 3}
	_, err := tight.DecodeBlob(blob)
	requireCode(t, err, CodeValueLimitExceeded)
	var out []any
	requireCode(t, tight.Unmarshal(data, &out), CodeValueLimitExceeded)
	_, err = tight.DecodeBlob("")
	requireCode(t, err, CodeInvalidPayloadFraming)

	roomy := DecodeOptions{MaxValues: 4}
	if _, err := roomy.DecodeBlob(blob); err != nil {
		t.Fatal(err)
	}
	if err := roomy.Unmarshal(data, &out); err != nil || len(out) != 3 {
		t.Fatalf("unmarshal %v: %v", out, err)
	}
}

func BenchmarkDecodeValue(b *testing.B) {
	payloads := map[string]Value{
		"order": Map(map[string]Value{
			"id":       String("order-8d1c4f"),
			"customer": Map(map[string]Value{"id": Long(4211), "name": String("Ada Lovelace"), "vip": Bool(true)}),
			"lines": Array(
				Map(map[string]Value{"sku": String("A-1"), "qty": Long(2), "price": Double(9.5)}),
				Map(map[string]Value{"sku": String("B-7"), "qty": Long(1), "price": Double(120)}),
				Map(map[string]Value{"sku": String("C-3"), "qty": Long(12), "price": Double(0.25)}),
			),
			"notes":  Null(),
			"digest": Bytes(bytes.Repeat([]byte{0xab}, 32)),
		}),
		"longs_10k": func() Value {
			items := make([]Value, 10_000)
			for i := range items {
				items[i] = Long(int64(i) * 7919)
			}
			return Array(items...)
		}(),
		"doubles_100k": func() Value {
			items := make([]Value, 100_000)
			for i := range items {
				items[i] = Double(math.Sqrt(float64(i)))
			}
			return Array(items...)
		}(),
	}
	for name, value := range payloads {
		data, err := EncodeValue(value)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := DecodeValue(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// CheckValue answers like DecodeValue for damaged frames, and builds nothing.
func TestCheckValueAnswersLikeDecodeValue(t *testing.T) {
	value, err := ValueOf(map[string]any{
		"items": []any{nil, true, int64(-3), 0.5, "é", []byte{1, 2}, map[string]any{"a": "b"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	whole, err := EncodeValue(value)
	if err != nil {
		t.Fatal(err)
	}
	limits := DecodeOptions{MaxValues: 12}
	for _, options := range []DecodeOptions{{}, limits} {
		for at := range whole {
			for _, changed := range []byte{0x00, 0x01, 0x02, 0x0c, 0x0e, 0x7f, 0x80, 0xff} {
				frame := slices.Clone(whole)
				frame[at] = changed
				for _, candidate := range [][]byte{frame, frame[:at], append(slices.Clone(whole), changed)} {
					_, decoded := options.DecodeValue(candidate)
					checked := options.CheckValue(candidate)
					if (decoded == nil) != (checked == nil) || decoded != nil && decoded.Error() != checked.Error() {
						t.Fatalf("%x: DecodeValue says %v, and CheckValue %v", candidate, decoded, checked)
					}
				}
			}
		}
	}
	large := make([]any, 10_000)
	for index := range large {
		large[index] = map[string]any{"name": "customer"}
	}
	if value, err = ValueOf(large); err != nil {
		t.Fatal(err)
	}
	if whole, err = EncodeValue(value); err != nil {
		t.Fatal(err)
	}
	if count := testing.AllocsPerRun(5, func() { err = (DecodeOptions{}).CheckValue(whole) }); err != nil || count > 10 {
		t.Fatalf("CheckValue allocated %v times: %v", count, err)
	}
}
