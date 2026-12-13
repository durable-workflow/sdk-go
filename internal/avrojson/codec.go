// Package avrojson converts one payload between single-object binary Avro and
// the Avro JSON form of the fixed Value schema (server#1598).
//
// Binary Avro stays the SDK's payload codec. An opted-in client may send a
// payload as {"codec":"avro-json","value":<datum>} where the Server
// advertises it, and an opted-in worker may receive one:
//
//   - [Datum] turns a base64 binary frame into an Avro JSON datum;
//   - [Transcode] reads Avro JSON text the way the Server does and returns
//     the canonical base64 frame;
//   - [Normalize] replaces every Avro JSON envelope in a Server answer with
//     its canonical binary envelope.
//
// The canonical frame writes map entries in UTF-8 key order, an exact signed
// 64-bit long, a finite double that keeps -0.0, and bytes as code points
// U+0000 to U+00FF. It is checked against the Server's shared vectors.
package avrojson

import (
	"regexp"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/avro"
)

const (
	// Codec is the envelope codec of an Avro JSON payload.
	Codec = "avro-json"
	// BinaryCodec is the envelope codec of a binary Avro payload.
	BinaryCodec = "avro"
	// MaxDepth is the deepest Value nesting the Server converts.
	MaxDepth = 64
	// MaxValues is the most Values one payload may hold.
	MaxValues = 16384
)

const namespace = "durable_workflow.protocol."

// branchFields maps each fully qualified union branch to its record field.
var branchFields = map[string]string{
	namespace + "BooleanValue": "boolean",
	namespace + "LongValue":    "long",
	namespace + "DoubleValue":  "double",
	namespace + "BytesValue":   "bytes",
	namespace + "StringValue":  "string",
	namespace + "ArrayValue":   "items",
	namespace + "MapValue":     "entries",
}

var (
	jsonNumber = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$`)
	jsonLong   = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)$`)
)

// Error reports an Avro JSON datum that is not one valid Value. Code uses the
// Server's vector error names: invalid_datum, duplicate_map_key,
// invalid_long, invalid_double, invalid_bytes, depth_limit, value_limit,
// input_size or output_size.
type Error struct {
	Code string
}

func (err *Error) Error() string { return "invalid_avro_json: " + err.Code }

func refuse(code string) error { return &Error{Code: code} }

// Datum returns the Avro JSON datum of one base64 binary Value frame. The
// text escapes every non-ASCII character, so its length bounds every JSON
// encoder's.
//
// It fails for a frame that is not one complete plain Value (a protected
// frame included), a non-finite double, or a Value over the Server's depth
// or count bounds. A caller then keeps the binary envelope.
func Datum(blob string) ([]byte, error) {
	value, err := avro.DecodeBlob(blob)
	if err != nil {
		return nil, err
	}
	writer := datumWriter{left: MaxValues, buf: make([]byte, 0, len(blob)*2)}
	if err := writer.value(value, 0); err != nil {
		return nil, err
	}
	return writer.buf, nil
}

type datumWriter struct {
	buf  []byte
	left int
}

func (w *datumWriter) value(v avro.Value, depth int) error {
	if depth > MaxDepth {
		return refuse("depth_limit")
	}
	w.left--
	if w.left < 0 {
		return refuse("value_limit")
	}
	switch v.Kind() {
	case avro.KindNull:
		w.buf = append(w.buf, `{"value":null}`...)
		return nil
	case avro.KindBoolean:
		b, _ := v.AsBool()
		w.open("BooleanValue", "boolean")
		w.buf = strconv.AppendBool(w.buf, b)
	case avro.KindLong:
		n, _ := v.AsLong()
		w.open("LongValue", "long")
		w.buf = strconv.AppendInt(w.buf, n, 10)
	case avro.KindDouble:
		f, _ := v.AsDouble()
		w.open("DoubleValue", "double")
		w.buf = appendDouble(w.buf, f)
	case avro.KindBytes:
		b, _ := v.AsBytes()
		w.open("BytesValue", "bytes")
		runes := make([]rune, len(b))
		for i, octet := range b {
			runes[i] = rune(octet)
		}
		w.buf = appendString(w.buf, string(runes))
	case avro.KindString:
		s, _ := v.AsString()
		w.open("StringValue", "string")
		w.buf = appendString(w.buf, s)
	case avro.KindArray:
		items, _ := v.Items()
		w.open("ArrayValue", "items")
		w.buf = append(w.buf, '[')
		for i, item := range items {
			if i > 0 {
				w.buf = append(w.buf, ',')
			}
			if err := w.value(item, depth+1); err != nil {
				return err
			}
		}
		w.buf = append(w.buf, ']')
	case avro.KindMap:
		// Entries are held in byte order, which is UTF-8 key order.
		entries, _ := v.Entries()
		w.open("MapValue", "entries")
		w.buf = append(w.buf, '{')
		for i, entry := range entries {
			if i > 0 {
				w.buf = append(w.buf, ',')
			}
			w.buf = appendString(w.buf, entry.Key)
			w.buf = append(w.buf, ':')
			if err := w.value(entry.Value, depth+1); err != nil {
				return err
			}
		}
		w.buf = append(w.buf, '}')
	default:
		return refuse("invalid_datum")
	}
	w.buf = append(w.buf, "}}}"...)
	return nil
}

func (w *datumWriter) open(branch, field string) {
	w.buf = append(w.buf, `{"value":{"`+namespace+branch+`":{"`+field+`":`...)
}

// appendDouble writes the shortest decimal that reads back to f, keeping the
// sign of -0.0.
func appendDouble(buf []byte, f float64) []byte {
	start := len(buf)
	buf = strconv.AppendFloat(buf, f, 'g', -1, 64)
	for _, c := range buf[start:] {
		if c == '.' || c == 'e' {
			return buf
		}
	}
	return append(buf, ".0"...)
}

const hexDigits = "0123456789abcdef"

// appendString writes s as a JSON string with ASCII escapes only.
func appendString(buf []byte, s string) []byte {
	buf = append(buf, '"')
	for _, r := range s {
		switch {
		case r == '"':
			buf = append(buf, `\"`...)
		case r == '\\':
			buf = append(buf, `\\`...)
		case r == '\n':
			buf = append(buf, `\n`...)
		case r == '\r':
			buf = append(buf, `\r`...)
		case r == '\t':
			buf = append(buf, `\t`...)
		case r >= 0x20 && r < 0x7f:
			buf = append(buf, byte(r))
		case r > 0xffff:
			high, low := utf16.EncodeRune(r)
			buf = appendEscape(appendEscape(buf, high), low)
		default:
			buf = appendEscape(buf, r)
		}
	}
	return append(buf, '"')
}

func appendEscape(buf []byte, r rune) []byte {
	return append(buf, '\\', 'u', hexDigits[r>>12&0xf], hexDigits[r>>8&0xf], hexDigits[r>>4&0xf], hexDigits[r&0xf])
}

// Transcode reads one Avro JSON Value datum and returns its canonical base64
// frame. It follows the Server's reader: one fixed-shape datum, JSON
// whitespace only, duplicate names refused, an exact decimal long, a finite
// double and bytes code points up to U+00FF. A positive maxPayloadBytes
// bounds the datum text and the base64 frame.
func Transcode(text []byte, maxPayloadBytes int) (string, error) {
	if maxPayloadBytes > 0 && len(text) > maxPayloadBytes {
		return "", refuse("input_size")
	}
	r := reader{text: text, left: MaxValues}
	value, err := r.value(0)
	if err != nil {
		return "", err
	}
	if _, more := r.peek(); more {
		return "", refuse("invalid_datum")
	}
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		return "", refuse("invalid_datum")
	}
	if maxPayloadBytes > 0 && len(blob) > maxPayloadBytes {
		return "", refuse("output_size")
	}
	return blob, nil
}

// reader is a fixed-shape cursor with one recursion step per Value, as the
// Server reads.
type reader struct {
	text []byte
	pos  int
	left int
}

func (r *reader) value(depth int) (avro.Value, error) {
	if depth > MaxDepth {
		return avro.Value{}, refuse("depth_limit")
	}
	if r.left == 0 {
		return avro.Value{}, refuse("value_limit")
	}
	r.left--
	if err := r.expect('{'); err != nil {
		return avro.Value{}, err
	}
	if err := r.field("value"); err != nil {
		return avro.Value{}, err
	}
	value := avro.Null()
	if !r.literal("null") {
		var err error
		if value, err = r.branch(depth); err != nil {
			return avro.Value{}, err
		}
		if err := r.expect('}'); err != nil {
			return avro.Value{}, err
		}
	}
	if err := r.expect('}'); err != nil {
		return avro.Value{}, err
	}
	return value, nil
}

func (r *reader) branch(depth int) (avro.Value, error) {
	if err := r.expect('{'); err != nil {
		return avro.Value{}, err
	}
	name, err := r.string()
	if err != nil {
		return avro.Value{}, err
	}
	field, known := branchFields[name]
	if !known {
		return avro.Value{}, refuse("invalid_datum")
	}
	if err := r.expect(':'); err != nil {
		return avro.Value{}, err
	}
	if err := r.expect('{'); err != nil {
		return avro.Value{}, err
	}
	if err := r.field(field); err != nil {
		return avro.Value{}, err
	}
	var value avro.Value
	switch field {
	case "boolean":
		switch {
		case r.literal("true"):
			value = avro.Bool(true)
		case r.literal("false"):
			value = avro.Bool(false)
		default:
			return avro.Value{}, refuse("invalid_datum")
		}
	case "long":
		token := r.number()
		if !jsonLong.Match(token) {
			return avro.Value{}, refuse("invalid_long")
		}
		n, err := strconv.ParseInt(string(token), 10, 64)
		if err != nil {
			return avro.Value{}, refuse("invalid_long")
		}
		value = avro.Long(n)
	case "double":
		token := r.number()
		if !jsonNumber.Match(token) {
			return avro.Value{}, refuse("invalid_double")
		}
		// An underflow reads as a signed zero without an error.
		f, err := strconv.ParseFloat(string(token), 64)
		if err != nil {
			return avro.Value{}, refuse("invalid_double")
		}
		value = avro.Double(f)
	case "bytes":
		text, err := r.string()
		if err != nil {
			return avro.Value{}, err
		}
		octets := make([]byte, 0, len(text))
		for _, c := range text {
			if c > 0xff {
				return avro.Value{}, refuse("invalid_bytes")
			}
			octets = append(octets, byte(c))
		}
		value = avro.Bytes(octets)
	case "string":
		text, err := r.string()
		if err != nil {
			return avro.Value{}, err
		}
		value = avro.String(text)
	case "items":
		if value, err = r.array(depth + 1); err != nil {
			return avro.Value{}, err
		}
	default:
		if value, err = r.mapValue(depth + 1); err != nil {
			return avro.Value{}, err
		}
	}
	if err := r.expect('}'); err != nil {
		return avro.Value{}, err
	}
	return value, nil
}

func (r *reader) array(depth int) (avro.Value, error) {
	if err := r.expect('['); err != nil {
		return avro.Value{}, err
	}
	items := []avro.Value{}
	if !r.take(']') {
		for {
			item, err := r.value(depth)
			if err != nil {
				return avro.Value{}, err
			}
			items = append(items, item)
			if r.take(']') {
				break
			}
			if err := r.expect(','); err != nil {
				return avro.Value{}, err
			}
		}
	}
	return avro.Array(items...), nil
}

func (r *reader) mapValue(depth int) (avro.Value, error) {
	if err := r.expect('{'); err != nil {
		return avro.Value{}, err
	}
	entries := map[string]avro.Value{}
	if !r.take('}') {
		for {
			key, err := r.string()
			if err != nil {
				return avro.Value{}, err
			}
			if _, duplicate := entries[key]; duplicate {
				return avro.Value{}, refuse("duplicate_map_key")
			}
			if err := r.expect(':'); err != nil {
				return avro.Value{}, err
			}
			if entries[key], err = r.value(depth); err != nil {
				return avro.Value{}, err
			}
			if r.take('}') {
				break
			}
			if err := r.expect(','); err != nil {
				return avro.Value{}, err
			}
		}
	}
	return avro.Map(entries), nil
}

func (r *reader) field(expected string) error {
	name, err := r.string()
	if err != nil {
		return err
	}
	if name != expected {
		return refuse("invalid_datum")
	}
	return r.expect(':')
}

// string reads one JSON string. Raw control characters, invalid UTF-8 and
// unpaired surrogate escapes are refused.
func (r *reader) string() (string, error) {
	if c, ok := r.peek(); !ok || c != '"' {
		return "", refuse("invalid_datum")
	}
	r.pos++
	var out []byte
	for {
		if r.pos >= len(r.text) {
			return "", refuse("invalid_datum")
		}
		c := r.text[r.pos]
		switch {
		case c == '"':
			r.pos++
			if !utf8.Valid(out) {
				return "", refuse("invalid_datum")
			}
			return string(out), nil
		case c < 0x20:
			return "", refuse("invalid_datum")
		case c != '\\':
			out = append(out, c)
			r.pos++
			continue
		}
		if r.pos+1 >= len(r.text) {
			return "", refuse("invalid_datum")
		}
		escape := r.text[r.pos+1]
		r.pos += 2
		switch escape {
		case '"', '\\', '/':
			out = append(out, escape)
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			unit, ok := r.hex4()
			if !ok {
				return "", refuse("invalid_datum")
			}
			code := rune(unit)
			switch {
			case utf16.IsSurrogate(code) && code < 0xdc00:
				if r.pos+1 >= len(r.text) || r.text[r.pos] != '\\' || r.text[r.pos+1] != 'u' {
					return "", refuse("invalid_datum")
				}
				r.pos += 2
				low, ok := r.hex4()
				if !ok {
					return "", refuse("invalid_datum")
				}
				code = utf16.DecodeRune(code, rune(low))
				if code == utf8.RuneError {
					return "", refuse("invalid_datum")
				}
			case utf16.IsSurrogate(code):
				return "", refuse("invalid_datum")
			}
			out = utf8.AppendRune(out, code)
		default:
			return "", refuse("invalid_datum")
		}
	}
}

func (r *reader) hex4() (uint16, bool) {
	if r.pos+4 > len(r.text) {
		return 0, false
	}
	var unit uint16
	for _, c := range r.text[r.pos : r.pos+4] {
		var digit byte
		switch {
		case c >= '0' && c <= '9':
			digit = c - '0'
		case c >= 'a' && c <= 'f':
			digit = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			digit = c - 'A' + 10
		default:
			return 0, false
		}
		unit = unit<<4 | uint16(digit)
	}
	r.pos += 4
	return unit, true
}

func (r *reader) number() []byte {
	r.skipWhitespace()
	start := r.pos
	for r.pos < len(r.text) {
		switch c := r.text[r.pos]; {
		case c >= '0' && c <= '9', c == '+', c == '-', c == '.', c == 'e', c == 'E':
			r.pos++
			continue
		}
		break
	}
	return r.text[start:r.pos]
}

func (r *reader) skipWhitespace() {
	for r.pos < len(r.text) {
		switch r.text[r.pos] {
		case ' ', '\t', '\n', '\r':
			r.pos++
			continue
		}
		return
	}
}

func (r *reader) peek() (byte, bool) {
	r.skipWhitespace()
	if r.pos >= len(r.text) {
		return 0, false
	}
	return r.text[r.pos], true
}

func (r *reader) literal(word string) bool {
	r.skipWhitespace()
	if len(r.text)-r.pos >= len(word) && string(r.text[r.pos:r.pos+len(word)]) == word {
		r.pos += len(word)
		return true
	}
	return false
}

func (r *reader) take(c byte) bool {
	if next, ok := r.peek(); ok && next == c {
		r.pos++
		return true
	}
	return false
}

func (r *reader) expect(c byte) error {
	if !r.take(c) {
		return refuse("invalid_datum")
	}
	return nil
}
