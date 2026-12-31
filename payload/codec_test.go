package payload

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/avro"
)

type vectorProtector struct {
	t         *testing.T
	context   Context
	plaintext []byte
	value     avro.ProtectedValue
	openCalls int
	openError error
}

func (p *vectorProtector) Seal(ctx Context, frame []byte) (avro.ProtectedValue, error) {
	p.t.Helper()
	if ctx != p.context || !bytes.Equal(frame, p.plaintext) {
		p.t.Fatal("the sealer did not receive the complete plaintext frame and context")
	}
	return p.value, nil
}

func (p *vectorProtector) Open(ctx Context, protected avro.ProtectedValue) ([]byte, error) {
	p.openCalls++
	if ctx != p.context || protected.KeyID != p.value.KeyID ||
		!bytes.Equal(protected.Nonce, p.value.Nonce) || !bytes.Equal(protected.Ciphertext, p.value.Ciphertext) {
		return nil, ErrAuthenticationFailed
	}
	return p.plaintext, p.openError
}

func TestProtectedFrameMatchesSharedVector(t *testing.T) {
	// Exact fixture from durable-workflow/.github conformance/payload-protection/vectors-v1.json.
	raw, err := os.ReadFile("testdata/protection-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Namespace  string   `json:"namespace"`
			Boundary   Boundary `json:"boundary_kind"`
			KeyID      string   `json:"key_id"`
			AAD        string   `json:"aad_hex"`
			Nonce      string   `json:"nonce_hex"`
			Plaintext  string   `json:"inner_plain_value_hex"`
			Ciphertext string   `json:"ciphertext_and_tag_hex"`
			Outer      string   `json:"outer_single_object_base64"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || len(fixture.Vectors) != 1 {
		t.Fatalf("read shared protection fixture: %v", err)
	}
	vector := fixture.Vectors[0]
	ctx := Context{Namespace: vector.Namespace, Boundary: vector.Boundary}
	getHex := func(text string) []byte {
		t.Helper()
		data, err := hex.DecodeString(text)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	plain := getHex(vector.Plaintext)
	provider := &vectorProtector{t: t, context: ctx, plaintext: plain, value: avro.ProtectedValue{
		KeyID: vector.KeyID, Nonce: getHex(vector.Nonce), Ciphertext: getHex(vector.Ciphertext),
	}}
	codec := Codec{Protector: provider}
	aad, err := ctx.AssociatedData(vector.KeyID)
	if err != nil || hex.EncodeToString(aad) != vector.AAD {
		t.Fatalf("associated data differs from the shared vector: %v", err)
	}
	value, err := avro.DecodeValue(plain)
	if err != nil {
		t.Fatal(err)
	}
	if encoded, err := codec.Encode(ctx, value); err != nil || encoded != vector.Outer {
		t.Fatalf("encoded frame differs from the shared vector: %v", err)
	}
	ordinary := base64.StdEncoding.EncodeToString(plain)
	if sealed, err := codec.Commit(ctx, ordinary); err != nil || sealed != vector.Outer {
		t.Fatalf("committed frame differs from the shared vector: %v", err)
	}
	if decoded, err := codec.Decode(ctx, vector.Outer); err != nil || !decoded.Equal(value) {
		t.Fatalf("protected read changed the Avro value: %v", err)
	}
	if _, err := (Codec{}).Decode(ctx, vector.Outer); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) {
		t.Fatalf("plain reader accepted the protected frame: %v", err)
	}
	if _, err := codec.Decode(ctx, ordinary); !errors.Is(err, ErrProtectionRequired) {
		t.Fatalf("strict reader accepted a plain frame: %v", err)
	}
	codec.AllowPlainRead = true
	if decoded, err := codec.Decode(ctx, ordinary); err != nil || !decoded.Equal(value) {
		t.Fatalf("migration reader changed the plain value: %v", err)
	}
	for _, other := range []Context{{Namespace: strings.ToUpper(ctx.Namespace), Boundary: ctx.Boundary}, {Namespace: ctx.Namespace, Boundary: WorkflowResult}} {
		if other == ctx {
			t.Fatal("the substitution fixture equals the original context")
		}
		if _, err := codec.Decode(other, vector.Outer); !errors.Is(err, ErrAuthenticationFailed) {
			t.Fatalf("protected frame accepted a different context: %v", err)
		}
	}
	outer, err := base64.StdEncoding.DecodeString(vector.Outer)
	if err != nil {
		t.Fatal(err)
	}
	unknownVersion := bytes.Clone(outer)
	unknownVersion[10] = 4
	bad := []string{vector.Outer + "\n", base64.StdEncoding.EncodeToString(unknownVersion),
		base64.StdEncoding.EncodeToString(append(bytes.Clone(outer), 0))}
	for _, blob := range bad {
		calls := provider.openCalls
		if _, err := codec.Decode(ctx, blob); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) || provider.openCalls != calls {
			t.Fatalf("malformed frame reached the key provider: %v", err)
		}
	}
	provider.openError = ErrKeyUnavailable
	if _, err := codec.Decode(ctx, vector.Outer); !errors.Is(err, ErrKeyUnavailable) {
		t.Fatalf("unknown key was not reported: %v", err)
	}
	provider.openError = nil
	provider.plaintext = append(bytes.Clone(plain), 0)
	if _, err := codec.Decode(ctx, vector.Outer); !errors.Is(err, ErrPlaintextInvalid) {
		t.Fatalf("invalid inner frame was accepted: %v", err)
	}
}

// DecodeOptions bounds every frame the codec decodes: plain reads, migration
// reads, commits and opened plaintext.
func TestCodecAppliesDecodeOptions(t *testing.T) {
	ctx := Context{Namespace: "default", Boundary: WorkflowInput}
	value := avro.Array(avro.Long(1), avro.Long(2), avro.Long(3))
	plain, err := avro.EncodeValue(value)
	if err != nil {
		t.Fatal(err)
	}
	blob := base64.StdEncoding.EncodeToString(plain)
	tight := avro.DecodeOptions{MaxValues: 3}
	roomy := avro.DecodeOptions{MaxValues: 4}

	if decoded, err := (Codec{}).Decode(ctx, blob); err != nil || !decoded.Equal(value) {
		t.Fatalf("default limits refused a small payload: %v", err)
	}
	if _, err := (Codec{DecodeOptions: tight}).Decode(ctx, blob); !errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded}) {
		t.Fatalf("plain read over the limit: %v", err)
	}
	if decoded, err := (Codec{DecodeOptions: roomy}).Decode(ctx, blob); err != nil || !decoded.Equal(value) {
		t.Fatalf("plain read at the limit: %v", err)
	}

	if _, err := (Codec{DecodeOptions: tight}).Encode(ctx, value); !errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded}) {
		t.Fatalf("write over the limit: %v", err)
	}
	if written, err := (Codec{DecodeOptions: roomy}).Encode(ctx, value); err != nil || written != blob {
		t.Fatalf("write at the limit: %v", err)
	}

	sealed := avro.ProtectedValue{KeyID: "key-1", Nonce: make([]byte, 24), Ciphertext: make([]byte, 16)}
	provider := &vectorProtector{t: t, context: ctx, plaintext: plain, value: sealed}
	protected := Codec{Protector: provider, AllowPlainRead: true, DecodeOptions: tight}
	if _, err := protected.Decode(ctx, blob); !errors.Is(err, &avro.Error{Code: avro.CodeValueLimitExceeded}) {
		t.Fatalf("migration read over the limit: %v", err)
	}
	if _, err := protected.Commit(ctx, blob); !errors.Is(err, ErrPlaintextInvalid) {
		t.Fatalf("commit over the limit: %v", err)
	}
	outer, err := (Codec{Protector: provider, DecodeOptions: roomy}).Commit(ctx, blob)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protected.Decode(ctx, outer); !errors.Is(err, ErrPlaintextInvalid) {
		t.Fatalf("opened plaintext over the limit: %v", err)
	}
	protected.DecodeOptions = roomy
	if decoded, err := protected.Decode(ctx, outer); err != nil || !decoded.Equal(value) {
		t.Fatalf("opened plaintext at the limit: %v", err)
	}

	// Only the canonical base64 text is a blob, on every read and commit path.
	for _, reader := range []Codec{{}, protected} {
		if _, err := reader.Decode(ctx, blob+"\n"); !errors.Is(err, &avro.Error{Code: avro.CodeInvalidPayloadFraming}) {
			t.Fatalf("read a blob with a line break: %v", err)
		}
	}
	if _, err := protected.Commit(ctx, blob+"\r\n"); !errors.Is(err, ErrPlaintextInvalid) {
		t.Fatalf("committed a blob with a line break: %v", err)
	}
}

// Open answers like Decode, and its frame stays when the Protector uses its
// buffer again.
func TestOpenAnswersLikeDecode(t *testing.T) {
	ctx := Context{Namespace: "default", Boundary: ActivityResult}
	plain, err := avro.Marshal("result")
	if err != nil {
		t.Fatal(err)
	}
	sealed := avro.ProtectedValue{KeyID: "key", Nonce: make([]byte, 24), Ciphertext: make([]byte, 32)}
	outer, err := avro.EncodeProtectedValue(sealed)
	if err != nil {
		t.Fatal(err)
	}
	text := base64.StdEncoding.EncodeToString
	protector := &vectorProtector{t: t, context: ctx, plaintext: bytes.Clone(plain), value: sealed}
	damaged := &vectorProtector{t: t, context: ctx, plaintext: plain[:len(plain)-1], value: sealed}
	locked := &vectorProtector{t: t, context: ctx, value: sealed, openError: ErrKeyUnavailable}
	for name, test := range map[string]struct {
		codec Codec
		blob  string
		want  error
	}{
		"plain":                    {Codec{}, text(plain), nil},
		"plain and damaged":        {Codec{}, text(plain[:len(plain)-1]), nil},
		"plain with line break":    {Codec{}, text(plain) + "\n", nil},
		"empty":                    {Codec{}, "", nil},
		"protected":                {Codec{Protector: protector}, text(outer), nil},
		"protected and damaged":    {Codec{Protector: damaged}, text(outer), ErrPlaintextInvalid},
		"key unavailable":          {Codec{Protector: locked}, text(outer), ErrKeyUnavailable},
		"plain where refused":      {Codec{Protector: protector}, text(plain), ErrProtectionRequired},
		"plain where still wanted": {Codec{Protector: protector, AllowPlainRead: true}, text(plain), nil},
	} {
		t.Run(name, func(t *testing.T) {
			value, decoded := test.codec.Decode(ctx, test.blob)
			frame, opened := test.codec.Open(ctx, test.blob)
			if (decoded == nil) != (opened == nil) || decoded != nil && decoded.Error() != opened.Error() {
				t.Fatalf("Decode says %v, and Open %v", decoded, opened)
			}
			if test.want != nil && !errors.Is(opened, test.want) {
				t.Fatalf("got %v, want %v", opened, test.want)
			}
			if opened == nil {
				if text, _ := value.AsString(); text != "result" || !bytes.Equal(frame, plain) {
					t.Fatalf("got %q and frame %x", text, frame)
				}
			}
		})
	}
	frame, err := Codec{Protector: protector}.Open(ctx, text(outer))
	if err != nil {
		t.Fatal(err)
	}
	clear(protector.plaintext)
	if !bytes.Equal(frame, plain) {
		t.Fatal("the frame changed with the Protector's buffer")
	}
}
