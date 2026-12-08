package payloadcrypto

import (
	"bytes"
	"crypto/fips140"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
)

func TestKeyringOpensAndReproducesSharedVector(t *testing.T) {
	raw, err := os.ReadFile("testdata/protection-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Vectors []struct {
			Namespace  string           `json:"namespace"`
			Boundary   payload.Boundary `json:"boundary_kind"`
			KeyID      string           `json:"key_id"`
			Key        string           `json:"key_hex"`
			Nonce      string           `json:"nonce_hex"`
			Plaintext  string           `json:"inner_plain_value_hex"`
			Ciphertext string           `json:"ciphertext_and_tag_hex"`
			Envelope   string           `json:"outer_single_object_base64"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || len(fixture.Vectors) != 1 {
		t.Fatalf("read shared vector: %v", err)
	}
	vector := fixture.Vectors[0]
	key := Key{ID: vector.KeyID}
	rawKey := vectorBytes(t, vector.Key)
	if len(rawKey) != len(key.Bytes) {
		t.Fatal("the shared vector has an invalid key length")
	}
	copy(key.Bytes[:], rawKey)
	ctx := payload.Context{Namespace: vector.Namespace, Boundary: vector.Boundary}
	ring, err := NewKeyring(key.ID, []Key{key})
	if err != nil {
		t.Fatal(err)
	}
	codec := payload.Codec{Protector: ring}
	plain := vectorBytes(t, vector.Plaintext)
	want, err := avro.DecodeValue(plain)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := codec.Decode(ctx, vector.Envelope)
	if err != nil || !decoded.Equal(want) {
		t.Fatalf("published vector did not open to the exact Avro value: %v", err)
	}
	aad, err := ctx.AssociatedData(key.ID)
	if err != nil {
		t.Fatal(err)
	}
	// The vector's fixed nonce is used only to check the published bytes.
	exact := ring.keys[key.ID].Seal(nil, vectorBytes(t, vector.Nonce), plain, aad)
	if !bytes.Equal(exact, vectorBytes(t, vector.Ciphertext)) {
		t.Fatal("the implementation produced different ciphertext from the shared vector")
	}
}

func TestKeyringAuthenticatesContextAndReadsDuringRotation(t *testing.T) {
	old := Key{ID: "prior", Bytes: [32]byte{1}}
	next := Key{ID: "current", Bytes: [32]byte{2}}
	ctx := payload.Context{Namespace: "Example", Boundary: payload.ActivityResult}
	plain, err := avro.EncodeValue(avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewKeyring(old.ID, []Key{old})
	if err != nil {
		t.Fatal(err)
	}
	first, err := writer.Seal(ctx, plain)
	if err != nil {
		t.Fatal(err)
	}
	second, err := writer.Seal(ctx, plain)
	if err != nil || bytes.Equal(first.Nonce, second.Nonce) {
		t.Fatalf("writer did not draw a new nonce: %v", err)
	}
	rotated, err := NewKeyring(next.ID, []Key{old, next})
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := rotated.Open(ctx, first); err != nil || !bytes.Equal(opened, plain) {
		t.Fatalf("rotation lost an earlier key: %v", err)
	}
	if frame, err := rotated.Seal(ctx, plain); err != nil || frame.KeyID != next.ID {
		t.Fatalf("rotation did not select the new writer: %v", err)
	}
	for _, other := range []payload.Context{
		{Namespace: "example", Boundary: ctx.Boundary},
		{Namespace: ctx.Namespace, Boundary: payload.WorkflowResult},
	} {
		if _, err := rotated.Open(other, first); !errors.Is(err, payload.ErrAuthenticationFailed) {
			t.Fatalf("frame accepted a different context: %v", err)
		}
	}
	renamed := first
	renamed.KeyID = next.ID
	if _, err := rotated.Open(ctx, renamed); !errors.Is(err, payload.ErrAuthenticationFailed) {
		t.Fatalf("frame accepted a different key ID: %v", err)
	}
	renamed.KeyID = "missing"
	if _, err := rotated.Open(ctx, renamed); !errors.Is(err, payload.ErrKeyUnavailable) {
		t.Fatalf("unknown key returned %v", err)
	}
	if _, err := NewKeyring(old.ID, []Key{old, old}); err == nil {
		t.Fatal("keyring accepted a duplicate ID")
	}
	readOnly, err := NewKeyring("", []Key{old})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readOnly.Seal(ctx, plain); !errors.Is(err, payload.ErrKeyUnavailable) {
		t.Fatalf("reader-only keyring allowed a write: %v", err)
	}
	if opened, err := readOnly.Open(ctx, first); err != nil || !bytes.Equal(opened, plain) {
		t.Fatalf("reader-only keyring refused the retained payload: %v", err)
	}
}

func TestStrictFIPSRefusesPayloadProtection(t *testing.T) {
	if os.Getenv("GODEBUG") != "fips140=only" {
		t.Skip("requires the strict FIPS test environment")
	}
	if !fips140.Enabled() {
		t.Fatal("the strict FIPS test environment did not enable FIPS mode")
	}
	key := Key{ID: "fixture", Bytes: [32]byte{1}}
	if _, err := NewKeyring(key.ID, []Key{key}); !errors.Is(err, payload.ErrProtectionFailed) {
		t.Fatalf("strict FIPS mode accepted XChaCha20-Poly1305: %v", err)
	}
}

func vectorBytes(t *testing.T, text string) []byte {
	t.Helper()
	value, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
