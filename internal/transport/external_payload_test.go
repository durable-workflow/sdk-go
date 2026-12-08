package transport

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFetchExternalPayloadVerifiesRuntimeMetadataAndBytes(t *testing.T) {
	const avroBlob = "wwEs92HXjrs/eA=="
	raw := fmt.Sprintf(
		`{"schema":%q,"reference_id":"ep_01M6AMBC6WGHS4SECC1QCWFC39","codec":"avro","size_bytes":%d,"sha256":"%X"}`,
		externalReferenceSchema, len(avroBlob), sha256.Sum256([]byte(avroBlob)))
	ref, err := ParseExternalPayloadReference(json.RawMessage(raw))
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{
		strings.Replace(raw, "reference_id", "Reference_ID", 1),
		strings.Replace(raw, ref.ID, "ep_invalid/reference", 1),
	} {
		if _, err := ParseExternalPayloadReference(json.RawMessage(input)); err == nil {
			t.Fatal("accepted a malformed runtime reference")
		}
	}
	var capability ExternalPayloadTransport
	capability.Schema = externalTransportSchema
	capability.ReferenceSchema = externalReferenceSchema
	capability.Fetch.Method = http.MethodGet
	capability.Fetch.PathTemplate = externalFetchBase + "{referenceId}"
	capability.Fetch.ContentType = externalContentType
	capability.Limits.MaxBytes = ref.Size
	capability.Limits.TimeoutSeconds = 2
	received := 0
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a runtime fetch followed a redirect")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer target.Close()
	tests := []struct {
		name   string
		code   string
		status int
		body   string
	}{
		{name: "verified", status: http.StatusOK, body: avroBlob},
		{name: "wrong digest at same length", code: externalIntegrityCode, status: http.StatusOK, body: "x" + avroBlob[1:]},
		{name: "oversize chunked body", code: externalIntegrityCode, status: http.StatusOK, body: avroBlob + "x"},
		{name: "wrong response metadata", code: externalIntegrityCode, status: http.StatusOK, body: avroBlob},
		{name: "native integrity refusal", code: externalIntegrityCode, status: http.StatusUnprocessableEntity},
		{name: "redirect", code: "request_refused", status: http.StatusFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received++
				if r.Method != http.MethodGet || r.URL.Path != externalFetchBase+ref.ID ||
					r.Header.Get("Authorization") != "Bearer synthetic-worker-token" || r.Header.Get("X-Namespace") != "fixture" ||
					r.Header.Get(externalCodecHeader) != "avro" || r.Header.Get(externalDigestHeader) != ref.Digest ||
					r.Header.Get(externalSizeHeader) != fmt.Sprint(ref.Size) {
					t.Error("unexpected runtime request metadata")
				}
				switch tc.status {
				case http.StatusFound:
					http.Redirect(w, r, target.URL, http.StatusFound)
				case http.StatusUnprocessableEntity:
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, `{"schema":"durable-workflow.v2.runtime-external-payload-error.v1","status":422,"reason":"external_payload_integrity_mismatch"}`)
				default:
					w.Header().Set("Content-Type", externalContentType)
					w.Header().Set(externalCodecHeader, "avro")
					w.Header().Set(externalSizeHeader, fmt.Sprint(ref.Size))
					digest := ref.Digest
					if tc.name == "wrong response metadata" {
						digest = "invalid"
					}
					w.Header().Set(externalDigestHeader, digest)
					w.(http.Flusher).Flush()
					_, _ = io.WriteString(w, tc.body)
				}
			}))
			defer runtime.Close()
			client, err := New(Config{Endpoint: runtime.URL, Namespace: "fixture", Token: "synthetic-worker-token", HTTPClient: runtime.Client()})
			if err != nil {
				t.Fatal(err)
			}
			data, err := client.FetchExternalPayload(t.Context(), capability, ref)
			if tc.code == "" {
				if err != nil || string(data) != avroBlob {
					t.Fatalf("verified fetch returned %q: %v", data, err)
				}
				return
			}
			var refusal *Error
			if len(data) != 0 || !errors.As(err, &refusal) || refusal.Code != tc.code || refusal.StatusCode != tc.status {
				t.Fatalf("fetch returned %q with refusal %v", data, err)
			}
		})
	}
	client, err := New(Config{Endpoint: target.URL})
	if err != nil {
		t.Fatal(err)
	}
	capability.Limits.MaxBytes--
	var refusal *Error
	if _, err := client.FetchExternalPayload(t.Context(), capability, ref); !errors.As(err, &refusal) || refusal.Code != "external_payload_oversized" {
		t.Fatalf("fetch outside the advertised bound returned %v", err)
	}
	if received != len(tests) {
		t.Fatalf("received %d requests, want %d", received, len(tests))
	}
}

func TestUploadExternalPayloadRefusesUnverifiedReceipts(t *testing.T) {
	const blob = "wwEs92HXjrs/eA=="
	const refID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(blob)))
	var capability ExternalPayloadTransport
	capability.Schema = externalTransportSchema
	capability.Version = 1
	capability.ReferenceSchema = externalReferenceSchema
	capability.Upload.Method = http.MethodPost
	capability.Upload.Path = externalUploadPath
	capability.Upload.ContentType = externalContentType
	capability.Limits.MaxBytes = int64(len(blob))
	capability.Limits.TimeoutSeconds = 2
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a runtime upload followed a redirect")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer target.Close()
	for _, tc := range []struct {
		name    string
		code    string
		status  int
		version int
		size    int
		digest  string
	}{
		{name: "wrong size", code: externalIntegrityCode, status: http.StatusCreated, version: 1, size: len(blob) - 1, digest: digest},
		{name: "wrong digest", code: externalIntegrityCode, status: http.StatusCreated, version: 1, size: len(blob), digest: strings.Repeat("0", 64)},
		{name: "unknown version", code: "invalid_external_payload_receipt", status: http.StatusCreated, version: 2, size: len(blob), digest: digest},
		{name: "unconfirmed creation", code: "invalid_external_payload_receipt", status: http.StatusOK, version: 1, size: len(blob), digest: digest},
		{name: "redirect", code: "request_refused", status: http.StatusTemporaryRedirect},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status == http.StatusTemporaryRedirect {
					http.Redirect(w, r, target.URL, tc.status)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"schema":%q,"transport_version":%d,"reference":{"schema":%q,"reference_id":%q,"codec":"avro","size_bytes":%d,"sha256":%q}}`,
					externalUploadSchema, tc.version, externalReferenceSchema, refID, tc.size, tc.digest)
			}))
			defer runtime.Close()
			client, err := New(Config{Endpoint: runtime.URL})
			if err != nil {
				t.Fatal(err)
			}
			ref, wire, err := client.UploadExternalPayload(t.Context(), capability, blob)
			var refusal *Error
			if ref.ID != "" || len(wire) != 0 || !errors.As(err, &refusal) || refusal.Code != tc.code || refusal.StatusCode != tc.status {
				t.Fatalf("upload returned a reference or unexpected refusal: %v", err)
			}
		})
	}
	client, err := New(Config{Endpoint: target.URL})
	if err != nil {
		t.Fatal(err)
	}
	var refusal *Error
	if _, _, err := client.UploadExternalPayload(t.Context(), capability, blob+"x"); !errors.As(err, &refusal) || refusal.Code != "external_payload_oversized" {
		t.Fatalf("upload outside the advertised bound returned %v", err)
	}
	capability.Upload.Path = "/other"
	if _, _, err := client.UploadExternalPayload(t.Context(), capability, blob); !errors.As(err, &refusal) || refusal.Code != "external_payload_unsupported" {
		t.Fatalf("unknown upload route returned %v", err)
	}
}
