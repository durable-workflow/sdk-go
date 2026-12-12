package client

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.durable-workflow.com/sdk/internal/historyexport"
)

func portableEnvelope(t *testing.T, runID, signingKey string) []byte {
	t.Helper()
	outer := map[string]any{
		"schema": historyexport.PortableSchema, "schema_version": 1,
		"replay_body": map[string]any{
			"history_complete": true, "redaction": map[string]any{"applied": false},
			"workflow": map[string]any{"workflow_type": "ledger.flow", "instance_id": "invoice-42", "run_id": runID},
			"payloads": map[string]any{"codec": "avro", "arguments": map[string]any{"available": true, "data": "AA=="}},
			"history_events": []map[string]any{{"type": "ActivityFailed", "sequence": 1, "payload": map[string]any{
				"exception": map[string]any{"causes": []map[string]string{{"type": "ledger.storage_busy", "message": "Storage busy at \"café/账本\"."}}},
			}}},
		},
	}
	raw, err := json.Marshal(outer)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := historyexport.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := historyexport.EncodeCanonical(decoded)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	integrity := map[string]string{
		"canonicalization": "json-recursive-ksort-v1", "checksum_algorithm": "sha256", "checksum": hex.EncodeToString(digest[:]),
	}
	if signingKey != "" {
		mac := hmac.New(sha256.New, []byte(signingKey))
		_, _ = mac.Write(canonical)
		integrity["signature_algorithm"], integrity["signature"] = "hmac-sha256", hex.EncodeToString(mac.Sum(nil))
	}
	outer["integrity"] = integrity
	raw, err = json.Marshal(outer)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func exportServer(t *testing.T, status int, body []byte) *Handle[string] {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/history/export" ||
			request.URL.RawQuery != "schema=durable-workflow.portable.history-export&schema_version=1" ||
			request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("export request %s %s?%s did not ask for the portable envelope", request.Method, request.URL.Path, request.URL.RawQuery)
		}
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
}

func TestExportPortableHistoryReturnsTheVerifiedEnvelope(t *testing.T) {
	const key = "export-signing-key"
	unsigned := portableEnvelope(t, "selected-run", "")
	signed := portableEnvelope(t, "selected-run", key)
	for name, test := range map[string]struct {
		body []byte
		key  string
	}{
		"unsigned": {body: unsigned},
		"signed":   {body: signed, key: key},
	} {
		got, err := exportServer(t, http.StatusOK, test.body).ExportPortableHistory(t.Context(), PortableHistoryOptions{SigningKey: test.key})
		if err != nil || !bytes.Equal(got, test.body) {
			t.Fatalf("%s: export = %s, %v", name, got, err)
		}
	}
}

func TestExportPortableHistoryRefusesAnUnverifiedEnvelope(t *testing.T) {
	const key = "export-signing-key"
	signed := portableEnvelope(t, "selected-run", key)
	for name, test := range map[string]struct {
		body []byte
		key  string
	}{
		"changed cause":    {body: bytes.Replace(portableEnvelope(t, "selected-run", ""), []byte("Storage busy"), []byte("Storage idle"), 1)},
		"missing key":      {body: signed},
		"wrong key":        {body: signed, key: "another-signing-key"},
		"unsigned for key": {body: portableEnvelope(t, "selected-run", ""), key: key},
		"other run":        {body: portableEnvelope(t, "other-run", "")},
		"legacy bundle":    {body: []byte(`{"schema":"durable-workflow.v2.history-export","schema_version":2,"integrity":{}}`)},
		"extra member":     {body: bytes.Replace(portableEnvelope(t, "selected-run", ""), []byte(`{"integrity"`), []byte(`{"extra":1,"integrity"`), 1)},
		"repeated member":  {body: bytes.Replace(portableEnvelope(t, "selected-run", ""), []byte(`"schema_version":1`), []byte(`"schema_version":1,"schema_version":1`), 1)},
	} {
		got, err := exportServer(t, http.StatusOK, test.body).ExportPortableHistory(t.Context(), PortableHistoryOptions{SigningKey: test.key})
		var failure *Error
		if got != nil || !errors.As(err, &failure) || failure.Code != "invalid_portable_history_export" {
			t.Errorf("%s: export = %s, %v", name, got, err)
		}
	}
}

func TestExportPortableHistoryKeepsServerRefusals(t *testing.T) {
	handle := exportServer(t, http.StatusConflict, []byte(`{"reason":"history_export_portable_envelope_required"}`))
	_, err := handle.ExportPortableHistory(t.Context(), PortableHistoryOptions{})
	var failure *Error
	if !errors.As(err, &failure) || failure.StatusCode != http.StatusConflict || failure.Code != "history_export_portable_envelope_required" {
		t.Fatalf("refusal = %v", err)
	}
	if _, err := (&Handle[string]{WorkflowID: "bad id", RunID: "run"}).ExportPortableHistory(t.Context(), PortableHistoryOptions{}); err == nil {
		t.Fatal("an unconfigured handle exported history")
	}
}
