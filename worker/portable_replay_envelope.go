package worker

import (
	"crypto/fips140"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const portableHistorySchema = "durable-workflow.portable.history-export"

func decodeReplayExport(wire []byte, options []ReplayOptions) (*exportedHistoryBundle, bool, error) {
	bundle := &exportedHistoryBundle{}
	if err := json.Unmarshal(wire, bundle); err != nil {
		return nil, false, err
	}
	if bundle.Schema != portableHistorySchema && bundle.ReplayBody == nil {
		if bundle.Schema != "durable-workflow.v2.history-export" || (bundle.Version != 2 && bundle.Version != 3) {
			return nil, false, errors.New("unsupported workflow history export version")
		}
		return bundle, false, nil
	}
	var signingKey string
	if len(options) == 1 {
		signingKey = options[0].SigningKey
	}
	if err := verifyPortableReplayEnvelope(wire, signingKey); err != nil {
		return nil, false, err
	}
	body := &exportedHistoryBundle{}
	if err := json.Unmarshal(bundle.ReplayBody, body); err != nil {
		return nil, false, err
	}
	for i, event := range body.Events {
		if event.Type == "" || (event.Kind != "" && event.Kind != event.Type) || event.Sequence != i+1 ||
			len(event.Payload) == 0 || event.Payload[0] != '{' {
			return nil, false, errors.New("portable workflow history requires ordered events with matching types and object payloads")
		}
	}
	return body, true, nil
}

func verifyPortableReplayEnvelope(wire []byte, signingKey string) error {
	decoded, err := decodeHistoryJSON(wire)
	if err != nil {
		return err
	}
	outer, _ := decoded.(map[string]any)
	body, bodyOK := outer["replay_body"].(map[string]any)
	integrity, integrityOK := outer["integrity"].(map[string]any)
	if len(outer) != 4 || outer["schema"] != portableHistorySchema ||
		outer["schema_version"] != json.Number("1") || !bodyOK || !integrityOK {
		return errors.New("unsupported portable workflow history export envelope")
	}
	delete(outer, "integrity")
	canonical, err := encodeHistoryCanonicalJSON(outer)
	if err != nil {
		return err
	}
	if err := verifyPortableReplayIntegrity(integrity, canonical, signingKey); err != nil {
		return err
	}
	return validatePortableReplayBody(body)
}

func verifyLegacyReplayEnvelope(wire []byte, signingKey string) error {
	decoded, err := decodeHistoryJSON(wire)
	if err != nil {
		return err
	}
	outer, _ := decoded.(map[string]any)
	integrity, ok := outer["integrity"].(map[string]any)
	if !ok {
		return errors.New("workflow history export is missing integrity metadata")
	}
	delete(outer, "integrity")
	canonical, err := encodeHistoryCanonicalJSON(outer)
	if err != nil {
		return err
	}
	return verifyPortableReplayIntegrity(integrity, canonical, signingKey)
}

func verifyPortableReplayIntegrity(integrity map[string]any, canonical []byte, signingKey string) error {
	checksum := sha256.Sum256(canonical)
	if integrity["canonicalization"] != "json-recursive-ksort-v1" || integrity["checksum_algorithm"] != "sha256" ||
		integrity["checksum"] != hex.EncodeToString(checksum[:]) {
		return errors.New("portable workflow history checksum verification failed")
	}
	if integrity["key_id"] != nil && !nonemptyHistoryString(integrity["key_id"]) {
		return errors.New("portable workflow history signature has an invalid key ID")
	}
	algorithm, signature := integrity["signature_algorithm"], integrity["signature"]
	if algorithm == nil && signature == nil {
		if signingKey != "" {
			return errors.New("portable workflow history signature is required when a signing key is configured")
		}
		return nil
	}
	value, _ := signature.(string)
	if algorithm != "hmac-sha256" || signingKey == "" || len(value) != sha256.Size*2 {
		return errors.New("portable workflow history signature verification requires HMAC-SHA256 and a signing key")
	}
	// Go's HMAC constructor panics on keys below 112 bits in strict FIPS mode.
	if fips140.Enforced() && len(signingKey) < 14 {
		return errors.New("portable workflow history signature verification requires a signing key of at least 14 bytes in FIPS-only mode")
	}
	mac := hmac.New(sha256.New, []byte(signingKey))
	_, _ = mac.Write(canonical)
	if !hmac.Equal([]byte(value), []byte(hex.EncodeToString(mac.Sum(nil)))) {
		return errors.New("portable workflow history signature verification failed")
	}
	return nil
}

func validatePortableReplayBody(body map[string]any) error {
	for _, key := range []string{"schema", "schema_version", "integrity", "workflow_task_open_turn"} {
		if _, exists := body[key]; exists {
			return errors.New("portable workflow history requires an unframed body with closed turns")
		}
	}
	workflow, _ := body["workflow"].(map[string]any)
	if !nonemptyHistoryString(workflow["workflow_type"]) || !nonemptyHistoryString(workflow["instance_id"]) ||
		!nonemptyHistoryString(workflow["run_id"]) {
		return errors.New("portable workflow history export is missing its workflow identity")
	}
	if body["history_complete"] != true || workflow["details_state"] == "pruned" || !portableReplayUnredacted(body["redaction"]) {
		return errors.New("portable workflow replay requires complete, unredacted history")
	}
	payloads, _ := body["payloads"].(map[string]any)
	arguments, _ := payloads["arguments"].(map[string]any)
	if payloads["codec"] != "avro" || arguments["available"] != true || arguments["data"] == nil {
		return errors.New("portable workflow replay requires recorded Avro arguments")
	}
	return nil
}

func portableReplayUnredacted(raw any) bool {
	if raw == nil {
		return true
	}
	redaction, ok := raw.(map[string]any)
	if !ok || (redaction["applied"] != nil && redaction["applied"] != false) {
		return false
	}
	paths, ok := redaction["paths"].([]any)
	return redaction["paths"] == nil || (ok && len(paths) == 0)
}

func nonemptyHistoryString(raw any) bool {
	value, ok := raw.(string)
	return ok && strings.TrimSpace(value) != ""
}
