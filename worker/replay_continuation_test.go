package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

type continuationInput struct{ Value string }

func TestReplayContinuationVerifiesTheRecordedSuccessor(t *testing.T) {
	for _, test := range []struct {
		name          string
		successorLink string
		successorArg  string
		tamper        bool
		referenced    bool
		protected     bool
		corruptObject bool
		options       ReplayOptions
		want          string
		calls         int32
	}{
		{name: "exact pair", successorLink: "link", successorArg: "carried", calls: 1},
		{name: "referenced successor", successorLink: "link", successorArg: "carried", referenced: true, calls: 1},
		{name: "protected referenced successor", successorLink: "link", successorArg: "carried", referenced: true, protected: true, calls: 1},
		{name: "corrupt successor object", successorLink: "link", successorArg: "carried", referenced: true,
			corruptObject: true, want: "external_payload_integrity_mismatch"},
		{name: "unlinked successor", successorLink: "other", successorArg: "carried", want: "same continuation"},
		{name: "changed successor bytes", successorLink: "link", successorArg: "carried", tamper: true, want: "checksum verification failed"},
		{name: "unsigned pair with a signing key", successorLink: "link", successorArg: "carried", options: ReplayOptions{SigningKey: "synthetic-qualification-key"}, want: "signature is required"},
		{name: "different recorded input", successorLink: "link", successorArg: "other", want: "continuation input differs", calls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			blob := encodeHistoryValue(t, []any{continuationInput{Value: test.successorArg}})
			var successor any = blob
			options := test.options
			var protector *replayFixtureProtector
			if test.protected {
				protector = &replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
				blob = protector.frame(t, payload.WorkflowInput, blob)
				successor = blob
				options.PayloadCodec = payload.Codec{Protector: protector, AllowPlainRead: true}
				options.PayloadNamespace = replayFixtureNamespace
			}
			if test.referenced {
				const id = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
				successor = externalPayloadTestEnvelope(id, blob)
				body := []byte(blob)
				if test.corruptObject {
					body[0] ^= 1
				}
				options.ExternalPayloads = map[string][]byte{id: body}
			}
			first, next := continuationExports(t, test.successorLink, successor)
			if test.tamper {
				next = bytes.Replace(next, []byte(`"run_number":2`), []byte(`"run_number":3`), 1)
			}
			var calls atomic.Int32
			var registry Registry
			ref := dw.Workflow[continuationInput, dw.Unit]("fixture.continuation")
			if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, in continuationInput) (dw.Unit, error) {
				calls.Add(1)
				if in.Value != "original" {
					t.Errorf("replayed input = %q, want original", in.Value)
				}
				return dw.Unit{}, workflow.ContinueAsNew(ctx, continuationInput{Value: "carried"})
			}); err != nil {
				t.Fatal(err)
			}
			err := ReplayContinuationWithOptions(t.Context(), &registry, first, next, options)
			if test.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("replay error = %v, want %q", err, test.want)
			}
			if count := calls.Load(); count != test.calls {
				t.Fatalf("workflow invoked %d times, want %d", count, test.calls)
			}
			if protector != nil && (protector.inputOpened.Load() != 1 || protector.sealed.Load() != 0) {
				t.Fatal("continuation did not open the recorded successor exactly once without sealing")
			}
			if err := ReplayExport(t.Context(), &registry, first); err == nil {
				t.Fatal("single-export replay accepted a continuation")
			}
			if calls.Load() != test.calls {
				t.Fatal("single-export replay invoked the workflow")
			}
		})
	}
}

func continuationExports(t *testing.T, successorLink string, successorArgument any) ([]byte, []byte) {
	t.Helper()
	const workflowType = "fixture.continuation"
	start := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	event := func(typ string, sequence int, payload map[string]any) map[string]any {
		return map[string]any{
			"type": typ, "sequence": sequence, "recorded_at": start, "payload": payload,
		}
	}
	makeBundle := func(id string, number int, reason string, arguments any, events ...map[string]any) []byte {
		end := len(events)
		document := map[string]any{
			"schema": "durable-workflow.v2.history-export", "schema_version": 3,
			"history_complete": true, "redaction": map[string]bool{"applied": false},
			"workflow": map[string]any{
				"workflow_type": workflowType, "instance_id": "instance", "run_id": id,
				"run_number": number, "source_runtime": "standalone_server",
				"status": "completed", "closed_reason": reason, "started_at": start,
				"last_history_sequence": end,
			},
			"history_events": events,
			"payloads": map[string]any{
				"codec": "avro", "arguments": map[string]any{
					"available": true, "data": arguments,
				},
			},
			"workflow_task_turns": []workflowTaskTurn{
				{Sequence: 1, HistoryStart: end - 1, HistoryEnd: &end},
			},
			"workflow_task_turn_inputs": []any{},
		}
		raw, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		value, err := decodeHistoryJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		canonical, err := encodeHistoryCanonicalJSON(value)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(canonical)
		document["integrity"] = map[string]any{
			"canonicalization": "json-recursive-ksort-v1", "checksum_algorithm": "sha256",
			"checksum": hex.EncodeToString(digest[:]),
		}
		raw, err = json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	original := makeBundle("original-run", 1, "continued", encodeHistoryValue(t, []any{continuationInput{Value: "original"}}),
		event("StartAccepted", 1, nil), event("WorkflowStarted", 2, nil),
		event("WorkflowContinuedAsNew", 3, map[string]any{
			"sequence": 1, "continued_to_run_id": "next-run", "continued_to_run_number": 2,
			"workflow_link_id": "link", "closed_reason": "continued",
		}),
	)
	successor := makeBundle("next-run", 2, "completed", successorArgument,
		event("WorkflowStarted", 1, map[string]any{
			"workflow_run_id": "next-run", "workflow_instance_id": "instance",
			"workflow_type": workflowType, "continued_from_run_id": "original-run",
			"workflow_link_id": successorLink,
		}),
		event("WorkflowCompleted", 2, nil),
	)
	return original, successor
}
