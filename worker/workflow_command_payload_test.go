package worker

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

type commandPayloadProtector struct {
	contexts []payload.Context
}

func TestWorkflowResultUploadKeepsTheCompletionFence(t *testing.T) {
	const refID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const storage = `{"name":"fixture","exists":true,"external_payload_storage":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,"configured":true,"enabled":true,
		"threshold_bytes":%d,"status":"available","transport":{
			"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
			"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
			"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
			"limits":{"max_payload_bytes":4096,"request_timeout_seconds":2}}}}`
	plain := encodeHistoryValue(t, int64(42))
	for _, tc := range []struct {
		name                string
		protected, draining bool
		dropReport          bool
		foreignReceipt      bool
		refuseReport        bool
		wantUploads         int32
		wantReports         int32
	}{
		{name: "protected result", protected: true, wantUploads: 1, wantReports: 1},
		{name: "draining holds the original claim", protected: true, draining: true, wantUploads: 1},
		{name: "ordinary result remains inline", wantReports: 1},
		{name: "lost response retries the same protected report", protected: true, dropReport: true, wantUploads: 1, wantReports: 2},
		{name: "an acknowledgement for another attempt is refused", protected: true, dropReport: true, foreignReceipt: true, wantUploads: 1, wantReports: 2},
		{name: "lost response retries the same ordinary report", dropReport: true, wantReports: 2},
		{name: "a server refusal is not a transport failure", protected: true, refuseReport: true, wantUploads: 1, wantReports: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var uploads, reports atomic.Int32
			initialReport := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/external-payloads/v1":
					uploads.Add(1)
					data, err := io.ReadAll(r.Body)
					frame, decodeErr := base64.StdEncoding.DecodeString(string(data))
					if err != nil || decodeErr != nil || !avro.IsProtectedValue(frame) ||
						r.Header.Get("X-Durable-Workflow-Payload-Completion") != "" {
						t.Error("workflow upload did not use sealed bytes and ordinary admission")
					}
					if tc.draining {
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, `{"reason":"storage_pressure","storage_state":"draining","request_admitted":false}`)
						return
					}
					var envelope avroEnvelope
					if err := json.Unmarshal(externalPayloadTestEnvelope(refID, string(data)), &envelope); err != nil {
						t.Error(err)
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, envelope.External)
				case "/task/complete":
					count := reports.Add(1)
					var body struct {
						workflowFence
						Commands []workflowCommand `json:"commands"`
					}
					wire, readErr := io.ReadAll(r.Body)
					if err := json.Unmarshal(wire, &body); readErr != nil || err != nil || body.LeaseOwner != "worker" ||
						body.Attempt != 2 || len(body.Commands) != 1 || body.Commands[0].Result == nil {
						t.Error("completion changed the task fence or command")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					result := body.Commands[0].Result
					if tc.protected {
						ref, err := transport.ParseExternalPayloadReference(result.External)
						if err != nil || ref.ID != refID || result.Blob != "" {
							t.Error("completion did not retain the verified reference")
						}
					} else if result.Blob != plain || len(result.External) != 0 {
						t.Error("ordinary completion payload changed")
					}
					if tc.refuseReport {
						w.WriteHeader(http.StatusForbidden)
						_, _ = io.WriteString(w, `{"reason":"request_failed"}`)
						return
					}
					if tc.dropReport {
						if count == 1 {
							initialReport <- wire
							conn, _, err := http.NewResponseController(w).Hijack()
							if err != nil {
								t.Error(err)
								return
							}
							_ = conn.Close()
							return
						}
						if count != 2 || !bytes.Equal(<-initialReport, wire) {
							t.Error("report retry changed its sealed payload or fence")
						}
						attempt := 2
						if tc.foreignReceipt {
							attempt = 3
						}
						_, _ = fmt.Fprintf(w, `{"task_id":"task","run_id":"run","workflow_task_attempt":%d,"outcome":"completed","recorded":false,"reason":"already_completed"}`, attempt)
						return
					}
					_, _ = io.WriteString(w, `{"task_id":"task","run_id":"run","workflow_task_attempt":2,"outcome":"completed","recorded":true}`)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			httpClient, err := transport.New(transport.Config{Endpoint: server.URL, Namespace: "fixture"})
			if err != nil {
				t.Fatal(err)
			}
			r := Registration{http: httpClient, namespace: "fixture"}
			if tc.draining {
				r.payloadLimits.PayloadBytes = 1 // what fits goes inline
			}
			threshold := 1024
			if tc.protected {
				threshold = 0
			}
			if err := json.Unmarshal(fmt.Appendf(nil, storage, threshold), &r.payloadStorage); err != nil {
				t.Fatal(err)
			}
			if tc.protected {
				r.payloadCodec.Protector = &commandPayloadProtector{}
			}
			claim := workflowClaim{TaskID: "task", RunID: "run", workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 2}}
			command := workflowCommand{Type: "complete_workflow", Result: &avroEnvelope{Codec: "avro", Blob: plain}}
			err = r.completeWorkflowTask(t.Context(), "/task", &claim, replayResult{command: &command})
			var refusal *transport.Error
			if tc.draining {
				if !errors.As(err, &refusal) || refusal.Code != "storage_pressure" {
					t.Fatalf("draining upload did not retain the refusal: %v", err)
				}
			} else if tc.foreignReceipt {
				if !errors.As(err, &refusal) || refusal.Code != "invalid_workflow_receipt" {
					t.Fatalf("foreign receipt was not refused: %v", err)
				}
			} else if tc.refuseReport {
				if !errors.As(err, &refusal) || refusal.Code != "request_failed" {
					t.Fatalf("original report error was not returned: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if command.Result.Blob != plain || len(command.Result.External) != 0 ||
				uploads.Load() != tc.wantUploads || reports.Load() != tc.wantReports {
				t.Fatalf("replay result mutated or unexpected upload/report counts: %d/%d", uploads.Load(), reports.Load())
			}
		})
	}
}

func (p *commandPayloadProtector) Seal(ctx payload.Context, _ []byte) (avro.ProtectedValue, error) {
	p.contexts = append(p.contexts, ctx)
	return avro.ProtectedValue{KeyID: string(ctx.Boundary), Nonce: make([]byte, 24), Ciphertext: make([]byte, 16)}, nil
}

func (*commandPayloadProtector) Open(payload.Context, avro.ProtectedValue) ([]byte, error) {
	return nil, payload.ErrAuthenticationFailed
}

func TestPrepareWorkflowCommandsPreservesReplayFrames(t *testing.T) {
	blob, err := avro.EncodeBlob(avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	plain := &avroEnvelope{Codec: "avro", Blob: blob}
	replay := []workflowCommand{
		{Type: "schedule_activity", Arguments: plain},
		{Type: "start_child_workflow", Arguments: plain},
		{Type: "continue_as_new", Arguments: plain},
		{Type: "record_side_effect", Result: plain},
		{Type: "complete_workflow", Result: plain},
		{Type: "complete_update", Result: plain},
		{Type: "start_timer"},
	}
	boundaries := []payload.Boundary{payload.ActivityInput, payload.WorkflowInput, payload.WorkflowInput,
		payload.SideEffectResult, payload.WorkflowResult, payload.UpdateResult}
	protector := &commandPayloadProtector{}
	r := Registration{namespace: "Registered.Namespace", payloadCodec: payload.Codec{Protector: protector}}
	request := slices.Clone(replay)
	if err := r.prepareWorkflowCommands(request); err != nil {
		t.Fatal(err)
	}
	if len(protector.contexts) != len(boundaries) {
		t.Fatalf("coded %d commands, want %d", len(protector.contexts), len(boundaries))
	}
	for i, boundary := range boundaries {
		ctx := payload.Context{Namespace: "Registered.Namespace", Boundary: boundary}
		if got := protector.contexts[i]; got != ctx {
			t.Errorf("command %s context = %+v, want %+v", replay[i].Type, got, ctx)
		}
		original, transformed := replay[i].Arguments, request[i].Arguments
		if original == nil {
			original, transformed = replay[i].Result, request[i].Result
		}
		if original.Blob != blob || transformed == original || transformed.Codec != "avro" {
			t.Fatalf("command %s transformed an original replay envelope", replay[i].Type)
		}
		raw, err := base64.StdEncoding.DecodeString(transformed.Blob)
		frame, frameErr := avro.DecodeProtectedValue(raw)
		if err != nil || frameErr != nil || frame.KeyID != string(boundary) {
			t.Errorf("command %s has incorrect %s frame: %v, %v", replay[i].Type, boundary, err, frameErr)
		}
	}
	if timer := request[len(request)-1]; timer.Arguments != nil || timer.Result != nil {
		t.Fatal("timer command acquired a payload")
	}
}

func TestPrepareWorkflowCommandsRefusesUnmappedAndOversizedFrames(t *testing.T) {
	blob, err := avro.EncodeBlob(avro.Long(42))
	if err != nil {
		t.Fatal(err)
	}
	plain := &avroEnvelope{Codec: "avro", Blob: blob}
	protector := &commandPayloadProtector{}
	r := Registration{namespace: "Registered.Namespace", payloadCodec: payload.Codec{Protector: protector},
		payloadLimits: workerPayloadLimits{PayloadBytes: len(blob)}, logger: slog.New(slog.DiscardHandler)}
	if err := r.prepareWorkflowCommands([]workflowCommand{{Type: "start_timer", Arguments: plain}}); !errors.Is(err, &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}) {
		t.Errorf("unmapped command payload accepted: %v", err)
	}
	failed := &failure.Application{Details: &failure.Details{Codec: "avro", Blob: blob}}
	commands := []workflowCommand{{Type: "fail_workflow", Exception: failed}}
	if err := r.prepareWorkflowCommands(commands); err != nil || commands[0].Exception.Details != nil || failed.Details == nil {
		t.Errorf("the failure would leave as %+v, %v", commands[0].Exception, err)
	}
	if len(protector.contexts) != 0 {
		t.Fatal("unmapped payload reached the protector")
	}
	var oversized *workflowPayloadTooLarge
	commands = []workflowCommand{{Type: "start_child_workflow", Arguments: plain}}
	if err := r.prepareWorkflowCommands(commands); err != nil {
		t.Fatal(err)
	}
	if err := r.storeWorkflowPayloads(t.Context(), &workflowClaim{}, commands, true); !errors.As(err, &oversized) || oversized.limit != len(blob) || oversized.bytes <= oversized.limit {
		t.Fatalf("protected output did not account for frame growth: %v", err)
	}
}
