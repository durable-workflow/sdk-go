package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type metadataFixtureReport struct {
	Stage string `json:"stage"`
}

type metadataFixtureNote struct {
	Text string `json:"text"`
}

// metadataVariant changes the workflow that recorded the Native metadata
// exports, to prove replay compares what each upsert authors.
type metadataVariant struct {
	stage     string
	attempts  workflow.SearchAttributeUpdate
	note      string
	skipMemo  bool
	extraMemo bool
}

// metadataRegistry registers the workflow that recorded
// native-3.71.0-metadata-upserts-*.json (workflowtest's metadata test).
func metadataRegistry(t *testing.T, variant metadataVariant) *Registry {
	t.Helper()
	if variant.stage == "" {
		variant.stage = "closed"
	}
	if variant.attempts == (workflow.SearchAttributeUpdate{}) {
		variant.attempts = workflow.SearchAttributeInt("Attempts", 1)
	}
	if variant.note == "" {
		variant.note = "  first pass  "
	}
	const queue = "fixture.dev-server-metadata"
	flow := durableworkflow.Workflow[durableworkflow.Unit, metadataFixtureReport](queue)
	advance := durableworkflow.Signal[metadataFixtureNote](queue + ".advance")
	opened := time.Date(2026, 12, 20, 9, 30, 0, 123456000, time.UTC)
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (metadataFixtureReport, error) {
		if !variant.skipMemo {
			if err := workflow.UpsertMemo(ctx, map[string]any{"stage": "opened", "owner": "ops", "lines": []string{"a", "b"}}); err != nil {
				return metadataFixtureReport{}, err
			}
		}
		if err := workflow.UpsertSearchAttributes(ctx,
			workflow.SearchAttributeKeyword("Stage", "opened"),
			workflow.SearchAttributeString("Note", variant.note),
			workflow.SearchAttributeKeywordList("Tags", "red", "blue"),
			variant.attempts,
			workflow.SearchAttributeFloat("Score", 2.5),
			workflow.SearchAttributeBool("Urgent", true),
			workflow.SearchAttributeDatetime("OpenedAt", opened),
		); err != nil {
			return metadataFixtureReport{}, err
		}
		if variant.extraMemo {
			if err := workflow.UpsertMemo(ctx, map[string]any{"extra": true}); err != nil {
				return metadataFixtureReport{}, err
			}
		}
		signal, err := workflow.AwaitSignal(ctx, advance)
		if err != nil {
			return metadataFixtureReport{}, err
		}
		if err := workflow.UpsertMemo(ctx, map[string]any{"stage": variant.stage, "owner": nil}); err != nil {
			return metadataFixtureReport{}, err
		}
		if err := workflow.UpsertSearchAttributes(ctx,
			workflow.SearchAttributeKeyword("Stage", variant.stage),
			workflow.RemoveSearchAttribute("Attempts"),
		); err != nil {
			return metadataFixtureReport{}, err
		}
		if _, err := workflow.AwaitSignal(ctx, advance); err != nil {
			return metadataFixtureReport{}, err
		}
		return metadataFixtureReport{Stage: signal.Text}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, flow, advance, func(workflow.Context, metadataFixtureNote) error { return nil }); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// The unmodified Native 3.71.0 exports of a run that upserts its memo and
// search attributes twice replay, without and with workflow turns, and a
// workflow that changes an upsert fails replay with the Server's reason
// (sdk-go#450).
func TestReplayPublishedNativeMetadataUpserts(t *testing.T) {
	for _, file := range []string{"native-3.71.0-metadata-upserts-export.json", "native-3.71.0-metadata-upserts-turns-export.json"} {
		t.Run(file, func(t *testing.T) {
			export, err := os.ReadFile("testdata/" + file)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), metadataRegistry(t, metadataVariant{}), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			// Native trims string values, so the trimmed spelling authors the
			// same upsert.
			if err := ReplayExport(t.Context(), metadataRegistry(t, metadataVariant{note: "first pass"}), export); err != nil {
				t.Fatalf("replay with the trimmed note: %v", err)
			}
			for name, test := range map[string]struct {
				variant metadataVariant
				reason  string
			}{
				"changed memo":           {metadataVariant{stage: "archived"}, "memo_update_mismatch"},
				"changed value":          {metadataVariant{attempts: workflow.SearchAttributeInt("Attempts", 2)}, "search_attribute_value_mismatch"},
				"changed type":           {metadataVariant{attempts: workflow.SearchAttributeFloat("Attempts", 1)}, "search_attribute_type_mismatch"},
				"removed key":            {metadataVariant{attempts: workflow.RemoveSearchAttribute("Attempts")}, "search_attribute_value_mismatch"},
				"missing memo upsert":    {metadataVariant{skipMemo: true}, "recorded_command_mismatch"},
				"memo instead of a wait": {metadataVariant{extraMemo: true}, "recorded_command_mismatch"},
			} {
				t.Run(name, func(t *testing.T) {
					var mismatch *ShapeMismatch
					err := ReplayExport(t.Context(), metadataRegistry(t, test.variant), export)
					if !errors.As(err, &mismatch) || mismatch.Reason != test.reason {
						t.Fatalf("replay = %v, want %s", err, test.reason)
					}
				})
			}
		})
	}
}

// The replay regression fixture keeps the Native history with the payload
// fields replay reads. Go v1.19.0 refused its MemoUpserted event as
// unsupported by sequential replay.
func TestReplayMetadataUpsertRegression(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/workflow-metadata-upserts.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct {
			Type      string
			Arguments json.RawMessage
		}
		History  []exportedHistoryEvent
		Expected struct{ Result string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 15 {
		t.Fatalf("invalid metadata fixture: %v", err)
	}
	completed := fixture.History[len(fixture.History)-1]
	var terminal struct{ Output avroEnvelope }
	if err := json.Unmarshal(completed.Payload, &terminal); err != nil || completed.Type != "WorkflowCompleted" {
		t.Fatalf("completion %s: %v", completed.Type, err)
	}
	var result metadataFixtureReport
	frame, err := base64.StdEncoding.DecodeString(terminal.Output.Blob)
	if err != nil {
		t.Fatal(err)
	}
	if err := avro.Unmarshal(frame, &result); err != nil || result.Stage != fixture.Expected.Result {
		t.Fatalf("fixture result = %+v, %v", result, err)
	}
	export, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{"workflow_type": fixture.Workflow.Type, "status": "completed",
			"instance_id": "metadata-1", "run_id": "01MAABJ8QGTVFJQ7FRYDJTM1PM",
			"started_at": fixture.History[1].Recorded, "last_history_sequence": len(fixture.History)},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": fixture.Workflow.Arguments},
			"output":    map[string]any{"available": true, "codec": terminal.Output.Codec, "data": terminal.Output.Blob},
		},
		"history_events": fixture.History,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), metadataRegistry(t, metadataVariant{}), export); err != nil {
		t.Fatalf("replay the regression fixture: %v", err)
	}
}

func metadataHandler(t *testing.T) registeredHandler[workflow.Context] {
	t.Helper()
	return bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if err := workflow.UpsertMemo(ctx, map[string]any{"stage": "opened", "owner": nil}); err != nil {
			return "", err
		}
		if err := workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeKeyword("Stage", "opened"),
			workflow.RemoveSearchAttribute("Attempts")); err != nil {
			return "", err
		}
		return "", workflow.Sleep(ctx, time.Second)
	})
}

// At the replay frontier the upserts join the completion before the timer,
// with the fields Native reads, and only on a worker that negotiated them.
func TestMetadataUpsertsJoinTheCompletionAtTheFrontier(t *testing.T) {
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	result, _ := runWorkflowReplay(t.Context(), history, start, input, metadataHandler(t),
		replayOptions{metadata: metadataCapabilities{memo: true, attributes: true}})
	if result.err != nil || result.command == nil || result.command.Type != "start_timer" || result.command.Sequence != 3 ||
		len(result.prefix) != 2 {
		t.Fatalf("frontier = %+v, %v", result, result.err)
	}
	encoded, err := json.Marshal(result.prefix)
	if err != nil {
		t.Fatal(err)
	}
	var commands []map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &commands); err != nil {
		t.Fatal(err)
	}
	if string(commands[0]["type"]) != `"upsert_memo"` || len(commands[0]) != 2 ||
		string(commands[1]["type"]) != `"upsert_search_attributes"` || len(commands[1]) != 3 ||
		string(commands[1]["attributes"]) != `{"Attempts":null,"Stage":"opened"}` ||
		string(commands[1]["attribute_types"]) != `{"Stage":"keyword"}` {
		t.Fatalf("upsert commands = %s", encoded)
	}
	var entries avroEnvelope
	if err := json.Unmarshal(commands[0]["entries"], &entries); err != nil || entries.Codec != "avro" {
		t.Fatalf("memo entries = %s, %v", commands[0]["entries"], err)
	}
	memo, err := avro.DecodeBlob(entries.Blob)
	if err != nil || !memo.Equal(avro.Map(map[string]avro.Value{"stage": avro.String("opened"), "owner": avro.Null()})) {
		t.Fatalf("memo entries = %v, %v", memo, err)
	}

	for name, test := range map[string]struct {
		capabilities metadataCapabilities
		want         string
	}{
		"memo":              {metadataCapabilities{attributes: true}, "workflow_memo_updates"},
		"search attributes": {metadataCapabilities{memo: true}, "typed_search_attributes"},
	} {
		t.Run("without "+name, func(t *testing.T) {
			refused, _ := runWorkflowReplay(t.Context(), history, start, input, metadataHandler(t), replayOptions{metadata: test.capabilities})
			if refused.err == nil || !strings.Contains(refused.err.Error(), test.want) || refused.command != nil {
				t.Fatalf("unnegotiated upsert = %+v, %v", refused.command, refused.err)
			}
		})
	}
	offline, _ := runWorkflowReplay(t.Context(), history, start, input, metadataHandler(t), replayOptions{offline: true})
	var mismatch *ShapeMismatch
	if !errors.As(offline.err, &mismatch) || mismatch.Reason != "memo_update_mismatch" {
		t.Fatalf("offline upsert beyond history = %v", offline.err)
	}
}

// A worker advertises memo_upserts and typed_search_attributes only where
// the Server advertises the commands, and only when it runs workflows.
func TestWorkerAdvertisesTheMetadataUpsertsTheServerOffers(t *testing.T) {
	for name, test := range map[string]struct {
		memo, attributes any
		activityOnly     bool
		want             []string
	}{
		"both":          {map[string]any{"supported": true}, map[string]any{"supported": true}, false, []string{memoUpsertsCapability, typedAttributesCapability}},
		"memo off":      {false, map[string]any{"supported": true}, false, []string{typedAttributesCapability}},
		"neither":       {nil, nil, false, nil},
		"activity only": {map[string]any{"supported": true}, map[string]any{"supported": true}, true, nil},
		"unsupported":   {map[string]any{"supported": false}, map[string]any{"supported": false}, false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var registry Registry
			if test.activityOnly {
				if err := RegisterActivity(&registry, durableworkflow.Activity[durableworkflow.Unit, durableworkflow.Unit]("fixture.activity"),
					func(context.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
						return durableworkflow.Unit{}, nil
					}); err != nil {
					t.Fatal(err)
				}
			} else if err := RegisterWorkflow(&registry, durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.workflow"),
				func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
					return durableworkflow.Unit{}, nil
				}); err != nil {
				t.Fatal(err)
			}
			var offered []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					capabilities := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true}}
					if test.memo != nil {
						capabilities["workflow_memo_updates"] = test.memo
					}
					if test.attributes != nil {
						capabilities["typed_search_attributes"] = test.attributes
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{"version": protocolVersion, "server_capabilities": capabilities}})
				case "/api/worker/register":
					var offer struct {
						Capabilities []string `json:"capabilities"`
					}
					if err := json.NewDecoder(r.Body).Decode(&offer); err != nil {
						t.Error(err)
					}
					for _, capability := range offer.Capabilities {
						if capability == memoUpsertsCapability || capability == typedAttributesCapability {
							offered = append(offered, capability)
						}
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(workerReceipt())
				default:
					t.Errorf("unexpected worker route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			registration, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(offered, test.want) ||
				registration.metadata != (metadataCapabilities{memo: slices.Contains(test.want, memoUpsertsCapability), attributes: slices.Contains(test.want, typedAttributesCapability)}) {
				t.Fatalf("offered %v with %+v, want %v", offered, registration.metadata, test.want)
			}
		})
	}
}
