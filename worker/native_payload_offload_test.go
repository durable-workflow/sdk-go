package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.57.0 and 3.58.0 offload exports
// (#287, #343). The
// client and the worker ran with OffloadLargePayloads against a namespace
// with local external storage and a 4096-byte threshold. See
// testdata/README.md.
type offloadBig struct{ Text string }

type offloadSummary struct {
	Input, Activity, Signal, Update, SideEffect int
	Tail                                        string
}

type offloadStateKey struct{}

type offloadState struct{ update int }

func offloadRegistry(t *testing.T) *Registry {
	t.Helper()
	flow := durableworkflow.Workflow[offloadBig, offloadSummary]("offload.flow")
	echo := durableworkflow.Activity[offloadBig, offloadBig]("offload.echo")
	feed := durableworkflow.Signal[offloadBig]("feed")
	grow := durableworkflow.Update[offloadBig, offloadBig]("grow")
	peek := durableworkflow.Query[offloadBig, int]("peek")
	var registry Registry
	if err := errors.Join(
		RegisterWorkflow(&registry, flow, func(ctx workflow.Context, input offloadBig) (offloadSummary, error) {
			s := &offloadState{}
			ctx = workflow.WithValue(ctx, offloadStateKey{}, s)
			effect, err := workflow.SideEffect(ctx, func() (offloadBig, error) {
				return offloadBig{Text: strings.Repeat("e", 6000)}, nil
			})
			if err != nil {
				return offloadSummary{}, err
			}
			result, err := workflow.CallActivity(ctx, echo, offloadBig{Text: input.Text[:4000]})
			if err != nil {
				return offloadSummary{}, err
			}
			signal, err := workflow.AwaitSignal(ctx, feed)
			if err != nil {
				return offloadSummary{}, err
			}
			return offloadSummary{
				Input: len(input.Text), Activity: len(result.Text), Signal: len(signal.Text), Update: s.update,
				SideEffect: len(effect.Text), Tail: strings.Repeat("r", 8000),
			}, nil
		}),
		RegisterActivity(&registry, echo, func(_ context.Context, in offloadBig) (offloadBig, error) {
			return offloadBig{Text: in.Text + strings.Repeat("a", 6000)}, nil
		}),
		RegisterUpdate(&registry, flow, grow, func(ctx workflow.Context, in offloadBig) (offloadBig, error) {
			ctx.Value(offloadStateKey{}).(*offloadState).update = len(in.Text)
			return offloadBig{Text: strings.Repeat("u", len(in.Text)+200)}, nil
		}),
		RegisterSignal(&registry, flow, feed, func(workflow.Context, offloadBig) error { return nil }),
		RegisterQuery(&registry, flow, peek, func(_ workflow.ReadOnlyContext, in offloadBig) (int, error) {
			return len(in.Text), nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func TestNativeOffloadedPayloadsReplay(t *testing.T) {
	registry := offloadRegistry(t)
	// Native 3.57.0 keeps the update and side-effect results inline. From
	// Native 3.58.0 (server#1805) the worker stores them by reference too
	// (#343).
	for name, references := range map[string]int{
		"native-3.57.0-payload-offload-export.json":       5,
		"native-3.57.0-payload-offload-turns-export.json": 5,
		"native-3.58.0-payload-offload-export.json":       7,
		"native-3.58.0-payload-offload-turns-export.json": 7,
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/" + name)
			if err != nil {
				t.Fatal(err)
			}
			var fixture struct {
				Export  json.RawMessage   `json:"export"`
				Objects map[string]string `json:"objects"`
			}
			if err := json.Unmarshal(raw, &fixture); err != nil {
				t.Fatal(err)
			}
			// The start input, the signal input, the update input, the
			// activity result and the workflow result are references, and
			// from 3.58.0 the side-effect and update results too.
			if len(fixture.Objects) != references {
				t.Fatalf("fixture has %d referenced objects, want %d", len(fixture.Objects), references)
			}
			var export struct {
				Body struct {
					Events []struct {
						Type    string          `json:"type"`
						Payload json.RawMessage `json:"payload"`
					} `json:"history_events"`
				} `json:"replay_body"`
			}
			if err := json.Unmarshal(fixture.Export, &export); err != nil {
				t.Fatal(err)
			}
			// History repeats a signal's input and keeps an update's answer.
			// Replay reads neither.
			unread := map[string]bool{}
			for _, event := range export.Body.Events {
				if event.Type == "SignalApplied" || event.Type == "UpdateCompleted" {
					for id := range fixture.Objects {
						unread[id] = unread[id] || strings.Contains(string(event.Payload), id)
					}
				}
				if event.Type != "SideEffectRecorded" && event.Type != "UpdateCompleted" {
					continue
				}
				if stored := strings.Contains(string(event.Payload), `"external_payload"`); stored != (references == 7) {
					t.Fatalf("%s stored by reference = %t", event.Type, stored)
				}
			}
			objects := func() map[string][]byte {
				out := make(map[string][]byte, len(fixture.Objects))
				for id, blob := range fixture.Objects {
					out[id] = []byte(blob)
				}
				return out
			}
			if err := ReplayExportWithOptions(t.Context(), registry, fixture.Export, ReplayOptions{ExternalPayloads: objects()}); err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, fixture.Export); err == nil {
				t.Fatal("replay without the referenced objects succeeded")
			}
			for id := range fixture.Objects {
				if unread[id] {
					continue
				}
				changed := objects()
				changed[id][len(changed[id])/2] ^= 1
				err := ReplayExportWithOptions(t.Context(), registry, fixture.Export, ReplayOptions{ExternalPayloads: changed})
				if err == nil || !strings.Contains(err.Error(), "external_payload_integrity_mismatch") {
					t.Fatalf("replay with a changed %s = %v", id, err)
				}
			}
		})
	}
}
