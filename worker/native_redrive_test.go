package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.57.0 redrive exports in testdata:
// live286.order reserves, then charges. The charge failed on the source run,
// and the redriven run reused the reservation. See testdata/README.md.
type redriveOrder struct{ ID string }

var (
	redriveOrderFlow = durableworkflow.Workflow[redriveOrder, string]("live286.order")
	redriveReserve   = durableworkflow.Activity[redriveOrder, string]("live286.reserve")
	redriveCharge    = durableworkflow.Activity[redriveOrder, string]("live286.charge")
)

const (
	redriveSourceExport    = "testdata/native-3.57.0-redrive-source-export.json"
	redriveSuccessorExport = "testdata/native-3.57.0-redrive-successor-export.json"
)

func redriveRegistry(t *testing.T, reserve durableworkflow.ActivityRef[redriveOrder, string]) *Registry {
	t.Helper()
	var registry Registry
	once := workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}}
	err := RegisterWorkflowWithOptions(&registry, redriveOrderFlow, func(ctx workflow.Context, order redriveOrder) (string, error) {
		reserved, err := workflow.CallActivityWithOptions(ctx, reserve, order, once)
		if err != nil {
			return "", err
		}
		charged, err := workflow.CallActivityWithOptions(ctx, redriveCharge, order, once)
		if err != nil {
			return "", err
		}
		return reserved + "+" + charged, nil
	}, WorkflowRegistrationOptions{Revision: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	return &registry
}

func TestNativeRedriveExportsReplay(t *testing.T) {
	for _, path := range []string{redriveSourceExport, redriveSuccessorExport} {
		export, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), redriveRegistry(t, redriveReserve), export); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
}

func TestRedrivenActivityMatchesItsActivityType(t *testing.T) {
	export, err := os.ReadFile(redriveSuccessorExport)
	if err != nil {
		t.Fatal(err)
	}
	other := durableworkflow.Activity[redriveOrder, string]("live286.hold")
	err = ReplayExport(t.Context(), redriveRegistry(t, other), export)
	var mismatch *ShapeMismatch
	if !errors.As(err, &mismatch) || mismatch.Sequence != 1 {
		t.Fatalf("a different activity replayed the reused completion: %v", err)
	}
}

func TestReusedActivityNeedsItsRedriveStart(t *testing.T) {
	export, err := os.ReadFile(redriveSuccessorExport)
	if err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func([]map[string]any){
		"another source run": func(events []map[string]any) {
			events[2]["payload"].(map[string]any)["reused_from_run_id"] = "01OTHERRUN"
		},
		"out of order": func(events []map[string]any) {
			events[2]["payload"].(map[string]any)["sequence"] = 2
		},
	} {
		err := ReplayExport(t.Context(), redriveRegistry(t, redriveReserve), editPortableEvents(t, export, edit))
		if err == nil {
			t.Fatalf("%s: replay accepted the changed reused activity", name)
		}
	}
}

// The failing task reports the activity whose failure the workflow returned,
// so Native records the failed step and can redrive the run.
func TestWorkflowFailureNamesTheFailedActivity(t *testing.T) {
	export, err := os.ReadFile(redriveSourceExport)
	if err != nil {
		t.Fatal(err)
	}
	bundle, _, err := decodeReplayExport(export, nil)
	if err != nil {
		t.Fatal(err)
	}
	var history []historyEvent
	for _, event := range bundle.Events {
		event.Kind, event.TaskID = event.Type, event.WorkflowTaskID
		history = append(history, event.historyEvent)
	}
	failed := history[len(history)-2]
	if failed.Kind != "ActivityFailed" {
		t.Fatalf("fixture ends with %s", failed.Kind)
	}
	for name, wrap := range map[string]func(error) error{
		"returned as is": func(err error) error { return err },
		"wrapped":        func(err error) error { return errors.Join(errors.New("charge"), err) },
		"replaced":       func(error) error { return errors.New("charge failed") },
	} {
		t.Run(name, func(t *testing.T) {
			var registry Registry
			err := RegisterWorkflowWithOptions(&registry, redriveOrderFlow, func(ctx workflow.Context, order redriveOrder) (string, error) {
				if _, err := workflow.CallActivity(ctx, redriveReserve, order); err != nil {
					return "", err
				}
				_, err := workflow.CallActivity(ctx, redriveCharge, order)
				return "", wrap(err)
			}, WorkflowRegistrationOptions{Revision: "r1"})
			if err != nil {
				t.Fatal(err)
			}
			declaration, err := registry.declaration()
			if err != nil {
				t.Fatal(err)
			}
			handler := declaration.WorkflowHandlers[bundle.Workflow.Type]
			reader := offlineRedriveReader(t)
			input, err := reader.handlerArgument(t.Context(), payload.WorkflowInput, bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			result, abandoned := runWorkflowReplay(ctx, history[:len(history)-1], bundle.Workflow.StartedAt, input, handler,
				replayOptions{reader: reader, runID: bundle.Workflow.RunID})
			if abandoned || !result.workflowReturnedError {
				t.Fatalf("replay = %+v, abandoned %v", result, abandoned)
			}
			boundary := result.failedActivity
			if name == "replaced" {
				if boundary != nil {
					t.Fatalf("a replaced error named activity %+v", boundary)
				}
				return
			}
			var payload stepEvent
			if err := decodeStepPayload(failed, &payload); err != nil {
				t.Fatal(err)
			}
			if boundary == nil || boundary.sequence != 2 || boundary.executionID != payload.ActivityID {
				t.Fatalf("failed activity = %+v, want sequence 2 and %s", boundary, payload.ActivityID)
			}
		})
	}
}

func offlineRedriveReader(t *testing.T) replayPayloadReader {
	t.Helper()
	reader, err := offlineReplayReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func decodeStepPayload(event historyEvent, payload *stepEvent) error {
	if !strings.Contains(string(event.Payload), "activity_execution_id") {
		return errors.New("event has no activity execution")
	}
	return json.Unmarshal(event.Payload, payload)
}
