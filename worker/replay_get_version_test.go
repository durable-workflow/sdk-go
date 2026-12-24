package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type versionFixtureNote struct {
	Text string `json:"text"`
}

type versionChange struct {
	id               string
	minimum, maximum int
}

// versionRegistry registers the workflow that recorded the Native version
// exports (workflowtest's ranged version test) with the given change point.
func versionRegistry(t *testing.T, change versionChange) *Registry {
	t.Helper()
	const name = "fixture.dev-server-version"
	flow := durableworkflow.Workflow[durableworkflow.Unit, string](name)
	release := durableworkflow.Signal[versionFixtureNote](name + ".release")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		version, err := workflow.GetVersion(ctx, change.id, change.minimum, change.maximum)
		if err != nil {
			return "", err
		}
		released, err := workflow.AwaitSignal(ctx, release)
		if err != nil {
			return "", err
		}
		zero, err := workflow.GetVersion(ctx, "zero", 0, 0)
		if err != nil {
			return "", err
		}
		again, err := workflow.GetVersion(ctx, change.id, change.minimum, change.maximum)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d/%d/%d/%s", version, zero, again, released.Text), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, flow, release, func(workflow.Context, versionFixtureNote) error { return nil }); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// The Native 3.71.0 exports of a run that recorded ranged version markers,
// and of a run that passed the change point before its marker existed,
// replay without and with workflow turns (sdk-go#449).
func TestReplayPublishedNativeRangedVersions(t *testing.T) {
	current := versionChange{"pricing", workflow.DefaultVersion, 2}
	for _, test := range []struct {
		file    string
		renamed string
	}{
		{"native-3.71.0-version-new-export.json", "version_change_id_mismatch"},
		{"native-3.71.0-version-new-turns-export.json", "version_change_id_mismatch"},
		// The legacy run has no marker for the first change point, so its
		// name doesn't matter.
		{"native-3.71.0-version-legacy-export.json", ""},
		{"native-3.71.0-version-legacy-turns-export.json", ""},
	} {
		t.Run(test.file, func(t *testing.T) {
			export, err := os.ReadFile("testdata/" + test.file)
			if err != nil {
				t.Fatal(err)
			}
			for name, change := range map[string]versionChange{
				"recorded range": current,
				"wider range":    {"pricing", workflow.DefaultVersion, 5},
			} {
				if err := ReplayExport(t.Context(), versionRegistry(t, change), export); err != nil {
					t.Fatalf("replay with the %s: %v", name, err)
				}
			}
			var mismatch *ShapeMismatch
			err = ReplayExport(t.Context(), versionRegistry(t, versionChange{"pricing", 3, 3}), export)
			if !errors.As(err, &mismatch) || mismatch.Reason != "version_marker_incompatible_range" {
				t.Fatalf("replay without the recorded version = %v", err)
			}
			err = ReplayExport(t.Context(), versionRegistry(t, versionChange{"pricing-v2", workflow.DefaultVersion, 2}), export)
			if test.renamed == "" && err != nil {
				t.Fatalf("replay with a renamed change ID = %v", err)
			}
			if test.renamed != "" && (!errors.As(err, &mismatch) || mismatch.Reason != test.renamed) {
				t.Fatalf("replay with a renamed change ID = %v, want %s", err, test.renamed)
			}
		})
	}
}

func versionHandler(t *testing.T, calls func(ctx workflow.Context) error) registeredHandler[workflow.Context] {
	t.Helper()
	return bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if err := calls(ctx); err != nil {
			return "", err
		}
		return "", workflow.Sleep(ctx, time.Second)
	})
}

// A new decision records maxSupported, with the range written out even when
// it is zero, which Native requires.
func TestGetVersionRecordsANewMarkerAtTheFrontier(t *testing.T) {
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	var versions []int
	result, _ := runWorkflowReplay(t.Context(), history, start, input, versionHandler(t, func(ctx workflow.Context) error {
		for _, call := range []versionChange{{"zero", 0, 0}, {"pricing", workflow.DefaultVersion, 3}, {"zero", 0, 0}} {
			version, err := workflow.GetVersion(ctx, call.id, call.minimum, call.maximum)
			if err != nil {
				return err
			}
			versions = append(versions, version)
		}
		return nil
	}), replayOptions{})
	if result.err != nil || result.command == nil || result.command.Type != "start_timer" || len(result.prefix) != 2 ||
		fmt.Sprint(versions) != "[0 3 0]" {
		t.Fatalf("frontier = %+v with versions %v, %v", result, versions, result.err)
	}
	encoded, err := json.Marshal(result.prefix)
	if err != nil {
		t.Fatal(err)
	}
	var markers []map[string]any
	if err := json.Unmarshal(encoded, &markers); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(markers) != "[map[change_id:zero max_supported:0 min_supported:0 type:record_version_marker version:0] "+
		"map[change_id:pricing max_supported:3 min_supported:-1 type:record_version_marker version:3]]" {
		t.Fatalf("markers = %s", encoded)
	}
	// Other commands keep their encoding.
	timer, err := json.Marshal(result.command)
	if err != nil || strings.Contains(string(timer), "version") || !strings.Contains(string(timer), `"type":"start_timer"`) {
		t.Fatalf("timer = %s, %v", timer, err)
	}
}

func TestGetVersionRefusesInvalidChangePoints(t *testing.T) {
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		calls  func(ctx workflow.Context) error
		reason string
		text   string
	}{
		"empty ID":  {func(ctx workflow.Context) error { _, err := workflow.GetVersion(ctx, "", 0, 1); return err }, "", "must not be empty or have a space"},
		"padded ID": {func(ctx workflow.Context) error { _, err := workflow.GetVersion(ctx, " a", 0, 1); return err }, "", "must not be empty or have a space"},
		"empty range": {func(ctx workflow.Context) error { _, err := workflow.GetVersion(ctx, "a", 2, 1); return err },
			"", "version range 2..1 of change ID \"a\" is empty"},
		"wide range": {func(ctx workflow.Context) error {
			_, err := workflow.GetVersion(ctx, "a", 0, math.MaxInt32+1)
			return err
		}, "", "outside 32-bit integers"},
		"patched first": {func(ctx workflow.Context) error {
			workflow.Patched(ctx, "a")
			_, err := workflow.GetVersion(ctx, "a", workflow.DefaultVersion, 1)
			return err
		}, "", "is a staged patch"},
		"ranged first": {func(ctx workflow.Context) error {
			if _, err := workflow.GetVersion(ctx, "a", workflow.DefaultVersion, 1); err != nil {
				return err
			}
			workflow.Patched(ctx, "a")
			return nil
		}, "", "has a ranged version"},
	} {
		t.Run(name, func(t *testing.T) {
			result, _ := runWorkflowReplay(t.Context(), history, start, input, versionHandler(t, test.calls), replayOptions{})
			var mismatch *ShapeMismatch
			if test.reason != "" && (!errors.As(result.err, &mismatch) || mismatch.Reason != test.reason) {
				t.Fatalf("GetVersion = %v, want %s", result.err, test.reason)
			}
			if test.text != "" && (result.err == nil || !strings.Contains(result.err.Error(), test.text)) {
				t.Fatalf("GetVersion = %v, want %q", result.err, test.text)
			}
		})
	}
}
