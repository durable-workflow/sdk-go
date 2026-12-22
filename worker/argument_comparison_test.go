package worker

import (
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// The cases are a copy of conformance/argument-comparison/cases-v1.json in
// durable-workflow/.github, which every SDK runs.
func TestArgumentsCountAsChangedLikeInEveryOtherSDK(t *testing.T) {
	data, err := os.ReadFile("testdata/argument-comparison-cases-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var shared struct {
		Cases []struct {
			Name        string   `json:"name"`
			Recorded    string   `json:"recorded_blob"`
			Current     string   `json:"current_blob"`
			Differences []string `json:"differences"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &shared); err != nil || len(shared.Cases) == 0 {
		t.Fatalf("%d cases, %v", len(shared.Cases), err)
	}
	for _, tc := range shared.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			recorded, err := avro.DecodeBlob(tc.Recorded)
			if err != nil {
				t.Fatal(err)
			}
			current, err := avro.DecodeBlob(tc.Current)
			if err != nil {
				t.Fatal(err)
			}
			for _, pair := range [][2]avro.Value{{recorded, current}, {current, recorded}} {
				var paths []string
				for _, difference := range argumentDifferences(pair[0], pair[1], "") {
					paths = append(paths, difference.path)
				}
				if !slices.Equal(paths, tc.Differences) {
					t.Fatalf("differences = %q, want %q", paths, tc.Differences)
				}
			}
		})
	}
}

func checkCharge(t *testing.T, check *argumentCheck, recorded activityStep, amount any) error {
	t.Helper()
	replay := workflowReplay{reader: replayPayloadReader{arguments: check}, identity: workflowcontext.Identity{WorkflowID: "order-1", RunID: "run-1"}}
	err := replay.checkArguments(&recorded, "activity", 1, encodeHistoryValue(t, []any{map[string]any{"amount": amount}}), workflowcontext.Source{})
	if !errors.Is(err, replay.fault) {
		t.Fatalf("the fault is %v, the error %v", replay.fault, err)
	}
	return err
}

func TestAReplayTestShowsWhatChangedAndHowToAcceptIt(t *testing.T) {
	recorded := activityStep{name: "charge", inlineArguments: encodeHistoryValue(t, []any{map[string]any{"amount": 4200}})}
	test := &argumentCheck{test: true}
	for _, same := range []any{4200, 4200.0} {
		if err := checkCharge(t, test, recorded, same); err != nil {
			t.Fatal(err)
		}
	}
	var mismatch *ShapeMismatch
	err := checkCharge(t, test, recorded, 0)
	if !errors.As(err, &mismatch) || mismatch.Reason != "activity_identity_mismatch" || mismatch.Sequence != 1 {
		t.Fatalf("changed arguments = %v", err)
	}
	for _, text := range []string{`activity "charge" (step 1)`, "\n  [0].amount: 4200 -> 0\n", `AcceptChangedArguments: []string{"charge"}`} {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("%q is missing in %q", text, err)
		}
	}
	if err := checkCharge(t, &argumentCheck{test: true, accepted: []string{"charge"}}, recorded, 0); err != nil {
		t.Fatalf("accepted change = %v", err)
	}
	if checkCharge(t, &argumentCheck{test: true, accepted: []string{"ship"}}, recorded, 0) == nil {
		t.Fatal("another activity's name accepted the change")
	}

	var skipped []string
	unread := &argumentCheck{test: true, notCompared: func(step string) { skipped = append(skipped, step) }}
	for _, step := range []activityStep{{name: "charge", argumentsUnread: true}, {name: "charge", inlineArguments: "AAAA"}} {
		if err := checkCharge(t, unread, step, 0); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(skipped, []string{`activity "charge" (step 1)`, `activity "charge" (step 1)`}) {
		t.Fatalf("not compared = %q", skipped)
	}
}

func TestAWorkerBlocksWarnsOrIgnoresChangedArguments(t *testing.T) {
	recorded := activityStep{name: "charge", inlineArguments: encodeHistoryValue(t, []any{map[string]any{"amount": 4200}})}
	for _, mode := range []ChangedArgumentsMode{"", ChangedArgumentsBlock} {
		err := checkCharge(t, &argumentCheck{mode: mode}, recorded, 7)
		if err == nil || !strings.Contains(err.Error(), "[0].amount") || strings.Contains(err.Error(), "4200") {
			t.Fatalf("%q: %v", mode, err)
		}
	}
	if err := checkCharge(t, &argumentCheck{mode: ChangedArgumentsOff}, recorded, 7); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	warn := &argumentCheck{mode: ChangedArgumentsWarn, warned: &warnedArguments{}, logger: slog.New(slog.NewTextHandler(&log, nil))}
	for range 3 {
		if err := checkCharge(t, warn, recorded, 7); err != nil {
			t.Fatal(err)
		}
	}
	if text := log.String(); strings.Count(text, "level=WARN") != 1 || !strings.Contains(text, "changed_at=[0].amount") ||
		!strings.Contains(text, "run_id=run-1") || strings.Contains(text, "4200") {
		t.Fatalf("log = %q", text)
	}
	if ChangedArgumentsMode("fail").valid() || !ChangedArgumentsMode("").valid() {
		t.Fatal("the setting isn't checked")
	}
}

func TestWarnedArgumentsForgetTheOldestStep(t *testing.T) {
	warned := &warnedArguments{}
	for index := range rememberedArguments + 1 {
		if !warned.first(string(rune(index + 0x10000))) {
			t.Fatalf("step %d was already known", index)
		}
	}
	if len(warned.known) != rememberedArguments || len(warned.order) != rememberedArguments || !warned.first(string(rune(0x10000))) {
		t.Fatalf("%d steps are remembered", len(warned.known))
	}
}
