package failure

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

const fixturePath = "../../../testdata/failures/failure-envelope-v1.json"
const goldenPath = "../../../schema/avro-value-v1-golden.json"

type fixtureClassification struct {
	Type         string `json:"exception_type"`
	Message      string `json:"message"`
	NonRetryable bool   `json:"non_retryable"`
	DetailsCase  string `json:"details_golden_case"`
}

func (c fixtureClassification) applicationError(t *testing.T, cause error) *durableworkflow.ApplicationError {
	t.Helper()
	classified := &durableworkflow.ApplicationError{
		Type:         c.Type,
		Message:      c.Message,
		NonRetryable: c.NonRetryable,
		Cause:        cause,
	}
	if c.DetailsCase != "" {
		classified.Details = loadGoldenValue(t, c.DetailsCase)
	}
	return classified
}

func TestApplicationFailureFixture(t *testing.T) {
	var fixture struct {
		ApplicationCases []struct {
			ID    string `json:"id"`
			Input struct {
				fixtureClassification
				Wrappers           []string                `json:"wrappers"`
				ClassifiedWrappers []fixtureClassification `json:"classified_wrappers"`
			} `json:"input"`
			Expected struct {
				Type         string   `json:"exception_type"`
				Message      string   `json:"message"`
				NonRetryable bool     `json:"non_retryable"`
				Details      *Details `json:"details"`
			} `json:"expected"`
		} `json:"application_cases"`
	}
	readJSON(t, fixturePath, &fixture)
	if len(fixture.ApplicationCases) == 0 {
		t.Fatal("missing application failure cases")
	}
	for _, c := range fixture.ApplicationCases {
		t.Run(c.ID, func(t *testing.T) {
			var failure error = c.Input.applicationError(t, nil)
			for _, wrapper := range c.Input.Wrappers {
				failure = fmt.Errorf("%s: %w", wrapper, failure)
			}
			for _, wrapper := range c.Input.ClassifiedWrappers {
				failure = wrapper.applicationError(t, failure)
			}

			report, ok, err := ReportApplication(failure)
			want := Application{
				Type:         c.Expected.Type,
				Message:      c.Expected.Message,
				NonRetryable: c.Expected.NonRetryable,
				Details:      c.Expected.Details,
			}
			if !ok || err != nil || !reflect.DeepEqual(report, want) {
				t.Fatalf("mapped application failure = %#v, %v, %v. Want %#v", report, ok, err, want)
			}
		})
	}
}

func TestApplicationFailureCauseStaysLocal(t *testing.T) {
	cause := errors.New("local")
	classified := &durableworkflow.ApplicationError{Type: "fixture.error", Message: "failed", Cause: cause}
	wrapped := fmt.Errorf("outer: %w", classified)
	var got *durableworkflow.ApplicationError
	if !errors.As(wrapped, &got) || got != classified || !errors.Is(wrapped, cause) {
		t.Fatalf("failed to traverse local errors: %v", wrapped)
	}
	report, ok, err := ReportApplication(wrapped)
	if !ok || err != nil {
		t.Fatalf("map local error = %v, %v", ok, err)
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"type":"fixture.error","message":"failed","non_retryable":false}`
	if string(encoded) != want {
		t.Fatalf("report = %s. Want %s", encoded, want)
	}
}

func TestReportApplicationRefusesInvalidFailureMetadata(t *testing.T) {
	tests := []struct {
		name string
		app  *durableworkflow.ApplicationError
	}{
		{name: "missing type", app: &durableworkflow.ApplicationError{Message: "failed"}},
		{name: "blank type", app: &durableworkflow.ApplicationError{Type: " \u200b", Message: "failed"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			report, classified, err := ReportApplication(test.app)
			if !classified || err == nil || !reflect.DeepEqual(report, Application{}) {
				t.Fatalf("invalid application failure yielded report=%#v classified=%v err=%v", report, classified, err)
			}
		})
	}
}

func TestReportApplicationKeepsAFailureWithoutUnsupportedDetails(t *testing.T) {
	for name, details := range map[string]any{"channel": make(chan int), "NaN": math.NaN()} {
		report, classified, err := ReportApplication(&durableworkflow.ApplicationError{Type: "ledger.failed", Message: "failed", NonRetryable: true, Details: details})
		var refused *DetailsError
		if want := (Application{Type: "ledger.failed", Message: "failed", NonRetryable: true}); !classified || !errors.As(err, &refused) || !reflect.DeepEqual(report, want) {
			t.Errorf("%s: report=%#v classified=%v err=%v", name, report, classified, err)
		}
	}
}

// The Server refuses a report without a message, and the activity would run
// again without an end.
func TestReportApplicationNamesTheTypeForAMissingMessage(t *testing.T) {
	for _, message := range []string{"", "   ", "\u200b"} {
		report, classified, err := ReportApplication(&durableworkflow.ApplicationError{Type: "ledger.failed", Message: message, NonRetryable: true, Details: "kept"})
		if err != nil || !classified || report.Type != "ledger.failed" || report.Message != "ledger.failed was returned without a message." ||
			!report.NonRetryable || report.Details == nil {
			t.Errorf("report for %q = %+v, %v, %v", message, report, classified, err)
		}
	}
}

func TestReportApplicationLeavesUnclassifiedErrorsToCaller(t *testing.T) {
	var typedNil *durableworkflow.ApplicationError
	for _, failure := range []error{nil, typedNil, errors.New("plain error")} {
		report, classified, err := ReportApplication(failure)
		if classified || err != nil || !reflect.DeepEqual(report, Application{}) {
			t.Fatalf("unclassified error yielded report=%#v classified=%v err=%v", report, classified, err)
		}
	}
}

func TestReportApplicationPreservesStopFlagAcrossJoinedErrors(t *testing.T) {
	stop := &durableworkflow.ApplicationError{Type: "billing.stop", Message: "stop", NonRetryable: true}
	inner := &durableworkflow.ApplicationError{Type: "ledger.inner", Message: "inner"}
	failure := errors.Join(stop, fmt.Errorf("outer: %w", inner))

	report, classified, err := ReportApplication(failure)
	if !classified || err != nil || report.Type != inner.Type || !report.NonRetryable {
		t.Fatalf("joined application failures yielded report=%#v classified=%v err=%v", report, classified, err)
	}
}

func loadGoldenValue(t *testing.T, name string) any {
	t.Helper()
	var golden struct {
		Cases []struct {
			Name string `json:"name"`
			Blob string `json:"wire_base64"`
		} `json:"cases"`
	}
	readJSON(t, goldenPath, &golden)
	for _, item := range golden.Cases {
		if item.Name == name {
			value, err := avro.DecodeBlob(item.Blob)
			if err != nil {
				t.Fatal(err)
			}
			return value.Interface()
		}
	}
	t.Fatalf("missing golden case %q", name)
	return nil
}

func readJSON(t *testing.T, path string, out any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatal(err)
	}
}
