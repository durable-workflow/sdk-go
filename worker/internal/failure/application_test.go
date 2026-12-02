package failure

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
)

const fixturePath = "../../../testdata/failures/failure-envelope-v1.json"
const goldenPath = "../../../schema/avro-value-v1-golden.json"

func TestApplicationFailureFixture(t *testing.T) {
	var fixture struct {
		ApplicationCases []struct {
			ID    string `json:"id"`
			Input struct {
				Type         string   `json:"exception_type"`
				Message      string   `json:"message"`
				NonRetryable bool     `json:"non_retryable"`
				Wrappers     []string `json:"wrappers"`
				DetailsCase  string   `json:"details_golden_case"`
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
			classified := &durableworkflow.ApplicationError{
				Type:         c.Input.Type,
				Message:      c.Input.Message,
				NonRetryable: c.Input.NonRetryable,
			}
			if c.Input.DetailsCase != "" {
				classified.Details = loadGoldenValue(t, c.Input.DetailsCase)
			}
			var failure error = classified
			for _, wrapper := range c.Input.Wrappers {
				failure = fmt.Errorf("%s: %w", wrapper, failure)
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
