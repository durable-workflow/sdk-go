package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
)

func TestTheProducerUsesTheSharedFixture(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/failures/activity-failure-causes-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Causes []observedCause `json:"causes"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	_, failed := failWithPortableCauses(context.Background(), dw.Unit{})
	var application *dw.ApplicationError
	if !errors.As(failed, &application) || application.Type != "ledger.limit_exceeded" || application.NonRetryable ||
		application.Details != int64(7) {
		t.Fatalf("producer failure = %#v", failed)
	}
	var causes []observedCause
	for next := application.Cause; next != nil; {
		cause := next.(*dw.FailureCause)
		causes = append(causes, observedCause{Type: cause.Type, Message: cause.Message})
		next = cause.Cause
	}
	if !reflect.DeepEqual(causes, fixture.Causes) {
		t.Fatalf("producer causes %#v differ from the shared fixture %#v", causes, fixture.Causes)
	}
}

type recordingTransport struct{ bodies []string }

func (transport *recordingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(request.Body)
	transport.bodies = append(transport.bodies, string(body))
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Request: request}, nil
}

func TestTheInvalidControlBlanksOnlyTheFirstCauseBearingReport(t *testing.T) {
	recorder := &recordingTransport{}
	corrupt := &blankFirstCause{next: recorder}
	client := &http.Client{Transport: corrupt}
	report := `{"activity_attempt_id":"a","failure":{"type":"t","message":"m","non_retryable":true,"causes":[{"type":"c","message":"d"}]}}`
	for _, path := range []string{"/api/worker/activity-tasks/task/fail", "/api/worker/activity-tasks/task/fail"} {
		response, err := client.Post("http://server.invalid"+path, "application/json", strings.NewReader(report))
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
	}
	if len(recorder.bodies) != 2 || !strings.Contains(recorder.bodies[0], `"type":" "`) || recorder.bodies[1] != report {
		t.Fatalf("sent %q", recorder.bodies)
	}
}
