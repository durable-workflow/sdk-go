package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/internal/transport"
)

type clientRoundTrip func(*http.Request) (*http.Response, error)

func (roundTrip clientRoundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

type failedResponseBody struct{ error }

func (body failedResponseBody) Read([]byte) (int, error) { return 0, body.error }

func TestClientErrorKeepsOnlyContextFromHTTPFailures(t *testing.T) {
	raw := errors.New("custom transport diagnostic")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, finish := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer finish()
	for _, test := range []struct {
		name, code string
		ctx        context.Context
		status     int
		contextErr error
	}{
		{name: "send", code: "request_failed", ctx: t.Context()},
		{name: "read response", code: "response_read_failed", ctx: t.Context(), status: http.StatusOK},
		{name: "cancelled", code: "request_failed", ctx: cancelled, contextErr: context.Canceled},
		{name: "expired", code: "request_failed", ctx: expired, contextErr: context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			sdk := newErrorFixtureClient(t, func(request *http.Request) (*http.Response, error) {
				if test.status != 0 {
					return &http.Response{StatusCode: test.status, Body: io.NopCloser(failedResponseBody{raw})}, nil
				}
				return nil, errors.Join(request.Context().Err(), raw)
			})
			_, err := sdk.StartNamed(test.ctx, "fixture.client.error", client.StartOptions{WorkflowID: "run", TaskQueue: "fixture"})
			refusal := assertClientRequestError(t, err, raw, "start workflow", test.code, test.status)
			if errors.Unwrap(refusal) != test.contextErr || (test.contextErr != nil && !errors.Is(err, test.contextErr)) {
				t.Fatalf("client error did not preserve the expected context cause: %v", err)
			}
		})
	}
}

func TestClientErrorPreservesHTTPRefusal(t *testing.T) {
	sdk := newErrorFixtureClient(t, func(*http.Request) (*http.Response, error) {
		body := `{"reason":"busy","retry_after_seconds":3}`
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, nil
	})
	_, err := sdk.StartNamed(t.Context(), "fixture.client.error", client.StartOptions{WorkflowID: "run", TaskQueue: "fixture"})
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.StatusCode != http.StatusTooManyRequests ||
		refusal.Code != "busy" || refusal.RetryAfterSeconds != 3 {
		t.Fatalf("client error lost the Server's refusal fields: %v", err)
	}
}

func TestClientErrorHasTheServersMessage(t *testing.T) {
	const contract = "The workflow run has not bound an update contract yet. Retry after a worker completes its first workflow task."
	order := dw.Workflow[dw.Unit, string]("order")
	for name, test := range map[string]struct {
		status            int
		body, text        string
		detail            string
		retryable, stated bool
	}{
		"may try again": {
			status: 409, body: `{"reason":"contract_pending","retryable":true,"message":"` + contract + `"}`,
			text: "HTTP 409 (contract_pending): " + contract, detail: contract, retryable: true, stated: true,
		},
		"may not try again": {
			status: 422, body: `{"reason":"validation_failed","retryable":false,"message":"The request ID is too long."}`,
			text: "HTTP 422 (validation_failed): The request ID is too long.", detail: "The request ID is too long.", stated: true,
		},
		"says nothing about it": {
			status: 404, body: `{"reason":"instance_not_found","message":"Workflow not found."}`,
			text: "HTTP 404 (instance_not_found): Workflow not found.", detail: "Workflow not found.",
		},
		"with the SDK's hint": {
			status: 401, body: `{"reason":"unauthorized","message":"The token is unknown."}`,
			text: "HTTP 401 (unauthorized): The token is unknown; the token is missing or wrong", detail: "The token is unknown.",
		},
		"the hint alone":   {status: 401, body: `{"reason":"unauthorized"}`, text: "HTTP 401 (unauthorized): the token is missing or wrong"},
		"without a text":   {status: 400, body: `{"reason":"invalid","message":{"field":"x"}}`, text: "HTTP 400 (invalid)"},
		"with a long text": {status: 400, body: `{"reason":"invalid","message":"` + strings.Repeat("é", 2000) + `"}`, text: "HTTP 400 (invalid): " + strings.Repeat("é", 1000) + "…", detail: strings.Repeat("é", 1000) + "…"},
		"from a proxy":     {status: 502, body: "<html>Bad Gateway</html>", text: "HTTP 502 (request_refused)"},
	} {
		t.Run(name, func(t *testing.T) {
			sdk := newErrorFixtureClient(t, func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: test.status, Body: io.NopCloser(strings.NewReader(test.body))}, nil
			})
			handle, err := client.SelectRun[string](sdk, "order-1", "run-1")
			if err != nil {
				t.Fatal(err)
			}
			for operation, request := range map[string]func() error{
				"start workflow": func() error {
					_, err := client.Start(t.Context(), sdk, order, client.StartOptions{WorkflowID: "order-1", TaskQueue: "orders"}, dw.Unit{})
					return err
				},
				"start workflow update": func() error {
					_, err := client.StartUpdate(t.Context(), handle, dw.Update[dw.Unit, string]("change"), dw.Unit{}, client.UpdateOptions{})
					return err
				},
				"signal workflow": func() error {
					return client.Signal(t.Context(), handle, dw.Signal[dw.Unit]("go"), dw.Unit{})
				},
			} {
				err := request()
				var refusal *client.Error
				if !errors.As(err, &refusal) {
					t.Fatalf("%s: no client error: %v", operation, err)
				}
				if want := operation + " at https://fixture.invalid: " + test.text; err.Error() != want {
					t.Errorf("%s: the error is\n%s\nand not\n%s", operation, err, want)
				}
				retryable, stated := refusal.Retryable()
				if refusal.Detail != test.detail || retryable != test.retryable || stated != test.stated {
					t.Errorf("%s: detail %q, retryable %v, stated %v", operation, refusal.Detail, retryable, stated)
				}
			}
		})
	}
}

func TestExternalTransfersReturnClientErrors(t *testing.T) {
	raw := errors.New("external transfer diagnostic")
	const capability = `{"schema":"durable-workflow.v2.runtime-external-payload-transport.v1",
		"version":1,"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
		"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream"},
		"fetch":{"method":"GET","path_template":"/api/external-payloads/v1/{referenceId}","content_type":"application/octet-stream"},
		"limits":{"max_payload_bytes":2048,"request_timeout_seconds":2}}`
	sdk := newErrorFixtureClient(t, func(request *http.Request) (*http.Response, error) {
		var body string
		switch request.Method + " " + request.URL.Path {
		case "GET /api/cluster/info":
			body = `{"namespace":{"name":"fixture","exists":true,"external_payload_storage":{
				"version":1,"schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
				"configured":true,"enabled":true,"status":"available","transport":` + capability + `}},
				"worker_protocol":{"server_capabilities":{"runtime_external_payload_transport":` + capability + `}}}`
		case "GET /api/workflows/example/runs/run-1":
			body = `{"status":"completed","output_envelope":{"codec":"avro","external_payload":{
				"schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
				"reference_id":"ep_01M6AMBC6WGHS4SECC1QCWFC39","codec":"avro","size_bytes":16,
				"sha256":"` + strings.Repeat("0", 64) + `"}}}`
		case "GET /api/external-payloads/v1/ep_01M6AMBC6WGHS4SECC1QCWFC39", "POST /api/external-payloads/v1":
			return nil, raw
		default:
			t.Fatalf("unexpected fixture request %s %s", request.Method, request.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	handle, err := client.SelectRun[string](sdk, "example", "run-1")
	if err != nil {
		t.Fatal(err)
	}
	signal, err := client.PrepareSignal(handle, dw.Signal[dw.Unit]("notify"), dw.Unit{}, "request-id")
	if err != nil {
		t.Fatal(err)
	}
	_, err = signal.Offload(t.Context(), sdk)
	assertClientRequestError(t, err, raw, "upload external payload", "request_failed", 0)
	// Result repeats a read without an answer until its deadline.
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = handle.Result(ctx)
	assertClientRequestError(t, err, raw, "fetch external payload", "request_failed", 0)
}

func newErrorFixtureClient(t *testing.T, roundTrip clientRoundTrip) *client.Client {
	t.Helper()
	sdk, err := client.New(client.Config{
		Endpoint: "https://fixture.invalid", Namespace: "fixture", HTTPClient: &http.Client{Transport: roundTrip},
	})
	if err != nil {
		t.Fatal(err)
	}
	return sdk
}

func assertClientRequestError(t *testing.T, err, raw error, operation, code string, status int) *client.Error {
	t.Helper()
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.Operation != operation || refusal.Code != code ||
		refusal.Endpoint != "https://fixture.invalid" || refusal.StatusCode != status {
		t.Fatalf("unexpected client failure: %v", err)
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) || errors.Is(err, raw) || strings.Contains(err.Error(), raw.Error()) {
		t.Fatalf("client error exposed the transport cause: %v", err)
	}
	return refusal
}

func TestWorkerTransportErrorsMatchThePublicError(t *testing.T) {
	requests, err := transport.New(transport.Config{Endpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	source := requests.WrapError("poll workflow", "request_failed", context.Canceled)
	var public *client.Error
	if !errors.As(fmt.Errorf("worker: %w", source), &public) || public.Operation != "poll workflow" ||
		public.Endpoint != "http://127.0.0.1:1" || public.Code != "request_failed" || !errors.Is(public, context.Canceled) {
		t.Fatalf("worker transport error did not match *Error: %#v", public)
	}
	var internal *transport.Error
	if !errors.As(source, &internal) || internal != source {
		t.Fatal("the transport error no longer matches its own type")
	}
}
