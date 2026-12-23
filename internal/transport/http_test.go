package transport

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestWithMinimumTimeoutKeepsTheOriginalClient(t *testing.T) {
	const floor = 65 * time.Second
	for _, tc := range []struct {
		original time.Duration
		want     time.Duration
	}{
		{0, 0},
		{60 * time.Second, floor},
		{floor, floor},
		{90 * time.Second, 90 * time.Second},
	} {
		client := &http.Client{Timeout: tc.original}
		primary := &HTTP{http: client}
		poll := primary.WithMinimumTimeout(floor)
		if poll.http.Timeout != tc.want || client.Timeout != tc.original ||
			(poll == primary) != (tc.want == tc.original) {
			t.Errorf("original %s: got timeout %s with original left at %s, want %s",
				tc.original, poll.http.Timeout, client.Timeout, tc.want)
		}
	}
}

func TestWithTimeoutIfUnlimitedKeepsTheClientsOwnTimeout(t *testing.T) {
	const limit = 31 * time.Second
	for original, want := range map[time.Duration]time.Duration{0: limit, time.Second: time.Second, time.Minute: time.Minute} {
		client := &http.Client{Timeout: original}
		limited := (&HTTP{http: client}).WithTimeoutIfUnlimited(limit)
		if limited.http.Timeout != want || client.Timeout != original {
			t.Errorf("original %s: got timeout %s with original left at %s, want %s", original, limited.http.Timeout, client.Timeout, want)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type countedSpaces struct {
	remaining int
	read      int
}

func (reader *countedSpaces) Read(buffer []byte) (int, error) {
	size := min(len(buffer), reader.remaining)
	for i := range size {
		buffer[i] = ' '
	}
	reader.remaining -= size
	reader.read += size
	if size == 0 {
		return 0, io.EOF
	}
	return size, nil
}

func TestRequestStopsReadingAtTheResponseLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		limit  int
	}{
		{"success", http.StatusOK, maxResponseBytes},
		{"refusal", http.StatusBadRequest, maxErrorBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &countedSpaces{remaining: tc.limit + 32}
			sdk := &HTTP{endpoint: "https://fixture.invalid", http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(reader)}, nil
			})}}
			var output map[string]any
			err := sdk.Request(context.Background(), "fixture request", http.MethodGet, "/fixture", "", "", nil, &output)
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != "response_too_large" ||
				failure.StatusCode != tc.status || reader.read != tc.limit+1 {
				t.Fatalf("request read %d bytes and returned %v", reader.read, err)
			}
		})
	}
}

func TestRequestPreservesTransportAndJSONErrors(t *testing.T) {
	sdk := &HTTP{endpoint: "https://fixture.invalid", http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return nil, x509.UnknownAuthorityError{}
	})}}
	var output map[string]any
	err := sdk.Request(context.Background(), "fixture request", http.MethodGet, "/fixture", "", "", nil, &output)
	var tlsError x509.UnknownAuthorityError
	var urlError *url.Error
	if !errors.As(err, &tlsError) || !errors.As(err, &urlError) {
		t.Fatalf("transport cause was lost: %v", err)
	}
	sdk.http.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{"))}, nil
	})
	err = sdk.Request(context.Background(), "fixture request", http.MethodGet, "/fixture", "", "", nil, &output)
	var syntaxError *json.SyntaxError
	var failure *Error
	if !errors.As(err, &syntaxError) || !errors.As(err, &failure) || failure.Code != "invalid_response" {
		t.Fatalf("JSON cause was lost: %v", err)
	}
	err = sdk.Request(context.Background(), "fixture request", "bad method", "/fixture", "", "", nil, &output)
	if !errors.As(err, &failure) || failure.Code != "invalid_request" || errors.Unwrap(failure) == nil {
		t.Fatalf("request creation cause was lost: %v", err)
	}
}

func TestRequestKeepsTheRefusalReasonWhenRetryHintIsInvalid(t *testing.T) {
	for _, tc := range []struct {
		hint string
		want int
	}{
		{hint: "3", want: 3},
		{hint: "3.5"},
		{hint: `"later"`},
		{hint: "null"},
	} {
		t.Run(tc.hint, func(t *testing.T) {
			body := `{"reason":"backend_unavailable","retry_after_seconds":` + tc.hint + `}`
			sdk := &HTTP{endpoint: "https://fixture.invalid", http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}
			var failure *Error
			err := sdk.Request(t.Context(), "fixture request", http.MethodGet, "/fixture", "", "", nil, nil)
			if !errors.As(err, &failure) || failure.Code != "backend_unavailable" || failure.RetryAfterSeconds != tc.want {
				t.Fatalf("unexpected HTTP refusal %+v", failure)
			}
		})
	}
}

func TestARefusedSDKNamesTheReleaseToUpgradeTo(t *testing.T) {
	body := `{"reason":"worker_sdk_too_old","minimum_sdk_version":"1.27.0","message":"Go SDK 1.26.2 can't complete tasks on this Server. Upgrade to 1.27.0 or later."}`
	sdk := &HTTP{endpoint: "https://fixture.invalid", http: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusConflict, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	err := sdk.Request(t.Context(), "register worker", http.MethodPost, "/fixture", "", "", nil, nil)
	want := "register worker at https://fixture.invalid: HTTP 409 (worker_sdk_too_old): Go SDK 1.26.2 can't complete tasks on this Server. Upgrade to 1.27.0 or later."
	if err == nil || err.Error() != want {
		t.Fatalf("the error says %v", err)
	}
}
