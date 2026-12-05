package dwlaravel

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"slices"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/internal/names"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/date"
	"go.laravel.com/middleware"
	"go.laravel.com/routing"
	"go.laravel.com/urls"
	"go.laravel.com/web"
)

const (
	signalRouteName = "durable-workflow.signal"
	signalRoutePath = "/durable-workflow/signal"
	signalIntentKey = "dw_signal"
	maxSignalInput  = 2 * 1024
	maxSignalBody   = 1024
)

//go:embed confirm.html
var signalViews embed.FS

// SignalURLExpiry sets the lifetime of a signed signal URL.
type SignalURLExpiry struct {
	after time.Duration
	at    time.Time
}

// Expires sets the duration for which a signal URL can be submitted.
func Expires(after time.Duration) SignalURLExpiry { return SignalURLExpiry{after: after} }

// ExpiresAt sets the instant when a signal URL expires.
func ExpiresAt(at time.Time) SignalURLExpiry { return SignalURLExpiry{at: at} }

type signalIntent struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Name       string `json:"name"`
	Input      string `json:"input"`
	RequestID  string `json:"request_id"`
}

// SignalURL signs one signal to an exact run. Mint it from a Laravel request,
// activity or command context. Anyone with the link can read its input and
// confirm the signal until it expires.
func SignalURL[In any](ctx context.Context, workflowID, runID string, ref dw.SignalRef[In], input In, expiry SignalURLExpiry) (string, error) {
	now := date.Now(ctx)
	until := expiry.at
	if expiry.after > 0 {
		until = now.Add(expiry.after)
	}
	if !until.After(now) {
		return "", errors.New("signal URL requires a future expiration")
	}
	control, err := Client(ctx)
	if err != nil {
		return "", err
	}
	if _, err := client.SelectRun[dw.Unit](control, workflowID, runID); err != nil {
		return "", err
	}
	name := names.TrimWire(ref.Name())
	if !names.Valid(name) || reflect.TypeFor[In]().Kind() != reflect.Struct {
		return "", errors.New("signal URL requires a valid wire name and one input struct")
	}
	value, err := avro.ValueOf(input)
	if err != nil {
		return "", err
	}
	argumentJSON, err := json.Marshal(input)
	if err != nil {
		return "", err
	}
	if len(argumentJSON) > maxSignalInput {
		return "", errors.New("signal URL input exceeds 2 KiB of JSON")
	}
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		return "", err
	}
	// Preserve the typed input across the confirmation request using its Avro
	// value, including integers and bytes that JSON would interpret differently.
	data, err := json.Marshal(signalIntent{
		WorkflowID: workflowID, RunID: runID, Name: name, Input: blob, RequestID: rand.Text(),
	})
	if err != nil {
		return "", err
	}
	return urls.TemporarySignedRouteUntil(ctx, signalRouteName, until, signalIntentKey, base64.RawURLEncoding.EncodeToString(data))
}

// SignalURLsSupported checks whether the configured Server retains signal request IDs.
func SignalURLsSupported(ctx context.Context) (bool, error) {
	control, err := Client(ctx)
	if err != nil {
		return false, err
	}
	if !urls.Has(ctx, signalRouteName) {
		return false, nil
	}
	return control.SupportsCommandRequestKeys(ctx)
}

func registerSignalRoutes(app *laravel.Registrar) error {
	if slices.Contains(app.Config().App.SignedURLIgnore, signalIntentKey) {
		return errors.New("Laravel must include the Durable Workflow signal intent in signed URL verification")
	}
	app.Views("durable-workflow", signalViews)
	app.Bare(func(route *routing.Router, _ *config.Config) {
		signed := route.Middleware(middleware.ValidateSignature{}, middleware.ThrottlePerMinute(30)).
			Limits(web.Limits{Body: maxSignalBody, Uploads: maxSignalBody})
		signed.Get(signalRoutePath, serveSignalURL).Name(signalRouteName)
		signed.Post(signalRoutePath, serveSignalURL)
	})
	return nil
}

func serveSignalURL(r *web.Request) *web.Response {
	query := r.URL.Query()
	if len(query[signalIntentKey]) != 1 || len(query["expires"]) != 1 {
		return signalURLResponse(web.Abort(http.StatusBadRequest))
	}
	data, err := base64.RawURLEncoding.DecodeString(query.Get(signalIntentKey))
	if err != nil {
		return signalURLResponse(web.Abort(http.StatusBadRequest))
	}
	var intent signalIntent
	if err := json.Unmarshal(data, &intent); err != nil {
		return signalURLResponse(web.Abort(http.StatusBadRequest))
	}
	if r.Method != http.MethodPost {
		return signalURLResponse(web.View("durable-workflow::confirm", nil))
	}
	return signalURLResponse(submitSignalURL(r, intent))
}

func submitSignalURL(r *web.Request, intent signalIntent) *web.Response {
	if r.Body != nil && r.Body != http.NoBody {
		n, err := io.Copy(io.Discard, io.LimitReader(r.Body, maxSignalBody+1))
		var bodyError *web.Error
		if n > maxSignalBody || (errors.As(err, &bodyError) && bodyError.Status == http.StatusRequestEntityTooLarge) {
			return web.Abort(http.StatusRequestEntityTooLarge)
		}
		if err != nil {
			return web.Abort(http.StatusBadRequest)
		}
	}
	input, err := avro.DecodeBlob(intent.Input)
	if err != nil || input.Kind() != avro.KindMap || intent.RequestID == "" {
		return web.Abort(http.StatusBadRequest)
	}
	control, err := Client(r)
	if err != nil {
		return web.Fail(err)
	}
	run, err := client.SelectRun[dw.Unit](control, intent.WorkflowID, intent.RunID)
	if err != nil {
		return web.Abort(http.StatusBadRequest)
	}
	if _, err := client.SignalWithRequestID(r, run, dw.Signal[avro.Value](intent.Name), input, intent.RequestID); err != nil {
		var sdkError *client.Error
		if errors.As(err, &sdkError) {
			if sdkError.Code == "command_request_keys_unavailable" {
				return web.Abort(http.StatusNotImplemented)
			}
			if sdkError.StatusCode == http.StatusConflict || sdkError.StatusCode == http.StatusNotFound {
				return web.Abort(sdkError.StatusCode)
			}
		}
		return web.Abort(http.StatusBadGateway)
	}
	return web.Text("Signal submitted.")
}

func signalURLResponse(response *web.Response) *web.Response {
	return response.WithHeader("Cache-Control", "no-store").
		WithHeader("Referrer-Policy", "no-referrer").
		WithHeader("Content-Security-Policy", "frame-ancestors 'none'; form-action 'self'; base-uri 'none'")
}
