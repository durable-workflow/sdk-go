package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// errStorageAway says that a value only fits into the namespace's external
// payload storage, which can't be reached at the moment.
var errStorageAway = errors.New("the external payload storage is away, and the value is too large to go inline")

// optionalUploadBudget is for all uploads of a request that could go inline as
// a whole. A slow storage must not use up the task's lease, which can be as
// short as ten seconds.
const optionalUploadBudget = 5 * time.Second

// storage is what the Server said last about the namespace's storage.
func (r *Registration) storage() transport.ExternalPayloadNamespace {
	if latest := r.latestStorage.Load(); latest != nil {
		return *latest
	}
	return r.payloadStorage
}

// readStorage asks the Server again. The storage may have been set up, or be
// back, since the worker started.
func (r *Registration) readStorage(ctx context.Context) error {
	var discovery struct {
		Namespace transport.ExternalPayloadNamespace `json:"namespace"`
	}
	if err := r.http.Request(ctx, "discover payload storage", http.MethodGet, "/api/cluster/info", "", "", nil, &discovery); err != nil {
		return err
	}
	r.latestStorage.Store(&discovery.Namespace)
	return nil
}

// storesPayload decides whether an encoded value goes to the storage or
// inline. It asks the Server once more before it refuses a value.
func (r *Registration) storesPayload(ctx context.Context, part string, size int) (stored bool, err error) {
	return r.storesPayloadBeside(ctx, part, size, 0)
}

// storesPayloadBeside is the same for a value whose request has rest more
// bytes and has to keep the limit as a whole.
func (r *Registration) storesPayloadBeside(ctx context.Context, part string, size, rest int) (stored bool, err error) {
	limit := r.payloadLimits.payload()
	for asked := false; ; asked = true {
		namespace := r.storage()
		storage := namespace.Storage
		available := namespace.AvailableFor(r.namespace) && storage.ThresholdBytes != nil && *storage.ThresholdBytes >= 0
		capacity := storage.Transport.Limits.MaxBytes
		if available && int64(size) <= capacity && (int64(size) > *storage.ThresholdBytes || size+rest > limit) {
			return true, nil
		}
		if size+rest <= limit {
			return false, nil
		}
		if asked {
			switch {
			case available:
				return false, &workflowPayloadTooLarge{part: part, bytes: size, limit: int(capacity), stored: true}
			case storage.Configured && storage.Enabled:
				return false, errStorageAway
			}
			return false, &workflowPayloadTooLarge{part: part, bytes: size + rest, limit: limit, storable: true}
		}
		if err := r.readStorage(ctx); err != nil && transientReportFailure(err) {
			return false, err
		}
	}
}

// payloadStore places the values of one request.
type payloadStore struct {
	r     *Registration
	attrs []any
	// rest is what the request has besides the value, if the limit for one
	// value holds for the whole request.
	rest int
	// away is set once a value couldn't be stored. What fits then goes
	// inline without another try.
	away bool
	// optional is set if every value of the request also fits inline.
	optional bool
	deadline time.Time
	// once leaves out the retries: if a value can't be stored, the local
	// activities before it are recorded first.
	once   bool
	upload func(ctx context.Context, capability transport.ExternalPayloadTransport, blob string) (json.RawMessage, error)
}

// place returns the envelope to send: the value itself, or the reference to
// it. A value that doesn't fit inline waits for the storage.
func (s *payloadStore) place(ctx context.Context, part string, envelope avroEnvelope) (avroEnvelope, error) {
	fits := len(envelope.Blob)+s.rest <= s.r.payloadLimits.payload()
	if len(envelope.External) != 0 || fits && s.away {
		return envelope, nil
	}
	placed := envelope
	send := func(ctx context.Context, _ bool) error {
		stored, err := s.r.storesPayloadBeside(ctx, part, len(envelope.Blob), s.rest)
		if err != nil || !stored {
			return err
		}
		if s.optional {
			if s.deadline.IsZero() {
				s.deadline = time.Now().Add(optionalUploadBudget)
			}
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, s.deadline)
			defer cancel()
		}
		reference, err := s.upload(ctx, s.r.storage().Storage.Transport, envelope.Blob)
		if err == nil {
			placed = avroEnvelope{Codec: envelope.Codec, External: reference}
			return nil
		}
		var failed *transport.Error
		if fits && errors.As(err, &failed) && failed.Code != "invalid_activity_claim" {
			s.away = true
			s.r.logger.WarnContext(ctx, "Go worker sends payloads inline, because the external payload storage didn't take one",
				append([]any{"worker_id", s.r.workerID}, failureAttrs(err)...)...)
			return nil
		}
		return err
	}
	if s.once {
		request, cancel := s.r.reportRequest(ctx)
		defer cancel()
		err := send(request, false)
		return placed, err
	}
	err := s.r.deliverReport(ctx, "store payload", s.attrs, send)
	return placed, err
}
