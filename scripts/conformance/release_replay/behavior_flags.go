package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type flagClaim struct {
	TaskID  string `json:"task_id"`
	RunID   string `json:"run_id"`
	Attempt int    `json:"workflow_task_attempt"`
	Turn    struct {
		Sequence int `json:"turn_sequence"`
	} `json:"workflow_task_turn"`
}

type flagRelease struct {
	TaskID   string `json:"task_id"`
	RunID    string `json:"run_id"`
	Attempt  int    `json:"workflow_task_attempt"`
	Reason   string `json:"reason"`
	Outcome  string `json:"outcome"`
	Recorded bool   `json:"recorded"`
}

type flagWire struct {
	Protocol string       `json:"protocol,omitempty"`
	Claims   []flagClaim  `json:"claims"`
	Release  *flagRelease `json:"release,omitempty"`
}

// RoundTrip retains only task identity and the release receipt. The worker
// still handles the complete response through the ordinary SDK transport.
func (wire *flagWire) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	poll := request.URL.Path == "/api/worker/workflow-tasks/poll"
	report := strings.HasPrefix(request.URL.Path, "/api/worker/workflow-tasks/") &&
		strings.HasSuffix(request.URL.Path, "/fail")
	if (!poll && !report) || response.StatusCode != http.StatusOK {
		return response, nil
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	response.Body.Close()
	if err != nil {
		return nil, err
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	if poll {
		var reply struct {
			Task *flagClaim `json:"task"`
		}
		if err := json.Unmarshal(body, &reply); err != nil {
			return nil, err
		}
		if reply.Task != nil {
			wire.Protocol = request.Header.Get("X-Durable-Workflow-Protocol-Version")
			wire.Claims = append(wire.Claims, *reply.Task)
		}
	} else {
		var release flagRelease
		if err := json.Unmarshal(body, &release); err != nil {
			return nil, err
		}
		wire.Release = &release
	}
	return response, nil
}

func flagReader(ctx context.Context, args []string) error {
	if len(args) < 2 {
		return errors.New("use flag-live STATE or flag-replay STATE EXPORT")
	}
	state := args[1]
	switch state {
	case "ordinary", "known", "unknown":
	default:
		return fmt.Errorf("invalid flag fixture state %q", state)
	}

	var registry worker.Registry
	var callbacks atomic.Int32
	ref := dw.Workflow[dw.Unit, int64]("echo")
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (int64, error) {
		callbacks.Add(1)
		if state == "ordinary" {
			return 17, nil
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, 1500*time.Millisecond); err != nil {
			return 0, err
		}
		return 7, nil
	}); err != nil {
		return err
	}
	switch {
	case args[0] == "flag-replay" && len(args) == 3:
		bundle, err := os.ReadFile(args[2])
		if err != nil {
			return err
		}
		err = worker.ReplayExport(ctx, &registry, bundle)
		outcome := "matched"
		if state == "unknown" {
			if err == nil || !strings.Contains(err.Error(), "unsupported SDK behavior flag") || callbacks.Load() != 0 {
				return fmt.Errorf("unknown flag replay (callbacks=%d): %v", callbacks.Load(), err)
			}
			outcome = "unsupported"
		} else if err != nil || callbacks.Load() != 1 {
			return fmt.Errorf("flag replay %s (callbacks=%d): %v", state, callbacks.Load(), err)
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"outcome": outcome, "callbacks": callbacks.Load()})
	case args[0] == "flag-live" && len(args) == 2:
		return flagLive(ctx, &registry, state, &callbacks)
	default:
		return errors.New("use flag-live STATE or flag-replay STATE EXPORT")
	}
}

func flagLive(ctx context.Context, registry *worker.Registry, state string, callbacks *atomic.Int32) (err error) {
	wire := &flagWire{}
	reader, err := worker.Register(ctx, registry, worker.RegistrationConfig{
		Endpoint: os.Getenv("DW_ENDPOINT"), Token: os.Getenv("DW_AUTH_TOKEN"),
		WorkerID: "release-flag-reader", TaskQueue: "test",
		HTTPClient: &http.Client{Transport: wire, Timeout: 10 * time.Second},
	})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, reader.Deregister(cleanup))
	}()
	polls := 1
	if state == "known" {
		polls = 2
	}
	for range polls {
		if err := advance(ctx, reader.RunOneWorkflow); err != nil {
			return err
		}
	}
	if len(wire.Claims) != polls || (state != "ordinary" && wire.Protocol != "1.24") {
		return errors.New("the worker did not receive the expected flag claims")
	}
	if (state == "unknown") != (callbacks.Load() == 0) {
		return fmt.Errorf("unexpected callback count for %s: %d", state, callbacks.Load())
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		*flagWire
		Callbacks int32 `json:"callbacks"`
	}{wire, callbacks.Load()})
}
