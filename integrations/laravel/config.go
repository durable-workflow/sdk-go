package dwlaravel

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	laravelconfig "go.laravel.com/config"
)

const (
	runtimeVariable        = "DURABLE_WORKFLOW_RUNTIME_URL"
	namespaceVariable      = "DURABLE_WORKFLOW_NAMESPACE"
	queueVariable          = "DURABLE_WORKFLOW_TASK_QUEUE"
	workerIDVariable       = "DURABLE_WORKFLOW_WORKER_ID"
	pollTimeoutVariable    = "DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS"
	requestTimeoutVariable = "DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS"
)

// Config contains the service-mode settings for a Laravel application.
type Config struct {
	RuntimeURL         string
	Namespace          string
	TaskQueue          string
	Token              string
	ClientToken        string
	WorkerToken        string
	WorkerID           string
	PollTimeoutSeconds int
	RequestTimeout     time.Duration
	// SignalRoutes enables the signed signal confirmation and submission routes.
	SignalRoutes bool
	// AllowRuntimeInTests permits explicitly provisioned integration tests to
	// use their own Server when Laravel is running in the testing environment.
	AllowRuntimeInTests bool
}

// LogValue exposes operational settings while keeping credentials private.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("namespace", c.Namespace),
		slog.String("task_queue", c.TaskQueue),
		slog.String("worker_id", c.WorkerID),
		slog.Int("poll_timeout_seconds", c.PollTimeoutSeconds),
		slog.Duration("request_timeout", c.RequestTimeout),
	)
}

// String returns the same credential-free settings that Config logs.
func (c Config) String() string { return c.LogValue().String() }

func readConfig(env *laravelconfig.Env) Config {
	return Config{
		RuntimeURL:         env.String(runtimeVariable, env.String("DURABLE_WORKFLOW_SERVER_URL", "http://localhost:8080")),
		Namespace:          env.String(namespaceVariable, env.String("DURABLE_WORKFLOW_RUNTIME_NAMESPACE", "default")),
		TaskQueue:          env.String(queueVariable, "default"),
		Token:              env.String("DURABLE_WORKFLOW_TOKEN", ""),
		ClientToken:        env.String("DURABLE_WORKFLOW_CLIENT_TOKEN", ""),
		WorkerToken:        env.String("DURABLE_WORKFLOW_WORKER_TOKEN", ""),
		WorkerID:           env.String(workerIDVariable, ""),
		PollTimeoutSeconds: env.Value(pollTimeoutVariable, 5, pollTimeoutSeconds),
		RequestTimeout:     env.Value(requestTimeoutVariable, 60*time.Second, timeoutSeconds),
		SignalRoutes:       env.Bool("DURABLE_WORKFLOW_SIGNAL_ROUTES", true),
	}
}

func pollTimeoutSeconds(value string) (int, error) {
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 || seconds > 60 {
		return 0, errors.New("must be a whole number of seconds from 0 to 60")
	}
	return seconds, nil
}

func timeoutSeconds(value string) (time.Duration, error) {
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
		return 0, errors.New("must be a positive whole number of seconds in the supported duration range")
	}
	return time.Duration(seconds) * time.Second, nil
}

func (c Config) validate() error {
	endpoint, err := url.Parse(c.RuntimeURL)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" ||
		strings.HasSuffix(strings.TrimRight(endpoint.Path, "/"), "/api") {
		return fmt.Errorf("%s must be an HTTP or HTTPS base URL without credentials, query, fragment, or /api suffix", runtimeVariable)
	}
	if !validName(c.Namespace) {
		return invalidName(namespaceVariable)
	}
	if !validName(c.TaskQueue) {
		return invalidName(queueVariable)
	}
	if c.WorkerID != "" && !validName(c.WorkerID) {
		return invalidName(workerIDVariable)
	}
	if c.PollTimeoutSeconds < 0 || c.PollTimeoutSeconds > 60 {
		return fmt.Errorf("%s must be between 0 and 60 seconds", pollTimeoutVariable)
	}
	if c.RequestTimeout <= 0 {
		return fmt.Errorf("%s must be positive", requestTimeoutVariable)
	}
	return nil
}

func validName(value string) bool {
	return value != "" && value == strings.TrimSpace(value) && len(value) <= 255 && utf8.ValidString(value)
}

func invalidName(setting string) error {
	return fmt.Errorf("%s requires a UTF-8 name of 1 to 255 bytes without surrounding whitespace", setting)
}

func (c Config) withLocalCredential(environment laravelconfig.Environment) (Config, bool) {
	if environment != laravelconfig.Local || c.Token != "" || c.ClientToken != "" || c.WorkerToken != "" {
		return c, false
	}
	endpoint, err := url.Parse(c.RuntimeURL)
	if err != nil {
		return c, false
	}
	switch strings.ToLower(endpoint.Hostname()) {
	case "localhost", "127.0.0.1", "::1":
		c.Token = "dev-token"
		return c, true
	default:
		return c, false
	}
}

func credential(role, shared string) string {
	if role != "" {
		return role
	}
	return shared
}

func (c Config) httpClient() *http.Client {
	return &http.Client{
		Timeout: c.RequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
