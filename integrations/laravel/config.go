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

// The first name of each setting is canonical and the rest are aliases, read
// in order. The names and their order are shared by every Durable Workflow SDK
// (durable-workflow/.github#621).
var (
	runtimeVariables     = []string{runtimeVariable, "DURABLE_WORKFLOW_RUNTIME_URL"}
	namespaceVariables   = []string{namespaceVariable, "DURABLE_WORKFLOW_RUNTIME_NAMESPACE"}
	sharedTokenVariables = []string{"DURABLE_WORKFLOW_AUTH_TOKEN", "DURABLE_WORKFLOW_TOKEN"}
)

const (
	runtimeVariable        = "DURABLE_WORKFLOW_SERVER_URL"
	namespaceVariable      = "DURABLE_WORKFLOW_NAMESPACE"
	queueVariable          = "DURABLE_WORKFLOW_TASK_QUEUE"
	clientTokenVariable    = "DURABLE_WORKFLOW_CLIENT_TOKEN"
	workerTokenVariable    = "DURABLE_WORKFLOW_WORKER_TOKEN"
	workerIDVariable       = "DURABLE_WORKFLOW_WORKER_ID"
	pollTimeoutVariable    = "DURABLE_WORKFLOW_POLL_TIMEOUT_SECONDS"
	requestTimeoutVariable = "DURABLE_WORKFLOW_REQUEST_TIMEOUT_SECONDS"
)

// Config contains the service-mode settings for a Laravel application.
type Config struct {
	// RuntimeURL comes from DURABLE_WORKFLOW_SERVER_URL, or its alias
	// DURABLE_WORKFLOW_RUNTIME_URL.
	RuntimeURL string
	// Namespace comes from DURABLE_WORKFLOW_NAMESPACE, or its alias
	// DURABLE_WORKFLOW_RUNTIME_NAMESPACE.
	Namespace string
	TaskQueue string
	// Token is the credential shared by the client and the worker. It comes
	// from DURABLE_WORKFLOW_AUTH_TOKEN, or its alias DURABLE_WORKFLOW_TOKEN.
	Token string
	// ClientToken, from DURABLE_WORKFLOW_CLIENT_TOKEN, overrides Token for
	// the application's client.
	ClientToken string
	// WorkerToken, from DURABLE_WORKFLOW_WORKER_TOKEN, overrides Token for
	// durable-workflow:work.
	WorkerToken        string
	WorkerID           string
	PollTimeoutSeconds int
	RequestTimeout     time.Duration
	// SignalRoutes enables the signed signal confirmation and submission routes.
	SignalRoutes bool
	// AllowRuntimeInTests permits explicitly provisioned integration tests to
	// use their own Server when Laravel is running in the testing environment.
	AllowRuntimeInTests bool

	env *laravelconfig.Env
}

// Env returns the Laravel environment that the configuration was read from:
// the process environment together with the application's .env file.
// Configuration functions passed to [New] run before Laravel exports .env
// into the process environment, so they read application variables here
// rather than with [os.Getenv]. Invalid values read through [laravelconfig.Env]
// stop startup like the integration's own settings.
func (c Config) Env() *laravelconfig.Env {
	if c.env == nil {
		return laravelconfig.NewEnv(nil)
	}
	return c.env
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
		RuntimeURL:         firstEnv(env, "http://localhost:8080", runtimeVariables...),
		Namespace:          firstEnv(env, "default", namespaceVariables...),
		TaskQueue:          env.String(queueVariable, "default"),
		Token:              firstEnv(env, "", sharedTokenVariables...),
		ClientToken:        env.String(clientTokenVariable, ""),
		WorkerToken:        env.String(workerTokenVariable, ""),
		WorkerID:           env.String(workerIDVariable, ""),
		PollTimeoutSeconds: env.Value(pollTimeoutVariable, 5, pollTimeoutSeconds),
		RequestTimeout:     env.Value(requestTimeoutVariable, 60*time.Second, timeoutSeconds),
		SignalRoutes:       env.Bool("DURABLE_WORKFLOW_SIGNAL_ROUTES", true),
		env:                env,
	}
}

// firstEnv returns the value of the first name that is set, or fallback. Like
// every read through [laravelconfig.Env], an empty value counts as unset, so
// an empty canonical name falls through to its aliases.
func firstEnv(env *laravelconfig.Env, fallback string, names ...string) string {
	for _, name := range names {
		if value, ok := env.Lookup(name); ok {
			return value
		}
	}
	return fallback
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
		return fmt.Errorf("%s must be an HTTP or HTTPS base URL without credentials, query, fragment, or /api suffix", strings.Join(runtimeVariables, " or "))
	}
	if !validName(c.Namespace) {
		return invalidName(strings.Join(namespaceVariables, " or "))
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
