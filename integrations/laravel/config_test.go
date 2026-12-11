package dwlaravel

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	laravel "go.laravel.com"
	laravelconfig "go.laravel.com/config"
)

// The environment names follow durable-workflow/.github#621: canonical names
// win over aliases, aliases are read in order, and empty values count as unset.
func TestEnvironmentNamesFollowTheSharedPrecedence(t *testing.T) {
	const (
		serverURL    = "DURABLE_WORKFLOW_SERVER_URL"
		runtimeURL   = "DURABLE_WORKFLOW_RUNTIME_URL"
		namespace    = "DURABLE_WORKFLOW_NAMESPACE"
		runtimeSpace = "DURABLE_WORKFLOW_RUNTIME_NAMESPACE"
		clientToken  = "DURABLE_WORKFLOW_CLIENT_TOKEN"
		workerToken  = "DURABLE_WORKFLOW_WORKER_TOKEN"
		authToken    = "DURABLE_WORKFLOW_AUTH_TOKEN"
		legacyToken  = "DURABLE_WORKFLOW_TOKEN"
	)
	settings := map[string]func(Config) string{
		"server URL":   func(c Config) string { return c.RuntimeURL },
		"namespace":    func(c Config) string { return c.Namespace },
		"client token": func(c Config) string { return credential(c.ClientToken, c.Token) },
		"worker token": func(c Config) string { return credential(c.WorkerToken, c.Token) },
	}
	for _, tc := range []struct {
		name    string
		setting string
		env     map[string]string
		want    string
	}{
		{"server URL default", "server URL", nil, "http://localhost:8080"},
		{"server URL canonical", "server URL", map[string]string{serverURL: "http://canonical:1"}, "http://canonical:1"},
		{"server URL alias", "server URL", map[string]string{runtimeURL: "http://alias:1"}, "http://alias:1"},
		{"server URL canonical over alias", "server URL", map[string]string{serverURL: "http://canonical:1", runtimeURL: "http://alias:1"}, "http://canonical:1"},
		{"server URL empty canonical", "server URL", map[string]string{serverURL: "", runtimeURL: "http://alias:1"}, "http://alias:1"},
		{"server URL blank canonical", "server URL", map[string]string{serverURL: "  ", runtimeURL: "http://alias:1"}, "http://alias:1"},
		{"server URL empty alias", "server URL", map[string]string{runtimeURL: ""}, "http://localhost:8080"},

		{"namespace default", "namespace", nil, "default"},
		{"namespace canonical", "namespace", map[string]string{namespace: "billing"}, "billing"},
		{"namespace alias", "namespace", map[string]string{runtimeSpace: "orders"}, "orders"},
		{"namespace canonical over alias", "namespace", map[string]string{namespace: "billing", runtimeSpace: "orders"}, "billing"},
		{"namespace empty canonical", "namespace", map[string]string{namespace: "", runtimeSpace: "orders"}, "orders"},

		{"client token none", "client token", nil, ""},
		{"client token canonical", "client token", map[string]string{clientToken: "role"}, "role"},
		{"client token shared", "client token", map[string]string{authToken: "shared"}, "shared"},
		{"client token legacy", "client token", map[string]string{legacyToken: "legacy"}, "legacy"},
		{"client token role over shared", "client token", map[string]string{clientToken: "role", authToken: "shared", legacyToken: "legacy"}, "role"},
		{"client token shared over legacy", "client token", map[string]string{authToken: "shared", legacyToken: "legacy"}, "shared"},
		{"client token empty role", "client token", map[string]string{clientToken: "", authToken: "shared"}, "shared"},
		{"client token empty shared", "client token", map[string]string{authToken: "", legacyToken: "legacy"}, "legacy"},
		{"client token ignores worker token", "client token", map[string]string{workerToken: "worker", authToken: "shared"}, "shared"},

		{"worker token none", "worker token", nil, ""},
		{"worker token canonical", "worker token", map[string]string{workerToken: "role"}, "role"},
		{"worker token shared", "worker token", map[string]string{authToken: "shared"}, "shared"},
		{"worker token legacy", "worker token", map[string]string{legacyToken: "legacy"}, "legacy"},
		{"worker token role over shared", "worker token", map[string]string{workerToken: "role", authToken: "shared", legacyToken: "legacy"}, "role"},
		{"worker token shared over legacy", "worker token", map[string]string{authToken: "shared", legacyToken: "legacy"}, "shared"},
		{"worker token empty role", "worker token", map[string]string{workerToken: "", legacyToken: "legacy"}, "legacy"},
		{"worker token ignores client token", "worker token", map[string]string{clientToken: "client", legacyToken: "legacy"}, "legacy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := settings[tc.setting](readConfig(laravelconfig.NewEnv(tc.env))); got != tc.want {
				t.Fatalf("%s = %q, want %q", tc.setting, got, tc.want)
			}
		})
	}
}

func TestConfigurationFunctionsOverrideTheEnvironment(t *testing.T) {
	var got Config
	_, err := laravel.New(laravel.Options{
		Env: laravelconfig.NewEnv(map[string]string{
			"APP_ENV": "local", runtimeVariable: "http://localhost:8080/api", "DURABLE_WORKFLOW_AUTH_TOKEN": "fixture-env",
		}),
		Packages: []laravel.Package{New(nil, func(cfg *Config) {
			cfg.RuntimeURL, cfg.Token = "http://configured.example.invalid", "fixture-code"
		}, func(cfg *Config) { got = *cfg })},
	})
	if err != nil {
		t.Fatalf("an explicit server URL didn't replace the invalid environment value: %v", err)
	}
	if got.RuntimeURL != "http://configured.example.invalid" || got.Token != "fixture-code" {
		t.Fatalf("configuration functions didn't take precedence: runtime=%q", got.RuntimeURL)
	}
}

// Laravel exports .env into the process environment only when App.Run starts,
// after New has registered packages, so configuration functions read .env
// through Config.Env.
func TestDotEnvReachesSettingsAndConfigurationFunctions(t *testing.T) {
	root := t.TempDir()
	for name, content := range map[string]string{
		"go.mod": "module app\n\ngo 1.27\n",
		".env": "APP_ENV=local\nDURABLE_WORKFLOW_SERVER_URL=http://runtime.example.invalid:9000\n" +
			"DURABLE_WORKFLOW_AUTH_TOKEN=fixture-dotenv\nDURABLE_WORKFLOW_RUNTIME_NAMESPACE=orders\nAPP_FIXTURE_QUEUE=reports\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{
		"APP_ENV", "APP_FIXTURE_QUEUE", "DURABLE_WORKFLOW_SERVER_URL", "DURABLE_WORKFLOW_RUNTIME_URL",
		"DURABLE_WORKFLOW_NAMESPACE", "DURABLE_WORKFLOW_RUNTIME_NAMESPACE", "DURABLE_WORKFLOW_TASK_QUEUE",
		"DURABLE_WORKFLOW_AUTH_TOKEN", "DURABLE_WORKFLOW_TOKEN", "DURABLE_WORKFLOW_CLIENT_TOKEN", "DURABLE_WORKFLOW_WORKER_TOKEN",
	} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(root)

	var got Config
	var processQueue string
	_, err := laravel.New(laravel.Options{Packages: []laravel.Package{New(nil, func(cfg *Config) {
		processQueue = os.Getenv("APP_FIXTURE_QUEUE")
		cfg.TaskQueue = cfg.Env().String("APP_FIXTURE_QUEUE", cfg.TaskQueue)
		got = *cfg
	})}})
	if err != nil {
		t.Fatal(err)
	}
	if processQueue != "" {
		t.Fatal("the fixture expects .env to be outside the process environment during registration")
	}
	if got.RuntimeURL != "http://runtime.example.invalid:9000" || got.Namespace != "orders" ||
		got.Token != "fixture-dotenv" || got.TaskQueue != "reports" {
		t.Fatalf("settings from .env weren't read: %s runtime=%q", got, got.RuntimeURL)
	}
}

func TestInvalidValuesReadByConfigurationFunctionsStopStartup(t *testing.T) {
	_, err := laravel.New(laravel.Options{
		Env: laravelconfig.NewEnv(map[string]string{"APP_ENV": "local", "APP_FIXTURE_LIMIT": "many"}),
		Packages: []laravel.Package{New(nil, func(cfg *Config) {
			_ = cfg.Env().Int("APP_FIXTURE_LIMIT", 1)
		})},
	})
	if err == nil || !strings.Contains(err.Error(), "APP_FIXTURE_LIMIT") {
		t.Fatalf("startup error = %v, want APP_FIXTURE_LIMIT", err)
	}
}

func TestZeroConfigHasAnEmptyEnvironment(t *testing.T) {
	if value, ok := (Config{}).Env().Lookup("APP_ENV"); ok {
		t.Fatalf("a Config built in code read %q from an environment", value)
	}
}
