package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const stockBootstrap = `package bootstrap

import laravel "go.laravel.com"

func Options() laravel.Options {
	return laravel.Options{
		// Keep the application route configuration.
		Routes: laravel.Routes{},
	}
}
`

func stockManifest(t *testing.T) string {
	t.Helper()
	command, err := json.Marshal(stockDev)
	if err != nil {
		t.Fatal(err)
	}
	return `{
    "scripts": {
        "dev": ` + string(command) + `,
        "dev:queue": "go run github.com/air-verse/air@v1.67.4 -tmp_dir storage/framework/air-queue -build.args_bin queue:work"
    },
    "private": true
}
`
}

func writeFixture(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func readFixture(t *testing.T, root, name string) string {
	t.Helper()
	value, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(value)
}

func TestInstallWiresStockApplicationExactlyOnce(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"go.mod":           "module app\n\ngo 1.27\n\nrequire " + integration + " v0.2.0\n",
		"bootstrap/app.go": stockBootstrap,
		"package.json":     stockManifest(t),
		".env":             "APP_ENV=local\nDURABLE_WORKFLOW_RUNTIME_URL=http://127.0.0.1:9999\nDURABLE_WORKFLOW_TOKEN=fixture\nDURABLE_WORKFLOW_TASK_QUEUE=orders\n",
		".env.example":     "APP_ENV=local\r\n",
	}
	writeFixture(t, root, files)
	verifyDryRun(t, root, files)
	var output bytes.Buffer
	if err := install(root, false, &output); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "go get ") {
		t.Fatal("reinstalled an existing integration dependency")
	}
	installed := make(map[string]string)
	for _, name := range []string{"go.mod", "bootstrap/app.go", "package.json", "durable/durable.go", ".env", ".env.example"} {
		installed[name] = readFixture(t, root, name)
	}
	if !strings.Contains(installed["bootstrap/app.go"], "Packages: []laravel.Package{dwlaravel.New(durable.Register)}") ||
		!strings.Contains(installed["bootstrap/app.go"], "\t\t// Keep the application route configuration.\n\t\tRoutes: laravel.Routes{},") {
		t.Fatal(installed["bootstrap/app.go"])
	}
	if !strings.HasPrefix(installed[".env"], files[".env"]) || !strings.Contains(installed[".env"], "\n# DURABLE_WORKFLOW_SERVER_URL=") ||
		!strings.Contains(installed[".env"], "\n# DURABLE_WORKFLOW_AUTH_TOKEN=\n") ||
		!strings.Contains(installed[".env"], "\nDURABLE_WORKFLOW_CLIENT_TOKEN=\n") ||
		strings.Count(installed[".env"], "DURABLE_WORKFLOW_TASK_QUEUE=") != 1 {
		t.Fatalf("existing settings or alias precedence changed:\n%s", installed[".env"])
	}
	for _, line := range []string{
		"# DURABLE_WORKFLOW_SERVER_URL=http://localhost:8080\r\n", "# DURABLE_WORKFLOW_AUTH_TOKEN=\r\n",
		"# DURABLE_WORKFLOW_TASK_QUEUE=default\r\n",
	} {
		if !strings.Contains(installed[".env.example"], line) {
			t.Fatalf("missing documented default %q", line)
		}
	}
	if strings.Contains(installed[".env.example"], "DURABLE_WORKFLOW_RUNTIME_URL") ||
		strings.Contains(installed[".env.example"], "DURABLE_WORKFLOW_TOKEN=") {
		t.Fatal("the installer documented an alias instead of the canonical name")
	}
	var manifest struct{ Scripts map[string]string }
	if err := json.Unmarshal([]byte(installed["package.json"]), &manifest); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(manifest.Scripts["dev"], workerScript) ||
		manifest.Scripts["dev:workflow"] != "go run github.com/air-verse/air@v1.67.4 -tmp_dir storage/framework/air-workflow -build.args_bin durable-workflow:work,--supervised" {
		t.Fatalf("worker missing from the development loop: %v", manifest.Scripts)
	}
	output.Reset()
	if err := install(root, false, &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != "Durable Workflow is already configured\n" {
		t.Fatal(output.String())
	}
	for name, expected := range installed {
		if readFixture(t, root, name) != expected {
			t.Fatalf("second install changed %s", name)
		}
	}
}

func verifyDryRun(t *testing.T, root string, files map[string]string) {
	t.Helper()
	var output bytes.Buffer
	if err := install(root, true, &output); err != nil {
		t.Fatal(err)
	}
	for name, original := range files {
		if readFixture(t, root, name) != original {
			t.Fatalf("dry run changed %s", name)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "durable")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("dry run created registry directory: %v", err)
	}
	if !strings.Contains(output.String(), "Create durable/durable.go") || !strings.Contains(output.String(), "Update package.json") {
		t.Fatal(output.String())
	}
}

func TestInstallerLeavesCustomWiringInPlace(t *testing.T) {
	for _, source := range []string{
		strings.Replace(stockBootstrap, "Routes: laravel.Routes{},", "Packages: customPackages(),", 1),
		strings.Replace(stockBootstrap, "return laravel.Options{", "if local { return laravel.Options{} }; return laravel.Options{", 1),
	} {
		if _, err := wireBootstrap([]byte(source), "app/durable"); !errors.Is(err, errManualBootstrap) {
			t.Fatalf("custom Options was not refused: %v", err)
		}
	}
	custom := []byte(`{"scripts":{"dev":"./my-dev-runner"}}`)
	newManifest, manual, err := wireDevelopment(custom)
	if err != nil || !manual || !bytes.Equal(custom, newManifest) {
		t.Fatal("modified a custom development command")
	}
	explicit := strings.Replace(stockBootstrap, "Routes: laravel.Routes{},", "Packages: []laravel.Package{other.New()},", 1)
	result, err := wireBootstrap([]byte(explicit), "app/durable")
	if err != nil || !bytes.Contains(result, []byte("dwlaravel.New(durable.Register), other.New()")) {
		t.Fatalf("changed an existing provider: %v\n%s", err, result)
	}
}

func TestDryRunReportsTheMissingModuleWithoutResolvingIt(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, map[string]string{"go.mod": "module app\n\ngo 1.27\n", "bootstrap/app.go": stockBootstrap})
	t.Setenv("GOPROXY", "off")
	var output bytes.Buffer
	if err := install(root, true, &output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "go get "+integration+"@latest") {
		t.Fatal(output.String())
	}
	if _, err := os.Stat(filepath.Join(root, "go.sum")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("dry run modified dependency metadata: %v", err)
	}
}

func TestInstallerReusesAnExistingRegistry(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, map[string]string{
		"go.mod":              "module app\n\ngo 1.27\n\nrequire " + integration + " v0.2.0\n",
		"bootstrap/app.go":    stockBootstrap,
		"durable/handlers.go": "package durable\n\nfunc Register(registry *worker.Registry) error { return nil }\n",
	})
	var output bytes.Buffer
	if err := install(root, false, &output); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "durable/durable.go")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("existing registry was duplicated: %v", err)
	}
	if !strings.Contains(output.String(), "standard Laravel Go dev scripts") {
		t.Fatal("missing guidance for an application without package.json")
	}
	writeFixture(t, root, map[string]string{"durable/handlers.go": "package custom\n"})
	if _, err := planRegistry(root); err == nil {
		t.Fatal("accepted a package whose declared name does not match the generated import")
	}
	writeFixture(t, root, map[string]string{"durable/handlers.go": "package durable\n", "durable/durable.go": "package durable\n"})
	if _, err := planRegistry(root); err == nil {
		t.Fatal("would overwrite durable/durable.go")
	}
}

func TestDependencyFailureLeavesTheApplicationUntouched(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake Go command is a shell script")
	}
	root := t.TempDir()
	bin := t.TempDir()
	fakeGo := filepath.Join(bin, "go")
	if err := os.WriteFile(fakeGo, []byte(`#!/bin/sh
if [ "$1" = mod ]; then
    printf '%s\n' '{"Module":{"Path":"app"}}'
else
    exit 23
fi
`), 0700); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, map[string]string{"go.mod": "module app\n\ngo 1.27\n", "bootstrap/app.go": stockBootstrap})
	var output bytes.Buffer
	if err := installUsingGo(root, fakeGo, false, &output); err == nil || !strings.Contains(err.Error(), "exit status 23") {
		t.Fatalf("expected dependency installation failure, got %v", err)
	}
	if readFixture(t, root, "bootstrap/app.go") != stockBootstrap {
		t.Fatal("wrote a provider before its dependency installed")
	}
	if _, err := os.Stat(filepath.Join(root, "durable")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("dependency failure left generated application files: %v", err)
	}
}

func TestWriteRefusesAnEditSincePlanning(t *testing.T) {
	root := t.TempDir()
	writeFixture(t, root, map[string]string{".env.example": "APP_ENV=local\n"})
	change, err := readChange(root, ".env.example", false, 0)
	if err != nil {
		t.Fatal(err)
	}
	change.after = []byte("APP_ENV=production\n")
	writeFixture(t, root, map[string]string{".env.example": "APP_ENV=staging\n"})
	if err := change.write(root); err == nil {
		t.Fatal("overwrote a newer file")
	}
	if got := readFixture(t, root, ".env.example"); got != "APP_ENV=staging\n" {
		t.Fatal(got)
	}
}
