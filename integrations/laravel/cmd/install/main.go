// Install wires the Durable Workflow worker into a Laravel Go application.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
)

const integration = "go.durable-workflow.com/sdk/integrations/laravel"

func main() {
	dryRun := flag.Bool("dry-run", false, "print the changes without writing files or installing dependencies")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "run install from the Laravel Go application directory")
		os.Exit(2)
	}
	if err := install(".", *dryRun, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type module struct {
	Module  struct{ Path string }
	Require []struct{ Path string }
}

func install(root string, dryRun bool, out io.Writer) error {
	goRoot := runtime.GOROOT()
	if !filepath.IsAbs(goRoot) {
		return errors.New("run the installer with the application's Go toolchain")
	}
	name := "go"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	return installUsingGo(root, filepath.Join(goRoot, "bin", name), dryRun, out)
}

func installUsingGo(root, goTool string, dryRun bool, out io.Writer) error {
	changes, dependency, err := planInstallation(root, goTool)
	if errors.Is(err, errManualBootstrap) {
		fmt.Fprintln(out, "Add dwlaravel.New(durable.Register) to laravel.Options.Packages. Follow the manual installation in the Laravel Go integration README.")
		return nil
	}
	if err != nil {
		return err
	}
	if dependency != "" {
		fmt.Fprintln(out, "go get", dependency)
		if !dryRun {
			command := exec.Command(goTool, "get", dependency)
			command.Dir = root
			command.Stdout, command.Stderr = out, os.Stderr
			if err := command.Run(); err != nil {
				return fmt.Errorf("install the integration module: %w", err)
			}
		}
	}
	return applyChanges(root, changes, dependency != "", dryRun, out)
}

func planInstallation(root, goTool string) (plannedChanges, string, error) {
	if info, err := os.Lstat(filepath.Join(root, "bootstrap")); err != nil || !info.IsDir() {
		return plannedChanges{}, "", errors.New("run install from a Laravel Go application with a bootstrap directory")
	}
	if _, err := readChange(root, "go.mod", false, 0); err != nil {
		return plannedChanges{}, "", fmt.Errorf("read application go.mod: %w", err)
	}
	bootstrap, err := readChange(root, "bootstrap/app.go", false, 0)
	if err != nil {
		return plannedChanges{}, "", fmt.Errorf("read application bootstrap: %w", err)
	}
	command := exec.Command(goTool, "mod", "edit", "-json")
	command.Dir = root
	data, err := command.Output()
	if err != nil {
		return plannedChanges{}, "", fmt.Errorf("read application go.mod: %w", err)
	}
	var app module
	if err := json.Unmarshal(data, &app); err != nil {
		return plannedChanges{}, "", fmt.Errorf("read application module: %w", err)
	}
	bootstrap.after, err = wireBootstrap(bootstrap.before, app.Module.Path+"/durable")
	if err != nil {
		return plannedChanges{}, "", err
	}
	changes, err := planChanges(root, bootstrap)
	return changes, requiredIntegration(app), err
}

func requiredIntegration(app module) string {
	for _, dependency := range app.Require {
		if dependency.Path == integration {
			return ""
		}
	}
	version := "latest"
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Path == integration && info.Main.Version != "(devel)" && info.Main.Version != "" {
		version = info.Main.Version
	}
	return integration + "@" + version
}

func applyChanges(root string, changes plannedChanges, changed, dryRun bool, out io.Writer) error {
	for _, change := range changes.files {
		if bytes.Equal(change.before, change.after) {
			continue
		}
		changed = true
		action := "Update"
		if !change.existed {
			action = "Create"
		}
		fmt.Fprintln(out, action, change.name)
		if !dryRun {
			if err := change.write(root); err != nil {
				return fmt.Errorf("write %s: %w", change.name, err)
			}
		}
	}
	if !changed {
		fmt.Fprintln(out, "Durable Workflow is already configured")
	}
	if changes.devManual {
		fmt.Fprintln(out, "Add laravel durable-workflow:work to your development runner. The installer supports the standard Laravel Go dev scripts.")
	}
	return nil
}

type plannedChanges struct {
	files     []fileChange
	devManual bool
}

func planChanges(root string, bootstrap fileChange) (plannedChanges, error) {
	var plan plannedChanges
	if !bytes.Equal(bootstrap.before, bootstrap.after) {
		stub, err := planRegistry(root)
		if err != nil {
			return plan, err
		}
		if stub != nil {
			plan.files = append(plan.files, *stub)
		}
	}
	for _, name := range []string{".env.example", ".env"} {
		mode := fs.FileMode(0644)
		if name == ".env" {
			mode = 0600
		}
		change, err := readChange(root, name, true, mode)
		if err != nil {
			return plan, err
		}
		change.after = configureEnvironment(change.before, name == ".env.example")
		plan.files = append(plan.files, change)
	}
	manifest, err := readChange(root, "package.json", true, 0)
	if err != nil {
		return plan, err
	}
	manifest.after, plan.devManual, err = wireDevelopment(manifest.before)
	if err != nil {
		return plan, fmt.Errorf("read package.json: %w", err)
	}
	// Publish the provider after its module and registry are in place.
	plan.files = append(plan.files, manifest, bootstrap)
	return plan, nil
}

type fileChange struct {
	name          string
	before, after []byte
	mode          fs.FileMode
	existed       bool
}

func readChange(root, name string, optional bool, mode fs.FileMode) (fileChange, error) {
	change := fileChange{name: name, mode: mode}
	path := filepath.Join(root, name)
	info, err := os.Lstat(path)
	if optional && errors.Is(err, fs.ErrNotExist) {
		return change, nil
	}
	if err != nil {
		return change, err
	}
	if !info.Mode().IsRegular() {
		return change, fmt.Errorf("%s must be a regular file", name)
	}
	change.mode, change.existed = info.Mode().Perm(), true
	change.before, err = os.ReadFile(path)
	return change, err
}

func (change fileChange) write(root string) error {
	current, err := readChange(root, change.name, !change.existed, change.mode)
	if err != nil {
		return err
	}
	if current.existed != change.existed || !bytes.Equal(current.before, change.before) {
		return errors.New("the file changed while the installer was running; retry to preserve its changes")
	}
	path := filepath.Join(root, change.name)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".durable-install-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(change.after); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(change.mode); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if !change.existed {
		// Link, instead of replacing a file created after the existence check.
		return os.Link(tmp.Name(), path)
	}
	return os.Rename(tmp.Name(), path)
}
