//go:build replay_candidate

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

type fixture struct {
	language, path, digest string
	workflowType, changeID string
	condition, fingerprint string
	versionActivity        bool
}

var fixtures = []fixture{
	{
		language: "php", path: "php/durable-workflow-sdk/3.47.0",
		digest:       "bb89b4c2b8502f08f8b954b3f7eb1e2980cd755ddd14bef4c473f4fd0cb2ac4b",
		workflowType: "version-marker", changeID: "release-replay",
		condition: "cross-release-resume", fingerprint: "dwphp2:sha256:98f078f0cc30097874caeac4fecea70eccc6f9ff8046cc7d01a034297d5973a2",
	},
	{
		language: "rust", path: "rust/durable-workflow/5.6.0",
		digest:       "6a5ce698cb8182532920ac275f782d394d0a0e5ca719c89e98c5ab767b297b84",
		workflowType: "version-marker", changeID: "release-replay",
	},
	{
		language: "python", path: "python/durable-workflow/2.39.0",
		digest:       "95aeb945ac31bb6451b69b2376d0a17d1a0d76a26223ae27e4e20d0dc367ce29",
		workflowType: "release-replay.version-marker", changeID: "golden-version",
		condition: "resume", fingerprint: "dwpy2:sha256:43fd8f4aa646968b4ce9b744e3bb6b561a26e99d5e6dcd0cb7095f0c189a1ad4",
		versionActivity: true,
	},
}

type readyKey struct{}

type result struct {
	Outcome avro.Value `json:"outcome"`
	After   avro.Value `json:"after,omitzero"`
}

const conditionRevision = "fixture-v1"

func main() {
	log.SetFlags(0)
	if len(os.Args) != 2 {
		log.Fatal("usage: standalone-replay RETAINED_SET_ROOT")
	}
	for _, source := range fixtures {
		if err := source.replay(os.Args[1]); err != nil {
			log.Fatalf("%s version marker: %v", source.language, err)
		}
	}
	if err := replayPythonSaga(os.Args[1]); err != nil {
		log.Fatalf("python saga compensation: %v", err)
	}
}

func (f fixture) replay(root string) error {
	raw, err := os.ReadFile(filepath.Join(root, f.path, "sqlite", "version-marker.json"))
	if err != nil {
		return err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != f.digest {
		return fmt.Errorf("history checksum differs: got %s, want %s", digest, f.digest)
	}
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, result](f.workflowType)
	if err := worker.RegisterWorkflow(&registry, ref, f.workflow); err != nil {
		return err
	}
	var options worker.ReplayOptions
	if f.condition != "" {
		if f.versionActivity {
			err = worker.RegisterSignal(&registry, ref, dw.Signal[dw.Unit]("resume"), resume[dw.Unit])
		} else {
			err = worker.RegisterSignal(&registry, ref, dw.Signal[avro.Value]("resume"), resume[avro.Value])
		}
		if err != nil {
			return err
		}
		options.ConditionBindings = []interop.ConditionBinding{{
			WorkflowType: f.workflowType, Key: f.condition, GoRevision: conditionRevision,
			RecordedOccurrence: f.language + ":condition-wait:0", RecordedFingerprint: f.fingerprint,
		}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := worker.ReplayExportWithOptions(ctx, &registry, raw, options); err != nil {
		return err
	}
	fmt.Printf("PASS %s version-marker sha256:%s\n", f.language, digest)
	return nil
}

func resume[Input any](ctx workflow.Context, _ Input) error {
	ready, ok := ctx.Value(readyKey{}).(*bool)
	if !ok {
		return errors.New("resume has no condition state")
	}
	*ready = true
	return nil
}

func (f fixture) workflow(ctx workflow.Context, _ dw.Unit) (result, error) {
	version, err := interop.RecordedVersion(ctx, f.changeID)
	if err != nil {
		return result{}, err
	}
	decision := avro.Long(int64(version))
	if f.versionActivity {
		name := "golden.version-old-path"
		if version >= 2 {
			name = "golden.version-new-path"
		}
		decision, err = interop.ReplayActivity(ctx, name)
		if err != nil {
			return result{}, err
		}
	}
	if f.condition == "" {
		_, err = workflow.AwaitSignal(ctx, dw.Signal[avro.Value]("resume"))
	} else {
		ready := new(bool)
		ctx = workflow.WithValue(ctx, readyKey{}, ready)
		_, err = workflow.AwaitCondition(ctx, workflow.ConditionOptions{
			Key: f.condition, Revision: conditionRevision,
		}, func() bool { return *ready })
	}
	if err != nil {
		return result{}, err
	}
	final, err := interop.ReplayActivity(ctx, "release-replay.after-checkpoint", decision)
	if f.versionActivity {
		return result{Outcome: decision, After: final}, err
	}
	return result{Outcome: final}, err
}
