package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const manifestDigest = "d88446568a16f1023be8663de13c2b2c4b2e7c35e877f835db403a67e192890c"
const timeoutCondition = "release.timeout"
const approvalCondition = "release.approved"
const conditionRevision = "v1"

type approvalKey struct{}

func main() {
	log.SetFlags(0)
	candidate := flag.Bool("candidate", false, "include the cases supported by the candidate SDK")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: embedded-replay [-candidate] RETAINED_SQLITE_SET")
	}
	flag.Parse()
	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}

	families := []string{"single-activity", "signal-wait"}
	if *candidate {
		families = append(families, "saga-compensation", "condition-timeout", "update-wait", "version-marker")
	}
	if err := replaySet(flag.Arg(0), families); err != nil {
		log.Fatal(err)
	}
}

func replaySet(directory string, families []string) error {
	rawManifest, err := os.ReadFile(filepath.Join(directory, "manifest.json"))
	if err != nil {
		return err
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(rawManifest)); got != manifestDigest {
		return fmt.Errorf("retained manifest checksum differs: got %s, want %s", got, manifestDigest)
	}
	var manifest struct {
		Cases map[string]struct {
			SHA256 string `json:"sha256"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		return fmt.Errorf("read retained manifest: %w", err)
	}

	var registry worker.Registry
	ref := dw.Workflow[avro.Value, avro.Value]("cross-release-replay")
	if err := worker.RegisterWorkflow(&registry, ref, replayWorkflow); err != nil {
		return err
	}
	if err := worker.RegisterUpdate(&registry, ref, dw.Update[dw.Unit, bool]("approve"), approve); err != nil {
		return err
	}

	for _, family := range families {
		history, err := os.ReadFile(filepath.Join(directory, family+".json"))
		if err != nil {
			return err
		}
		digest := fmt.Sprintf("%x", sha256.Sum256(history))
		if expected := manifest.Cases[family].SHA256; digest != expected {
			return fmt.Errorf("%s history checksum differs: got %s, want %s", family, digest, expected)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = worker.ReplayExport(ctx, &registry, history, worker.ReplayOptions{
			ConditionBindings: []worker.ReplayConditionBinding{{
				WorkflowType:        ref.Name(),
				Key:                 timeoutCondition,
				GoRevision:          conditionRevision,
				RecordedFingerprint: "sha256:4ef531b72ec4bb1821453a8394ef716f04287845681b6269b593a54941d3f0c7",
			}, {
				WorkflowType:        ref.Name(),
				Key:                 approvalCondition,
				GoRevision:          conditionRevision,
				RecordedFingerprint: "sha256:18f1e725b7dcc7c485cfdcede54c4e83005338a92d560533379d00f9d6c0c4b5",
			}},
		})
		cancel()
		if err != nil {
			return fmt.Errorf("replay %s: %w", family, err)
		}
		fmt.Printf("PASS %s sha256:%s\n", family, digest)
	}
	return nil
}

func approve(ctx workflow.Context, _ dw.Unit) (bool, error) {
	approved, ok := ctx.Value(approvalKey{}).(*bool)
	if !ok {
		return false, errors.New("approval update has no workflow state")
	}
	*approved = true
	return true, nil
}

// replayWorkflow mirrors the selected branches of the retained embedded PHP
// definition. avro.Value carries the positional scalars without changing the
// original export or mapping a scalar to a Go-specific object.
func replayWorkflow(ctx workflow.Context, family avro.Value) (avro.Value, error) {
	var name string
	if err := family.Decode(&name); err != nil {
		return avro.Null(), err
	}

	greet := dw.Activity[avro.Value, avro.Value]("App\\ReleaseReplay\\ReplayActivity")
	var decision avro.Value
	switch name {
	case "single-activity":
		first, err := workflow.CallActivity(ctx, greet, avro.String("ada"))
		if err != nil {
			return avro.Null(), err
		}
		if first.Equal(avro.String("recorded:ada")) {
			second := dw.Activity[avro.Value, avro.Value]("App\\ReleaseReplay\\ReplaySecondActivity")
			result, err := workflow.CallActivity(ctx, second, avro.String("grace"))
			if err != nil {
				return avro.Null(), err
			}
			decision = avro.Array(first, result, avro.String("greeting"))
		} else {
			if err := workflow.Sleep(ctx, 0); err != nil {
				return avro.Null(), err
			}
			decision = avro.Array(first, avro.Null(), avro.String("fallback"))
		}
	case "signal-wait":
		choice, err := workflow.AwaitSignal(ctx, dw.Signal[avro.Value]("choose"))
		if err != nil {
			return avro.Null(), err
		}
		decision, err = workflow.CallActivity(ctx, greet, choice)
		if err != nil {
			return avro.Null(), err
		}
	case "condition-timeout":
		ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
			Key: timeoutCondition, Revision: conditionRevision, Timeout: time.Second,
		}, func() bool { return false })
		if err != nil {
			return avro.Null(), err
		}
		decision = avro.Bool(ready)
	case "update-wait":
		approved := new(bool)
		ctx = workflow.WithValue(ctx, approvalKey{}, approved)
		ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
			Key: approvalCondition, Revision: conditionRevision,
		}, func() bool { return *approved })
		if err != nil {
			return avro.Null(), err
		}
		decision = avro.Bool(ready)
	case "version-marker":
		version, err := readVersion(ctx, "release-replay-branch")
		if err != nil {
			return avro.Null(), err
		}
		branch := "old"
		if version >= 2 {
			branch = "new"
		}
		decision = avro.Array(avro.Long(int64(version)), avro.String(branch))
	case "saga-compensation":
		reservation, err := workflow.CallActivity(ctx, greet, avro.String("reserve"))
		if err != nil {
			return avro.Null(), err
		}
		child := dw.Workflow[dw.Unit, avro.Value]("cross-release-replay-failed-child")
		if _, err := workflow.CallChildWorkflow(ctx, child, dw.Unit{}); err != nil {
			var childFailure *dw.ChildWorkflowError
			if !errors.As(err, &childFailure) || childFailure.ClosedReason != "failed" {
				return avro.Null(), err
			}
			if _, err := workflow.CallActivity(ctx, greet, avro.String("release")); err != nil {
				return avro.Null(), err
			}
			decision = avro.Array(reservation, avro.String("compensated"))
		} else {
			decision = avro.Array(reservation, avro.String("child unexpectedly completed"))
		}
	default:
		return avro.Null(), fmt.Errorf("unsupported embedded replay family %q", name)
	}

	resume, err := workflow.AwaitSignal(ctx, dw.Signal[avro.Value]("resume"))
	if err != nil {
		return avro.Null(), err
	}
	return avro.Map(map[string]avro.Value{
		"family": family, "decision": decision, "resume": resume,
	}), nil
}
