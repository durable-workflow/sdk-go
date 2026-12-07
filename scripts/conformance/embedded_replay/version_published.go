//go:build !replay_candidate

package main

import (
	"errors"

	"go.durable-workflow.com/sdk/workflow"
)

func readVersion(workflow.Context, string) (int, error) {
	return 0, errors.New("numeric marker replay requires a build with -tags replay_candidate")
}
