//go:build dwapi_v0

package main

// run-lifecycle.sh builds this harness against a published SDK. This file
// adapts it to releases before v0.34.0; api_v1.go targets later releases.

import "go.durable-workflow.com/sdk/worker"

type workerConfig = worker.RegistrationConfig

func pollImmediately(config workerConfig) workerConfig {
	zero := 0
	config.PollTimeoutSeconds = &zero
	return config
}
