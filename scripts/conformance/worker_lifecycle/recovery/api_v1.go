//go:build !dwapi_v0

package main

import "go.durable-workflow.com/sdk/worker"

type workerConfig = worker.Config

func pollImmediately(config workerConfig) workerConfig {
	config.PollTimeout = -1
	return config
}
