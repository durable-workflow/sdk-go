// Package testclient shares the app-scoped test client between the Laravel
// integration and its request testing package.
package testclient

import (
	"sync/atomic"

	"go.durable-workflow.com/sdk/client"
)

// Slot holds the optional client installed on a Laravel app during tests.
type Slot struct {
	Allowed   bool
	Namespace string
	Client    atomic.Pointer[client.Client]
}
