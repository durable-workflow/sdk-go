// Package durableworkflow is the Go SDK for Durable Workflow.
//
// The root package holds the typed references that name workflows,
// activities, signals, queries, updates and service operations, the portable
// error types, and the run status values shared by the client and worker
// packages. Workflow code uses package workflow, workers use package worker,
// and applications start and address runs with package client.
//
// The module follows semantic versioning. Within v1, exported identifiers
// keep their meaning. An identifier documented as Experimental can still
// change in a minor release.
package durableworkflow
