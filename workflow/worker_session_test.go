package workflow

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

func TestWorkerSessionOptionsDefaultsAndCanonicalForm(t *testing.T) {
	prepared, err := ActivityOptions{WorkerSession: &WorkerSessionOptions{
		ID: " render:1 ", Requirements: []string{"gpu:l4", " codec:av1", "gpu:l4"},
	}}.prepare()
	if err != nil {
		t.Fatal(err)
	}
	want := &workflowcontext.WorkerSession{
		ID: "render:1", Requirements: []string{"codec:av1", "gpu:l4"}, LeaseSeconds: 120, TTLSeconds: 1800,
		MaxConcurrentActivities: 1, CreateIfMissing: true, AllowReacquireAfterFailure: true,
	}
	if !reflect.DeepEqual(prepared.WorkerSession, want) {
		t.Fatalf("prepared session = %+v", prepared.WorkerSession)
	}
	prepared, err = ActivityOptions{TaskQueue: "gpu", WorkerSession: &WorkerSessionOptions{
		ID: "s", TaskQueue: "gpu ", LeaseDuration: MaxWorkerSessionLease, TTL: MaxWorkerSessionTTL,
		MaxConcurrentActivities: 1000, MustExist: true, NoReacquire: true,
	}}.prepare()
	if err != nil {
		t.Fatal(err)
	}
	if session := prepared.WorkerSession; session.Queue != "gpu" || session.LeaseSeconds != 86400 || session.TTLSeconds != 2592000 ||
		session.MaxConcurrentActivities != 1000 || session.CreateIfMissing || session.AllowReacquireAfterFailure || session.Requirements == nil {
		t.Fatalf("prepared session = %+v", session)
	}
	if prepared, err := (ActivityOptions{}).prepare(); err != nil || prepared.WorkerSession != nil {
		t.Fatalf("no session = %+v, %v", prepared, err)
	}
}

func TestWorkerSessionOptionsAreValidated(t *testing.T) {
	for name, options := range map[string]ActivityOptions{
		"empty ID":            {WorkerSession: &WorkerSessionOptions{ID: " "}},
		"long ID":             {WorkerSession: &WorkerSessionOptions{ID: strings.Repeat("s", 256)}},
		"blank queue":         {WorkerSession: &WorkerSessionOptions{ID: "s", TaskQueue: " "}},
		"other queue":         {TaskQueue: "a", WorkerSession: &WorkerSessionOptions{ID: "s", TaskQueue: "b"}},
		"blank requirement":   {WorkerSession: &WorkerSessionOptions{ID: "s", Requirements: []string{""}}},
		"many requirements":   {WorkerSession: &WorkerSessionOptions{ID: "s", Requirements: make([]string, 1001)}},
		"fractional lease":    {WorkerSession: &WorkerSessionOptions{ID: "s", LeaseDuration: 1500 * time.Millisecond}},
		"negative lease":      {WorkerSession: &WorkerSessionOptions{ID: "s", LeaseDuration: -time.Second}},
		"long lease":          {WorkerSession: &WorkerSessionOptions{ID: "s", LeaseDuration: MaxWorkerSessionLease + time.Second}},
		"short TTL":           {WorkerSession: &WorkerSessionOptions{ID: "s", TTL: time.Millisecond}},
		"long TTL":            {WorkerSession: &WorkerSessionOptions{ID: "s", TTL: MaxWorkerSessionTTL + time.Second}},
		"negative activities": {WorkerSession: &WorkerSessionOptions{ID: "s", MaxConcurrentActivities: -1}},
		"many activities":     {WorkerSession: &WorkerSessionOptions{ID: "s", MaxConcurrentActivities: 1001}},
	} {
		if _, err := options.prepare(); err == nil || !strings.Contains(err.Error(), "worker session") {
			t.Errorf("%s: prepare = %v", name, err)
		}
	}
}
