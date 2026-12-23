package worker_test

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func historyExport(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile("../testdata/history-exports/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type echoValue struct {
	EmptyMap  map[string]string `json:"empty_map"`
	EmptyList []string          `json:"empty_list"`
	Numbered  map[string]string `json:"numbered"`
	Text      string            `json:"text"`
	Number    float64           `json:"number"`
}

// The run's argument and memo hold an empty map and a map with the keys 0 and 1.
func TestHistoryExportWithEmptyAndNumberedMapsReplays(t *testing.T) {
	var registry worker.Registry
	echo := dw.Workflow[echoValue, echoValue]("shared.echo")
	if err := worker.RegisterWorkflow(&registry, echo, func(_ workflow.Context, value echoValue) (echoValue, error) {
		return value, nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, server := range []string{"3.76.0", "3.77.0"} {
		raw := historyExport(t, "server-"+server+"-portable.json")
		if err := worker.ReplayExport(context.Background(), &registry, raw); err != nil {
			t.Fatalf("%s: %v", server, err)
		}
		changed := bytes.Replace(raw, []byte(`"empty_map": {}`), []byte(`"empty_map": null`), 1)
		if err := worker.ReplayExport(context.Background(), &registry, changed); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("a changed export of %s: %v", server, err)
		}
		if err := historyexport.VerifyLegacyEnvelope(historyExport(t, "server-"+server+"-bundle.json"), ""); err != nil {
			t.Fatalf("%s: %v", server, err)
		}
	}
}
