package analyzer

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"
)

func TestWorkflowCheck(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), WorkflowCheck, "flows", "noflow")
}
