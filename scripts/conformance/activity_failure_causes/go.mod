module go.durable-workflow.com/sdk/scripts/conformance/activity_failure_causes

go 1.26

require go.durable-workflow.com/sdk v0.35.0

// The candidate SDK until a release carries FailureCause and
// ExportPortableHistory.
replace go.durable-workflow.com/sdk => ../../..
