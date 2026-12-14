package worker

import (
	"encoding/json"
	"slices"

	"go.durable-workflow.com/sdk/internal/transport"
)

// avroJSONProjection is the Avro JSON projection flag a worker offers at
// registration, or none: workflow-task responses or activity arguments.
type avroJSONProjection struct {
	name    string
	version int
}

// avroJSONResponsesFlag picks the responses flag to offer. It prefers
// avro_json_workflow_task_responses_v2, advertised with version 2, which
// promises each map in its stored order both ways (server#1794).
//
// It falls back to avro_json_workflow_task_responses_v1 for a Server that
// advertises only version 1 (Native 3.53.0 to 3.56.0). Those Servers stored
// Avro JSON input maps in UTF-8 key order, which is the only order a Go
// worker writes: an avro.Value map is always sorted. Their projections
// already followed the stored entries, and the worker converts every answer
// back to binary in member order, so a v1 answer gives the worker the same
// frames as a binary answer. The SDKs that stopped listing v1 (PHP and
// Python) write maps in insertion order, which that ingress sort changed.
func avroJSONResponsesFlag(eligible bool, v1, v2 json.RawMessage) avroJSONProjection {
	return preferredAvroJSONFlag(eligible, v1, v2, transport.AvroJSONWorkflowTaskResponses, transport.AvroJSONWorkflowTaskResponsesV2)
}

// avroJSONArgumentsFlag picks the activity-arguments flag to offer, again
// preferring version 2. A Server that advertises only version 1 (Native
// 3.43.0 to 3.56.0) already projected each argument map in the order of the
// stored binary, and the worker converts the arguments back to binary in
// member order, so either version gives the callback the stored frame. The
// projection applies only to provisional deliveries, so the caller offers
// it only alongside activity_delivery_release_v1.
func avroJSONArgumentsFlag(eligible bool, v1, v2 json.RawMessage) avroJSONProjection {
	return preferredAvroJSONFlag(eligible, v1, v2, transport.AvroJSONActivityArguments, transport.AvroJSONActivityArgumentsV2)
}

func preferredAvroJSONFlag(eligible bool, v1, v2 json.RawMessage, nameV1, nameV2 string) avroJSONProjection {
	switch {
	case !eligible:
		return avroJSONProjection{}
	case transport.AvroJSONAdvertisedVersion(v2, 2):
		return avroJSONProjection{name: nameV2, version: 2}
	case transport.AvroJSONAdvertisedVersion(v1, 1):
		return avroJSONProjection{name: nameV1, version: 1}
	}
	return avroJSONProjection{}
}

// confirmed reports whether a registration reply confirms the offered flag:
// its descriptor with the same version, and the flag itself when the reply
// lists its capabilities.
func (flag avroJSONProjection) confirmed(v1, v2 json.RawMessage, capabilities []string) bool {
	descriptor := v1
	if flag.version == 2 {
		descriptor = v2
	}
	return flag.name != "" && transport.AvroJSONAdvertisedVersion(descriptor, flag.version) &&
		(capabilities == nil || slices.Contains(capabilities, flag.name))
}
