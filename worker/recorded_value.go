package worker

import (
	"errors"

	"go.durable-workflow.com/sdk/avro"
)

// recordedValue is a value from history. It stays an Avro frame, already
// opened and checked, until the workflow reads it: a decoded value takes many
// times the memory of its frame, and a run can have a lot of large ones.
type recordedValue struct {
	frame  []byte
	limits avro.DecodeOptions
}

func (recorded recordedValue) value() (avro.Value, error) {
	return recorded.limits.DecodeValue(recorded.frame)
}

func (recorded recordedValue) Decode(destination any) error {
	return recorded.limits.Unmarshal(recorded.frame, destination)
}

// items returns the arguments of a signal.
func (recorded recordedValue) items() ([]avro.Value, error) {
	value, err := recorded.value()
	if err != nil {
		return nil, err
	}
	items, ok := value.Items()
	if !ok {
		return nil, errors.New("signal arguments must be an Avro array")
	}
	return items, nil
}

func (recorded recordedValue) isNull() bool {
	value, err := recorded.value()
	return err == nil && value.IsNull()
}

// recordedPlainValue is the recorded value of a payload that is always plain
// and inline.
func recordedPlainValue(limits avro.DecodeOptions, blob string) (recordedValue, error) {
	frame, err := avro.BlobFrame(blob)
	if err == nil {
		err = limits.CheckValue(frame)
	}
	return recordedValue{frame: frame, limits: limits}, err
}
