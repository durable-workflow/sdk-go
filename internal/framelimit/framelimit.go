// Package framelimit refuses a value that is too large to be read back.
package framelimit

import (
	"encoding/base64"

	"go.durable-workflow.com/sdk/avro"
)

// Check returns the error that decoding frame within limits would. A frame
// that no worker can read must not get into a run's history.
func Check(limits avro.DecodeOptions, frame []byte) error {
	if within(limits, len(frame)) {
		return nil
	}
	_, err := limits.DecodeValue(frame)
	return err
}

// CheckBlob is Check for a frame's base64 text.
func CheckBlob(limits avro.DecodeOptions, blob string) error {
	if within(limits, base64.StdEncoding.DecodedLen(len(blob))) {
		return nil
	}
	_, err := limits.DecodeBlob(blob)
	return err
}

// within reports whether size alone shows that the encoder's frame can be
// read: every value and every map key takes at least one byte, and the encoder
// keeps the highest nesting limit itself.
func within(limits avro.DecodeOptions, size int) bool {
	values := limits.MaxValues
	if values <= 0 {
		values = avro.DefaultMaxValues
	}
	return size <= values && (limits.MaxDepth <= 0 || limits.MaxDepth >= avro.MaxDepth)
}
