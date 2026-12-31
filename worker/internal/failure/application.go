// Package failure prepares worker failure reports.
package failure

import (
	"errors"
	"fmt"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

// Details is the Avro envelope carried in a remote activity failure.
type Details struct {
	Codec string `json:"codec"`
	Blob  string `json:"blob"`
}

// Application is the portable failure object reported by a remote activity.
type Application struct {
	Type         string   `json:"type"`
	Message      string   `json:"message"`
	NonRetryable bool     `json:"non_retryable"`
	Details      *Details `json:"details,omitempty"`
	Kind         string   `json:"kind,omitempty"`
	// Causes is the bounded v1 cause list. Nil omits the member.
	Causes []Cause `json:"causes,omitempty"`
}

// DetailsError says why no payload can hold the details of a failure.
type DetailsError struct{ Err error }

func (err *DetailsError) Error() string {
	return fmt.Sprintf("the details of the failure can't be encoded: %v", err.Err)
}

func (err *DetailsError) Unwrap() error { return err.Err }

// ReportApplication uses the innermost classification and preserves every
// classified non-retryable decision. It returns false for unclassified errors.
// When metadata is invalid, only the retry decision is retained in the report.
// With a DetailsError, only the details are missing.
func ReportApplication(err error) (Application, bool, error) {
	classified, nonRetryable := ClassifyApplication(err)
	if classified == nil {
		return Application{}, false, nil
	}
	if Blank(classified.Type) {
		return Application{NonRetryable: nonRetryable}, true, errors.New("application failure requires a type")
	}
	report := Application{
		Type:         classified.Type,
		Message:      Message(classified.Message, classified.Type),
		NonRetryable: nonRetryable,
	}
	if classified.Details != nil {
		value, err := avro.ValueOf(classified.Details)
		if err != nil {
			return report, true, &DetailsError{err}
		}
		blob, err := avro.EncodeBlob(value)
		if err != nil {
			return report, true, &DetailsError{err}
		}
		report.Details = &Details{Codec: "avro", Blob: blob}
	}
	return report, true, nil
}

// Message returns message, or a text that names kind if message is blank,
// which the Server would refuse.
func Message(message, kind string) string {
	if Blank(message) {
		return kind + " was returned without a message."
	}
	return message
}

// ClassifyApplication finds the innermost classified error and preserves the
// non-retryable decision of every classified layer.
func ClassifyApplication(err error) (*durableworkflow.ApplicationError, bool) {
	var innermost *durableworkflow.ApplicationError
	deepest := -1
	nonRetryable := false
	var visit func(error, int)
	visit = func(current error, depth int) {
		if classified, ok := current.(*durableworkflow.ApplicationError); ok {
			if classified == nil {
				return
			}
			nonRetryable = nonRetryable || classified.NonRetryable
			if depth > deepest {
				innermost, deepest = classified, depth
			}
		}

		switch wrapped := current.(type) {
		case interface{ Unwrap() error }:
			visit(wrapped.Unwrap(), depth+1)
		case interface{ Unwrap() []error }:
			for _, cause := range wrapped.Unwrap() {
				visit(cause, depth+1)
			}
		}
	}
	visit(err, 0)
	return innermost, nonRetryable
}
