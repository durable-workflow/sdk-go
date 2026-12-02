// Package failure prepares worker failure reports.
package failure

import (
	"errors"
	"fmt"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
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
}

// ReportApplication maps a classified error through ordinary Go wraps.
// It returns false when there is no application classification.
func ReportApplication(err error) (Application, bool, error) {
	var classified *durableworkflow.ApplicationError
	if !errors.As(err, &classified) || classified == nil {
		return Application{}, false, nil
	}
	if classified.Type == "" || classified.Message == "" {
		return Application{}, true, errors.New("application failure requires a type and message")
	}
	report := Application{
		Type:         classified.Type,
		Message:      classified.Message,
		NonRetryable: classified.NonRetryable,
	}
	if classified.Details != nil {
		value, err := avro.ValueOf(classified.Details)
		if err != nil {
			return Application{}, true, fmt.Errorf("map application failure details: %w", err)
		}
		blob, err := avro.EncodeBlob(value)
		if err != nil {
			return Application{}, true, fmt.Errorf("encode application failure details: %w", err)
		}
		report.Details = &Details{Codec: "avro", Blob: blob}
	}
	return report, true, nil
}
