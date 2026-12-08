package worker

import (
	"context"
	"errors"
	"slices"

	"go.durable-workflow.com/sdk/payload"
)

const protectedSignalCapability = "protected_signal_validation_v1"

type protectedSignalParameter struct {
	Name             string  `json:"name"`
	Position         int     `json:"position"`
	Required         bool    `json:"required"`
	Variadic         bool    `json:"variadic"`
	DefaultAvailable bool    `json:"default_available"`
	Default          *string `json:"default"`
	Type             string  `json:"type"`
	AllowsNull       bool    `json:"allows_null"`
}

type protectedSignalContract struct {
	Name       string                     `json:"name"`
	Parameters []protectedSignalParameter `json:"parameters"`
}

type protectedSignalValidation struct {
	Contract protectedSignalContract `json:"contract"`
}

func goSignalContract(name string) protectedSignalContract {
	return protectedSignalContract{Name: name, Parameters: []protectedSignalParameter{
		{Name: "input", Required: true, Type: "array"},
	}}
}

func (r *Registration) reportProtectedSignalValidation(ctx context.Context, task *updateValidationClaim) error {
	if !r.protectedSignals || r.payloadCodec.Protector == nil || task.Namespace != r.namespace || task.SignalName == "" ||
		task.UpdateID != "" || task.Name != "" ||
		(len(task.Arguments) != 0 && string(task.Arguments) != "null") ||
		(len(task.Protected) != 0 && string(task.Protected) != "null") {
		return r.http.WrapError("poll protected signal validation", "invalid_protected_signal_claim", nil)
	}
	handler, registered := r.signals[task.Workflow][task.SignalName]
	expected := goSignalContract(task.SignalName)
	contract := task.Signal.Contract
	if !registered || contract.Name != expected.Name || !slices.Equal(contract.Parameters, expected.Parameters) {
		return r.rejectProtectedSignal(ctx, task, "Protected signal validation failed.", "protected_signal_validation_failed")
	}
	reader := r.payloadReader()
	reader.codec.AllowPlainRead = false
	argument, err := reader.handlerArgument(ctx, payload.SignalInput, task.Codec, task.SignalArguments, false)
	if err != nil {
		var unavailable *payloadReferenceReadError
		if errors.As(err, &unavailable) {
			return err
		}
		return r.rejectProtectedSignal(ctx, task, "Protected signal validation failed.", "protected_signal_validation_failed")
	}
	if err := handler.validateArgument(argument); err != nil {
		return r.rejectProtectedSignal(ctx, task, "Protected signal argument validation failed.", "invalid_signal_arguments")
	}
	return r.reportUpdateValidation(ctx, task, nil, "approved")
}

func (r *Registration) rejectProtectedSignal(ctx context.Context, task *updateValidationClaim, message, reason string) error {
	return r.reportUpdateValidation(ctx, task, &updateValidationFailure{Message: message, Reason: reason}, "rejected")
}
