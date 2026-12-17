package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"time"
	"unicode/utf16"
)

// Native 3.63.0 lets signal and condition waits join a cancellation scope
// (Server #1808). A scope's delivery cancels each open wait with
// SignalWaitCancelled or ConditionWaitCancelled and fences its timeout.
const (
	signalWaitCancelledEvent    = "SignalWaitCancelled"
	conditionWaitCancelledEvent = "ConditionWaitCancelled"
	scopedWaitStopSchema        = "durable-workflow.scoped-wait-cancellation/v1"
	signalWaitMember            = "signal_wait"
	conditionWaitMember         = "condition_wait"
)

// scopedWaitMember is one entry of a preparation's wait_members, as Native
// writes it.
type scopedWaitMember struct {
	Kind     string  `json:"kind"`
	Sequence int64   `json:"sequence"`
	WaitID   string  `json:"wait_id"`
	TimerID  *string `json:"timer_id"`
	Hash     string  `json:"descriptor_hash"`
}

// waitMembers recomputes the wait_members of a scope from the history
// before its preparation, as Native's wait_members does
// (ScopedWaitCancellation::members): each signal and condition wait the
// scope opened, resolved ones included, with its one timeout timer and the
// SHA-256 of PHP's json_encode of its descriptor.
func waitMembers(prefix []historyEvent, scopeID string) ([]scopedWaitMember, error) {
	invalid := invalidScopeHistory("a scope's wait members do not match its waits")
	var members []scopedWaitMember
	ids := make(map[string]bool)
	for index, event := range prefix {
		kind := map[string]string{"SignalWaitOpened": "signal", "ConditionWaitOpened": "condition"}[event.Kind]
		if kind == "" {
			continue
		}
		payload, err := decodeRawPayload(event.Payload)
		if err != nil {
			return nil, invalid
		}
		if scopeAddress(payload) != scopeID {
			continue
		}
		key := kind + "_wait_id"
		id, ok := rawString(payload[key])
		sequence, sequenced := rawInteger(payload["sequence"])
		if !ok || id == "" || !sequenced || sequence < 1 || ids[id] || event.ID == "" {
			return nil, invalid
		}
		ids[id] = true
		if grouped(payload) {
			return nil, invalidScopeHistory("a scoped wait belongs to a parallel group or selection, which Go workflows don't author")
		}
		var timer *historyEvent
		var timerPayload map[string]json.RawMessage
		for at, candidate := range prefix {
			if candidate.Kind != "TimerScheduled" {
				continue
			}
			fields, err := decodeRawPayload(candidate.Payload)
			if err != nil {
				return nil, invalid
			}
			if named, ok := rawString(fields[key]); !ok || named != id {
				continue
			}
			if timer != nil {
				return nil, invalid
			}
			timerKind, _ := rawString(fields["timer_kind"])
			timerSequence, _ := rawInteger(fields["sequence"])
			timerID, ok := rawString(fields["timer_id"])
			if timerKind != kind+"_timeout" || timerSequence != sequence || at <= index || scopeAddress(fields) != scopeID || !ok || timerID == "" ||
				candidate.ID == "" {
				return nil, invalid
			}
			timer, timerPayload = &prefix[at], fields
		}
		facts := []json.RawMessage{
			mustRaw(scopeID), mustRaw(event.ID), mustRaw(kind), json.RawMessage(strconv.FormatInt(sequence, 10)), mustRaw(id),
			json.RawMessage("null"), json.RawMessage("null"),
		}
		member := scopedWaitMember{Kind: kind, Sequence: sequence, WaitID: id}
		if timer != nil {
			timerID, _ := rawString(timerPayload["timer_id"])
			member.TimerID = &timerID
			facts[5], facts[6] = mustRaw(timer.ID), timerPayload["timer_id"]
		}
		for _, field := range []string{"timeout_seconds", "signal_name", "condition_wait_occurrence_id", "condition_key", "condition_definition_fingerprint"} {
			value := payload[field]
			if len(value) == 0 {
				value = json.RawMessage("null")
			}
			facts = append(facts, value)
		}
		// Go authors no scoped wait in a parallel group, so its group path is
		// always empty.
		member.Hash, err = descriptorHash(facts, "[]")
		if err != nil {
			return nil, invalid
		}
		members = append(members, member)
	}
	return members, nil
}

// checkWaitMembers refuses a preparation whose recorded wait_members differ
// from the ones its history gives. A preparation from a Native release that
// had no scoped waits records an empty list, or none.
func checkWaitMembers(prefix []historyEvent, scopeID string, recorded json.RawMessage) error {
	computed, err := waitMembers(prefix, scopeID)
	if err != nil {
		return err
	}
	var listed []json.RawMessage
	if trimmed := bytes.TrimSpace(recorded); len(trimmed) != 0 && !bytes.Equal(trimmed, []byte("null")) {
		if err := json.Unmarshal(trimmed, &listed); err != nil {
			return invalidScopeHistory("a scope preparation has undecodable wait members")
		}
	}
	if len(listed) != len(computed) {
		return invalidScopeHistory("a scope preparation froze other waits than its history opened")
	}
	for index, raw := range listed {
		var fields map[string]json.RawMessage
		var member scopedWaitMember
		if json.Unmarshal(raw, &fields) != nil || len(fields) != 5 || json.Unmarshal(raw, &member) != nil ||
			!reflect.DeepEqual(member, computed[index]) {
			return invalidScopeHistory("a scope preparation's wait member differs from the wait its history opened")
		}
	}
	return nil
}

func decodeRawPayload(payload json.RawMessage) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return nil, errors.New("invalid workflow history payload")
	}
	return fields, nil
}

// scopeAddress is the flat cancellation_scope_id of an event, or the root.
func scopeAddress(payload map[string]json.RawMessage) string {
	if scope, ok := rawString(payload["cancellation_scope_id"]); ok {
		return scope
	}
	return rootScope
}

// grouped reports parallel group metadata on an event.
func grouped(payload map[string]json.RawMessage) bool {
	if _, ok := rawString(payload["parallel_group_id"]); ok {
		return true
	}
	var path []json.RawMessage
	return json.Unmarshal(payload["parallel_group_path"], &path) == nil && len(path) != 0
}

func rawString(raw json.RawMessage) (string, bool) {
	var value string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

func rawInteger(raw json.RawMessage) (int64, bool) {
	value, err := strconv.ParseInt(string(bytes.TrimSpace(raw)), 10, 64)
	return value, err == nil
}

func mustRaw(value string) json.RawMessage {
	encoded, _ := json.Marshal(value)
	return encoded
}

// descriptorHash is Native's descriptor_hash: hash('sha256',
// json_encode($facts)), with an already encoded last fact when tail is not
// empty.
func descriptorHash(facts []json.RawMessage, tail string) (string, error) {
	var encoded bytes.Buffer
	encoded.WriteByte('[')
	for index, fact := range facts {
		if index > 0 {
			encoded.WriteByte(',')
		}
		if err := phpJSON(&encoded, fact); err != nil {
			return "", err
		}
	}
	if tail != "" {
		encoded.WriteByte(',')
		encoded.WriteString(tail)
	}
	encoded.WriteByte(']')
	sum := sha256.Sum256(encoded.Bytes())
	return hex.EncodeToString(sum[:]), nil
}

// phpJSON writes a scalar JSON value as PHP's default json_encode does:
// '/', control characters and every character outside ASCII escaped.
func phpJSON(out *bytes.Buffer, raw json.RawMessage) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return errors.New("empty descriptor fact")
	}
	if raw[0] != '"' {
		switch string(raw) {
		case "null", "true", "false":
			out.Write(raw)
			return nil
		}
		if _, err := strconv.ParseInt(string(raw), 10, 64); err != nil {
			return fmt.Errorf("descriptor fact %s is not a string, integer, boolean or null", raw)
		}
		out.Write(raw)
		return nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return err
	}
	out.WriteByte('"')
	for _, character := range text {
		switch {
		case character == '"':
			out.WriteString(`\"`)
		case character == '\\':
			out.WriteString(`\\`)
		case character == '/':
			out.WriteString(`\/`)
		case character == '\b':
			out.WriteString(`\b`)
		case character == '\f':
			out.WriteString(`\f`)
		case character == '\n':
			out.WriteString(`\n`)
		case character == '\r':
			out.WriteString(`\r`)
		case character == '\t':
			out.WriteString(`\t`)
		case character >= 0x20 && character <= 0x7f:
			out.WriteRune(character)
		default:
			units := utf16.Encode([]rune{character})
			for _, unit := range units {
				fmt.Fprintf(out, `\u%04x`, unit)
			}
		}
	}
	out.WriteByte('"')
	return nil
}

// scopedWaitStopEvent is a SignalWaitCancelled or ConditionWaitCancelled
// event with its scope block.
type scopedWaitStopEvent struct {
	Sequence      int     `json:"sequence"`
	SignalWait    string  `json:"signal_wait_id"`
	ConditionWait string  `json:"condition_wait_id"`
	TimerID       *string `json:"timer_id"`
	Stop          *struct {
		Schema      string `json:"schema"`
		RunID       string `json:"workflow_run_id"`
		ScopeID     string `json:"scope_id"`
		RequestID   string `json:"request_id"`
		Preparation string `json:"preparation_history_event_id"`
	} `json:"cancellation_scope"`
}

// preparedBy reports whether the preparation event id froze the scope:
// its own preparation, or the ancestor's that covered it.
func (scope *scopeRecord) preparedBy(eventID string) bool {
	return eventID != "" && (scope.prepared != nil && scope.prepared.eventID == eventID ||
		scope.coveredBy != nil && scope.coveredBy.prepared != nil && scope.coveredBy.prepared.eventID == eventID)
}

// recordScopedWaitStop projects a scope's cancellation of an open signal
// or condition wait. The wait's outcome is the scope's cancellation. It
// reports false for a wait cancellation without a scope block, which a
// failed group records and Go workflows don't author.
func recordScopedWaitStop(event historyEvent, scopes *scopeHistory, steps []replayStep) (bool, error) {
	if _, err := decodeHistoryJSON(event.Payload); err != nil {
		return true, err
	}
	var payload scopedWaitStopEvent
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return true, errors.New("invalid workflow history payload")
	}
	stop := payload.Stop
	if stop == nil {
		return false, nil
	}
	invalid := errors.New("scoped wait cancellation does not match a scoped wait")
	scope := scopes.scope(stop.ScopeID)
	if scope == nil || stop.Schema != scopedWaitStopSchema || stop.RunID != scopes.runID || scope.request == nil ||
		stop.RequestID != scope.request.id || !scope.preparedBy(stop.Preparation) ||
		payload.Sequence < 1 || payload.Sequence > len(steps) || event.Recorded.IsZero() {
		return true, invalid
	}
	step := &steps[payload.Sequence-1]
	var matches bool
	if event.Kind == signalWaitCancelledEvent {
		matches = step.signal != nil && payload.SignalWait == step.id && payload.ConditionWait == "" && payload.TimerID == nil
	} else if wait := step.condition; wait != nil && payload.ConditionWait == step.id && payload.SignalWait == "" {
		matches = wait.Timeout == nil && payload.TimerID == nil ||
			wait.Timeout != nil && payload.TimerID != nil && *payload.TimerID == wait.timerID && wait.timerID != ""
	}
	// A wait with an outcome keeps it: Native records no cancellation for it.
	if !matches || step.scope == "" || !step.resolved.IsZero() || step.waitStop != nil || step.selectionHistory != nil ||
		step.parallelCondition.base != 0 || !scopes.descendsFrom(scopes.scope(step.scope), scope) {
		return true, invalid
	}
	step.scopeStopped, step.waitStop = true, scope
	step.resolved, step.resolvedAt = event.Recorded, event.Sequence
	return true, nil
}

// recordScopedConditionTimeout projects the scoped TimerCancelled that
// fences a cancelled condition wait's timeout in the same transaction.
func recordScopedConditionTimeout(event historyEvent, scoped scopedEventPayload, scopes *scopeHistory, steps []replayStep) error {
	if _, err := decodeHistoryJSON(event.Payload); err != nil {
		return err
	}
	var payload stepEvent
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return errors.New("invalid workflow history payload")
	}
	invalid := errors.New("scoped condition timeout cancellation does not match a cancelled wait")
	scope := scopes.scope(scoped.Stop.ScopeID)
	if scope == nil || scoped.Stop.Schema != scopedTimerStopSchema || payload.Index < 1 || payload.Index > len(steps) {
		return invalid
	}
	step := &steps[payload.Index-1]
	// The wait's own cancellation, recorded just before, names the scope.
	if step.condition == nil || step.waitStop != scope {
		return invalid
	}
	return step.recordConditionTimer(event, payload)
}

// raiseStoppedWait returns the cancellation of the scope that cancelled a
// wait whose delivery was recorded at another operation.
func (r *workflowReplay) raiseStoppedWait(step replayStep) error {
	if err := r.advance(step.resolved); err != nil {
		return err
	}
	cause := step.waitStop.request.cause
	return &cause
}

// recordsWait reports whether the recorded operation at the replay cursor
// is a signal or condition wait, or a scope delivery recorded before one.
func (r *workflowReplay) recordsWait(member string) bool {
	step := r.steps[r.cursor]
	kind := map[string]string{signalWaitMember: "signal", conditionWaitMember: "condition"}[member]
	if step.scopeDelivery != nil && step.cancelledBeforeSchedule {
		return step.scopeKind == kind
	}
	if kind == "signal" {
		return step.signal != nil
	}
	return step.condition != nil
}

// scopedWaitsRecorded reports whether history records a scoped signal or
// condition wait, or a scope delivery at one.
func scopedWaitsRecorded(steps []replayStep) bool {
	for _, step := range steps {
		if step.scope != "" && (step.signal != nil || step.condition != nil) ||
			step.scopeDelivery != nil && (step.scopeKind == "signal" || step.scopeKind == "condition") {
			return true
		}
	}
	return false
}

// checkTimeoutScope refuses a condition wait's timeout scheduled in another
// cancellation scope than its wait. Native schedules it in the wait's scope.
func checkTimeoutScope(event historyEvent, step replayStep) error {
	if event.Kind != "TimerScheduled" {
		return nil
	}
	scoped, err := readScopedEvent(event)
	if err != nil {
		return err
	}
	scope := scoped.ScopeID
	if scope == rootScope {
		scope = ""
	}
	if scope != step.scope {
		return errors.New("condition timeout is scheduled in another cancellation scope than its wait")
	}
	return nil
}

// keptSignal reports a scoped signal wait whose scope's cancellation was
// delivered at the wait after a signal was received for it. The signal is
// the wait's outcome (the fence's receipt says cancelled: false), but the
// wait raised the cancellation at the delivery. Native 3.63.1 and later
// apply the signal to that same wait on its own task, so it stays the
// cancelled wait's: no later AwaitSignal of its name or handler takes it,
// and Native keeps a later wait of its name open for the next signal.
func (step replayStep) keptSignal() bool {
	return step.signal != nil && step.scopeDelivery != nil && step.waitStop == nil && !step.signal.received.IsZero()
}

// keptSignalStep returns the kept signal wait that an input cursor or
// application event applies, or -1. The cursor comes just before the
// wait's application.
func keptSignalStep(steps []replayStep, event historyEvent, payload stepEvent, next *historyEvent) int {
	target := payload
	switch event.Kind {
	case "SignalApplied":
	case "MessageCursorAdvanced":
		if next == nil || next.Kind != "SignalApplied" || json.Unmarshal(next.Payload, &target) != nil {
			return -1
		}
	default:
		return -1
	}
	for index, step := range steps {
		if step.keptSignal() && !step.signal.keptApplied && target.WaitID == step.id &&
			(event.Kind == "MessageCursorAdvanced") != step.signal.advanced {
			return index
		}
	}
	return -1
}

// recordKeptSignal records the application of a kept signal. The wait's
// outcome stays the delivered cancellation.
func (step *replayStep) recordKeptSignal(ctx context.Context, event historyEvent, payload stepEvent, reader replayPayloadReader) error {
	pending := *step
	pending.resolved = time.Time{}
	if err := pending.recordSignal(ctx, event, payload, reader); err != nil {
		return err
	}
	if event.Kind == "SignalApplied" {
		step.signal.keptApplied = true
	}
	return nil
}

// keptDelivery is the application of a kept signal, already consumed by
// the cancelled wait. It only accounts for the application in the task's
// turns.
func (signal *signalStep) keptDelivery(applied int) *signalDelivery {
	delivery := signal.delivery(applied)
	delivery.consumed = true
	return delivery
}

// claimKeptSignal returns the delivery of a signal claim that applies a kept
// signal, or nil when no kept wait names it.
func claimKeptSignal(steps []replayStep, receipt *claimedSignal) (*signalDelivery, error) {
	for _, step := range steps {
		if !step.keptSignal() || step.signal.advanced || step.signal.event.SignalID != receipt.ID {
			continue
		}
		matches, err := sameSignalEnvelope(step.signal.event.Arguments, receipt.Arguments)
		if err != nil || !matches || step.signal.event.RunID != receipt.Run ||
			step.signal.event.CommandID != receipt.Command || step.signal.name != receipt.Name {
			return nil, errors.New("signal claim does not match the received input for its wait")
		}
		return step.signal.keptDelivery(0), nil
	}
	return nil, nil
}
