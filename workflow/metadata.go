package workflow

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

var (
	memoKeyPattern    = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,64}$`)
	integerKeyPattern = regexp.MustCompile(`^-?[0-9]+$`)
)

// maxMetadataKeys is the Server's limit on memo keys per run, which also
// bounds one upsert.
const maxMetadataKeys = 100

// The Server's fixed limits on one memo value and on all of an upsert's
// values, as Avro bytes.
const (
	maxMemoValueBytes = 10_240
	maxMemoTotalBytes = 65_536
)

// UpsertMemo sets or removes entries of the run's memo. A nil value removes
// its key, and keys the call doesn't name keep their values. The memo is
// non-indexed metadata that the Server returns when it describes the run,
// and that a continue-as-new successor inherits.
//
// The worker records the change with an upsert_memo command in the workflow
// task that reaches the call, and the Server records MemoUpserted. Replay
// reads that event without sending the command again, and fails the
// workflow task with reason "memo_update_mismatch" when the workflow
// authors different entries at that point.
//
// Keys are 1 to 64 letters, digits, ".", "_", ":" and "-", and not an
// integer. Values are encoded as Avro values, as activity arguments are.
// The Server holds at most 100 keys, 10,240 Avro bytes per value and 65,536
// bytes in all. A call beyond these limits fails the workflow task,
// and the Server refuses the workflow task's completion when the merged memo
// exceeds them. Memo entries are not sealed by a payload protector.
func UpsertMemo(ctx Context, entries map[string]any) error {
	defer workflowcontext.Pause(ctx.state())()
	if len(entries) == 0 {
		return workflowcontext.Refuse(ctx.state(), errors.New("memo upsert requires at least one entry"))
	}
	if len(entries) > maxMetadataKeys {
		return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong(fmt.Sprintf("memo upsert takes at most the %d keys that a run holds", maxMetadataKeys), len(entries)))
	}
	values := make(map[string]avro.Value, len(entries))
	for key, value := range entries {
		if !memoKeyPattern.MatchString(key) || integerKeyPattern.MatchString(key) {
			return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong(`memo key must be 1 to 64 letters, digits, ".", "_", ":" or "-", and not an integer`, key))
		}
		encoded, err := avro.ValueOf(value)
		if err != nil {
			return workflowcontext.Refuse(ctx.state(), &workflowcontext.UnencodableValue{Use: fmt.Sprintf("memo entry %q", key), Cause: err})
		}
		if size, err := avroSize(encoded); err != nil || size > maxMemoValueBytes {
			return workflowcontext.Refuse(ctx.state(), fmt.Errorf("memo entry %q exceeds the %d-byte value limit", key, maxMemoValueBytes))
		}
		values[key] = encoded
	}
	blob, err := avro.EncodeBlob(avro.Map(values))
	if err != nil {
		return workflowcontext.Refuse(ctx.state(), &workflowcontext.UnencodableValue{Use: "the memo", Cause: err})
	}
	if size, err := avroSize(avro.Map(values)); err != nil || size > maxMemoTotalBytes {
		return workflowcontext.Refuse(ctx.state(), fmt.Errorf("memo upsert exceeds the %d-byte total limit", maxMemoTotalBytes))
	}
	return workflowcontext.UpsertMetadata(ctx.state(), workflowcontext.MetadataUpsert{Memo: blob}, workflowcontext.Caller())
}

// SearchAttributeType is the indexed type of a search attribute.
type SearchAttributeType string

// The search attribute types that the Server indexes.
const (
	SearchAttributeTypeString      SearchAttributeType = "string"
	SearchAttributeTypeKeyword     SearchAttributeType = "keyword"
	SearchAttributeTypeKeywordList SearchAttributeType = "keyword_list"
	SearchAttributeTypeInt         SearchAttributeType = "int"
	SearchAttributeTypeFloat       SearchAttributeType = "float"
	SearchAttributeTypeBool        SearchAttributeType = "bool"
	SearchAttributeTypeDatetime    SearchAttributeType = "datetime"
)

// SearchAttributeUpdate sets one search attribute to a typed value, or
// removes it. Build one with SearchAttributeString, SearchAttributeKeyword,
// SearchAttributeKeywordList, SearchAttributeInt, SearchAttributeFloat,
// SearchAttributeBool, SearchAttributeDatetime or RemoveSearchAttribute.
type SearchAttributeUpdate struct {
	key     string
	kind    SearchAttributeType
	value   any
	removal bool
	err     error
}

// Key returns the search attribute the update changes.
func (update SearchAttributeUpdate) Key() string { return update.key }

// Type returns the update's indexed type. It is empty for a removal.
func (update SearchAttributeUpdate) Type() SearchAttributeType { return update.kind }

// SearchAttributeString sets key to a full-text string value. The Server keeps
// it as it is, also an empty one. RemoveSearchAttribute removes the key.
func SearchAttributeString(key, value string) SearchAttributeUpdate {
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeString, value: value}
}

// SearchAttributeKeyword sets key to an exact-match keyword. The Server keeps
// it as it is, also an empty one. RemoveSearchAttribute removes the key.
func SearchAttributeKeyword(key, value string) SearchAttributeUpdate {
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeKeyword, value: value}
}

// SearchAttributeKeywordList sets key to a list of keywords, which a list query
// matches by membership.
func SearchAttributeKeywordList(key string, values ...string) SearchAttributeUpdate {
	list := make([]any, len(values))
	for i, value := range values {
		list[i] = value
	}
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeKeywordList, value: list}
}

// SearchAttributeInt sets key to a 64-bit integer.
func SearchAttributeInt(key string, value int64) SearchAttributeUpdate {
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeInt, value: value}
}

// SearchAttributeFloat sets key to a finite floating-point number.
func SearchAttributeFloat(key string, value float64) SearchAttributeUpdate {
	var err error
	if math.IsNaN(value) || math.IsInf(value, 0) {
		err = workflowcontext.Wrong(fmt.Sprintf("search attribute %q must be a finite number", key), value)
	}
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeFloat, value: value, err: err}
}

// SearchAttributeBool sets key to a boolean.
func SearchAttributeBool(key string, value bool) SearchAttributeUpdate {
	return SearchAttributeUpdate{key: key, kind: SearchAttributeTypeBool, value: value}
}

// SearchAttributeDatetime sets key to an instant, sent in UTC with
// nanosecond precision. Pass a time derived from Context.Now, or from
// another replay-safe source, so every replay authors the same value.
func SearchAttributeDatetime(key string, value time.Time) SearchAttributeUpdate {
	var err error
	if value.IsZero() {
		err = fmt.Errorf("search attribute %q requires a time", key)
	}
	return SearchAttributeUpdate{
		key: key, kind: SearchAttributeTypeDatetime, value: value.UTC().Format(time.RFC3339Nano), err: err,
	}
}

// RemoveSearchAttribute removes key from the run's search attributes.
func RemoveSearchAttribute(key string) SearchAttributeUpdate {
	return SearchAttributeUpdate{key: key, removal: true}
}

// avroSize is the length of value's single-object Avro encoding, which the
// Server measures memo limits on.
func avroSize(value avro.Value) (int, error) {
	frame, err := avro.EncodeValue(value)
	return len(frame), err
}

// UpsertSearchAttributes sets or removes indexed search attributes on the
// run, each with its type. Attributes the call doesn't name keep their
// values. List queries match the stored values by type, and a
// continue-as-new successor inherits them.
//
// The worker records the change with an upsert_search_attributes command,
// with attribute_types for each value, and the Server records
// SearchAttributesUpserted. Replay reads that event without sending the
// command again, and fails the workflow task with reason
// "search_attribute_value_mismatch" or "search_attribute_type_mismatch"
// when the workflow authors a different change at that point.
//
// The Server takes keys of 1 to 64 letters, digits and "_" that begin with a
// letter, strings of up to 2,048 bytes, keywords and list items of up to 255,
// and 100 attributes with 65,536 bytes for each run. If it refuses one, the
// run waits, names the attribute and the reason under task_attention, and goes
// on with corrected code.
func UpsertSearchAttributes(ctx Context, updates ...SearchAttributeUpdate) error {
	defer workflowcontext.Pause(ctx.state())()
	attributes := make(map[string]any, len(updates))
	types := make(map[string]string, len(updates))
	for _, update := range updates {
		if update.kind == "" && !update.removal {
			return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("search attribute needs a typed update", update.key))
		}
		if update.err != nil {
			return workflowcontext.Refuse(ctx.state(), update.err)
		}
		if !names.AllText([]any{update.key, update.value}) {
			return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("search attribute must have a name and values of valid UTF-8 without NUL", []any{update.key, update.value}))
		}
		if _, repeated := attributes[update.key]; repeated {
			return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("search attributes must each appear once", update.key))
		}
		attributes[update.key] = update.value
		if !update.removal {
			types[update.key] = string(update.kind)
		}
	}
	return workflowcontext.UpsertMetadata(ctx.state(), workflowcontext.MetadataUpsert{Attributes: attributes, Types: types},
		workflowcontext.Caller())
}
