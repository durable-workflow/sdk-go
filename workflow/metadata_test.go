package workflow

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// metadataContext records the upserts that reach the worker's runtime.
func metadataContext(upserts *[]workflowcontext.MetadataUpsert) Context {
	return Context(workflowcontext.WithMetadataRuntime(workflowcontext.Context{},
		func(upsert workflowcontext.MetadataUpsert, _ workflowcontext.Source) error {
			*upserts = append(*upserts, upsert)
			return nil
		}))
}

func TestUpsertMemoRefusesWhatTheServerRefuses(t *testing.T) {
	many := make(map[string]any, maxMetadataKeys+1)
	for i := range maxMetadataKeys + 1 {
		many["k"+strings.Repeat("x", i%60)+string(rune('a'+i%26))+string(rune('a'+i/26))] = i
	}
	wide := make(map[string]any, 8)
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		wide[key] = strings.Repeat("x", 10_000)
	}
	for name, entries := range map[string]map[string]any{
		"empty":          {},
		"too many keys":  many,
		"integer key":    {"-12": 1},
		"long key":       {strings.Repeat("k", 65): 1},
		"invalid key":    {"a b": 1},
		"unencodable":    {"value": func() {}},
		"large value":    {"value": strings.Repeat("x", maxMemoValueBytes)},
		"large in total": wide,
	} {
		t.Run(name, func(t *testing.T) {
			var upserts []workflowcontext.MetadataUpsert
			if err := UpsertMemo(metadataContext(&upserts), entries); err == nil || len(upserts) != 0 {
				t.Fatalf("UpsertMemo = %v with %d upserts", err, len(upserts))
			}
		})
	}
	var upserts []workflowcontext.MetadataUpsert
	if err := UpsertMemo(metadataContext(&upserts), map[string]any{"stage": "open", "draft": nil, "a.b:c-d_e": 1}); err != nil ||
		len(upserts) != 1 || upserts[0].Memo == "" || upserts[0].Attributes != nil {
		t.Fatalf("UpsertMemo = %v, %+v", err, upserts)
	}
}

func TestUpsertSearchAttributesSendsTypedValues(t *testing.T) {
	at := time.Date(2026, 12, 20, 9, 30, 0, 5, time.FixedZone("plus", 3600))
	var upserts []workflowcontext.MetadataUpsert
	err := UpsertSearchAttributes(metadataContext(&upserts),
		SearchAttributeString("Note", " text "),
		SearchAttributeKeyword("Stage", "open"),
		SearchAttributeKeywordList("Tags", "a", "b"),
		SearchAttributeInt("Count", 3),
		SearchAttributeFloat("Score", 1.5),
		SearchAttributeBool("Urgent", false),
		SearchAttributeDatetime("At", at),
		RemoveSearchAttribute("Gone"),
	)
	if err != nil || len(upserts) != 1 {
		t.Fatalf("UpsertSearchAttributes = %v, %+v", err, upserts)
	}
	attributes, types := upserts[0].Attributes, upserts[0].Types
	if attributes["Note"] != " text " || attributes["At"] != "2026-12-20T08:30:00.000000005Z" || attributes["Count"] != int64(3) ||
		attributes["Gone"] != nil || len(attributes) != 8 || len(attributes["Tags"].([]any)) != 2 {
		t.Fatalf("attributes = %#v", attributes)
	}
	if len(types) != 7 || types["Tags"] != "keyword_list" || types["At"] != "datetime" || types["Score"] != "float" {
		t.Fatalf("types = %#v", types)
	}
	if update := SearchAttributeKeyword("Stage", "x"); update.Key() != "Stage" || update.Type() != SearchAttributeTypeKeyword {
		t.Fatalf("update = %s %s", update.Key(), update.Type())
	}
}

func TestUpsertSearchAttributesRefusesWhatTheServerRefuses(t *testing.T) {
	for name, updates := range map[string][]SearchAttributeUpdate{
		"none":           nil,
		"untyped":        {{key: "Stage"}},
		"integer key":    {SearchAttributeInt("7", 1)},
		"invalid key":    {SearchAttributeInt("a/b", 1)},
		"repeated key":   {SearchAttributeInt("A", 1), RemoveSearchAttribute("A")},
		"infinite":       {SearchAttributeFloat("A", math.Inf(1))},
		"not a number":   {SearchAttributeFloat("A", math.NaN())},
		"zero time":      {SearchAttributeDatetime("A", time.Time{})},
		"invalid UTF-8":  {SearchAttributeKeyword("A", "\xff")},
		"long string":    {SearchAttributeString("A", strings.Repeat("é", maxAttributeString/2+1))},
		"long list item": {SearchAttributeKeywordList("A", "ok", strings.Repeat("x", maxAttributeWord+1))},
	} {
		t.Run(name, func(t *testing.T) {
			var upserts []workflowcontext.MetadataUpsert
			if err := UpsertSearchAttributes(metadataContext(&upserts), updates...); err == nil || len(upserts) != 0 {
				t.Fatalf("UpsertSearchAttributes = %v with %d upserts", err, len(upserts))
			}
		})
	}
}

// The Server counts the bytes of a text, and spaces too.
func TestSearchAttributeTextsAreSentAsTheyAre(t *testing.T) {
	text, word := strings.Repeat("é", maxAttributeString/2), " "+strings.Repeat("é", maxAttributeWord/2)
	var upserts []workflowcontext.MetadataUpsert
	if err := UpsertSearchAttributes(metadataContext(&upserts),
		SearchAttributeString("Text", text), SearchAttributeString("Empty", ""),
		SearchAttributeKeyword("Keyword", word), SearchAttributeKeywordList("List", word, "", " x "),
	); err != nil {
		t.Fatal(err)
	}
	if want := (map[string]any{
		"Text": text, "Empty": "", "Keyword": word, "List": []any{word, "", " x "},
	}); len(upserts) != 1 || !reflect.DeepEqual(upserts[0].Attributes, want) {
		t.Fatalf("upserts = %v", upserts)
	}
	for name, update := range map[string]SearchAttributeUpdate{
		"text": SearchAttributeString("A", text+" "), "keyword": SearchAttributeKeyword("A", word+" "), "list": SearchAttributeKeywordList("A", "", word+" "),
	} {
		if err := UpsertSearchAttributes(metadataContext(&upserts), update); err == nil || len(upserts) != 1 {
			t.Errorf("%s: one byte too much gives %v", name, err)
		}
	}
}
