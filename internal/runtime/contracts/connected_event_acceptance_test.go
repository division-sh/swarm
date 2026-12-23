package contracts

import (
	"testing"

	"github.com/division-sh/swarm/internal/runtime/eventschema"
)

func TestConnectedEventAcceptanceKeepsConstrainedFieldGuarantees(t *testing.T) {
	object := func(open bool, props map[string]any, required []string) map[string]any {
		return eventschema.CanonicalAcceptanceSchema(map[string]any{
			"type": "object", "properties": props, "required": required, "additionalProperties": open,
		})
	}
	record := func(property map[string]any) map[string]any {
		return object(false, map[string]any{"column": property}, []string{"column"})
	}
	text := map[string]any{"type": "string"}
	uuid := map[string]any{"type": "string", "format": "uuid"}
	narrow := map[string]any{"type": "string", "enum": []any{"one"}}
	wide := map[string]any{"type": "string", "enum": []any{"one", "two"}}
	nullable := map[string]any{"type": "string", "nullable": true}
	optional := object(false, map[string]any{"column": text}, nil)
	list := func(items map[string]any) map[string]any {
		return map[string]any{"type": "array", "items": items}
	}
	withExtra := object(false, map[string]any{"column": text, "extra": text}, []string{"column"})
	for _, row := range []struct {
		name        string
		sent, wants map[string]any
		badField    string
	}{
		{"format guarantee", record(text), record(uuid), "payload.column"},
		{"format can narrow sender", record(uuid), record(text), ""},
		{"enum subset", record(narrow), record(wide), ""},
		{"enum superset", record(wide), record(narrow), "payload.column"},
		{"nullable is not a guarantee", record(nullable), record(text), "payload.column"},
		{"optional can be absent", object(false, nil, nil), optional, ""},
		{"open sender may still supply invalid optional", object(true, nil, nil), optional, "payload.column"},
		{"nested constraints", record(record(text)), record(record(uuid)), "payload.column.column"},
		{"additional known record fields", withExtra, record(text), ""},
		{"list format can narrow sender", list(uuid), list(text), ""},
		{"list cannot weaken format guarantee", list(text), list(uuid), "payload[]"},
		{"list record fields", list(withExtra), list(record(text)), ""},
		{"nested list missing required field", list(list(optional)), list(list(record(text))), "payload[][].column"},
		{"list nullable is not a guarantee", list(nullable), list(text), "payload[]"},
		{"list enum superset", list(wide), list(narrow), "payload[]"},
		{"list open sender may supply invalid optional", list(object(true, nil, nil)), list(optional), "payload[].column"},
		{"list length remains constrained", list(uuid), map[string]any{"type": "array", "items": text, "minItems": 1}, "payload"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := connectedEventMismatch(row.sent, row.wants, "payload"); got != row.badField {
				t.Fatalf("incompatible field %q, want %q", got, row.badField)
			}
		})
	}
}
