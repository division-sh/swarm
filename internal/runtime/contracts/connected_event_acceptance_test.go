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
		{"additional known record fields", object(false, map[string]any{"column": text, "extra": text}, []string{"column"}), record(text), ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := connectedEventMismatch(row.sent, row.wants, "payload"); got != row.badField {
				t.Fatalf("incompatible field %q, want %q", got, row.badField)
			}
		})
	}
}
