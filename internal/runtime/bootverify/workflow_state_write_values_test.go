package bootverify

import (
	"context"
	"testing"

	c "github.com/division-sh/swarm/internal/runtime/contracts"
)

func TestDataAccumulationWriteValueAdmission(t *testing.T) {
	const uuid = "00000000-0000-4000-8000-000000000001"
	for _, cell := range []struct {
		target       string
		valid, wrong any
	}{
		{"boolean", true, "true"},
		{"integer", 5.0, "5"},
		{"numeric", 5, "5"},
		{"text", "5", 5},
		{"[integer]", []any{5}, []any{"5"}},
		{"Record", map[string]any{"ready": true}, map[string]any{"ready": "true"}},
		{"timestamp", "2026-01-01T00:00:00Z", "yesterday"},
		{"uuid", uuid, "not-a-uuid"},
		{"Status", "ready", "unknown"},
	} {
		t.Run(cell.target, func(t *testing.T) {
			check := func(values ...c.ExpressionValue) bool {
				report := stateWriteReport(t, cell.target, values...)
				return reportContains(report.Errors(), "entity_write_target_compliance", "declared type "+cell.target)
			}
			if check(c.LiteralExpression(cell.valid)) || !check(c.LiteralExpression(cell.wrong)) {
				t.Fatal("fixed writes did not match runtime normalization")
			}
			if !check(c.LiteralExpression(cell.valid), c.LiteralExpression(cell.wrong)) {
				t.Fatal("an earlier write hid a later incompatible literal")
			}
		})
	}
	for _, cell := range []struct {
		target, expr string
		invalid      bool
	}{
		{"boolean", "1 + 1", true}, {"boolean", "payload.text", true},
		{"boolean", "payload.text == 'ready'", false}, {"boolean", "payload.dynamic", false},
		{"timestamp", "payload.text", false}, {"uuid", "payload.text", false}, {"Status", "payload.text", false},
		{"integer", "payload.number", false}, {"[integer]", "[]", false}, {"[integer]", "[payload.text]", true},
		{"Record", "{'ready': payload.text}", true}, {"Record", "{'ready': payload.text == 'ready'}", false},
		{"Record", "payload.bad_record", true}, {"Record", "payload.good_record", false},
		{"OptionalRecord", "payload.optional_record", false}, {"NestedRecord", "payload.nested_record", true},
		{"json", "(null)", true},
	} {
		t.Run(cell.target+"/"+cell.expr, func(t *testing.T) {
			report := stateWriteReport(t, cell.target, c.CELExpression(cell.expr))
			if reportContains(report.Errors(), "data_accumulation_expression_validation", "") != cell.invalid {
				t.Fatalf("unexpected expression admission: %+v", report.Errors())
			}
		})
	}
	report := stateWriteReport(t, "boolean", c.LiteralExpression("true"))
	if !reportContains(report.Errors(), "entity_write_target_compliance", "remove the quotes: use true") {
		t.Fatalf("missing quote remediation: %+v", report.Errors())
	}
	for _, text := range []string{"5", "5.0", "1.5", "0x1p0"} {
		report := stateWriteReport(t, "integer", c.LiteralExpression(text))
		if !reportContains(report.Errors(), "entity_write_target_compliance", "declared type integer") ||
			reportContains(report.Errors(), "entity_write_target_compliance", "remove the quotes") != (text == "5" || text == "5.0") {
			t.Fatalf("wrong integer quote advice for %q: %+v", text, report.Errors())
		}
	}
}

func stateWriteReport(t *testing.T, target string, values ...c.ExpressionValue) Report {
	t.Helper()
	var writes []c.WorkflowDataWrite
	for _, value := range values {
		writes = append(writes, c.WorkflowDataWrite{TargetField: "seen", Value: value})
	}
	bundle := &c.WorkflowContractBundle{
		RootTypes: c.TypeCatalogDocument{
			Types: map[string]c.NamedTypeDecl{
				"Record":         {Fields: map[string]c.TypeFieldSpec{"ready": {Type: "boolean"}}},
				"TextRecord":     {Fields: map[string]c.TypeFieldSpec{"ready": {Type: "text"}}},
				"OptionalRecord": {Fields: map[string]c.TypeFieldSpec{"ready": {Type: "boolean", IsOptional: true}}},
				"OptionalText":   {Fields: map[string]c.TypeFieldSpec{"ready": {Type: "text", IsOptional: true}}},
				"NestedRecord":   {Fields: map[string]c.TypeFieldSpec{"child": {Type: "Record"}}},
				"NestedText":     {Fields: map[string]c.TypeFieldSpec{"child": {Type: "TextRecord"}}},
			},
			Enums: map[string]c.EnumTypeDecl{"Status": {Values: []string{"ready"}}},
		},
		RootEntities: c.EntityContractsDocument{"state": {Fields: map[string]c.EntityFieldDecl{"seen": {Type: target}}}},
		Events: map[string]c.EventCatalogEntry{"work.received": {Payload: c.EventPayloadSpec{
			Properties: map[string]c.EventFieldSpec{
				"text": {Type: "text"}, "number": {Type: "numeric"}, "dynamic": {Type: "json"},
				"bad_record": {Type: "TextRecord"}, "good_record": {Type: "Record"},
				"optional_record": {Type: "OptionalText"}, "nested_record": {Type: "NestedText"},
			},
			Required: []string{"text", "number", "dynamic", "bad_record", "good_record", "optional_record", "nested_record"},
		}}},
		Nodes: map[string]c.SystemNodeContract{"observer": {EventHandlers: map[string]c.SystemNodeEventHandler{
			"work.received": {DataAccumulation: c.WorkflowDataAccumulation{Writes: writes}},
		}}},
	}
	return Run(context.Background(), compileBootverifyRootSource(bundle), Options{})
}
