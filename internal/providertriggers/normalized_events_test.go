package providertriggers

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
	runtimeprovideroutput "github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	"github.com/division-sh/swarm/internal/runtime/eventschema"
	"github.com/division-sh/swarm/internal/runtime/triggergeneration"
)

func TestNormalizedEventManifestPublishesRawAndTypedFlatEvent(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.NormalizedEvents[0].Fields["number"] = NormalizedEventFieldProjection{
		From: "message.number", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("number")),
	}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	delivery, err := manifest.Accept(Request{
		Target: Target{},
		Payload: map[string]any{
			"update_id": json.Number("123"),
			"message": map[string]any{
				"message_id": json.Number("7"),
				"chat":       map[string]any{"id": json.Number("9007199254740993")},
				"text":       "hello",
				"number":     json.Number("1e3"),
			},
		},
	})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if len(delivery.Events) != 2 {
		t.Fatalf("events = %#v, want raw plus normalized", delivery.Events)
	}
	if delivery.Events[0].Kind != OutputKindRaw || delivery.Events[0].Name != "inbound.telegram.raw" {
		t.Fatalf("raw event = %#v", delivery.Events[0])
	}
	normalized := delivery.Events[1]
	if normalized.Kind != OutputKindNormalized || normalized.Name != "inbound.telegram.text_message" {
		t.Fatalf("normalized event = %#v", normalized)
	}
	if got := normalized.Payload["chat_id"]; got != "9007199254740993" {
		t.Fatalf("chat_id = %#v, want lossless text", got)
	}
	if got := normalized.Payload["message_id"]; got != json.Number("7") {
		t.Fatalf("message_id = %#v, want JSON number", got)
	}
	if got := normalized.Payload["text"]; got != "hello" {
		t.Fatalf("text = %#v", got)
	}
	if got := normalized.Payload["number"]; got != json.Number("1e3") {
		t.Fatalf("number = %#v, want the original JSON numeric lexeme", got)
	}
}

func TestCompiledPackPlanOwnsNormalizedOutputAuthorization(t *testing.T) {
	manifest := normalizedEventTestManifest()
	catalog, err := NewCatalogSnapshotFromAdmittedBodies(manifest.mustAdmit())
	if err != nil {
		t.Fatalf("NewCatalogSnapshot: %v", err)
	}
	entry, _ := catalog.EntryByProvider("telegram")
	identity := entry.Identity
	plan, err := catalog.CompileAdmission(CompileAdmissionRequest{
		Alias: "chat", Provider: "telegram",
	})
	if err != nil {
		t.Fatalf("CompileAdmission: %v", err)
	}
	delivery, err := plan.Accept(Request{
		Target: Target{},
		Payload: map[string]any{
			"update_id": json.Number("123"),
			"message": map[string]any{
				"message_id": json.Number("7"),
				"chat":       map[string]any{"id": json.Number("42")},
				"text":       "hello",
			},
		},
	})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if len(delivery.Events) != 2 || !delivery.Events[0].Authorization.Empty() {
		t.Fatalf("raw output authorization = %#v, want empty", delivery.Events)
	}
	got := delivery.Events[1].Authorization
	if !got.Valid() || got.Provider() != "telegram" || got.Event() != "inbound.telegram.text_message" ||
		got.PackID() != identity.ID || got.PackVersion() != identity.Version ||
		got.ManifestHash() != identity.ManifestHash || !got.Generation().Equal(catalog.Generation()) {
		t.Fatalf("normalized output authorization = %#v, want compiled pack identity/generation", got)
	}
	if err := catalog.VerifyProviderOutputAuthorization(got); err != nil {
		t.Fatalf("VerifyProviderOutputAuthorization: %v", err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization
	}{
		{name: "provider", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization("telegram-stale", a.Event(), a.PackID(), a.PackVersion(), a.ManifestHash(), a.Generation())
		}},
		{name: "event", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization(a.Provider(), "inbound.telegram.edited_message", a.PackID(), a.PackVersion(), a.ManifestHash(), a.Generation())
		}},
		{name: "pack id", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization(a.Provider(), a.Event(), "provider.telegram.stale", a.PackVersion(), a.ManifestHash(), a.Generation())
		}},
		{name: "pack version", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization(a.Provider(), a.Event(), a.PackID(), "0.9.0", a.ManifestHash(), a.Generation())
		}},
		{name: "manifest hash", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization(a.Provider(), a.Event(), a.PackID(), a.PackVersion(), "sha256:"+strings.Repeat("d", 64), a.Generation())
		}},
		{name: "catalog generation", mutate: func(a runtimeprovideroutput.Authorization) runtimeprovideroutput.Authorization {
			return runtimeprovideroutput.MustAuthorization(a.Provider(), a.Event(), a.PackID(), a.PackVersion(), a.ManifestHash(), triggergeneration.FromCanonicalBytes([]byte("generation-stale")))
		}},
	} {
		t.Run("rejects "+tc.name+" mismatch", func(t *testing.T) {
			stale := tc.mutate(got)
			if err := catalog.VerifyProviderOutputAuthorization(stale); err == nil {
				t.Fatalf("VerifyProviderOutputAuthorization(%s mismatch) error = nil", tc.name)
			}
		})
	}
}

func TestNormalizedEventManifestUnmatchedPayloadPublishesRawOnly(t *testing.T) {
	manifest := normalizedEventTestManifest()
	delivery, err := manifest.Accept(Request{
		Target:  Target{},
		Payload: map[string]any{"update_id": json.Number("123"), "callback_query": map[string]any{"id": "callback-1"}},
	})
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if len(delivery.Events) != 1 || delivery.Events[0].Kind != OutputKindRaw {
		t.Fatalf("events = %#v, want raw only", delivery.Events)
	}
	if got := delivery.RequiredFieldOmissions(); len(got) != 0 {
		t.Fatalf("omitted when produced warnings: %+v", got)
	}
	for _, mode := range []string{"match", "mismatch"} {
		t.Run(mode, func(t *testing.T) {
			manifest.NormalizedEvents[0].When.Equals = map[string]string{"mode": "match"}
			delivery, err := manifest.Accept(Request{Payload: map[string]any{
				"mode": mode, "message": map[string]any{"chat": map[string]any{"id": json.Number("42")}, "text": nil},
			}})
			if err != nil || len(delivery.Events) != 1 || delivery.Events[0].Kind != OutputKindRaw {
				t.Fatalf("omission changed acceptance or raw-only output: %+v, %v", delivery, err)
			}
			var want []RequiredFieldOmission
			if mode == "match" {
				want = []RequiredFieldOmission{
					{Event: "inbound.telegram.text_message", Field: "message_id"},
					{Event: "inbound.telegram.text_message", Field: "text"},
				}
			}
			if got := delivery.RequiredFieldOmissions(); !slices.Equal(got, want) {
				t.Fatalf("omissions = %+v, want %+v", got, want)
			}
		})
	}
}

func TestNormalizedEventTypePredicateRequiresAndUsesAdmittedHeader(t *testing.T) {
	fixture := normalizedEventTestManifest()
	fixture.NormalizedEvents[0].When.EventType = "orders_create"
	for _, source := range []ValueSource{{Literal: "orders_create", Required: true}, {JSONPath: "$.event_type", Required: true}} {
		fixture.EventType = source
		if err := fixture.Validate(); err == nil || !strings.Contains(err.Error(), "event_type.header source") {
			t.Fatalf("non-header event_type source admitted: %v", err)
		}
	}
	fixture.EventType = ValueSource{Header: "X-Event-Type", Required: true}
	manifest := fixture.mustAdmit()
	for _, tc := range []struct {
		header string
		want   int
	}{{"orders/create", 3}, {"orders/updated", 0}} {
		delivery, err := manifest.Accept(Request{
			Headers: http.Header{"X-Event-Type": {tc.header}},
			Payload: map[string]any{"event_type": "orders_create"},
		})
		if err != nil || len(delivery.Events) != 1 || len(delivery.RequiredFieldOmissions()) != tc.want {
			t.Fatalf("header %s: outputs=%v omissions=%v err=%v, want one raw and %d omissions", tc.header, delivery.Events, delivery.RequiredFieldOmissions(), err, tc.want)
		}
	}
}

func TestNormalizedEventManifestRejectsOverlappingBranchesAtLoad(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.NormalizedEvents = append(manifest.NormalizedEvents, NormalizedEventManifest{
		Event: "message_copy",
		Fields: map[string]NormalizedEventFieldProjection{
			"text": {From: "message.text", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string"))},
		},
	})
	err := manifest.Validate()
	if err == nil || !strings.Contains(err.Error(), "can match the same payload") || !strings.Contains(err.Error(), "when.absent") {
		t.Fatalf("Validate error = %v, want overlap teaching error", err)
	}
	manifest.NormalizedEvents[1].When.Absent = []string{"message.chat"}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("mutually exclusive manifest rejected: %v", err)
	}
}

func TestNormalizedEventPlanRejectsForcedRuntimeMultiMatch(t *testing.T) {
	manifest := normalizedEventTestManifest()
	plan := compileTriggerTestPlan(t, manifest.mustAdmit())
	manifest.NormalizedEvents = append(manifest.NormalizedEvents, NormalizedEventManifest{
		Event: "message_copy",
		Fields: map[string]NormalizedEventFieldProjection{
			"text": {From: "message.text", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string"))},
		},
	})
	// Exercise the runtime guard with an intentionally corrupted private plan.
	plan.manifest.value.definition.outputs = manifestDefinition(manifest).OutputManifest()
	_, err := plan.Accept(Request{
		Target: Target{},
		Payload: map[string]any{
			"update_id": json.Number("123"),
			"message": map[string]any{
				"message_id": json.Number("7"), "chat": map[string]any{"id": json.Number("42")}, "text": "hello",
			},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "matched multiple branches") {
		t.Fatalf("Accept error = %v, want forced runtime multi-match rejection", err)
	}
}

func TestAdmittedSemanticDigestRetainsRedactedConsumedValues(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.RedactKeys = []string{"text"}
	catalog, err := NewCatalogSnapshotFromAdmittedBodies(
		manifest.mustAdmit(),
	)
	if err != nil {
		t.Fatalf("NewCatalogSnapshot: %v", err)
	}
	plan, err := catalog.CompileAdmission(CompileAdmissionRequest{
		Alias: "chat", Provider: "telegram",
	})
	if err != nil {
		t.Fatalf("CompileAdmission: %v", err)
	}
	request := Request{
		Target: Target{},
		Payload: map[string]any{
			"update_id": json.Number("123"),
			"message": map[string]any{
				"message_id": json.Number("7"), "chat": map[string]any{"id": json.Number("42")}, "text": "first",
			},
		},
	}
	first, err := plan.AdmitRequest(request)
	if err != nil {
		t.Fatalf("AdmitRequest(first): %v", err)
	}
	request.Payload.(map[string]any)["message"].(map[string]any)["text"] = "second"
	second, err := plan.AdmitRequest(request)
	if err != nil {
		t.Fatalf("AdmitRequest(second): %v", err)
	}
	if first.SemanticContentDigest() == second.SemanticContentDigest() {
		t.Fatal("semantic digest collapsed a changed redacted value consumed by normalized projection")
	}
}

func TestNormalizedEventManifestRejectsHostileProjectionSyntax(t *testing.T) {
	for _, path := range []string{"$.message.text", "message..text", "message[0].text", "message.text == 'x'"} {
		t.Run(path, func(t *testing.T) {
			manifest := normalizedEventTestManifest()
			field := manifest.NormalizedEvents[0].Fields["text"]
			field.From = path
			manifest.NormalizedEvents[0].Fields["text"] = field
			if err := manifest.Validate(); err == nil {
				t.Fatalf("Validate accepted hostile path %q", path)
			}
		})
	}
}

func TestNormalizedEventReadsLiteralBodyRoots(t *testing.T) {
	for _, root := range []string{"event", "payload", "entity", "_entity"} {
		t.Run(root, func(t *testing.T) {
			path := root + ".text"
			if _, err := runtimepaths.ParseStrictRelative(path); err == nil {
				t.Fatalf("ordinary relative paths began accepting %s as a root", root)
			}
			manifest := normalizedEventTestManifest()
			output := &manifest.NormalizedEvents[0]
			field := output.Fields["text"]
			field.From = path
			output.Fields["text"] = field
			output.When = NormalizedEventWhen{
				Exists: []string{root + ".status"},
				Absent: []string{root + ".deleted"},
				Equals: map[string]string{root + ".status": "open"},
				OneOf:  map[string][]string{root + ".kind": {"message"}},
			}
			delivery, err := manifest.Accept(Request{Payload: map[string]any{
				"message": map[string]any{"message_id": json.Number("7"), "chat": map[string]any{"id": json.Number("42")}, "text": "wrong body field"},
				root:      map[string]any{"text": "literal body field", "status": "open", "kind": "message"},
			}})
			if err != nil || len(delivery.Events) != 2 || delivery.Events[1].Payload["text"] != "literal body field" {
				t.Fatalf("literal path %s did not resolve on the provider body: %+v, %v", path, delivery, err)
			}
		})
	}
}

func TestNormalizedEventManifestRejectsRetiredTypeSpelling(t *testing.T) {
	_, err := parseManifestStrict([]byte(`
provider: telegram
normalized_events:
  - event: inbound.telegram.text_message
    fields:
      text:
        from: message.text
        type: text
`))
	if err == nil || !strings.Contains(err.Error(), `field "type" is not supported`) || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("parseManifestStrict error = %v, want retired type spelling rejection", err)
	}
}

func TestNormalizedEventManifestRejectsRawTemplateCollision(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.Provider = "github"
	manifest.EventName = EventNameManifest{Template: "{event_type}"}
	manifest.NormalizedEvents[0].Event = "push"
	err := manifest.Validate()
	if err == nil || !strings.Contains(err.Error(), "collides with the raw event-name policy") {
		t.Fatalf("Validate error = %v, want raw-template collision rejection", err)
	}
}

func TestNormalizedEventManifestRejectsNonCanonicalFieldNames(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.NormalizedEvents[0].Fields[" text "] = manifest.NormalizedEvents[0].Fields["text"]
	delete(manifest.NormalizedEvents[0].Fields, "text")
	err := manifest.Validate()
	if err == nil || !strings.Contains(err.Error(), "invalid normalized field name") {
		t.Fatalf("Validate error = %v, want non-canonical field-name rejection", err)
	}
}

func TestNormalizedEventPlanRejectsCompositeSchemaMismatchesWithPackProvenance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		schema   runtimecontracts.ToolInputSchema
		value    any
		wantPart string
		wantPath string
	}{
		{name: "array", schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("array"), runtimecontracts.ToolSchemaItems(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string")))), value: []any{"ok", json.Number("2")}, wantPart: "$[1] must be string", wantPath: "$.raw[1]"},
		{name: "object", schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject, runtimecontracts.ToolSchemaProperties(map[string]runtimecontracts.ToolInputSchema{"id": runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaInteger)}), runtimecontracts.ToolSchemaRequired("id")), value: map[string]any{"id": "not-an-integer"}, wantPart: "$.id must be integer", wantPath: "$.raw.id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := normalizedEventTestManifest()
			field := manifest.NormalizedEvents[0].Fields["raw"]
			field.Schema = tc.schema
			field.From = "message.raw"
			field.Optional = false
			manifest.NormalizedEvents[0].Fields["raw"] = field
			entry := CatalogEntry{
				Manifest: manifest.mustAdmit(),
				Identity: PackIdentity{
					ID: "provider.telegram", Version: "1.0.0",
					ManifestHash: "sha256:" + strings.Repeat("a", 64), Provenance: "platform",
				},
				Source: "test",
			}
			catalog, err := NewCatalogSnapshotFromAdmittedBodies(entry.Manifest)
			if err != nil {
				t.Fatalf("NewCatalogSnapshot: %v", err)
			}
			plan, err := catalog.CompileAdmission(CompileAdmissionRequest{
				Alias: "chat", Provider: "telegram",
			})
			if err != nil {
				t.Fatalf("CompileAdmission: %v", err)
			}
			_, err = plan.Accept(Request{
				Target: Target{},
				Payload: map[string]any{
					"update_id": json.Number("123"),
					"message": map[string]any{
						"message_id": json.Number("7"),
						"chat":       map[string]any{"id": json.Number("42")},
						"text":       "hello", "raw": tc.value,
					},
				},
			})
			for _, want := range []string{"pack telegram", "version=1.0.0", "manifest_hash=sha256:", "inbound.telegram.text_message", "path " + fmt.Sprintf("%q", tc.wantPath), tc.wantPart} {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("Accept error = %v, want %q", err, want)
				}
			}
			var violation *eventschema.Violation
			if !errors.As(err, &violation) {
				t.Fatalf("projection lost its typed schema cause: %v", err)
			}
			for _, wrapped := range []error{err, fmt.Errorf("outer: %w", err), errors.Join(err, err)} {
				if path, valid := NormalizedInputValidationPath(wrapped); !valid || path != tc.wantPath {
					t.Fatalf("normalized validation path=%q valid=%t error=%v", path, valid, wrapped)
				}
			}
			independent := errors.New("independent cleanup/store failure")
			var internal Error
			if !errors.As(err, &internal) {
				t.Fatal("projection lost its provider error")
			}
			internal.Status = 503
			for _, other := range []error{badRequest("invalid request"), NormalizationError{Path: tc.wantPath, Cause: violation.Error()},
				Error{Status: 400, cause: &NormalizationError{Path: tc.wantPath, Cause: "conversion failed"}},
				internal, errors.Join(err, independent), errors.Join(independent, err), fmt.Errorf("outer: %w", errors.Join(err, independent))} {
				if path, valid := NormalizedInputValidationPath(other); valid {
					t.Fatalf("non-validation failure acquired schema classification: path=%q error=%v", path, other)
				}
			}
		})
	}
}

func TestNormalizedEventManifestRejectsMissingOutputSchemaWithPackProvenance(t *testing.T) {
	_, err := ParseManifest([]byte("provider: telegram\nevent_name: {literal: inbound.telegram}\nnormalized_events:\n  - event: inbound.telegram.text_message\n    fields:\n      text: {from: message.text}\n"))
	for _, want := range []string{"trigger.yaml", "normalized_events", "schema"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("BODY admission error = %v, want %q", err, want)
		}
	}
}

func TestNormalizedEventManifestRejectsImplicitAndUnknownConversions(t *testing.T) {
	manifest := normalizedEventTestManifest()
	field := manifest.NormalizedEvents[0].Fields["chat_id"]
	field.Convert = "stringify"
	manifest.NormalizedEvents[0].Fields["chat_id"] = field
	if err := manifest.Validate(); err == nil || !strings.Contains(err.Error(), "want one of number_to_text, text_enum_map") {
		t.Fatalf("Validate error = %v, want closed conversion rejection", err)
	}

	manifest = normalizedEventTestManifest()
	field = manifest.NormalizedEvents[0].Fields["chat_id"]
	field.Convert = ""
	manifest.NormalizedEvents[0].Fields["chat_id"] = field
	_, err := manifest.Accept(Request{
		Target: Target{},
		Payload: map[string]any{"message": map[string]any{
			"message_id": json.Number("7"), "chat": map[string]any{"id": json.Number("42")}, "text": "hello",
		}},
	})
	if err == nil || !strings.Contains(err.Error(), "must be string") {
		t.Fatalf("Accept error = %v, want implicit conversion rejection", err)
	}
}

func TestNormalizedEventFinitePredicateAndTextEnumMap(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.NormalizedEvents[0].Fields["conversation_scope"] = NormalizedEventFieldProjection{
		From: "message.chat.type",
		Schema: runtimecontracts.MustToolInputSchema(
			runtimecontracts.ToolSchemaKind("string"),
			runtimecontracts.ToolSchemaEnum("direct", "shared"),
		),
		Convert: normalizedFieldConvertTextEnumMap,
		Values:  map[string]string{"private": "direct", "group": "shared", "supergroup": "shared"},
	}
	manifest.NormalizedEvents[0].When.OneOf = map[string][]string{
		"message.chat.type": {"private", "group", "supergroup"},
	}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	for _, tc := range []struct {
		name      string
		kind      any
		wantScope string
		wantRaw   bool
	}{
		{name: "private", kind: "private", wantScope: "direct"},
		{name: "group", kind: "group", wantScope: "shared"},
		{name: "supergroup", kind: "supergroup", wantScope: "shared"},
		{name: "unsupported exact text", kind: "channel", wantRaw: true},
		{name: "non-text", kind: json.Number("1"), wantRaw: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delivery, err := manifest.Accept(Request{
				Target: Target{},
				Payload: map[string]any{
					"update_id": json.Number("123"),
					"message": map[string]any{
						"message_id": json.Number("7"),
						"chat":       map[string]any{"id": json.Number("42"), "type": tc.kind},
						"text":       "hello",
					},
				},
			})
			if err != nil {
				t.Fatalf("Accept: %v", err)
			}
			if tc.wantRaw {
				if len(delivery.Events) != 1 || delivery.Events[0].Kind != OutputKindRaw {
					t.Fatalf("events = %#v, want raw only", delivery.Events)
				}
				return
			}
			if len(delivery.Events) != 2 || delivery.Events[1].Payload["conversation_scope"] != tc.wantScope {
				t.Fatalf("events = %#v, want normalized scope %q", delivery.Events, tc.wantScope)
			}
		})
	}
}

func TestNormalizedEventFiniteSemanticsFailClosedAtAdmission(t *testing.T) {
	stringSchema := runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string"))
	integerSchema := runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("integer"))
	for _, tc := range []struct {
		name  string
		field NormalizedEventFieldProjection
		oneOf map[string][]string
		want  string
	}{
		{name: "values without conversion", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema, Values: map[string]string{"private": "direct"}}, want: "values require convert"},
		{name: "number conversion values", field: NormalizedEventFieldProjection{From: "message.chat.id", Schema: stringSchema, Convert: runtimecontracts.FieldProjectionConvertNumberToText, Values: map[string]string{"1": "one"}}, want: "values require convert"},
		{name: "map missing values", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema, Convert: normalizedFieldConvertTextEnumMap}, want: "requires values"},
		{name: "map non-string output", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: integerSchema, Convert: normalizedFieldConvertTextEnumMap, Values: map[string]string{"private": "direct"}}, want: "requires a string output schema"},
		{name: "map noncanonical input", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema, Convert: normalizedFieldConvertTextEnumMap, Values: map[string]string{" private": "direct"}}, want: "exact non-empty text"},
		{name: "map noncanonical output", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema, Convert: normalizedFieldConvertTextEnumMap, Values: map[string]string{"private": " direct"}}, want: "exact non-empty text"},
		{name: "map output outside enum", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string"), runtimecontracts.ToolSchemaEnum("direct", "shared")), Convert: normalizedFieldConvertTextEnumMap, Values: map[string]string{"private": "private"}}, want: "invalid enum"},
		{name: "one-of hostile path", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema}, oneOf: map[string][]string{"$.message.chat.type": {"private"}}, want: "must not use JSONPath syntax"},
		{name: "one-of empty", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema}, oneOf: map[string][]string{"message.chat.type": nil}, want: "requires at least one value"},
		{name: "one-of noncanonical", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema}, oneOf: map[string][]string{"message.chat.type": {" private"}}, want: "exact non-empty text"},
		{name: "one-of duplicate", field: NormalizedEventFieldProjection{From: "message.chat.type", Schema: stringSchema}, oneOf: map[string][]string{"message.chat.type": {"private", "private"}}, want: "duplicates value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := normalizedEventTestManifest()
			manifest.NormalizedEvents[0].Fields["scope"] = tc.field
			manifest.NormalizedEvents[0].When.OneOf = tc.oneOf
			if err := manifest.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestNormalizedEventFiniteSemanticsAreDeeplyImmutable(t *testing.T) {
	manifest := normalizedEventTestManifest()
	manifest.NormalizedEvents[0].Fields["scope"] = NormalizedEventFieldProjection{
		From: "message.chat.type", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string")),
		Convert: normalizedFieldConvertTextEnumMap, Values: map[string]string{"private": "direct"},
	}
	manifest.NormalizedEvents[0].When.OneOf = map[string][]string{"message.chat.type": {"private"}}
	catalog, err := NewCatalogSnapshotFromAdmittedBodies(
		manifest.mustAdmit(),
	)
	if err != nil {
		t.Fatalf("NewCatalogSnapshot: %v", err)
	}
	plan, err := catalog.CompileAdmission(CompileAdmissionRequest{
		Alias: "chat", Provider: "telegram"})
	if err != nil {
		t.Fatalf("CompileAdmission: %v", err)
	}

	outputs := plan.Outputs()
	for index := range outputs {
		if outputs[index].Event != "inbound.telegram.text_message" {
			continue
		}
		field := outputs[index].Fields["scope"]
		field.Values["private"] = "mutated"
		outputs[index].Fields["scope"] = field
		outputs[index].When.OneOf["message.chat.type"][0] = "mutated"
		outputs[index].authoredWhen.OneOf["message.chat.type"][0] = "mutated"
	}
	for _, output := range plan.Outputs() {
		if output.Event != "inbound.telegram.text_message" {
			continue
		}
		if output.Fields["scope"].Values["private"] != "direct" || output.When.OneOf["message.chat.type"][0] != "private" ||
			output.authoredWhen.OneOf["message.chat.type"][0] != "private" {
			t.Fatalf("plan output shared finite semantic state: %#v", output)
		}
	}
}

func TestNormalizedEventRequiresExactValueDisjointness(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		values     []string
		exclusive  bool
	}{
		{"disjoint", "message.chat.type", []string{"group"}, true},
		{"overlap", "message.chat.type", []string{"private", "group"}, false},
		{"different_paths", "message.sender.type", []string{"group"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := normalizedEventTestManifest()
			manifest.NormalizedEvents[0].When.OneOf = map[string][]string{"message.chat.type": {"private"}}
			candidate := manifest.NormalizedEvents[0]
			candidate.Event = "message_copy"
			candidate.When.OneOf = map[string][]string{tc.path: tc.values}
			manifest.NormalizedEvents = append(manifest.NormalizedEvents, candidate)
			if err := manifest.Validate(); tc.exclusive && err != nil {
				t.Fatalf("disjoint exact values were refused: %v", err)
			} else if !tc.exclusive && (err == nil || !strings.Contains(err.Error(), "can match the same payload")) {
				t.Fatalf("unproved separation error = %v, want overlap refusal", err)
			}
		})
	}
}

func TestNormalizedEventCatalogDerivesSchemaAndCapabilities(t *testing.T) {
	manifest := normalizedEventTestManifest()
	entry := manifest.EventCatalogEntries()["inbound.telegram.text_message"]
	if entry.Payload.Properties["chat_id"].Type != "text" {
		t.Fatalf("catalog entry = %#v", entry)
	}
	if got := strings.Join(entry.Payload.Required, ","); got != "chat_id,message_id,text" {
		t.Fatalf("required = %q", got)
	}
	capabilities := DerivedCapabilities(manifest.mustAdmit())
	if got := strings.Join(capabilities.Can.EmitEvents, ","); got != "inbound.telegram.raw,inbound.telegram.text_message" {
		t.Fatalf("emit events = %q", got)
	}
}

func TestNormalizedEventSchemaRemainsExactThroughAdmissionCatalogAndRuntime(t *testing.T) {
	var exact runtimecontracts.ToolInputSchema
	if err := unmarshalToolTestYAML([]byte(`
type: object
required: [status, attempts]
properties:
  status:
    type: string
    pattern: ' approved $'
    enum: [' approved ']
  attempts:
    type: array
    minItems: 1
    items: {type: integer}
additionalProperties:
  type: boolean
`), &exact); err != nil {
		t.Fatalf("decode exact schema: %v", err)
	}
	manifest := normalizedEventTestManifest()
	raw := manifest.NormalizedEvents[0].Fields["raw"]
	raw.From = "message.raw"
	raw.Schema = exact
	raw.Optional = false
	manifest.NormalizedEvents[0].Fields["raw"] = raw
	if err := manifest.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	catalogEntries := manifest.EventCatalogEntries()
	field := catalogEntries["inbound.telegram.text_message"].Payload.Properties["raw"]
	if field.ExactSchema == nil {
		t.Fatalf("catalog flattened exact schema: %#v", field)
	}
	status, statusOK := field.ExactSchema.Property("status")
	attempts, attemptsOK := field.ExactSchema.Property("attempts")
	if !statusOK || !attemptsOK || status.Pattern() != " approved $" {
		t.Fatalf("catalog flattened exact schema: %#v", field)
	}
	if _, declared := attempts.EnumValues(); declared {
		t.Fatalf("attempts unexpectedly acquired enum authority: %#v", attempts)
	}
	registry := runtimecontracts.EventSchemaRegistryFromCatalog(catalogEntries)
	properties := registry["inbound.telegram.text_message"].Schema["properties"].(map[string]any)
	rawSchema := properties["raw"].(map[string]any)
	valid := map[string]any{"status": " approved ", "attempts": []any{json.Number("1")}, "urgent": true}
	if err := eventschema.ValidateValueAgainstSchema(rawSchema, valid); err != nil {
		t.Fatalf("runtime registry rejected exact value: %v", err)
	}
	for _, tc := range []struct {
		name  string
		value map[string]any
		want  string
	}{
		{name: "trimmed enum", value: map[string]any{"status": "approved", "attempts": []any{json.Number("1")}}, want: "invalid enum"},
		{name: "array item", value: map[string]any{"status": " approved ", "attempts": []any{"1"}}, want: "must be integer"},
		{name: "additional property", value: map[string]any{"status": " approved ", "attempts": []any{json.Number("1")}, "urgent": "true"}, want: "must be boolean"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := eventschema.ValidateValueAgainstSchema(rawSchema, tc.value); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateValueAgainstSchema error = %v, want %q", err, tc.want)
			}
		})
	}

	entry := CatalogEntry{
		Manifest: manifest.mustAdmit(),
		Identity: PackIdentity{ID: "provider.telegram", Version: "1.0.0", ManifestHash: "sha256:" + strings.Repeat("c", 64), Provenance: "platform"},
		Source:   "test",
	}
	catalog, err := NewCatalogSnapshotFromAdmittedBodies(entry.Manifest)
	if err != nil {
		t.Fatalf("NewCatalogSnapshot: %v", err)
	}
	plan, err := catalog.CompileAdmission(CompileAdmissionRequest{
		Alias: "chat", Provider: "telegram"})
	if err != nil {
		t.Fatalf("CompileAdmission: %v", err)
	}
	mutateExactStatusEnum := func(schema *runtimecontracts.ToolInputSchema) {
		mutated, err := schema.WithProperty("status", runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaString, runtimecontracts.ToolSchemaEnum("mutated")))
		if err != nil {
			t.Fatalf("mutate schema copy: %v", err)
		}
		*schema = mutated
	}
	descriptors := catalog.PackDescriptors()
	descriptorEvent := descriptors[0].Events["inbound.telegram.text_message"]
	descriptorField := descriptorEvent.Fields["raw"]
	mutateExactStatusEnum(&descriptorField.Schema)
	descriptorEvent.Fields["raw"] = descriptorField
	descriptors[0].Events["inbound.telegram.text_message"] = descriptorEvent
	descriptorSchema := catalog.PackDescriptors()[0].Events["inbound.telegram.text_message"].Fields["raw"].Schema
	descriptorStatus, _ := descriptorSchema.Property("status")
	if got := normalizedEventEnumText(t, descriptorStatus); got != " approved " {
		t.Fatalf("PackDescriptors shared enum node: %q", got)
	}
	outputs := plan.Outputs()
	for index := range outputs {
		if outputs[index].Event != "inbound.telegram.text_message" {
			continue
		}
		outputField := outputs[index].Fields["raw"]
		mutateExactStatusEnum(&outputField.Schema)
		outputs[index].Fields["raw"] = outputField
	}
	for _, output := range plan.Outputs() {
		if output.Event == "inbound.telegram.text_message" {
			outputStatus, _ := output.Fields["raw"].Schema.Property("status")
			if got := normalizedEventEnumText(t, outputStatus); got != " approved " {
				t.Fatalf("InboundAdmissionPlan.Outputs shared enum node: %q", got)
			}
		}
	}

	request := Request{Target: Target{}, Payload: map[string]any{
		"update_id": json.Number("123"),
		"message": map[string]any{
			"message_id": json.Number("7"), "chat": map[string]any{"id": json.Number("42")}, "text": "hello", "raw": valid,
		},
	}}
	if _, err := plan.Accept(request); err != nil {
		t.Fatalf("Accept exact normalized value: %v", err)
	}
	request.Payload.(map[string]any)["message"].(map[string]any)["raw"] = map[string]any{"status": "approved", "attempts": []any{json.Number("1")}}
	if _, err := plan.Accept(request); err == nil || !strings.Contains(err.Error(), "invalid enum") {
		t.Fatalf("Accept trimmed enum error = %v", err)
	}
}

func normalizedEventEnumText(t *testing.T, schema runtimecontracts.ToolInputSchema) string {
	t.Helper()
	values, declared := schema.EnumValues()
	if !declared || len(values) == 0 {
		t.Fatal("schema enum is missing")
	}
	value, ok := values[0].Interface().(string)
	if !ok {
		t.Fatalf("schema enum = %#v, want string", values[0].Interface())
	}
	return value
}

func normalizedEventTestManifest() triggerFixture {
	return triggerFixture{
		Provider:              "telegram",
		PayloadObjectRequired: true,
		DeliveryID:            ValueSource{Literal: "delivery-1", Required: true},
		EventType:             ValueSource{Literal: "update", Required: true},
		EventName:             EventNameManifest{Literal: "raw"},
		NormalizedEvents: []NormalizedEventManifest{{
			Event: "text_message",
			Fields: map[string]NormalizedEventFieldProjection{
				"chat_id":    {From: "message.chat.id", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string")), Convert: runtimecontracts.FieldProjectionConvertNumberToText},
				"text":       {From: "message.text", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string"))},
				"message_id": {From: "message.message_id", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("integer"))},
				"raw":        {From: "message", Schema: runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object")), Optional: true},
			},
		}},
	}
}
