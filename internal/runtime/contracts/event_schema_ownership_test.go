package contracts

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	runtimeeventschema "github.com/division-sh/swarm/internal/runtime/eventschema"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestCompiledConnectEventConsumerProjectionCensus(t *testing.T) {
	type manifestation struct {
		bundle          string
		from            string
		to              string
		event           string
		projectionField string
	}
	manifestations := []manifestation{
		{bundle: "fan-in/barrier", from: "ingress", to: "operating", event: "operating.report.requested", projectionField: "operating_instance_id"},
		{bundle: "fan-in/barrier", from: "operating", to: "portfolio", event: "operating.reported"},
		{bundle: "fan-in/stream", from: "ingress", to: "operating", event: "operating.report.requested", projectionField: "operating_id"},
		{bundle: "fan-in/stream", from: "operating", to: "portfolio", event: "operating.reported"},
		{bundle: "template-create-minted-key", from: "producer", to: "validator", event: "validation.requested", projectionField: "validation_case_id"},
		{bundle: "template-create-minted-key", from: "validator", to: "producer", event: "validation.started"},
		{bundle: "notify-all-children", from: "portfolio", to: "account", event: "account.registered"},
		{bundle: "notify-all-children", from: "portfolio", to: "account", event: "account.notify.requested"},
		{bundle: "parent-connect", from: "producer", to: "consumer", event: "work.ready"},
		{bundle: "template-select-existing", from: "producer", to: "account", event: "account.setup"},
		{bundle: "template-select-existing", from: "producer", to: "account", event: "account.ready"},
		{bundle: "template-reply", from: "initiator", to: "requester", event: "requester.setup"},
		{bundle: "template-reply", from: "initiator", to: "requester", event: "requester.requested"},
		{bundle: "template-reply", from: "requester", to: "provider", event: "provider.requested"},
		{bundle: "template-reply", from: "provider", to: "requester", event: "provider.replied"},
		{bundle: "template-select-or-create", from: "producer", to: "account", event: "account.ready"},
	}
	if len(manifestations) != 16 {
		t.Fatalf("manifestation census = %d, want 16", len(manifestations))
	}

	repo := repoRootForContractsTest(t)
	exact, projected := 0, 0
	for _, item := range manifestations {
		item := item
		t.Run(item.bundle+"/"+item.event, func(t *testing.T) {
			root := filepath.Join(repo, "examples", "routing", filepath.FromSlash(item.bundle))
			bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
			if err != nil {
				t.Fatalf("load %s: %v", item.bundle, err)
			}
			producer, _, ok := EventSchemaForFlowEvent(bundle, item.from, item.event)
			if !ok {
				t.Fatalf("producer %s schema %s missing", item.from, item.event)
			}
			consumer, _, ok := EventSchemaForFlowEvent(bundle, item.to, item.event)
			if !ok {
				t.Fatalf("consumer %s projection %s missing", item.to, item.event)
			}
			producerBytes := canonicalEventSchemaBytes(t, producer)
			consumerBytes := canonicalEventSchemaBytes(t, consumer)
			if item.projectionField == "" {
				exact++
				if !bytes.Equal(producerBytes, consumerBytes) {
					t.Fatalf("consumer event schema differs from producer-owned schema: producer=%s consumer=%s", producerBytes, consumerBytes)
				}
				return
			}
			projected++
			if bytes.Equal(producerBytes, consumerBytes) {
				t.Fatalf("compiled receiver projection %s did not change the acceptance schema", item.projectionField)
			}
			properties, _ := consumer.Schema["properties"].(map[string]any)
			field, _ := properties[item.projectionField].(map[string]any)
			if field["type"] != "string" || field["format"] != "uuid" {
				t.Fatalf("compiled receiver projection %s = %#v, want intrinsic uuid schema", item.projectionField, field)
			}
			if !stringSliceContains(eventSchemaRequired(consumer.Schema), item.projectionField) {
				t.Fatalf("compiled receiver projection %s is not required in %#v", item.projectionField, consumer.Schema)
			}
			if item.bundle == "fan-in/barrier" {
				for _, schema := range []map[string]any{producer.Schema, consumer.Schema} {
					properties, _ := schema["properties"].(map[string]any)
					business, _ := properties["operating_id"].(map[string]any)
					if business["type"] != "string" || business["format"] != nil || !stringSliceContains(eventSchemaRequired(schema), "operating_id") {
						t.Fatalf("finite business contributor must remain required authored text, not an intrinsic projection: %#v", schema)
					}
				}
			}
		})
	}
	if exact != 13 || projected != 3 {
		t.Fatalf("consumer schema classes exact=%d projected=%d, want 13/3", exact, projected)
	}
}

func TestConnectedOutputBindingCompilesProducerSchemaIntoReceiverPin(t *testing.T) {
	repo := repoRootForContractsTest(t)
	t.Run("late imported rename", func(t *testing.T) {
		root := t.TempDir()
		for _, flow := range []string{".", "producer", "consumer"} {
			writeFixtureFile(t, filepath.Join(root, flow, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		}
		writeFixtureFile(t, filepath.Join(root, "schema.yaml"), "inputs: [root_received]\nconnect:\n  - {event: work.ready, from: producer, to: consumer, rename: received}\n  - {event: work.ready, from: producer, to: ., rename: root_received}\n")
		writeFixtureFile(t, filepath.Join(root, "producer/schema.yaml"), "outputs: [work.ready]\n")
		writeFixtureFile(t, filepath.Join(root, "consumer/schema.yaml"), "inputs: [received]\n")
		writeFixtureFile(t, filepath.Join(root, "consumer/events.yaml"), "received:\n  value: text\n")
		bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
		if err != nil {
			t.Fatal(err)
		}
		original, _ := bundle.FlowInputEventPin("consumer", "received")
		if _, bound := original.ProducerEventSchema(); bound {
			t.Fatal("unavailable provider schema was invented during initial compilation")
		}
		schema, err := CompileImportedEventSchema("producer", "work.ready", EventCatalogEntry{Payload: EventPayloadSpec{
			Type: "object", Properties: map[string]EventFieldSpec{"value": {Type: "text"}}, Required: []string{"value"},
		}}, CompiledEventSchemaSource{Layer: "provider_trigger_pack", File: "producer/provider/trigger.yaml"})
		if err != nil {
			t.Fatal(err)
		}
		output, _ := bundle.FlowOutputEventPin("producer", "work.ready")
		output, err = output.BindImportedEventSchema(schema)
		if err != nil {
			t.Fatal(err)
		}
		bound, err := bundle.BindConnectedProviderInputPins(map[string][]CompiledFlowOutputPin{"producer": {output}})
		if err != nil {
			t.Fatal(err)
		}
		for flow, event := range map[string]string{"consumer": "received", ".": "root_received"} {
			if len(bound[flow]) != 1 || bound[flow][0].EventType() != event {
				t.Fatalf("receiver coordinate changed: %s %+v", flow, bound[flow])
			}
			pin := bound[flow][0]
			got, found := pin.ProducerEventSchema()
			before, _ := bundle.FlowInputEventPin(flow, event)
			if !found || got.value != schema.value || pin.Provenance() != before.Provenance() || pin.Digest() == before.Digest() {
				t.Fatalf("receiver %s lost exact producer/provenance/digest", flow)
			}
			if _, changed := before.ProducerEventSchema(); changed {
				t.Fatal("late binding mutated the original compiled pin")
			}
		}
		late := *bundle
		late.Semantics.flowInputEventPins = bound
		late.Semantics.flowOutputEventPins = map[string][]CompiledFlowOutputPin{"producer": {output}}
		if err := CompileConnectionInputs(&late, &late).ValidateBindings(); err != nil {
			t.Fatalf("compatible provider evidence did not replace inheritance: %v", err)
		}
		incompatible, err := CompileImportedEventSchema("producer", "work.ready", EventCatalogEntry{Payload: EventPayloadSpec{
			Type: "object", Required: []string{"value"}, Properties: map[string]EventFieldSpec{"value": {Type: "integer"}},
		}}, CompiledEventSchemaSource{Layer: "provider_trigger_pack", File: "producer/provider/trigger.yaml"})
		if err != nil {
			t.Fatal(err)
		}
		unbound, _ := bundle.FlowOutputEventPin("producer", "work.ready")
		wrong, err := unbound.BindImportedEventSchema(incompatible)
		if err != nil {
			t.Fatal(err)
		}
		late.Semantics.flowOutputEventPins = map[string][]CompiledFlowOutputPin{"producer": {wrong}}
		if err := CompileConnectionInputs(&late, &late).ValidateBindings(); err == nil || !strings.Contains(err.Error(), "payload.value") {
			t.Fatalf("compiled incompatible provider was hidden by inherited evidence: %v", err)
		}
		foreign, err := CompileFlowOutputPin(FlowPinCompilationContext{FlowID: "consumer", FlowPath: "consumer", SourceFile: "consumer/schema.yaml", EventSchema: schema}, FlowOutputEventPin{Event: "work.ready"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bundle.BindConnectedProviderInputPins(map[string][]CompiledFlowOutputPin{"producer": {foreign}}); err == nil || !strings.Contains(err.Error(), "foreign output schema evidence") {
			t.Fatalf("caller map key supplied producer authority: %v", err)
		}
	})
	root := canonicalrouting.CopyExample(t, canonicalrouting.ParentConnect)
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	row, found, conflict := connectedEventSchemaOwnershipRow(bundle, "consumer", "work.ready")
	if !found || conflict != nil {
		t.Fatalf("connected producer row = found:%t conflict:%v row:%#v", found, conflict, row)
	}
	if row.producerFlowID != "producer" || row.producerName != "producer/work.ready" {
		t.Fatalf("connected producer = flow:%q declaration:%q, want producer/work.ready", row.producerFlowID, row.producerName)
	}
	pins := bundle.FlowInputEventPins("consumer")
	if len(pins) != 1 {
		t.Fatalf("consumer input pins = %#v, want exact work.ready input", pins)
	}
	for _, pin := range pins {
		if pin.EventType() != "work.ready" {
			continue
		}
		schema, ok := pin.ProducerEventSchema()
		if !ok || schema.EventName() != "producer/work.ready" {
			t.Fatalf("work.ready receiver schema = %#v, found=%t", schema, ok)
		}
		return
	}
	t.Fatal("consumer work.ready input pin not found")
}

func TestConnectedEventSilentSenderRequiresOneReceiverDescription(t *testing.T) {
	repo := repoRootForContractsTest(t)
	for _, mode := range []string{"one", "equal", "unequal"} {
		t.Run(mode, func(t *testing.T) {
			root := canonicalrouting.CopyExample(t, canonicalrouting.ParentConnect)
			if err := os.Remove(filepath.Join(root, "producer/events.yaml")); err != nil {
				t.Fatal(err)
			}
			writeFixtureFile(t, filepath.Join(root, "consumer/events.yaml"), "work.ready:\n  work_id: text?\n")
			if mode != "one" {
				copyTree(t, filepath.Join(root, "consumer"), filepath.Join(root, "other"))
				schema, err := os.ReadFile(filepath.Join(root, "schema.yaml"))
				if err != nil {
					t.Fatal(err)
				}
				writeFixtureFile(t, filepath.Join(root, "schema.yaml"), string(schema)+"  - {event: work.ready, from: producer, to: other}\n")
				if mode == "unequal" {
					writeFixtureFile(t, filepath.Join(root, "other/events.yaml"), "work.ready:\n  work_id: uuid?\n")
				}
			}
			bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
			if mode == "unequal" {
				if err == nil || !contractErrorContains(err, "describe the event at sender") ||
					!contractErrorContains(err, "consumer/events.yaml") || !contractErrorContains(err, "other/events.yaml") {
					t.Fatalf("conflicting descriptions not reported: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			sent, found, err := bundle.ResolveEffectiveCompiledFlowEventSchema("producer", "work.ready")
			if !found || err != nil || sent.Source().File != "consumer/events.yaml" {
				t.Fatalf("silent sender lost the agreed receiver description: %v %t %v", sent.Source(), found, err)
			}
		})
	}
}

func TestConnectedSchemaReadersUseRetainedReceiverCoordinates(t *testing.T) {
	repo := repoRootForContractsTest(t)
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, canonicalrouting.CopyExample(t, canonicalrouting.ParentConnect), DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	want, found, conflict := connectedEventSchemaOwnershipRow(bundle, "consumer", "consumer/work.ready")
	if !found || conflict != nil {
		t.Fatal("missing initial qualified receiver binding")
	}
	pin, ok := bundle.flowInputEventPinForResolvedEvent("consumer", "consumer/work.ready")
	if !ok {
		t.Fatal("missing initial qualified input pin")
	}
	bundle.Semantics.CompositionConnects = nil
	for _, view := range bundle.FlowTree.ByID {
		view.Path = "unrelated"
		view.Events = nil
		view.Schema.Pins = FlowPins{}
	}
	for _, event := range []string{"work.ready", "consumer/work.ready"} {
		got, found, conflict := connectedEventSchemaOwnershipRow(bundle, "consumer", event)
		if !found || conflict != nil || !sameEventSchemaProducerOwner(got, want) {
			t.Fatalf("%s lost retained ownership: found=%t conflict=%v", event, found, conflict)
		}
		gotPin, ok := bundle.flowInputEventPinForResolvedEvent("consumer", event)
		if !ok || gotPin.value != pin.value {
			t.Fatalf("%s reconstructed or lost input binding", event)
		}
	}
	for _, event := range []string{"unrelated/work.ready", "producer/work.ready", "absent.event"} {
		if _, found, _ := connectedEventSchemaOwnershipRow(bundle, "consumer", event); found {
			t.Fatalf("raw metadata invented receiver ownership for %s", event)
		}
		if _, found := bundle.flowInputEventPinForResolvedEvent("consumer", event); found {
			t.Fatalf("raw metadata invented input binding for %s", event)
		}
	}
}

func TestConnectedSchemaReadersCannotRecompileMissingIndex(t *testing.T) {
	repo := repoRootForContractsTest(t)
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, canonicalrouting.CopyExample(t, canonicalrouting.ParentConnect), DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	if len(bundle.eventOwnership) == 0 {
		t.Fatal("fixture has no admitted connect evidence")
	}
	bundle.eventOwnership, bundle.eventOwnersByFlow = nil, nil
	if rows := effectiveEventSchemaOwnershipRows(bundle); len(rows) != 0 {
		t.Fatal("reader recompiled missing ownership from raw connect rows")
	}
	if rows := eventSchemaOwnershipRowsForReceiver(bundle, "consumer"); len(rows) != 0 {
		t.Fatal("receiver reader recompiled missing ownership from raw connect rows")
	}
	if errs := validateCompiledConnectEventSchemaOwnership(bundle); len(errs) != 1 || !strings.Contains(errs[0].Error(), "missing compiled connect schema ownership") {
		t.Fatalf("missing retained index passed validation: %v", errs)
	}
}

func TestCompiledInputNameUsesOnlyAdmittedCoordinates(t *testing.T) {
	for _, item := range []struct{ flow, want string }{
		{"", "work.ready"}, {".", "work.ready"},
		{"child", "child/work.ready"}, {"parent/child", "parent/child/work.ready"},
	} {
		t.Run(item.flow, func(t *testing.T) {
			pin := mustCompileInputPinForTest(t, item.flow, "work.ready")
			if got := pin.QualifiedEventName(); got != item.want {
				t.Fatalf("compiled name = %q, want %q", got, item.want)
			}
		})
	}
	if got := (CompiledFlowInputPin{}).QualifiedEventName(); got != "" {
		t.Fatalf("empty pin invented event %q", got)
	}
}

func TestConnectedRootInputUsesExactBindingForBothRootCoordinates(t *testing.T) {
	root := canonicalrouting.CopyConnectedRootInput(t)
	repo := repoRootForContractsTest(t)
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	producer, ok, err := bundle.ResolveCompiledFlowEventSchema("producer", "work.ready")
	if err != nil || !ok {
		t.Fatalf("missing producer binding: %t %v", ok, err)
	}
	for _, flow := range []string{".", ""} {
		got, ok, err := bundle.ResolveEffectiveCompiledFlowEventSchema(flow, "work.ready")
		if flow == "" {
			if ok || got.value != nil {
				t.Errorf("empty flow recovered compiled binding: found=%t err=%v", ok, err)
			}
		} else if err != nil || !ok || got.value != producer.value {
			t.Errorf("root %q lost exact connected binding: %t %v", flow, ok, err)
		}
		entry, name, ok := bundle.ResolveFlowEventCatalogEntry(flow, "work.ready")
		if flow == "" {
			if ok || name != "" || len(entry.Payload.Properties) != 0 {
				t.Errorf("empty flow recovered producer catalog evidence: %q %t %+v", name, ok, entry)
			}
		} else if !ok || name != producer.EventName() || entry.Payload.Properties["value"].Type != "text" {
			t.Errorf("root %q lost producer catalog evidence: %q %t %+v", flow, name, ok, entry)
		}
	}
}

func TestRootExecutableNodeUsesConnectedProducerFieldTypes(t *testing.T) {
	repo := repoRootForContractsTest(t)
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, canonicalrouting.CopyConnectedRootInput(t), DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	node := identitytest.RootNode(t, "root-node")
	entry, name, found := bundle.ResolveExecutableNodeEventCatalogEntry(node, "work.ready")
	if !found || name != "producer/work.ready" || entry.Payload.Properties["value"].Type != "text" {
		t.Fatalf("root node lost its exact connected producer schema: name=%q found=%t entry=%+v", name, found, entry)
	}
	field, found := ResolveExecutableNodeEventFieldType(bundle, node, "work.ready", "value")
	resolved, err := field.Resolve()
	if !found || err != nil || resolved.Kind != CatalogTypeText {
		t.Fatalf("root node lost connected text field: found=%t kind=%s error=%v", found, resolved.Kind, err)
	}
	if _, found := ResolveExecutableNodeEventFieldType(bundle, node, "work.ready", "undeclared"); found {
		t.Fatal("root connected schema accepted an undeclared field")
	}
}

func TestIntrinsicProjectionKeepsProducerAndReceiverSchemasDistinct(t *testing.T) {
	repo := repoRootForContractsTest(t)
	bundle, err := LoadWorkflowContractBundleWithOverrides(
		repo,
		canonicalrouting.ExampleRoot(t, canonicalrouting.TemplateCreateMintedKey),
		DefaultPlatformSpecFile(repo),
	)
	if err != nil {
		t.Fatal(err)
	}
	pin, ok := bundle.FlowInputEventPin("validator", "validation.requested")
	if !ok {
		t.Fatal("validator input pin is unavailable")
	}
	producer, producerOK := pin.ProducerEventSchema()
	receiver, receiverOK, receiverErr := bundle.ConnectionInputs().ReceiverCommonEventSchema("validator", pin.EventType())
	if receiverErr != nil {
		t.Fatal(receiverErr)
	}
	if !producerOK || !receiverOK || producer.AcceptanceSchemaDigest() == receiver.AcceptanceSchemaDigest() {
		t.Fatalf("compiled schema roles = producer:(%#v,%t) receiver:(%#v,%t)", producer, producerOK, receiver, receiverOK)
	}
	for _, field := range producer.Fields() {
		if field.Name() == "validation_case_id" {
			t.Fatal("receiver-owned projection leaked into producer declaration schema")
		}
	}
	foundProjection := false
	for _, field := range receiver.Fields() {
		foundProjection = foundProjection || field.Name() == "validation_case_id"
	}
	if !foundProjection {
		t.Fatal("receiver acceptance schema is missing validation_case_id projection")
	}
}

func TestDeclaredLocalEventReferenceFastPathMatchesCanonicalScopeResolution(t *testing.T) {
	repo := repoRootForContractsTest(t)
	root := filepath.Join(repo, "examples", "routing", "template-create-minted-key")
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}

	for _, item := range []struct {
		name      string
		flowID    string
		eventType string
	}{
		{name: "authored output", flowID: "producer", eventType: "validation.requested"},
		{name: "connected receiver", flowID: "producer", eventType: "validation.started"},
	} {
		t.Run(item.name, func(t *testing.T) {
			got, ok := bundle.resolveDeclaredLocalFlowEventReference(item.flowID, item.eventType)
			if !ok {
				t.Fatalf("fast path did not recognize %s.%s", item.flowID, item.eventType)
			}
			scope := bundle.flowEventScope(item.flowID)
			want := scope.ResolveEvent(item.eventType, bundle.flowEventDescendants(item.flowID))
			if got != want {
				t.Fatalf("fast path = %q, canonical scope = %q", got, want)
			}
		})
	}
}

func TestEffectiveEventResolutionPrefersConnectedProducerOverUnrelatedSameNameRoot(t *testing.T) {
	repo := repoRootForContractsTest(t)
	source := filepath.Join(repo, "examples", "routing", "template-create-minted-key")
	root := filepath.Join(t.TempDir(), "template-create-minted-key")
	copyTree(t, source, root)
	if err := os.WriteFile(filepath.Join(root, "events.yaml"), []byte("validation.triggered:\n  candidate: text?\nvalidation.requested:\n  wrong: text\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	producerEvents := filepath.Join(root, "producer", "events.yaml")
	if err := os.WriteFile(producerEvents, []byte(`validation.requested:
  # Producer-owned request schema
  candidate: ProducerCandidate?
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "producer", "types.yaml"), []byte("ProducerCandidate: [\"alpha\", \"beta\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}

	entry, key, ok := bundle.ResolveFlowEventCatalogEntry("validator", "validation.requested")
	if !ok || key != "producer/validation.requested" {
		t.Fatalf("effective resolution = key:%q ok:%t", key, ok)
	}
	for _, field := range []string{"candidate", "validation_case_id"} {
		if _, found := entry.Payload.Properties[field]; !found {
			t.Fatalf("effective producer projection omitted %s: %#v", field, entry.Payload.Properties)
		}
	}
	if _, found := entry.Payload.Properties["wrong"]; found {
		t.Fatalf("unrelated root schema won effective ownership: %#v", entry.Payload.Properties)
	}
	if !slices.Contains(entry.Payload.Required, "validation_case_id") {
		t.Fatalf("receiver carry missing from required fields: %v", entry.Payload.Required)
	}
	schema, _, ok := EventSchemaForFlowEvent(bundle, "validator", "validation.requested")
	properties, _ := schema.Schema["properties"].(map[string]any)
	candidate, _ := properties["candidate"].(map[string]any)
	if !ok || candidate["type"] != "string" {
		t.Fatalf("receiver schema did not consume producer type catalog: schema=%#v ok=%t", schema.Schema, ok)
	}

	node := identitytest.ExecutableNode(t, "validator", "validator-node")
	nodeEntry, _, ok := bundle.ResolveExecutableNodeEventCatalogEntry(node, "validation.requested")
	if !ok || nodeEntry.Payload.Properties["validation_case_id"].Type != "uuid" {
		t.Fatalf("executable-node proof missed effective carry: entry=%#v ok=%t", nodeEntry, ok)
	}
	candidateType, ok := ResolveExecutableNodeEventFieldType(bundle, node, "validation.requested", "candidate")
	if !ok {
		t.Fatal("executable-node field typing omitted producer-owned candidate")
	}
	resolvedCandidate, err := candidateType.Resolve()
	if err != nil || resolvedCandidate.Kind != CatalogTypeText || resolvedCandidate.Name != "ProducerCandidate" {
		t.Fatalf("executable-node field typing lost producer catalog: resolved=%#v err=%v", resolvedCandidate, err)
	}

	lowered, err := bundle.LowerEmitSpecFields(EmitFieldLoweringContext{
		Node:             node,
		TriggerEventType: "validation.requested",
		Site:             "validator-node.validation.requested.emit",
	}, EmitSpec{
		Event: "validation.started",
		Fields: map[string]ExpressionValue{
			"candidate":          CELExpression("payload"),
			"validation_case_id": CELExpression("payload"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, found := lowered.Fields["validation_case_id"]; !found {
		t.Fatalf("emit lowering omitted effective receiver carry: %#v", lowered.Fields)
	}
}

func TestEffectiveEventResolutionPreservesConnectedRenameOwnership(t *testing.T) {
	repo := repoRootForContractsTest(t)
	root := filepath.Join(repo, "tests", "tier11-flow-composition", "test-dynamic-flow-instance")
	bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	entry, key, ok := bundle.ResolveFlowEventCatalogEntry("worker", "work.assign")
	if !ok || key != "work.assign" {
		t.Fatalf("renamed effective resolution = key:%q ok:%t entry:%#v", key, ok, entry)
	}
	for _, field := range []string{"worker_id", "task_label"} {
		if entry.Payload.Properties[field].Type != "string" {
			t.Fatalf("renamed producer field %s = %#v", field, entry.Payload.Properties[field])
		}
	}
}

func TestConnectedEventSchemaOwnershipRejectsDistinctProducersIndependentOfConnectOrder(t *testing.T) {
	t.Run("equal acceptance preserves both sender keys", func(t *testing.T) {
		root := t.TempDir()
		for _, flow := range []string{".", "producer-a", "producer-b", "consumer"} {
			writeFixtureFile(t, filepath.Join(root, flow, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		}
		writeFixtureFile(t, filepath.Join(root, "schema.yaml"), "connect:\n  - {event: work.ready, from: producer-b, to: consumer}\n  - {event: work.ready, from: producer-a, to: consumer}\n")
		writeFixtureFile(t, filepath.Join(root, "consumer/schema.yaml"), "inputs: [work.ready]\n")
		for flow, key := range map[string]string{"producer-a": "request_id", "producer-b": "batch_id"} {
			writeFixtureFile(t, filepath.Join(root, flow, "schema.yaml"), "outputs: [work.ready]\n")
			writeFixtureFile(t, filepath.Join(root, flow, "events.yaml"), "work.ready:\n  _key: "+key+"\n  request_id: text\n  batch_id: text\n")
		}
		repo := repoRootForContractsTest(t)
		bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
		if err != nil {
			t.Fatal(err)
		}
		if len(bundle.Semantics.CompositionConnects) != 2 {
			t.Fatal("equal sender acceptance must not collapse routing edges")
		}
		for flow, want := range map[string]string{"producer-a": "request_id", "producer-b": "batch_id"} {
			pin, _ := bundle.FlowOutputEventPin(flow, "work.ready")
			schema, _ := pin.EventSchema()
			key, _ := schema.BusinessKey()
			if key.Field != want || schema.FlowPath() != flow {
				t.Fatalf("sender %s lost exact schema/key: %+v", flow, key)
			}
		}
	})
	t.Run("unbound producers retain distinct ownership", func(t *testing.T) {
		root := t.TempDir()
		for _, flow := range []string{".", "producer-a", "producer-b", "consumer"} {
			writeFixtureFile(t, filepath.Join(root, flow, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		}
		writeFixtureFile(t, filepath.Join(root, "schema.yaml"), "connect:\n  - {event: work.ready, from: producer-a, to: consumer}\n  - {event: work.ready, from: producer-b, to: consumer}\n")
		for _, flow := range []string{"producer-a", "producer-b"} {
			writeFixtureFile(t, filepath.Join(root, flow, "schema.yaml"), "outputs: [work.ready]\n")
		}
		writeFixtureFile(t, filepath.Join(root, "consumer/schema.yaml"), "inputs: [work.ready]\n")
		repo := repoRootForContractsTest(t)
		if _, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo)); err == nil || !strings.Contains(err.Error(), "ambiguous connected producer ownership") {
			t.Fatalf("unbound distinct producers did not refuse before schema selection: %v", err)
		}
	})
	t.Run("qualified declaration coordinates", func(t *testing.T) {
		repo := repoRootForContractsTest(t)
		for _, tc := range []struct {
			fixture, flow, event, want string
		}{
			{"test-child-flow-pin-wiring", ".", "child/work.completed", "events.yaml:4"},
			{"test-nested-three-levels", "child", "grandchild/micro.done", "child/events.yaml:1"},
		} {
			t.Run(tc.fixture, func(t *testing.T) {
				root := filepath.Join(repo, "tests", "tier11-flow-composition", tc.fixture)
				bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
				if err != nil {
					t.Fatal(err)
				}
				if got := eventDeclarationLocation(bundle, tc.flow, tc.event); got != tc.want {
					t.Fatalf("declaration %s:%s location = %q, want %q", tc.flow, tc.event, got, tc.want)
				}
			})
		}
		root := t.TempDir()
		writeFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
		for _, flow := range []string{".", "nested"} {
			writeFixtureFile(t, filepath.Join(root, flow, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeFixtureFile(t, filepath.Join(root, flow, "events.yaml"), "work.ready:\nchild/work.ready:\nother/work.ready:\n")
		}
		bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
		if err != nil {
			t.Fatal(err)
		}
		for _, flow := range []string{".", "nested"} {
			for index, event := range []string{"work.ready", "child/work.ready", "other/work.ready"} {
				want := fmt.Sprintf("%s:%d", filepath.ToSlash(filepath.Join(flow, "events.yaml")), index+1)
				if got := eventDeclarationLocation(bundle, flow, event); got != want {
					t.Errorf("declaration %s:%s location = %q, want %q", flow, event, got, want)
				}
			}
		}
		withoutSource := *bundle
		withoutSource.SourceArtifact = (WorkflowContractBundle{}).SourceArtifact
		if got := eventDeclarationLocation(&withoutSource, "nested", "child/work.ready"); got != "unknown source" {
			t.Fatalf("missing retained declaration source invented a location: %q", got)
		}
	})
	root := t.TempDir()
	writeFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
	writeFixtureFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeFixtureFile(t, filepath.Join(root, "consumer", "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeFixtureFile(t, filepath.Join(root, "consumer", "schema.yaml"), "inputs: [work.ready]\n")
	for endpoint, fieldType := range map[string]string{"producer-a": "text", "producer-b": "uuid"} {
		writeFixtureFile(t, filepath.Join(root, endpoint, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeFixtureFile(t, filepath.Join(root, endpoint, "events.yaml"), "work.ready:\n  value: "+fieldType+"\n")
	}
	repo := repoRootForContractsTest(t)
	admitted, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	owner := func(endpoint string) eventSchemaOwnershipRow {
		entry, name, ok := admitted.ResolveFlowEventCatalogEntry(endpoint, "work.ready")
		if !ok {
			t.Fatalf("fixture producer %s was not admitted", endpoint)
		}
		return eventSchemaOwnershipRow{
			ownerFlowPath: ".", producerEndpoint: endpoint, producerFlowID: endpoint,
			producerEvent: "work.ready", producerName: name, producer: entry,
			receiverEndpoint: "consumer", receiverFlowID: "consumer", receiverEvent: "work.ready",
		}
	}
	baseRows := []eventSchemaOwnershipRow{owner("producer-a"), owner("producer-b")}
	for _, reverse := range []bool{false, true} {
		name := "authored order"
		if reverse {
			name = "reversed order"
		}
		t.Run(name, func(t *testing.T) {
			rows := append([]eventSchemaOwnershipRow(nil), baseRows...)
			if reverse {
				rows[0], rows[1] = rows[1], rows[0]
			}
			wrong := EventCatalogEntry{Payload: EventPayloadSpec{Properties: map[string]EventFieldSpec{"wrong": {Type: "text"}}}}
			bundle := *admitted
			bundle.Events = map[string]EventCatalogEntry{"work.ready": wrong}
			bundle.eventOwnership = rows
			bundle.Semantics = WorkflowSemanticView{flowInputEventPins: map[string][]CompiledFlowInputPin{
				"consumer": {mustCompileInputPinForTest(t, "consumer", "work.ready")},
			}}
			bundle.eventOwnersByFlow = map[string][]eventSchemaOwnershipRow{"consumer": rows}
			errs := validateCompiledConnectEventSchemaOwnership(&bundle)
			if len(errs) != 1 || !strings.Contains(errs[0].Error(), "multiple connected producer schema owners") || !strings.Contains(errs[0].Error(), "producer-a") || !strings.Contains(errs[0].Error(), "producer-b") {
				t.Fatalf("ownership errors = %v, want deterministic distinct-producer rejection", errs)
			}
			if !strings.Contains(errs[0].Error(), "payload.value") {
				t.Fatalf("differing payload field missing: %v", errs)
			}
			for _, endpoint := range []string{"producer-a", "producer-b"} {
				if !strings.Contains(errs[0].Error(), endpoint+"/events.yaml:1") {
					t.Fatalf("producer declaration coordinate missing: %v", errs)
				}
			}
			entry, key, _, connected, ok := resolveEffectiveEventDeclarationForFlowEvent(&bundle, "consumer", "work.ready")
			if ok || !connected || key != "" || len(entry.Payload.Properties) != 0 {
				t.Fatalf("ambiguous resolution = entry:%#v key:%q connected:%t ok:%t, want fail closed before generic fallback", entry, key, connected, ok)
			}
		})
	}
}

func TestConnectedEventSchemaOwnershipPreservesPortfolioInputs(t *testing.T) {
	repo := repoRootForContractsTest(t)
	for _, tc := range []struct {
		fixture, operatingIDType, instanceField string
	}{
		{"barrier", "text", "operating_instance_id"},
		{"stream", "uuid", "operating_id"},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			root := filepath.Join(repo, "examples", "routing", "fan-in", tc.fixture)
			bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
			if err != nil {
				t.Fatal(err)
			}
			row, ok, conflict := connectedEventSchemaOwnershipRow(bundle, "operating", "operating.report.requested")
			if !ok || conflict != nil || row.producerFlowID != "ingress" || row.receiverFlowID != "operating" {
				t.Fatalf("portfolio input owner = %#v, found=%t conflict=%v", row, ok, conflict)
			}
			entry, _, ok := bundle.ResolveFlowEventCatalogEntry("operating", "operating.report.requested")
			if !ok || entry.Payload.Properties["operating_id"].Type != tc.operatingIDType || entry.Payload.Properties[tc.instanceField].Type != "uuid" {
				t.Fatalf("fan-in effective schema = %#v, found=%t", entry.Payload.Properties, ok)
			}
		})
	}
}

func TestCompiledConnectEventUsesReceiverDeclarationWithoutNarrowingSend(t *testing.T) {
	repo := repoRootForContractsTest(t)
	for _, row := range []struct {
		name, receiverType string
		reject             bool
	}{
		{"extra_sender_field", "text?", false},
		{"missing_guarantee", "text", true},
		{"incompatible_format", "uuid?", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			root := canonicalrouting.CopyExample(t, canonicalrouting.ParentConnect)
			writeFixtureFile(t, filepath.Join(root, "producer/events.yaml"), "work.ready:\n  work_id: text?\n  private_note: text?\n")
			writeFixtureFile(t, filepath.Join(root, "consumer/events.yaml"), "work.ready:\n  work_id: "+row.receiverType+"\n")
			bundle, err := LoadWorkflowContractBundleWithOverrides(repo, root, DefaultPlatformSpecFile(repo))
			if row.reject {
				if err == nil || !contractErrorContains(err, "payload.work_id") ||
					!contractErrorContains(err, "producer/events.yaml") || !contractErrorContains(err, "consumer/events.yaml") {
					t.Fatalf("load error = %v, want exact field and both declarations", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			sent, _, _ := bundle.ResolveCompiledFlowEventSchema("producer", "work.ready")
			received, _, _ := bundle.ResolveEffectiveCompiledFlowEventSchema("consumer", "work.ready")
			input, _ := bundle.FlowInputEventPin("consumer", "work.ready")
			delivered, _ := input.ReceiverEventSchema()
			if _, found := sent.StructuralField("private_note"); !found || delivered.AcceptanceSchemaDigest() != sent.AcceptanceSchemaDigest() {
				t.Fatal("sender admission or delivery dropped an extra field")
			}
			if _, found := received.StructuralField("private_note"); found || received.FlowPath() != "consumer" {
				t.Fatal("handler did not receive its own declared view")
			}
		})
	}
}

func canonicalEventSchemaBytes(t testing.TB, schema EventSchema) []byte {
	t.Helper()
	raw, err := canonicaljson.Bytes(runtimeeventschema.CanonicalAcceptanceSchema(schema.Schema))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func eventSchemaRequired(schema map[string]any) []string {
	switch values := schema["required"].(type) {
	case []string:
		return values
	case []any:
		out := make([]string, 0, len(values))
		for _, value := range values {
			if text, ok := value.(string); ok {
				out = append(out, strings.TrimSpace(text))
			}
		}
		return out
	default:
		return nil
	}
}
