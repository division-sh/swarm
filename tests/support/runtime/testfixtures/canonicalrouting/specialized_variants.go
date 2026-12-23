package canonicalrouting

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// CopyOutputModeVerify derives the CLI output-mode fixture from the checked-in
// root-ingress owner while keeping its route declaration closed in this
// package.
func CopyOutputModeVerify(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)

	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: output-mode-verify\ninputs:\n  - task.assigned\noutputs:\n  - task.assigned\nconnect:\n  - {event: task.assigned, from: ., to: child}\n")
	removeClosedVariantFiles(t, root, "nodes.yaml", "events.yaml", "state.yaml")
	writeClosedVariantFile(t, root, "events.yaml", "task.assigned:\n")
	writeLegacyInstanceFlow(t, root, "child", `# fixture: child
stages:
  idle: {}
  done: {final: true}
inputs:
  - task.assigned
`, "", `priority: 0
`, `reader:
  task.assigned:
    guard: has(state.priority) && state.priority >= 0
    advances_to: done
`)
	return root
}

// CopyManagedNativeLifecycle owns the route-bearing shell used by the runtime
// startup capability test. The test varies only the declared agent identity.
func CopyManagedNativeLifecycle(t testing.TB, agentID string) string {
	t.Helper()
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		t.Fatal("managed-native lifecycle fixture requires an agent ID")
	}
	root := CopyExample(t, RootIngress)
	removeClosedVariantFiles(t, root, "nodes.yaml")

	writeClosedVariantFile(t, root, "schema.yaml", `# fixture: managed-native-lifecycle
stages: []
inputs:
  - task.requested
`)
	writeClosedVariantFile(t, root, "agents.yaml", fmt.Sprintf(`%s:
  type: stub
  role: researcher
  model: regular
  intent: prompts/%s.md
  native_tools:
    web_search: true
  subscriptions:
  - task.requested
  emit_events: []
`, agentID, agentID))
	writeClosedVariantFile(t, root, filepath.Join("prompts", agentID+".md"), "Operate as the managed native lifecycle test agent.\n")
	for file, contents := range map[string]string{
		"events.yaml": "task.requested:\n",
	} {
		writeClosedVariantFile(t, root, file, contents)
	}
	return root
}

// CopyDescribeStageGraph owns the route-bearing shell around the CLI stage
// graph fixture; stage/timer/join content remains its distinct test concept.
func CopyDescribeStageGraph(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)

	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: stage-graph\ninputs:\n  - ticket.opened\n  - ticket.closed\noutputs:\n  - ticket.opened\n  - ticket.closed\nconnect:\n  - {event: ticket.opened, from: ., to: support}\n  - {event: ticket.closed, from: ., to: support}\n")
	removeClosedVariantFiles(t, root, "nodes.yaml", "events.yaml", "state.yaml")
	writeLegacyInstanceFlow(t, root, "support", `# fixture: support
inputs:
  - ticket.opened
  - ticket.closed
stages:
  waiting: {}
  active:
    timers:
      - after: 48h
        emit: ticket.sla_escalated
      - after: 72h
        advances_to: timed_out
  review:
    final: true
  timed_out:
    final: true
`, `ticket.sla_escalated:
line_item.requested:
  line_item_id: string
  line_item_index: integer
`, `expected_line_item_ids: [text]
`, `support-node:
  ticket.opened:
    data_accumulation:
      writes:
        - target_field: expected_line_item_ids
          value: payload.line_items
    fan_out:
      items_from: payload.line_items
      as: line_item
      identity: line_item
      emit:
        event: line_item.requested
        fields:
          line_item_id: line_item
          line_item_index: fan_out.index
    advances_to: active
  ticket.closed:
    join:
      stage: active
      members:
        from: state.expected_line_item_ids
        by: payload.line_item_id
      output: payload.result
      on_complete:
        advances_to: review
      deadline:
        after: 1h
        from: stage_entry
      on_deadline:
        advances_to: timed_out
  ticket.sla_escalated: {}
  line_item.requested: {}
`)
	writeClosedVariantFile(t, root, "events.yaml", "ticket.opened:\n  line_items: [text]\nticket.closed:\n  line_item_id: string\n  result: string\n")
	return root
}

func CopyInboundAdmissionPolicyMatrix(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)
	removeClosedVariantFiles(t, root, "nodes.yaml", "events.yaml", "state.yaml")
	files := map[string]string{
		"manifest.yaml":        "version: 1.0.0\nplatform_version: '*'\n",
		"matrix/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",

		"schema.yaml": "stages: []\n# fixture: inbound-admission-policy-matrix\n",
		"matrix/schema.yaml": `# fixture: matrix
stages: []
inputs:
  - inbound.telegram.raw
  - inbound.telegram.text_message
  - inbound.intercom.raw
  - inbound.stripe.raw
  - inbound.twilio.raw
  - inbound.twilio.message
  - inbound.shopify.raw
  - inbound.shopify.order_paid
  - inbound.shopify.order_pending
  - inbound.typeform.raw
  - inbound.acme_public.raw
  - inbound.partner_auth.raw
  - inbound.partner_open.raw
  - inbound.partner_ack.raw
`,
		"matrix/state.yaml":  "service_id: \"standing\"\n",
		"matrix/policy.yaml": "operator_account: '420079'\n",
		"matrix/nodes.yaml":  inboundAdmissionNodes(),
	}
	for _, provider := range []string{"telegram", "intercom", "stripe", "twilio", "shopify", "typeform"} {
		copyTree(t, filepath.Join(RepoRoot(t), "packs", "providers", provider), filepath.Join(root, "matrix", provider))
	}
	extendInboundAdmissionMapping(t, root, "twilio", "message", `
redact_keys: [Masked]
normalized_events:
  - event: message
    fields:
      text:
        from: Body
        schema: {type: string}
      masked: {from: Masked, schema: {type: string}, optional: true}
    when:
      equals: {Mode: typed}
`)
	extendInboundAdmissionMapping(t, root, "shopify", "order_paid, order_pending", `
normalized_events:
  - event: order_paid
    fields: {order_id: {from: event.id, schema: {type: integer}}}
    when: {event_type: orders_create, equals: {event.status: paid, event_type: body_label}}
  - event: order_pending
    fields: {order_id: {from: event.id, schema: {type: integer}}}
    when: {event_type: orders_updated, one_of: {event.status: [pending, cancelled]}}
`)
	for _, provider := range []struct{ name, policy, capabilities string }{
		{"acme_public", "delivery_id: {json_path: $.id, required: true}\n", ""},
		{"partner_auth", "secret: {required: true}\nsignature: {type: hmac_sha256, header: X-Partner-Signature, signed_payload: raw_body}\ndelivery_id: {header: X-Partner-Delivery, required: true}\n", ", verify_secret: webhook_signing_secret"},
		{"partner_open", "delivery_id: {json_path: $.delivery.id, required: true}\n", ""},
		{"partner_ack", "delivery_id: {header: X-Partner-Delivery, required: true}\n", ""},
	} {
		files["matrix/"+provider.name+"/manifest.yaml"] = "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw]" + provider.capabilities + "}, cannot: [execute code]}\n"
		files["matrix/"+provider.name+"/trigger.yaml"] = "transport: webhook\nevent_name: {literal: raw}\nevent_type: {literal: message, required: true}\n" + provider.policy
	}
	for name, body := range files {
		writeClosedVariantFile(t, root, name, body)
	}
	return root
}

func extendInboundAdmissionMapping(t testing.TB, root, provider, outputs, mapping string) {
	t.Helper()
	for _, file := range []string{"manifest.yaml", "trigger.yaml"} {
		name := "matrix/" + provider + "/" + file
		body, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		if file == "manifest.yaml" {
			body = []byte(strings.Replace(string(body), "emit_events: [raw]", "emit_events: [raw, "+outputs+"]", 1))
		} else {
			body = append(body, mapping...)
		}
		writeClosedVariantFile(t, root, name, string(body))
	}
}

func inboundAdmissionNodes() string {
	events := []string{"inbound.telegram.raw", "inbound.telegram.text_message", "inbound.intercom.raw", "inbound.stripe.raw", "inbound.twilio.raw", "inbound.twilio.message", "inbound.shopify.raw", "inbound.shopify.order_paid", "inbound.shopify.order_pending", "inbound.typeform.raw", "inbound.acme_public.raw", "inbound.partner_auth.raw", "inbound.partner_open.raw", "inbound.partner_ack.raw"}
	var out strings.Builder
	out.WriteString("matrix-sink:\n")
	for _, event := range events {
		fmt.Fprintf(&out, `  %s:
    data_accumulation:
      writes:
        - target_field: service_id
          value: "standing"
`, event)
	}
	return out.String()
}

func CopyServedTestSetup(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)

	writeClosedVariantFile(t, root, "manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	writeClosedVariantFile(t, root, "schema.yaml", `# fixture: served-test-setup
stages:
  waiting: {}
  done: {final: true}
inputs:
  - widget.started
  - widget.scored
`)
	writeClosedVariantFile(t, root, "state.yaml", "score: integer\n")
	writeClosedVariantFile(t, root, "events.yaml", `widget.scored:
  delta: integer
widget.started:
  seed: boolean
`)
	writeClosedVariantFile(t, root, "nodes.yaml", `scorer:
  widget.scored:
    guard: has(state.score)
    data_accumulation:
      source_event: widget.scored
      writes:
        - target_field: score
          value: state.score + payload.delta
    advances_to: done
`)
	return root
}

func CopyVerifyLintEvidence(t testing.TB, missingEmitSchema bool) string {
	t.Helper()
	root := CopyOutputModeVerify(t)

	applyClosedReplacement(t, filepath.Join(root, "schema.yaml"), "# fixture: output-mode-verify", "# fixture: verify-lint-evidence")
	writeClosedVariantFile(t, root, "state.yaml", `untouched: 0
priority: 0
`)
	writeClosedVariantFile(t, root, "child/state.yaml", `priority: 0
`)
	if missingEmitSchema {
		writeClosedVariantFile(t, root, "child/agents.yaml", `strict-schema-agent:
  role: strict_schema_agent
  intent: prompts/strict-schema-agent.md
  model: regular
  subscriptions: [task.assigned]
  emit_events: [missing.event]
`)
		writeClosedVariantFile(t, root, "child/prompts/strict-schema-agent.md", "Emit the missing event when requested.\n")
	}
	return root
}

func CopyFirstFlowTutorial(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)

	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: ticket-flow\nstages:\n  open: {}\n  assigned: {}\n  resolved: {final: true}\ninputs:\n  - ticket.classified\n")
	writeClosedVariantFile(t, root, "state.yaml", `category: ""
priority: ""
resolution: ""
`)
	writeClosedVariantFile(t, root, "events.yaml", `ticket.classified:
  category: text
  priority: text
ticket.assigned:
  category: text
  priority: text
`)
	writeClosedVariantFile(t, root, "nodes.yaml", `classifier:
  ticket.classified:
    guard: state.category != '' && state.priority != ''
    emit:
      event: ticket.assigned
      fields:
        category: state.category
        priority: state.priority
    advances_to: assigned
assignee:
  ticket.assigned:
    guard: state.category != ''
    advances_to: resolved
`)
	return root
}

func CopyAgentSlugAdmission(t testing.TB, workflowName, agentKey, agentID string) string {
	t.Helper()
	workflowName = closedScalarLiteral(t, "workflow name", workflowName, "agent-slug-admission")
	agentKey = closedScalarLiteral(t, "agent key", agentKey, "worker")
	agentID = closedScalarLiteral(t, "agent ID", agentID, "worker")
	root := CopyExample(t, RootIngress)
	removeClosedVariantFiles(t, root, "nodes.yaml", "state.yaml")

	writeClosedVariantFile(t, root, "schema.yaml", "stages: []\ninputs:\n  - agent.requested\n")
	writeClosedVariantFile(t, root, "events.yaml", "agent.requested:\n")
	identity := ""
	if agentID != agentKey {
		identity = "  id: " + agentID + "\n"
	}
	writeClosedVariantFile(t, root, "agents.yaml", agentKey+":\n"+identity+"  role: "+agentID+"\n  intent: prompts/"+agentID+".md\n  model: regular\n  subscriptions: [agent.requested]\n")
	writeClosedVariantFile(t, root, "prompts/"+agentID+".md", "Handle assigned work.\n")
	return root
}

func CopyVerifyMissingPin(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, ParentConnect)

	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: verify-missing-pin-warning\nstages:\n  pending: {}\n  done: {final: true}\ninputs:\n  - task.requested\n")
	writeClosedVariantFile(t, root, "events.yaml", "task.requested:\ntask.completed:\nchild/task.assigned:\nchild/task.result:\n")
	writeClosedVariantFile(t, root, "nodes.yaml", `dispatcher:
  task.requested:
    emit: child/task.assigned
  child/task.result:
    advances_to: done
    emit:
      event: task.completed
`)
	writeLegacyInstanceFlow(t, root, "child", "# fixture: child\nstages:\n  idle: {}\n  working: {}\n  done: {final: true}\ninputs:\n  - task.assigned\n  - task.feedback\n", "task.assigned:\ntask.feedback:\n  comment: string\ntask.result:\n", "", `worker:
  task.assigned:
    advances_to: working
  task.feedback:
    advances_to: done
    emit:
      event: task.result
`)
	return root
}

func CopyRunForkTarget(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)
	removeClosedVariantFiles(t, root, "state.yaml")

	writeClosedVariantFile(t, root, "schema.yaml", "stages:\n  pending: {}\n  done: {final: true}\ninputs:\n  - task.requested\n")
	writeClosedVariantFile(t, root, "nodes.yaml", "test-node:\n  task.requested:\n    advances_to: done\n")
	writeClosedVariantFile(t, root, "events.yaml", "task.requested:\n")
	return root
}

func CopyScenarioSetup(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)
	removeInheritedScenarios(t, root)
	removeClosedVariantFiles(t, root, "state.yaml", "events.yaml", "nodes.yaml")

	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: scenario-setup-fixture\nstages:\n  waiting: {}\n  ready: {final: true}\ninputs:\n  - opco.product_review_requested\n")
	writeClosedVariantFile(t, root, "events.yaml", "opco.product_review_requested:\n  product_id: text\n  note: text\n")
	writeClosedVariantFile(t, root, "state.yaml", "product_id: \"\"\nnote: text\nreview_ready: false\n")
	writeClosedVariantFile(t, root, "nodes.yaml", `reviewer:
  opco.product_review_requested:
    data_accumulation:
      source_event: opco.product_review_requested
      writes:
        - source_field: note
          target_field: note
        - target_field: review_ready
          value: false
    advances_to: ready
`)
	writeClosedVariantFile(t, root, "tests/setup-target.yaml", `# fixture: setup target and expectation
setup:
  entities:
    - as: product
      type: state
      current_state: waiting
      fields: {product_id: p-1, note: seeded, review_ready: true}
steps:
  - publish: opco.product_review_requested
    payload: {product_id: p-1, note: approved}
expect:
  entities:
    - ref: product
      current_state: ready
      fields: {product_id: p-1, note: approved, review_ready: false}
`)
	return root
}

func CopyScenarioRootSetup(t testing.TB) string {
	t.Helper()
	root := CopyServedTestSetup(t)
	removeInheritedScenarios(t, root)

	writeClosedVariantFile(t, root, "manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	writeClosedVariantFile(t, root, "schema.yaml", "# fixture: scenario-root-setup-fixture\nstages:\n  waiting: {}\n  done: {final: true}\ninputs:\n  - widget.scored\n")
	writeClosedVariantFile(t, root, "events.yaml", "widget.scored:\n  delta: integer\n")
	writeClosedVariantFile(t, root, "tests/root-setup.yaml", `# fixture: root setup and expectation
setup:
  entities:
    - as: widget
      type: state
      current_state: waiting
      fields: {score: 5}
steps:
  - publish: widget.scored
    payload: {delta: 7}
expect:
  entities:
    - ref: widget
      current_state: done
      fields: {score: 12}
`)
	return root
}

func removeInheritedScenarios(t testing.TB, root string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(root, "tests")); err != nil {
		t.Fatalf("remove inherited canonical scenarios: %v", err)
	}
}

func CopyInputPinExternalScope(t testing.TB) string {
	t.Helper()
	root := CopyExample(t, RootIngress)
	removeClosedVariantFiles(t, root, "events.yaml", "nodes.yaml", "state.yaml")

	writeClosedVariantFile(t, root, "schema.yaml", "stages: []\n# fixture: input-pin-external-scope\n")
	writeLegacyInstanceFlow(t, root, "external_consumer", "# fixture: external_consumer\nstages:\n  idle: {}\n  done: {final: true}\ninputs:\n  - event: ticket.ready\n    source: external\n", "ticket.ready:\n  entity_id: string\n", "", "")
	writeLegacyInstanceFlow(t, root, "plain_consumer", "# fixture: plain_consumer\nstages:\n  idle: {}\n  done: {final: true}\ninputs:\n  - ticket.ready\n", "ticket.ready:\n  entity_id: string\n", "", "")
	return root
}
