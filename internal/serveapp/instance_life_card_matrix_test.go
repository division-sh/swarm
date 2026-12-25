package serveapp

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/servedparity"
)

func proveInstanceLifeCardMatrix(t *testing.T, backend servedparity.Backend) {
	t.Helper()
	h, hash := startInstanceLifeJourney(t, backend, map[string]string{
		"schema.yaml": `stages: []
inputs: [order.review, order.hold, work.requested, observer.requested, effect.requested]
outputs: [order.review, order.hold, work.requested, observer.requested, effect.requested]
connect:
  - {event: work.requested, from: ., to: chat/reviews}
  - {event: effect.requested, from: ., to: chat/reviews}
  - {event: observer.requested, from: ., to: chat/observers}
  - {event: order.review, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.hold, from: ., to: chat/worker, resolution: select-or-create}
`,
		"events.yaml":             "order.review: {_key: key, key: text}\norder.hold: {_key: key, key: text}\n",
		"chat/worker/agents.yaml": "",
		"chat/worker/events.yaml": "",
		"chat/worker/state.yaml":  "key: text\n",
		"chat/worker/schema.yaml": `instance: key
inputs: [order.review, order.hold]
stages:
  waiting: {}
  review:
    timers: [{after: 8s, advances_to: timedout}]
    gate:
      decision: review
      outcomes:
        approve: {advances_to: approved}
        reject: {advances_to: refused}
  held:
    timers: [{after: 1m, advances_to: timedout}]
    gate:
      decision: hold
      outcomes:
        approve: {advances_to: approved}
        reject: {advances_to: refused}
  approved: {final: true}
  refused: {final: true}
  timedout: {final: true}
`,
		"chat/worker/nodes.yaml": `owner:
  order.review:
    data_accumulation:
      writes: [{source_field: key, target_field: key}]
    advances_to: review
  order.hold:
    data_accumulation:
      writes: [{source_field: key, target_field: key}]
    advances_to: held
`,
	})
	run := requireServedLiveLandingRunID(t, h.rpcEndpoint(), hash, ".")
	// Each row is a distinct customer. All three second-life outcomes follow
	// both first-life endings. Third-life outcomes also follow both endings.
	cases := [][3]string{
		{"approve", "approve", "approve"},
		{"approve", "reject", "approve"},
		{"approve", "expire", "reject"},
		{"expire", "approve", "reject"},
		{"expire", "reject", "reject"},
		{"expire", "expire", "approve"},
		{"approve", "approve", "expire"},
		{"expire", "expire", "expire"},
		{"approve", "cli:reject", "quoted:approve"},
	}
	entities, cards := make(map[string]string), make(map[string]bool)
	for life := range 3 {
		var expiring []string
		for i, outcomes := range cases {
			key := fmt.Sprintf("customer-%d", i)
			event, stage := "order.review", "review"
			restart := i == 0 && life == 1
			if restart {
				event, stage = "order.hold", "held"
			}
			requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
				"run_id": run, "bundle_hash": hash, "event_name": event,
				"payload": map[string]any{"key": key}, "idempotency_key": fmt.Sprintf("%s-%d", key, life),
			})
			current := waitLifeMatrixStage(t, h, run, key, int64(life+1), stage)
			if prior := entities[key]; prior != "" && prior != current.EntityID {
				t.Fatal("a new life replaced its physical customer")
			}
			entities[key] = current.EntityID
			card := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindStageGate, current.FlowInstance)
			if cards[card] {
				t.Fatalf("reused old card %s", card)
			}
			cards[card] = true
			if restart {
				before := readRegisteredChannelCard(t, h, card)
				h.stop(t)
				h.start(t)
				waitLifeMatrixStage(t, h, run, key, 2, "held")
				after := readRegisteredChannelCard(t, h, card)
				if after.Status != decisioncard.StatusPending || string(before.Snapshot) != string(after.Snapshot) ||
					waitChannelPublicCard(t, h, run, decisioncard.AnchorKindStageGate, current.FlowInstance) != card {
					t.Fatal("restart changed the pending second-life card")
				}
			}
			method, verdict, explicit := strings.Cut(outcomes[life], ":")
			if !explicit {
				verdict = outcomes[life]
				method = [...]string{"cli", "button", "quoted"}[i%3]
			}
			if verdict == "expire" {
				expiring = append(expiring, key)
				continue
			}
			if method == "cli" {
				registeredChannelMailboxCLI(t, h, true, "decide", card, verdict)
			} else {
				label := map[string]string{"approve": "Approve", "reject": "Reject"}[verdict]
				postLifeReply(t, h, card, 3312000+life*100+i, method == "quoted", label)
			}
			expected := map[string]string{"approve": "approved", "reject": "refused"}[verdict]
			waitLifeMatrixStage(t, h, run, key, int64(life+1), expected)
			if result := readRegisteredChannelCard(t, h, card); result.Verdict != verdict || result.DecisionEventID == "" {
				t.Fatalf("%s life %d: unexpected decision %+v", key, life+1, result)
			}
		}
		for _, key := range expiring {
			waitLifeMatrixStage(t, h, run, key, int64(life+1), "timedout")
		}
	}
}

func waitLifeMatrixStage(t *testing.T, h *channelOnboardingE2EHarness, run, key string, life int64, want string) operatorread.OperatorEntitySummary {
	t.Helper()
	until := time.Now().Add(20 * time.Second)
	for time.Now().Before(until) {
		var page operatorread.OperatorEntityListResult
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "entity.list", map[string]any{"run_id": run, "flow": "chat/worker"}, &page)
		for _, row := range page.Entities {
			if row.Life == nil || *row.Life != life || row.CurrentState == nil || *row.CurrentState != want {
				continue
			}
			var full operatorread.OperatorEntityFull
			requireServedJSONRPCResult(t, h.rpcEndpoint(), "entity.get", map[string]any{"run_id": run, "entity_id": row.EntityID}, &full)
			if full.Fields["key"] == key {
				return row
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("%s life %d never reached %s: %s", key, life, want, strings.TrimSpace(h.process.outputString()))
	return operatorread.OperatorEntitySummary{}
}
