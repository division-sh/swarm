package runforkpersistence

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
	"github.com/division-sh/swarm/internal/runtime/core/handlerselection"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/google/uuid"
)

func TestHistoricalHumanTaskSelectionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			db := historicalSnapshotDatabase(t, backend)
			run := uuid.NewString()
			requireHistoricalSnapshotRun(t, db, run)
			source, err := events.NewStaticFlowRoutingSource(events.RouteIdentity{FlowID: ".", FlowInstance: run})
			if err != nil {
				t.Fatal(err)
			}
			op, err := decisioncard.NewHumanTaskOperationID(run, "request")
			if err != nil {
				t.Fatal(err)
			}
			anchor, err := decisioncard.NewHumanTaskAnchor(decisioncard.HumanTaskAnchor{
				RequesterAgentID: "asker", OperationID: op, Category: "review", Source: source,
				Scope: decisioncard.Scope{Kind: decisioncard.ScopeGlobal},
			})
			if err != nil {
				t.Fatal(err)
			}
			route := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient("asker"), AgentIdentity: agentidentitytest.RootRuntimeForRun(t, run, "asker", ".")}
			identity, err := route.Identity()
			if err != nil {
				t.Fatal(err)
			}
			board, trigger := uuid.NewString(), uuid.NewString()
			id, err := deliverylifecycle.DeliveryID(trigger, route)
			if err != nil {
				t.Fatal(err)
			}
			insert := func(family, key string, revision int, fact any) {
				t.Helper()
				raw, err := json.Marshal(fact)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec(`INSERT INTO run_fork_fact_revisions VALUES($1,$2,$3,$4,$5,true)`, run, family, key, revision, string(raw)); err != nil {
					t.Fatal(err)
				}
			}
			for event, name := range map[string]string{board: string(events.EventTypePlatformAgentDirective), trigger: "review.requested"} {
				insert("events", event, 1, map[string]any{"event_id": event, "event_name": name, "payload_base64": "e30="})
			}
			now := time.Now().UTC()
			fact := map[string]any{
				"run_id": run, "event_id": trigger, "delivery_id": id, "route_identity": events.EncodeDeliveryRouteIdentity(identity),
				"subscriber_type": "agent", "subscriber_id": "asker", "agent_identity": route.AgentIdentity,
				"created_at": now, "source_execution_at_cut": deliverylifecycle.SourceExecutionAtCut{Started: true},
				"status": "failed", "max_retries": deliverylifecycle.SubscriberAgent.MaxRetries(), "retry_count": 1,
				"final_selection": deliverylifecycle.AbsentSelection(),
				"retry_decision":  deliverylifecycle.CommittedRetryDecision{ClaimVersion: 1, SettledAt: now, EligibleAt: now.Add(time.Second)},
			}
			insert("event_deliveries", id, 1, fact)
			delete(fact, "retry_decision")
			fact["status"], fact["settled_at"], fact["settled_claim_version"] = "delivered", now.Add(time.Second), 2
			fact["final_selection"] = deliverylifecycle.PresentSelection(handlerselection.NotApplicable())
			insert("event_deliveries", id, 2, fact)
			tx, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			for _, revision := range []int64{1, 2} {
				snapshot, err := loadRunForkRevisionSnapshotRaw(t.Context(), tx, run, revision, false)
				if err != nil {
					t.Fatal(err)
				}
				work, err := loadRunForkPendingWorkFromRevision(snapshot)
				if err != nil {
					t.Fatal(err)
				}
				plan := (runfork.RunForkPlan{ForkPoint: runfork.RunForkPoint{Revision: revision}, PendingWork: work}).WithHistoricalEvents(revision, []string{board, trigger})
				cut, err := newRunForkCardCut(plan)
				if err != nil {
					t.Fatal(err)
				}
				card := decisioncard.Card{RunID: run, Anchor: anchor, Status: decisioncard.StatusPending}
				if cut.certainlyOpen(card, decisioncard.HumanTaskContinuation{SourceEventID: board}) ||
					cut.certainlyOpen(card, decisioncard.HumanTaskContinuation{SourceEventID: trigger}) != (revision == 2) {
					t.Fatalf("wrong selection at revision %d: %+v", revision, work)
				}
			}
		})
	}
}

func TestHistoricalHumanTaskUsesOnlyExactSettledDeliveryAtCut(t *testing.T) {
	const run, trigger = "source-run", "trigger"
	route, err := events.NewStaticFlowRoutingSource(events.RouteIdentity{FlowID: ".", FlowInstance: run})
	if err != nil {
		t.Fatal(err)
	}
	op, err := decisioncard.NewHumanTaskOperationID(run, "operation")
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := decisioncard.NewHumanTaskAnchor(decisioncard.HumanTaskAnchor{
		RequesterAgentID: "asker", OperationID: op, Category: "review",
		Scope: decisioncard.Scope{Kind: decisioncard.ScopeGlobal}, Source: route,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, status, eventName string
		count                   int
		eventIDs                []string
		want                    bool
	}{
		{"settled", "delivered", "requested", 1, []string{trigger}, true},
		{"terminal_failure", "dead_letter", "requested", 1, []string{trigger}, true},
		{"terminal_without_attempt", "dead_letter", "requested", 1, []string{trigger}, false},
		{"retryable_failure", "failed", "requested", 1, []string{trigger}, false},
		{"in_progress", "in_progress", "requested", 1, []string{trigger}, false},
		{"never_started", "pending", "requested", 1, []string{trigger}, false},
		{"absent_trigger", "delivered", "requested", 0, nil, false},
		{"board_directive", "delivered", string(events.EventTypePlatformAgentDirective), 1, []string{trigger}, false},
		{"ambiguous", "delivered", "requested", 2, []string{trigger}, false},
		{"answered_at_cut", "delivered", "requested", 1, []string{trigger, "answer"}, true},
		{"outcome_at_cut", "delivered", "requested", 1, []string{trigger, "answer", decisioncard.HumanTaskOutcomeEventID("task", "answer")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The current card was answered. Whether it was open at the cut
			// depends only on the fixed delivery and published outcome, not that status.
			card := decisioncard.Card{CardID: "task", RunID: run, Anchor: anchor, Status: decisioncard.StatusDecided, DecisionEventID: "answer"}
			continuation := decisioncard.HumanTaskContinuation{SourceEventID: trigger, OutcomeEventID: "answer"}
			plan := (runfork.RunForkPlan{ForkPoint: runfork.RunForkPoint{Revision: 7}}).WithHistoricalEvents(7, tc.eventIDs)
			for i := 0; i < tc.count; i++ {
				plan.PendingWork = append(plan.PendingWork, runfork.RunForkPendingWork{
					DeliveryID: string(rune('a' + i)), EventID: trigger, EventName: tc.eventName, Status: tc.status,
					DeliveryRoute:   events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient("asker"), AgentIdentity: agentidentitytest.RootRuntimeForRun(t, run, "asker", ".")},
					SourceExecution: deliverylifecycle.SourceExecutionAtCut{Started: tc.status != "pending" && tc.name != "terminal_without_attempt"},
				})
			}
			cut, err := newRunForkCardCut(plan)
			if err != nil || cut.certainlyOpen(card, continuation) != tc.want {
				t.Fatalf("certainly open = %t, want %t (cut error %v)", cut.certainlyOpen(card, continuation), tc.want, err)
			}
		})
	}
}

func TestForkPendingHumanTaskPreservesDueCoordinateAndReopensDeferral(t *testing.T) {
	const parent, child = "parent", "child"
	created := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	op, err := decisioncard.NewHumanTaskOperationID(parent, "request")
	if err != nil {
		t.Fatal(err)
	}
	source, err := events.NewStaticFlowRoutingSource(events.RouteIdentity{FlowID: ".", FlowInstance: parent})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := decisioncard.FreezeSnapshot("human_task", "Review this", nil, map[string]contracts.WorkflowGateOutcomePlan{
		"approve": {Verdict: "approve", Label: "Approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []decisioncard.Scope{
		{Kind: decisioncard.ScopeFlow, FlowInstance: parent}, {Kind: decisioncard.ScopeGlobal},
	} {
		t.Run(string(scope.Kind), func(t *testing.T) {
			anchor, err := decisioncard.NewHumanTaskAnchor(decisioncard.HumanTaskAnchor{
				RequesterAgentID: "reviewer", OperationID: op, Category: "review", Scope: scope, Source: source,
			})
			if err != nil {
				t.Fatal(err)
			}
			card, err := decisioncard.New(decisioncard.Card{
				RunID: parent, CardID: decisioncard.HumanTaskCardID(parent, op), Anchor: anchor, Snapshot: snapshot,
				CreatedAt: created, BundleHash: "bundle", ExecutionMode: executionmode.Live,
			})
			if err != nil {
				t.Fatal(err)
			}
			card.DeferredUntil = created.Add(time.Minute)
			continuation := decisioncard.HumanTaskContinuation{
				RunID: parent, CardID: card.CardID, RequesterRoute: source.Route(), SourceEventID: "request-event",
				DeadlineAt: created.Add(time.Hour), BudgetBundleHash: card.BundleHash, BudgetLimit: 2,
				BudgetWindowStart: created, BudgetWindowEnd: created.AddDate(0, 0, 7),
				DeferredUntil: card.DeferredUntil, DeferCause: "fixture", State: decisioncard.HumanTaskContinuationPending,
				CreatedAt: created, UpdatedAt: created,
			}
			forkTime := created.Add(2 * time.Hour)
			if scope.Kind == decisioncard.ScopeGlobal {
				// These reads may see a decision that committed after the open census.
				card.Status, card.Verdict, card.DecisionEventID = decisioncard.StatusDecided, "approve", "later-decision"
				continuation.State, continuation.OutcomeEventID = decisioncard.HumanTaskContinuationDecisionCommitted, card.DecisionEventID
			}
			continuation.RequeueCount = 1
			forked, pending, err := forkPendingHumanTask(runfork.RunForkPlan{SourceRunID: parent}, card, continuation, child, contracts.BundleIdentity{BundleHash: card.BundleHash}, forkTime)
			if err != nil {
				t.Fatal(err)
			}
			forkAnchor, err := forked.Anchor.HumanTask()
			wantScope := scope
			if wantScope.Kind == decisioncard.ScopeFlow {
				wantScope.FlowInstance = child
			}
			if err != nil || forkAnchor.Scope != wantScope ||
				forkAnchor.RequesterAgentID != "reviewer" || pending.RequesterRoute.FlowInstance != child || pending.SourceEventID == continuation.SourceEventID {
				t.Fatalf("foreign or missing fork requester: %+v %+v (%v)", forkAnchor, pending, err)
			}
			if forked.CardID == card.CardID || forked.RunID != child || forked.Status != decisioncard.StatusPending || !forked.DeferredUntil.IsZero() ||
				!pending.DeferredUntil.IsZero() || pending.DeferCause != "" || pending.State != decisioncard.HumanTaskContinuationPending || pending.OutcomeEventID != "" ||
				pending.RequeueCount != 0 || forked.DecisionEventID != "" || forked.CardContentHash != card.CardContentHash {
				t.Fatalf("fork did not open an independent copy: %+v %+v", forked, pending)
			}
			if !pending.DeadlineAt.Equal(continuation.DeadlineAt) || !pending.DeadlineAt.Before(forkTime) ||
				pending.BudgetLimit != continuation.BudgetLimit || pending.BudgetBundleHash != continuation.BudgetBundleHash ||
				!pending.BudgetWindowStart.Equal(continuation.BudgetWindowStart) || !pending.BudgetWindowEnd.Equal(continuation.BudgetWindowEnd) {
				t.Fatalf("fork moved the admitted deadline or budget window: %+v", pending)
			}
		})
	}
}
