package serveapp

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
)

// firstEventsBarrier holds every commit that would construct the chat receiver
// until all senders have planned it, so all but one lose the same election.
type firstEventsBarrier struct {
	mu                sync.Mutex
	senders, attempts int
	rolledBack        int
	planned           chan struct{}
}

func (b *firstEventsBarrier) hold(ctx context.Context, publications ...runtimebus.PublicationCommand) error {
	constructs := false
	for _, publication := range publications {
		for _, activation := range publication.Activations {
			constructs = constructs || activation.Identity.TemplateID == "chat"
		}
	}
	if !constructs {
		return nil
	}
	b.mu.Lock()
	b.attempts++
	if b.attempts == b.senders {
		close(b.planned)
	}
	b.mu.Unlock()
	select {
	case <-b.planned:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *firstEventsBarrier) lost(rolledBack bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rolledBack {
		b.rolledBack++
	}
}

func (b *firstEventsBarrier) publish(ctx context.Context, owner runtimebus.APIEventPublicationCommitOwner, command runtimebus.APIEventPublicationCommand) (runtimebus.CommittedAPIEventPublication, error) {
	if err := b.hold(ctx, command.Publication); err != nil {
		return runtimebus.CommittedAPIEventPublication{}, err
	}
	result, err := owner.CommitAPIEventPublication(ctx, command)
	b.lost(result.Publication.RolledBackConstruction != nil)
	return result, err
}

func (b *firstEventsBarrier) step(ctx context.Context, owner pipeline.WorkflowEngineMutationOwner, command pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	var publications []runtimebus.PublicationCommand
	for _, plan := range command.Publications {
		publications = append(publications, plan.(runtimebus.EnginePublicationPlan).PublicationCommand())
	}
	if err := b.hold(ctx, publications...); err != nil {
		return pipeline.CommittedWorkflowEngineMutation{}, err
	}
	result, err := owner.CommitWorkflowEngineMutation(ctx, command)
	b.lost(result.RolledBackConstruction != nil)
	return result, err
}

type firstEventsPostgres struct {
	*store.PostgresStore
	barrier *firstEventsBarrier
}

func (s *firstEventsPostgres) CommitAPIEventPublication(ctx context.Context, command runtimebus.APIEventPublicationCommand) (runtimebus.CommittedAPIEventPublication, error) {
	return s.barrier.publish(ctx, s.PostgresStore, command)
}

func (s *firstEventsPostgres) CommitWorkflowEngineMutation(ctx context.Context, command pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	return s.barrier.step(ctx, s.PostgresStore, command)
}

type firstEventsSQLite struct {
	*store.SQLiteRuntimeStore
	barrier *firstEventsBarrier
}

func (s *firstEventsSQLite) CommitAPIEventPublication(ctx context.Context, command runtimebus.APIEventPublicationCommand) (runtimebus.CommittedAPIEventPublication, error) {
	return s.barrier.publish(ctx, s.SQLiteRuntimeStore, command)
}

func (s *firstEventsSQLite) CommitWorkflowEngineMutation(ctx context.Context, command pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	return s.barrier.step(ctx, s.SQLiteRuntimeStore, command)
}

// Five first events for one new customer all plan the same receiver: two are
// published, two emitted by a step and one by a card's decision. Each is kept
// once, every sender gets its ordinary answer and no handler reruns.
func TestConcurrentFirstEventsElectOneReceiverBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := t.TempDir()
			for path, source := range map[string]string{
				"manifest.yaml":         "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":           "question.asked:\n  customer: text\njob.asked:\n  job: text\n  customer: text\nreview.asked:\n  review: text\n",
				"schema.yaml":           "stages: []\ninputs: [question.asked, job.asked, review.asked]\noutputs: [question.asked, job.asked, review.asked]\nconnect:\n  - {event: question.asked, from: ., to: chat, resolution: select-or-create}\n  - {event: job.asked, from: ., to: jobs, resolution: select-or-create}\n  - {event: review.asked, from: ., to: reviews, resolution: select-or-create}\n  - {event: job.done, from: jobs, to: chat, resolution: select-or-create}\n  - {event: case.opened, from: reviews, to: chat, resolution: select-or-create}\n",
				"chat/manifest.yaml":    "version: 1.0.0\nplatform_version: '*'\n",
				"chat/schema.yaml":      "instance: customer\nstages: []\ninputs: [question.asked, job.done, case.opened]\n",
				"chat/state.yaml":       "customer: text\nseen: 0\n",
				"chat/nodes.yaml":       "keeper:\n  question.asked:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n  job.done:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n  case.opened:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n",
				"jobs/manifest.yaml":    "version: 1.0.0\nplatform_version: '*'\n",
				"jobs/schema.yaml":      "instance: job\nstages: []\ninputs: [job.asked]\noutputs: [job.done]\n",
				"jobs/state.yaml":       "job: text\nruns: 0\n",
				"jobs/events.yaml":      "job.done:\n  customer: text\n",
				"jobs/nodes.yaml":       "worker:\n  job.asked:\n    data_accumulation:\n      writes: [{target_field: runs, value: state.runs + 1}]\n    emit:\n      event: job.done\n      fields: {customer: payload.customer}\n",
				"reviews/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"reviews/schema.yaml":   "instance: review\nstages:\n  new: {}\n  waiting:\n    gate:\n      decision: open_case\n      outcomes:\n        approve:\n          input:\n            customer: {type: text, required: true}\n          advances_to: done\n          emit:\n            event: case.opened\n            fields: {customer: decision.customer}\n  done: {final: true}\ninputs: [review.asked]\noutputs: [case.opened]\n",
				"reviews/state.yaml":    "review: text\n",
				"reviews/events.yaml":   "case.opened:\n  customer: text\n",
				"reviews/nodes.yaml":    "clerk:\n  review.asked:\n    advances_to: waiting\n",
			} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), source)
			}
			if _, err := packartifact.ImportEmbeddedPack(filepath.Join(root, "reviews"), "telegram", packfixture.EmbeddedBase(t)); err != nil {
				t.Fatal(err)
			}
			credentials := filepath.Join(t.TempDir(), "credentials.json")
			t.Setenv("SWARM_CREDENTIALS_FILE", credentials)
			writeChannelOnboardingLiveToolCredentials(t, credentials)
			_, start := clockDeploymentHarness(t, backend, root)
			barrier := &firstEventsBarrier{senders: 5, planned: make(chan struct{})}
			previous := projectRuntimePersistenceForServe
			projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
				projection := previous(owner)
				switch selected := projection.deps.EventStore.(type) {
				case *store.PostgresStore:
					wrapped := &firstEventsPostgres{selected, barrier}
					projection.deps.EventStore, projection.deps.WorkflowPersistence = wrapped, pipeline.NewWorkflowPersistence(wrapped)
				case *store.SQLiteRuntimeStore:
					wrapped := &firstEventsSQLite{selected, barrier}
					projection.deps.EventStore, projection.deps.WorkflowPersistence = wrapped, pipeline.NewWorkflowPersistence(wrapped)
				default:
					t.Errorf("unexpected selected store %T", selected)
				}
				return projection
			}
			t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("server shutdown=%d", code)
				}
			})
			rt := servedTestProcessRuntime(t, process)
			publish := func(name, key string, payload map[string]any) map[string]any {
				return map[string]any{"bundle_hash": served.BundleHash, "event_name": name, "payload": payload, "idempotency_key": key}
			}
			// The waiting card keeps this one run open for the five first events.
			runID := requireServedEventPublishRPCResult(t, served.Endpoint, publish("review.asked", "review", map[string]any{"review": "one"})).RunID
			var cards cursorMailboxPage
			for deadline := time.Now().Add(10 * time.Second); len(cards.Items) == 0 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				requireServedJSONRPCResult(t, served.Endpoint, "mailbox.list", map[string]any{"run_id": runID, "status": "pending"}, &cards)
			}
			if len(cards.Items) != 1 {
				t.Fatalf("pending cards=%+v", cards.Items)
			}
			decision := lifecycleDecisionParamsFromEndpoint(t, served.Endpoint, cards.Items[0].Card.CardID, "approve")
			decision["fields"] = map[string]any{"customer": "ann"}
			var senders sync.WaitGroup
			send := func(method string, params map[string]any) {
				if method == "event.publish" {
					params["run_id"] = runID
				}
				senders.Go(func() {
					if response := requestServedJSONRPC(t, served.Endpoint, method, params); response.Error != nil {
						t.Errorf("%s was refused: %+v", method, response.Error)
					}
				})
			}
			for _, key := range []string{"one", "two"} {
				send("event.publish", publish("question.asked", "question-"+key, map[string]any{"customer": "ann"}))
				send("event.publish", publish("job.asked", "job-"+key, map[string]any{"customer": "ann", "job": key}))
			}
			send("mailbox.decide", decision)
			senders.Wait()

			var chat, jobs []pipeline.WorkflowInstance
			var seen any
			deadline := time.Now().Add(15 * time.Second)
			for {
				instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
				if err != nil {
					t.Fatal(err)
				}
				chat, jobs = nil, nil
				for _, instance := range instances {
					switch instance.WorkflowName {
					case "chat":
						chat = append(chat, instance)
					case "jobs":
						jobs = append(jobs, instance)
					}
				}
				if len(chat) == 1 {
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": chat[0].EntityID}, &entity)
					seen = entity.Fields["seen"]
				}
				if seen == float64(5) || time.Now().After(deadline) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if len(chat) != 1 || seen != float64(5) {
				t.Fatalf("first events lost or split: receivers=%d seen=%v", len(chat), seen)
			}
			if len(jobs) != 2 {
				t.Fatalf("steps=%d want=2", len(jobs))
			}
			for _, job := range jobs {
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": job.EntityID}, &entity)
				if entity.Fields["runs"] != float64(1) {
					t.Fatalf("handler reran or lost its state: %+v", entity.Fields)
				}
			}
			var page operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, served.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 100}, &page)
			results := 0
			for _, event := range page.Events {
				if strings.HasSuffix(event.EventName, "job.done") || strings.HasSuffix(event.EventName, "case.opened") {
					results++
				}
			}
			barrier.mu.Lock()
			defer barrier.mu.Unlock()
			if results != 3 || barrier.rolledBack != 4 || barrier.attempts != 5 {
				t.Fatalf("results=%d losers=%d constructor plans=%d, want 3, 4 and 5", results, barrier.rolledBack, barrier.attempts)
			}
		})
	}
}
