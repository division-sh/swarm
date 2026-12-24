package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/google/uuid"
)

func TestIssue642RowsBatchForkSettlesEveryPendingFeedBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			repo := conformanceRepoRoot(t)
			bundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repo, canonicalrouting.CopyTwoRootDeploymentFeeds(t), contracts.DefaultPlatformSpecFile(repo))
			if err != nil {
				t.Fatal(err)
			}
			f := newDeploymentResourceFixtureWithSource(t, backend, semanticview.Wrap(bundle))
			ordinaryGrant, err := f.runtime.contextRuntime.CurrentStartupGrantEvidence()
			if err != nil {
				t.Fatal(err)
			}
			serving := f.runtime.fanOutServing
			type scanObservation struct {
				candidate startupownership.FanOutCandidate
				err       error
			}
			parked := make(chan error, 1)
			handover := make(chan struct{})
			firstChildScan := make(chan scanObservation, 1)
			defer func() {
				select {
				case <-handover:
				default:
					close(handover)
				}
				serving.SetTestScanObserver(nil)
			}()
			// Park after a completed empty read, outside the store transaction. The
			// ordinary registration stays live, but no scan can issue the batch yet.
			serving.SetTestScanObserver(func(candidate startupownership.FanOutCandidate, found bool, err error) {
				select {
				case <-handover:
					if found || err != nil {
						firstChildScan <- scanObservation{candidate, err}
						serving.SetTestScanObserver(nil)
					}
				default:
					if found && err == nil {
						err = fmt.Errorf("expected an empty scan before publishing the rows batch: %+v", candidate)
					}
					parked <- err
					<-handover
				}
			})
			serving.Wake()
			select {
			case err := <-parked:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("fan-out selector did not reach the empty scan before publication")
			}
			source, batch := uuid.NewString(), uuid.NewString()
			prepareDeploymentRowsFixtureRun(t, f, source, ".")
			live, found, err := f.selected.(runlifecycle.LiveRunReader).LoadLiveRun(f.ctx, runlifecycle.LiveRunScope{FlowPath: "."})
			if err != nil || !found || live.RunID != source {
				t.Fatalf("original live run: %+v found=%t err=%v", live, found, err)
			}
			payloads := map[string]string{"root.ready": `{"account_id":"first","document":{"source":"first-version"}}`, "root.other.ready": `{"account_id":"second","document":{"source":"second-version"}}`}
			command := durabledata.RunCreationCommand{PublicationID: batch, RunID: source, Actor: "operator", BundleHash: f.runtime.sourceArtifactFact.BundleHash()}
			for _, event := range []string{"root.ready", "root.other.ready"} {
				ref, err := durabledata.ParseDeclarationRef(".", event)
				if err != nil {
					t.Fatal(err)
				}
				command.Data.Imports = append(command.Data.Imports, durabledata.FusedImport{Declaration: ref, SourceInvocationID: uuid.NewString(), ExpectedHead: durabledata.AbsentHead(), InputFormat: "jsonl", Input: []byte(payloads[event] + "\n")})
			}
			receipt, err := f.runtime.bus.PublishDeploymentFeedsAcknowledged(f.ctx, command, apiidempotency.Request{Method: "run.start", Actor: apiidempotency.BearerActor("operator"), Now: time.Now().UTC(), TTL: time.Hour}, live)
			if err != nil || !receipt.Acknowledged || receipt.Record.Summary.Kind != "rows_publication" || receipt.Record.Summary.PublicationID != batch || len(receipt.Record.DeploymentFeedIDs()) != 2 {
				t.Fatalf("two-feed rows batch: %+v err=%v", receipt.Record, err)
			}
			versions := map[string]durabledata.VersionID{}
			for _, item := range receipt.Record.Evidence.RunBinding {
				if item.Import != nil {
					versions[item.Import.Declaration.EventName] = item.Import.Candidate.VersionID
				}
			}
			planner := f.selected.(interface {
				PlanRunFork(context.Context, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
			})
			plan, err := planner.PlanRunFork(f.ctx, runfork.RunForkPlanRequest{SourceRunID: source, PublicationID: batch})
			if err != nil || plan.ForkPoint.Kind != runfork.RunForkPointStateRevision || len(plan.FanOutObligations) != 2 {
				t.Fatalf("fixed rows batch cut: %+v err=%v", plan, err)
			}
			batchFeeds, seen := receipt.Record.DeploymentFeedIDs(), map[string]bool{}
			for _, obligation := range plan.FanOutObligations {
				intent, feed := obligation.Intent, obligation.Intent.Request.Deployment
				id := intent.Request.Key.DeploymentFeedID
				if feed == nil || !slices.Contains(batchFeeds, id) || seen[id] || versions[feed.Declaration.EventName] != feed.VersionID || intent.Request.Cardinality != 1 || intent.Cursor != 0 || len(obligation.Outcomes) != 0 {
					t.Fatalf("batch cut must retain each exact pending feed once: %+v", obligation)
				}
				seen[id] = true
			}
			owner, _ := deploymentForkOwner(t, f)
			server := deploymentForkServer(t, f, owner)
			params := map[string]any{"source_run_id": source, "publication_id": batch, "bundle_hash": command.BundleHash, "idempotency_key": uuid.NewString()}
			result, rpcErr := deploymentForkRPC(t, f.ctx, server, params)
			if len(rpcErr) != 0 || result.ForkRunID == "" || result.ForkRunID == source || result.ForkRevision != plan.ForkPoint.Revision {
				t.Fatalf("served rows batch fork: %+v error=%s", result, rpcErr)
			}
			owed, err := f.selected.ReadFanOutSettlement(f.ctx, result.ForkRunID, time.Now().UTC())
			if result.ForkRunStatus != runfork.RunForkLiveStatus || err != nil || owed.Open != 2 || owed.Owed != 2 || owed.Blocked != 0 || owed.Unsettled != 0 {
				t.Fatalf("before first issuing scan: fork=%+v settlement=%+v err=%v", result, owed, err)
			}
			close(handover)
			waitNotifyAllChildrenRuntimeWithin(t, f.runtime, result.ForkRunID, 30*time.Second)
			select {
			case scan := <-firstChildScan:
				if scan.err != nil || scan.candidate.GrantID != ordinaryGrant.GrantID || scan.candidate.Key.RunID != result.ForkRunID || scan.candidate.Key.DeploymentFeedID == "" {
					t.Fatalf("first issuing scan must select a child feed under the ordinary grant: %+v err=%v", scan.candidate, scan.err)
				}
			default:
				t.Fatal("missing first ordinary fan-out scan after handover")
			}
			outcomes, err := storetest.ReadFanOutPublishedOutcomeStorage(f.ctx, f.selected, result.ForkRunID)
			if err != nil || len(outcomes) != 2 {
				t.Fatalf("batch child committed outcomes: %+v err=%v", outcomes, err)
			}
			events := map[string]bool{}
			for _, outcome := range outcomes {
				if outcome.Ordinal != 0 || outcome.Kind != "committed" || outcome.EventID == "" || events[outcome.EventID] {
					t.Fatalf("batch child committed event must be distinct: %+v", outcome)
				}
				events[outcome.EventID] = true
			}
			readServer := f.operatorServer(t)
			for eventName, raw := range payloads {
				var want map[string]any
				if err := json.Unmarshal([]byte(raw), &want); err != nil {
					t.Fatal(err)
				}
				page := deploymentResourcePublicEventsByName(t, f.ctx, readServer, result.ForkRunID, eventName, "")
				if len(page.Events) != 1 || page.NextCursor != "" {
					t.Fatalf("batch child %s event page: %+v", eventName, page)
				}
				event := page.Events[0]
				if !events[event.EventID] || !reflect.DeepEqual(event.Payload, want) || len(event.Deliveries) != 1 || event.Deliveries[0].Status != "delivered" {
					t.Fatalf("batch child %s did not replay the exact feed once: %+v", eventName, event)
				}
				delete(events, event.EventID)
			}
		})
	}
}

func TestIssue642MultipleRootFeedsStartForkAndRestartBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, emptySecond := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/second_empty=%t", backend, emptySecond), func(t *testing.T) {
				repo := conformanceRepoRoot(t)
				bundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repo, canonicalrouting.CopyTwoRootDeploymentFeeds(t), contracts.DefaultPlatformSpecFile(repo))
				if err != nil {
					t.Fatal(err)
				}
				f := newDeploymentResourceFixtureWithSource(t, backend, semanticview.Wrap(bundle))
				var data durabledata.RunCreationDataEnvelope
				payloads := map[string]string{"root.ready": `{"account_id":"first","document":{"source":"first-version"}}`, "root.other.ready": `{"account_id":"second","document":{"source":"second-version"}}`}
				wantOutcomes := 2
				if emptySecond {
					payloads["root.other.ready"], wantOutcomes = "", 1
				}
				for _, event := range []string{"root.ready", "root.other.ready"} {
					var rows []byte
					if payloads[event] != "" {
						rows = []byte(payloads[event] + "\n")
					}
					ref, err := durabledata.ParseDeclarationRef(".", event)
					if err != nil {
						t.Fatal(err)
					}
					data.Imports = append(data.Imports, durabledata.FusedImport{SourceInvocationID: uuid.NewString(), Declaration: ref, ExpectedHead: durabledata.AbsentHead(), InputFormat: "jsonl", Input: rows})
				}
				source := createDeploymentResourceFixtureRun(t, f, data)
				waitNotifyAllChildrenRuntimeWithin(t, f.runtime, source, 30*time.Second)
				planning := f.selected.(interface {
					PlanRunFork(context.Context, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
				})
				plan, err := planning.PlanRunFork(f.ctx, runfork.RunForkPlanRequest{SourceRunID: source, AtStart: true})
				if err != nil || plan.ForkPoint.Kind != runfork.RunForkPointRunStart || plan.ForkPoint.Revision != 1 || plan.StartFirstTurn != nil || plan.EventCountAtFork != 0 || len(plan.FanOutObligations) != 2 {
					t.Fatalf("multiple feeds do not have an eventless original start: %+v error=%v", plan, err)
				}
				versions := make(map[string]string, 2)
				for _, obligation := range plan.FanOutObligations {
					intent := obligation.Intent
					if intent.Request.Deployment == nil || intent.Request.Deployment.Declaration.FlowPath != "." || intent.Cursor != 0 || len(obligation.Outcomes) != 0 {
						t.Fatalf("original creation already issued or misaddressed a feed: %+v", obligation)
					}
					name := intent.Request.Deployment.Declaration.EventName
					_, known := payloads[name]
					if !known || versions[name] != "" {
						t.Fatalf("original feed declaration duplicated or changed: %+v", intent)
					}
					wantCardinality := 1
					if payloads[name] == "" {
						wantCardinality = 0
					}
					if intent.Request.Cardinality != wantCardinality {
						t.Fatalf("original feed changed exact cardinality: %+v want=%d", intent, wantCardinality)
					}
					versions[name] = string(intent.Request.Source.VersionID)
				}
				before, err := storetest.ReadSelectedForkSourceDomain(f.ctx, f.selected, source)
				if err != nil {
					t.Fatal(err)
				}
				owner, _ := deploymentForkOwner(t, f)
				params := map[string]any{"source_run_id": source, "at_start": true, "bundle_hash": f.runtime.sourceArtifactFact.BundleHash(), "idempotency_key": uuid.NewString()}
				forkServer := deploymentForkServer(t, f, owner)
				result, rpcErr := deploymentForkRPC(t, f.ctx, forkServer, params)
				if len(rpcErr) != 0 || result.ForkRunID == "" || result.ForkRevision != 1 || result.ForkPointKind != string(runfork.RunForkPointRunStart) || result.ForkEventID != "" || len(result.DataPins) != 2 {
					t.Fatalf("multiple-feed start fork: result=%+v error=%s", result, rpcErr)
				}
				seen := make(map[string]bool, 2)
				for _, pin := range result.DataPins {
					if pin.Declaration.FlowPath != "." || versions[pin.Declaration.EventName] != string(pin.VersionID) || seen[pin.Declaration.EventName] || pin.RunID != result.ForkRunID {
						t.Fatalf("child lost an exact independent pin: %+v", pin)
					}
					seen[pin.Declaration.EventName] = true
				}
				wait, cancel := context.WithTimeout(f.ctx, 30*time.Second)
				defer cancel()
				var settled []storetest.FanOutPublishedOutcomeStorageEvidence
				for {
					settled, err = storetest.ReadFanOutPublishedOutcomeStorage(wait, f.selected, result.ForkRunID)
					if err != nil {
						t.Fatal(err)
					}
					if len(settled) == wantOutcomes {
						break
					}
					select {
					case <-wait.Done():
						t.Fatalf("multiple child feeds did not issue exactly %d outcomes: %+v error=%v", wantOutcomes, settled, wait.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
				events := map[string]bool{}
				for _, outcome := range settled {
					if outcome.Ordinal != 0 || outcome.Kind != "committed" || outcome.EventID == "" || events[outcome.EventID] {
						t.Fatalf("multiple child feed outcome changed identity/count: %+v", settled)
					}
					events[outcome.EventID] = true
				}
				childServer := f.operatorServer(t)
				for event, raw := range payloads {
					if raw == "" {
						page := deploymentResourcePublicEventsByName(t, wait, childServer, result.ForkRunID, event, "")
						if len(page.Events) != 0 || page.NextCursor != "" {
							t.Fatalf("empty child feed invented events/receiver: %+v", page)
						}
						continue
					}
					var expected map[string]any
					if err := json.Unmarshal([]byte(raw), &expected); err != nil {
						t.Fatal(err)
					}
					for {
						page := deploymentResourcePublicEventsByName(t, wait, childServer, result.ForkRunID, event, "")
						if len(page.Events) == 1 && len(page.Events[0].Deliveries) == 1 && page.Events[0].Deliveries[0].Status == "delivered" {
							if !events[page.Events[0].EventID] || page.NextCursor != "" || !reflect.DeepEqual(page.Events[0].Payload, expected) {
								t.Fatalf("child feed payload/event changed: %+v", page)
							}
							break
						}
						select {
						case <-wait.Done():
							t.Fatalf("child feed %s did not settle: %+v error=%v", event, page, wait.Err())
						case <-time.After(10 * time.Millisecond):
						}
					}
				}
				childBefore, err := storetest.ReadSelectedForkSourceDomain(wait, f.selected, result.ForkRunID)
				if err != nil {
					t.Fatal(err)
				}
				replay, rpcErr := deploymentForkRPC(t, wait, forkServer, params)
				if len(rpcErr) != 0 || !reflect.DeepEqual(result, replay) {
					t.Fatalf("multiple-feed same-key fork minted different work: %+v error=%s", replay, rpcErr)
				}
				cleanup, finish := context.WithTimeout(context.WithoutCancel(f.ctx), 10*time.Second)
				defer finish()
				if err := owner.RetireSelectedContexts(cleanup); err != nil {
					t.Fatalf("multiple-feed child did not join retirement: error=%v", err)
				}
				old := f.runtime
				join := beginServingLifetimeJoin(old, nil)
				assertServingJoinComplete(t, join, old, nil)
				if err := f.topology.capability.Release(cleanup); err != nil {
					t.Fatal(err)
				}
				f.ctx = testAuthorActivityContextForBundle(context.Background(), f.runtime.sourceArtifactFact)
				f.topology = newNotifyAllChildrenProcessTopology(t, f.ctx, f.selected, f.source)
				f.ctx = originalConformanceFixtureContext(t, f.ctx, f.selected)
				f.boot(t)
				recovered, _ := deploymentForkOwner(t, f)
				restartedServer := deploymentForkServer(t, f, recovered)
				replay, rpcErr = deploymentForkRPC(t, f.ctx, restartedServer, params)
				if len(rpcErr) != 0 || !reflect.DeepEqual(result, replay) {
					t.Fatalf("multiple-feed restart lost the durable acknowledgment: %+v error=%s", replay, rpcErr)
				}
				after, err := storetest.ReadSelectedForkSourceDomain(f.ctx, f.selected, source)
				childAfter, childErr := storetest.ReadSelectedForkSourceDomain(f.ctx, f.selected, result.ForkRunID)
				if err != nil || childErr != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(childBefore, childAfter) {
					t.Fatalf("multiple-feed fork/recovery changed completed source or child business evidence: errors=%v/%v", err, childErr)
				}
				joined, stop := context.WithTimeout(context.WithoutCancel(f.ctx), 10*time.Second)
				defer stop()
				if err := recovered.RetireSelectedContexts(joined); err != nil {
					t.Fatalf("multiple-feed successor did not join retirement: error=%v", err)
				}
			})
		}
	}
}
