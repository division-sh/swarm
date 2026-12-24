package conformance

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/runforkreadiness"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

type admittedRevisionForkFixture struct {
	runforkexecution.SelectedContractForkLifecycle
	advance                  func(context.Context, string)
	advanceBeforeBinding     bool
	planned                  atomic.Bool
	materializations         atomic.Int64
	point, previous, current runfork.RunForkPoint
	request                  runforkreadiness.MaterializeRequest
	result                   runfork.RunForkMaterialization
}

func (f *admittedRevisionForkFixture) PlanRunFork(ctx context.Context, req runfork.RunForkPlanRequest) (runfork.RunForkPlan, error) {
	plan, err := f.SelectedContractForkLifecycle.PlanRunFork(ctx, req)
	if err != nil || !f.advanceBeforeBinding || !f.planned.CompareAndSwap(false, true) {
		return plan, err
	}
	return plan, f.advanceSource(ctx, req.SourceRunID, plan.ForkPoint)
}

func (f *admittedRevisionForkFixture) advanceSource(ctx context.Context, runID string, previous runfork.RunForkPoint) error {
	f.previous = previous
	f.advance(ctx, runID)
	current, err := f.SelectedContractForkLifecycle.PlanRunFork(ctx, runfork.RunForkPlanRequest{SourceRunID: runID})
	f.current = current.ForkPoint
	return err
}

func (f *admittedRevisionForkFixture) MaterializeRunForkForSelectedContractExecution(ctx context.Context, req runforkreadiness.MaterializeRequest) (runfork.RunForkMaterialization, error) {
	if n := f.materializations.Add(1); n != 1 {
		return runfork.RunForkMaterialization{}, fmt.Errorf("unexpected materialization %d", n)
	}
	f.point = req.Preparation.ForkPoint
	if op := req.ForkOperation; op == nil || op.ResolvedPoint == nil || *op.ResolvedPoint != f.point {
		return runfork.RunForkMaterialization{}, fmt.Errorf("prepared point %+v not bound in detached operation: %+v", f.point, op)
	}
	if !f.advanceBeforeBinding {
		if err := f.advanceSource(ctx, req.SourceRunID, f.point); err != nil {
			return runfork.RunForkMaterialization{}, err
		}
	}
	f.request = req
	result, err := f.SelectedContractForkLifecycle.MaterializeRunForkForSelectedContractExecution(ctx, req)
	f.result = result
	return result, err
}

func TestIssue2655ServedDeploymentKeepsAdmittedRevisionBothStores(t *testing.T) {
	for _, cell := range []struct {
		backend, timing string
		beforeBinding   bool
	}{{"sqlite", "after_binding", false}, {"sqlite", "before_binding", true}, {"postgres", "after_binding", false}, {"postgres", "before_binding", true}} {
		t.Run(cell.backend+"/"+cell.timing, func(t *testing.T) {
			var calls atomic.Int64
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"model":"gpt-selected-external-proof","choices":[{"message":{"role":"assistant","content":"complete","tool_calls":[{"id":"emit-1","type":"function","function":{"name":"emit_task_completed","arguments":"{}"}}]}}],"usage":{"prompt_tokens":11,"completion_tokens":4,"total_tokens":15}}`))
			}))
			t.Cleanup(provider.Close)
			f := selectedExternalResourceFixture(t, cell.backend, provider.URL)
			ref, err := durabledata.ParseDeclarationRef(".", "task.assigned")
			if err != nil {
				t.Fatal(err)
			}
			sourceRun := createDeploymentResourceFixtureRun(t, f, durabledata.RunCreationDataEnvelope{Imports: []durabledata.FusedImport{{SourceInvocationID: uuid.NewString(), Declaration: ref, ExpectedHead: durabledata.AbsentHead(), InputFormat: "jsonl", Input: []byte("{}\n")}}})
			pauseDeploymentFixtureRun(t, f, sourceRun)
			atCutVersion := issue2655RunPinnedVersion(t, f, sourceRun)
			marker := uuid.NewString()
			probe := &admittedRevisionForkFixture{SelectedContractForkLifecycle: f.selected.(runforkexecution.SelectedContractForkLifecycle), advanceBeforeBinding: cell.beforeBinding}
			probe.advance = func(ctx context.Context, runID string) {
				ctx = startupownership.CarryMutationAuthority(ctx, f.ctx)
				storetest.InsertRevisionedExistingRunRootEventRecord(t, ctx, f.selected, marker, runID, "task.assigned", eventtest.Producer(events.EventProducerExternal, "admitted-revision-proof"), []byte(`{}`), events.EventEnvelope{}, time.Now().UTC())
			}
			owner := selectedExternalOwnerWithCut(t, f, &selectedExternalEffectCut{}, probe)
			forkServer := selectedExternalForkServer(t, f, owner, provider.URL)
			params := map[string]any{"source_run_id": sourceRun, "bundle_hash": f.runtime.sourceArtifactFact.BundleHash(), "idempotency_key": uuid.NewString()}
			ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
			defer cancel()
			result, rpcErr, err := deploymentForkRPCRequest(ctx, forkServer, params)
			if err != nil || len(rpcErr) != 0 {
				t.Fatalf("fork after canonical source advance: err=%v rpc=%s prepared=%+v current=%+v", err, rpcErr, probe.point, probe.current)
			}
			before, after := probe.previous, probe.current
			before.Revision, after.Revision = 0, 0
			if probe.previous.Kind != runfork.RunForkPointStateRevision || probe.current.Revision <= probe.previous.Revision || before != after {
				t.Fatalf("source advance did not isolate the revision: before=%+v current=%+v", probe.previous, probe.current)
			}
			want := probe.previous
			if cell.beforeBinding {
				want = probe.current
			}
			if probe.point != want || probe.result.ForkPoint != probe.point || result.ForkPointKind != string(probe.point.Kind) || result.ForkRevision != probe.point.Revision || result.ForkEventID != probe.point.EventID || result.ForkRunID != probe.result.ForkRunID {
				t.Fatalf("child changed its admitted cut: want=%+v prepared=%+v materialization=%+v result=%+v", want, probe.point, probe.result.ForkPoint, result)
			}
			operation := probe.request.ForkOperation
			if operation == nil || operation.ResolvedPoint == nil || *operation.ResolvedPoint != probe.point || probe.request.At != probe.point.Input {
				t.Fatalf("prepared point missing from detached operation: %+v", operation)
			}
			reader := f.selected.(apiv1.RunForkOperationReader)
			record, found, err := reader.LoadForkOperationByID(f.ctx, operation.OperationID)
			if err != nil || !found || record.Validate() != nil || record.Status != runfork.ForkOperationActivated || record.Request.ResolvedPoint == nil || *record.Request.ResolvedPoint != probe.point || record.ForkRunID != result.ForkRunID {
				t.Fatalf("durable operation lost the admitted point: found=%v record=%+v err=%v", found, record, err)
			}
			binding, err := f.selected.(interface {
				RequireRunForkSelectedContractBinding(context.Context, string) (runfork.RunForkSelectedContractBinding, error)
			}).RequireRunForkSelectedContractBinding(f.ctx, result.ForkRunID)
			if err != nil || binding.ForkPoint != probe.point || binding.BindingID != record.BindingID {
				t.Fatalf("binding lost the admitted point: %+v err=%v", binding, err)
			}
			waitSelectedDeploymentExecutionClosed(t, ctx, f, result.ForkRunID)
			if cell.beforeBinding {
				wantOrigin, err := want.MaterializationRunOrigin(sourceRun)
				if err != nil {
					t.Fatal(err)
				}
				header, err := f.selected.(operatorread.RunReader).LoadRunHeader(f.ctx, result.ForkRunID)
				if err != nil || !header.Origin.Equal(wantOrigin) {
					t.Fatalf("child did not retain the later source point: got=%+v want=%+v err=%v", header.Origin, wantOrigin, err)
				}
			} else {
				assertIssue2655ChildCutContents(t, f.ctx, f, sourceRun, result.ForkRunID, probe.point, marker, atCutVersion)
			}
			for {
				observed := selectedExternalAttempts(t, f, result.ForkRunID)
				if len(observed) == 1 && observed[0].State == effects.StateSettled {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("ordinary successor did not settle its provider attempt within the original bound: attempts=%+v err=%v", observed, ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("provider calls=%d want one", calls.Load())
			}
			attempts := selectedExternalAttempts(t, f, result.ForkRunID)
			if len(attempts) != 1 {
				t.Fatalf("child provider attempts=%+v want one", attempts)
			}
			// Lose the API cache; permanent operation replay must keep the same cut.
			rebuilt := selectedExternalForkServer(t, f, owner, provider.URL)
			replayed, replayErr := deploymentForkRPC(t, ctx, rebuilt, params)
			if len(replayErr) != 0 || !reflect.DeepEqual(replayed, result) || calls.Load() != 1 {
				t.Fatalf("permanent replay changed the child/cut: result=%+v replay=%+v error=%s calls=%d", result, replayed, replayErr, calls.Load())
			}
			if n := probe.materializations.Load(); n != 1 {
				t.Fatalf("fork and replay materialized %d times, want one", n)
			}
			if !cell.beforeBinding {
				assertIssue2655ChildCutContents(t, f.ctx, f, sourceRun, replayed.ForkRunID, probe.point, marker, atCutVersion)
			}
		})
	}
}
