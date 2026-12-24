package runlifecycle

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
	storedata "github.com/division-sh/swarm/internal/store/internal/durabledata"
	"github.com/google/uuid"
)

type flowRunMutation interface {
	Create(context.Context, runtimerunlifecycle.CreateRequest) (runtimerunlifecycle.MutationDisposition, error)
}

func (s *RunLifecyclePostgresOwner) ReconcileFlowRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope, source runtimecorrelation.SourceArtifactFact) (runtimerunlifecycle.FlowRunReconciliation, error) {
	return runPostgresLifecycleOperation(ctx, s, func(ctx context.Context, mutation postgresRunLifecycleMutation) (runtimerunlifecycle.FlowRunReconciliation, error) {
		return reconcileFlowRunTx(ctx, mutation.tx, mutation, scope, source, true)
	})
}

func (s *RunLifecycleSQLiteOwner) ReconcileFlowRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope, source runtimecorrelation.SourceArtifactFact) (runtimerunlifecycle.FlowRunReconciliation, error) {
	return runSQLiteLifecycleOperation(ctx, s, func(ctx context.Context, mutation sqliteRunLifecycleMutation) (runtimerunlifecycle.FlowRunReconciliation, error) {
		return reconcileFlowRunTx(ctx, mutation.tx, mutation, scope, source, false)
	})
}

func reconcileFlowRunTx(ctx context.Context, tx *sql.Tx, mutation flowRunMutation, scope runtimerunlifecycle.LiveRunScope, source runtimecorrelation.SourceArtifactFact, postgres bool) (runtimerunlifecycle.FlowRunReconciliation, error) {
	root, err := requireFlowReconciliationRoot(ctx, source)
	if err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	current, found, err := loadLandingRun(ctx, tx, scope)
	if err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	out := runtimerunlifecycle.FlowRunReconciliation{LandingRun: current, CommittedMutation: runtimerunlifecycle.MutationExactNoop}
	if err := observeStandingLandingHandoff(ctx, tx, &out, source); err != nil {
		return out, err
	}
	if found {
		if !current.Source.Matches(source) && current.State.Active() {
			return out, fmt.Errorf("landing run %s has not completed its bundle upgrade", current.RunID)
		}
		if current.State == runtimerunlifecycle.StateLive {
			if err := storedata.BindLiveRunHeadsTx(ctx, tx, current.RunID, source.BundleHash(), postgres, time.Now().UTC()); err != nil {
				return runtimerunlifecycle.FlowRunReconciliation{}, err
			}
		}
		return out, nil
	}
	if err := runtimerunlifecycle.SourcePricesFromContext(ctx).Check(root.Reference(), scope.FlowPath); err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	request := runtimerunlifecycle.CreateRequest{RunID: uuid.NewString(), Origin: runtimerunlifecycle.DeploymentRunOrigin(), Source: source, RootAdmission: root, StartedAt: time.Now().UTC(), LiveScope: scope}
	out.CommittedMutation, err = mutation.Create(ctx, request)
	if err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	out.LandingRun, found, err = loadLandingRun(ctx, tx, scope)
	if err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	if !found || out.RunID != request.RunID {
		return runtimerunlifecycle.FlowRunReconciliation{}, fmt.Errorf("reconciled deployment run did not become its landing run")
	}
	if err := storedata.BindLiveRunHeadsTx(ctx, tx, request.RunID, source.BundleHash(), postgres, request.StartedAt); err != nil {
		return runtimerunlifecycle.FlowRunReconciliation{}, err
	}
	out.Created = true
	return out, nil
}

func requireFlowReconciliationRoot(ctx context.Context, source runtimecorrelation.SourceArtifactFact) (sourceartifact.RootAdmission, error) {
	if err := source.Validate(); err != nil {
		return sourceartifact.RootAdmission{}, err
	}
	root, present, err := runtimecorrelation.RootAdmissionFromContext(ctx)
	if err != nil {
		return sourceartifact.RootAdmission{}, err
	}
	if !present {
		return sourceartifact.RootAdmission{}, sourceartifact.ErrRootAdmissionMissing
	}
	if root.BundleHash() != source.BundleHash() {
		return sourceartifact.RootAdmission{}, fmt.Errorf("live flow root admission does not match the supplied source")
	}
	return root, nil
}

func observeStandingLandingHandoff(ctx context.Context, tx sourceadmission.RowQueryer, landing *runtimerunlifecycle.FlowRunReconciliation, source runtimecorrelation.SourceArtifactFact) error {
	if (landing.State != runtimerunlifecycle.StateLive && landing.State != runtimerunlifecycle.StatePaused) || !landing.Source.Matches(source) {
		return nil
	}
	handoff, err := sourceadmission.ObserveStandingForkHandoff(ctx, tx, landing.RunID, landing.Source.BundleHash())
	landing.RetainedForkHandoff = handoff == sourceadmission.ForkHandoffComplete
	landing.PendingForkHandoff = handoff == sourceadmission.ForkHandoffPending
	return err
}
