package runforkpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	storedelivery "github.com/division-sh/swarm/internal/store/internal/backend/delivery"
	"github.com/division-sh/swarm/internal/store/internal/backend/effectpersistence"
	eventrecordpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventrecordsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
	"github.com/division-sh/swarm/internal/store/internal/backend/generationauthority"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/pipelinepersistence"
	privaterunlifecycle "github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle"
)

type selectedHandoffEffectOwner interface {
	RequireCurrentExternalEffectAuthorityTx(context.Context, *sql.Tx, effects.Authority) error
	RequireCompletionAuthorityNoLiveAttemptsTx(context.Context, *sql.Tx, effects.Authority) error
}

// Activation makes the child live and records the immutable result while the
// selected executor still owns its initial work. Final handoff closes that
// executor only after the work has settled.
func commitSelectedLiveHandoffTx(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, evidence runForkSelectedContractActivationEvidence,
	selectLive func(context.Context, *mutationprotocol.Attempt, string, time.Time) (string, error),
	effectOwner selectedHandoffEffectOwner, deliveries *storedelivery.Adapter, candidates mutationprotocol.CandidateWriter, sqlite bool,
) (string, error) {
	grant, present := startupownership.GenerationGrantEvidenceFromContext(ctx)
	if !present {
		return "", errors.New("live handoff requires an admitted ordinary generation")
	}
	if err := generationauthority.RequireAdmittedOrdinaryGrantTx(ctx, tx, grant, evidence.lineage.ForkBundleHash, sqlite); err != nil {
		return "", err
	}
	authority, err := selectedContractActivationAuthority(ctx, evidence.lineage.ForkRunID)
	if err != nil {
		return "", err
	}
	if err := effectOwner.RequireCurrentExternalEffectAuthorityTx(ctx, tx, authority); err != nil {
		return "", err
	}
	previous, found, err := privaterunlifecycle.LiveRunForTargetTx(ctx, tx, evidence.lineage.ForkRunID, !sqlite)
	if err != nil {
		return "", err
	}
	if found {
		if err := agentpersistence.RequireRunActorsParkedTx(ctx, tx, previous.RunID); err != nil {
			return "", err
		}
		if err := storedelivery.RequireRunContinuationsParkedTx(ctx, tx, previous.RunID); err != nil {
			return "", err
		}
		if err := effectpersistence.RequireRunPauseSettledTx(ctx, tx, previous.RunID); err != nil {
			return "", err
		}
	}
	now := time.Now().UTC()
	if _, err := selectLive(ctx, attempt, evidence.lineage.ForkRunID, now); err != nil {
		return "", err
	}
	var sourceStatus string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE run_id=$1`, evidence.lineage.SourceRunID).Scan(&sourceStatus); err != nil {
		return "", err
	}
	evidence.lineage.ForkStatus = runfork.RunForkLiveStatus
	if err := completeSelectedForkOperationAtActivation(ctx, tx, evidence.request, evidence.lineage, sourceStatus, false, !sqlite); err != nil {
		return "", err
	}
	return sourceStatus, nil
}

func finishSelectedLiveHandoffTx(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, authority effects.Authority,
	grant startupownership.GrantEvidence, ordinaryGrant any,
	effectOwner selectedHandoffEffectOwner, loadTimer selectedTimerActivationRead, cut runfork.SelectedLiveOwedCut,
	deliveries *storedelivery.Adapter, candidates mutationprotocol.CandidateWriter, sqlite bool,
) error {
	if authority.Kind != effects.AuthoritySelectedContractFork || authority.SelectedFork.ForkRunID == "" {
		return errors.New("final live handoff requires its exact selected executor")
	}
	runID := authority.SelectedFork.ForkRunID
	if err := generationauthority.RequireAdmittedOrdinaryGrantTx(ctx, tx, grant, grant.BundleHash, sqlite); err != nil {
		return err
	}
	if err := effectOwner.RequireCurrentExternalEffectAuthorityTx(ctx, tx, authority); err != nil {
		return err
	}
	if err := effectOwner.RequireCompletionAuthorityNoLiveAttemptsTx(ctx, tx, authority); err != nil {
		return err
	}
	if err := agentpersistence.RequireSelectedSelfReleaseTx(ctx, tx, runID, authority.ID); err != nil {
		return err
	}
	owed, err := selectedOwedAnchorsTx(ctx, tx, authority, cut, !sqlite, loadTimer, true)
	if err != nil {
		return err
	}
	if err := validateParkedSelectedPublications(ctx, tx, deliveries, authority, grant.BundleHash, owed, cut.Parked); err != nil {
		return err
	}
	eventIDs := slices.Sorted(maps.Keys(owed))
	if err := requireSelectedOwedReceivers(ctx, tx, deliveries, authority, grant.BundleHash, eventIDs, cut, sqlite); err != nil {
		return err
	}
	var state string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE run_id=$1`, runID).Scan(&state); err != nil {
		return err
	}
	if state != runfork.RunForkLiveStatus {
		return errors.New("final live handoff requires the activated live child")
	}
	unfinished, err := pipelinepersistence.UnacknowledgedSelectedOwedPipelineCountTx(ctx, tx, runID, eventIDs, sqlite)
	if err != nil {
		return err
	}
	if unfinished != 0 {
		return errors.New("live handoff awaits canonical pipeline acknowledgement")
	}
	now := time.Now().UTC()
	result, err := tx.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions
		SET state='closed',lease_expires_at=NULL,fence_generation=fence_generation+1,terminal_at=$6,updated_at=$6
		WHERE execution_id=$1 AND fork_run_id=$2 AND state='running' AND fence_generation=$3
		AND generation=$4 AND execution_owner=$5 AND lease_expires_at>$6 AND failure IS NULL`,
		authority.ID, runID, authority.FenceGeneration, authority.SelectedFork.Generation, authority.ExecutionOwner, now)
	if err := requireExactlyOneMutation(result, err, "close exact selected executor for live handoff"); err != nil {
		return err
	}
	fact, err := correlation.DecodeSourceArtifactFact(grant.BundleHash)
	if err != nil {
		return err
	}
	successor, err := deliverylifecycle.NewNormalExecutionAuthority(fact, grant.GrantID, grant.RuntimeGeneration)
	if err != nil {
		return err
	}
	if err := deliveries.TransferSelectedLiveAuthority(ctx, attempt, authority, successor, cut.Parked); err != nil {
		return err
	}
	complete := func(ordinary context.Context) error {
		_, err := attempt.RequestCompletion(ordinary, candidates, runID, nil)
		return err
	}
	original, err := startupownership.CaptureMutationAuthority(ctx)
	if err != nil {
		return err
	}
	if original.HasRuntimeGrant() {
		if !reflect.DeepEqual(original.GrantEvidence(), grant) {
			return errors.New("final handoff cannot replace the original ordinary generation")
		}
		return complete(effects.WithAuthority(ctx, effects.Authority{}))
	}
	return startupownership.WithLentOrdinaryMutationAuthority(ctx, ordinaryGrant, complete)
}

func validateParkedSelectedPublications(ctx context.Context, tx *sql.Tx, deliveries *storedelivery.Adapter, authority effects.Authority, bundle string, owed map[string]bool, parked []runfork.ParkedSelectedPublication) error {
	runID := authority.SelectedFork.ForkRunID
	for _, child := range parked {
		if !owed[child.EventID] || !owed[child.ParentID] || child.EventID == child.ParentID {
			return errors.New("parked publication lacks exact selected owed lineage")
		}
		var untouched bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM events e
			JOIN committed_replay_scopes s ON s.event_id=e.event_id AND s.run_id=e.run_id
			WHERE e.event_id=$1 AND e.run_id=$2 AND e.source_event_id=$3
			AND EXISTS (SELECT 1 FROM event_receipts r WHERE r.event_id=$3 AND r.subscriber_type='platform' AND r.subscriber_id='pipeline' AND r.outcome='success')
			AND NOT EXISTS (SELECT 1 FROM event_receipts r WHERE r.event_id=e.event_id)
			AND NOT EXISTS (SELECT 1 FROM workflow_publication_stage_receipts r WHERE r.event_id=e.event_id)
			AND NOT EXISTS (SELECT 1 FROM activity_attempts a WHERE a.request_event_id=e.event_id)
			AND NOT EXISTS (SELECT 1 FROM fan_out_outcomes f WHERE f.run_id=e.run_id AND f.event_id=e.event_id AND f.deployment_feed_id IS NOT NULL))`,
			child.EventID, runID, child.ParentID).Scan(&untouched); err != nil {
			return err
		}
		if !untouched {
			return fmt.Errorf("parked publication %s is not untouched or is a deployment ordinal", child.EventID)
		}
		rows, err := deliveries.SnapshotsForEvent(ctx, tx, child.EventID)
		if err != nil {
			return err
		}
		if len(rows) != len(child.DeliveryIDs) {
			return errors.New("parked publication differs from its committed delivery manifest")
		}
		for _, row := range rows {
			a := row.Authority
			if !slices.Contains(child.DeliveryIDs, row.DeliveryID) || row.RunID != runID || row.Status != deliverylifecycle.StatusPending || row.ClaimVersion != 0 || !row.ContinuationHandoffAt.IsZero() ||
				a.Kind() != deliverylifecycle.ExecutionAuthoritySelectedContractFork || a.ExecutionID() != authority.ID || a.Generation() != authority.SelectedFork.Generation || a.SourceArtifact().BundleHash() != bundle {
				return fmt.Errorf("parked delivery %s is started or foreign", row.DeliveryID)
			}
		}
		// Only the final receiver/receipt checks use this remainder. Feed
		// inventory and lineage were checked on the complete native owed set.
		delete(owed, child.EventID)
	}
	return nil
}

func requireSelectedOwedReceivers(ctx context.Context, tx *sql.Tx, deliveries *storedelivery.Adapter, authority effects.Authority, bundle string, eventIDs []string, cut runfork.SelectedLiveOwedCut, sqlite bool) error {
	runID := authority.SelectedFork.ForkRunID
	includesFeed := len(cut.FeedIDs) != 0
	snapshots, err := deliveries.SelectedOwedSnapshotsTx(ctx, tx, runID, eventIDs, includesFeed)
	if err != nil {
		return fmt.Errorf("check selected-contract fork delivery snapshots: %w", err)
	}
	for _, snapshot := range snapshots {
		if snapshot.SubscriberClass == deliverylifecycle.SubscriberNode && snapshot.Status == deliverylifecycle.StatusDeadLetter {
			if snapshot.Failure == nil {
				return fmt.Errorf("owed node delivery %s lacks its terminal failure", snapshot.DeliveryID)
			}
			return failures.FromEnvelope(*snapshot.Failure)
		}
		if includesFeed && (snapshot.Status != deliverylifecycle.StatusDelivered || snapshot.ContinuationHandoffAt.IsZero()) {
			deferred, err := selectedSessionReceiverTx(ctx, tx, authority, bundle, cut, snapshot, sqlite)
			if err != nil {
				return err
			}
			if deferred {
				continue
			}
			return fmt.Errorf("selected deployment unfinished receiver delivery: %s is %s", snapshot.DeliveryID, snapshot.Status)
		}
		if snapshot.SubscriberClass != deliverylifecycle.SubscriberAgent {
			continue
		}
		if snapshot.Status != deliverylifecycle.StatusDelivered {
			return runForkReplayResumeError("fork_selected_contract_agent_delivery_incomplete",
				runfork.RunForkReplayResumeFactForkReplayState,
				fmt.Sprintf("fork activation blocked: fork_selected_contract_agent_delivery_incomplete: delivery %s for %s/%s is %s", snapshot.DeliveryID, snapshot.SubscriberClass, snapshot.SubscriberID, snapshot.Status))
		}
		identity := snapshot.Route.AgentIdentity.Normalize()
		if err := identity.Validate(); err != nil {
			return fmt.Errorf("check selected-contract delivery agent identity: %w", err)
		}
		if identity.RunID != runID || identity.AgentID() != snapshot.SubscriberID {
			return fmt.Errorf("check selected-contract delivery agent identity: %s conflicts with %s/%s", identity.Description(), runID, snapshot.SubscriberID)
		}
	}
	return nil
}

func selectedSessionReceiverTx(ctx context.Context, tx *sql.Tx, authority effects.Authority, bundle string, cut runfork.SelectedLiveOwedCut, row deliverylifecycle.Snapshot, sqlite bool) (bool, error) {
	a := row.Authority
	if row.SubscriberClass != deliverylifecycle.SubscriberNode || row.Status != deliverylifecycle.StatusPending ||
		row.RunID != authority.SelectedFork.ForkRunID || a.ExecutionID() != authority.ID ||
		a.Generation() != authority.SelectedFork.Generation || a.SourceArtifact().BundleHash() != bundle {
		return false, nil
	}
	var admitted events.AdmittedEvent
	var found bool
	var err error
	if sqlite {
		admitted, _, found, err = eventrecordsqlite.LoadAdmitted(ctx, tx, row.EventID)
	} else {
		admitted, _, found, err = eventrecordpostgres.LoadAdmitted(ctx, tx, row.EventID)
	}
	if err != nil || !found {
		return false, err
	}
	deferred, err := pipeline.SelectedSessionDelivery(cut.Source, admitted.Event(), row)
	if err != nil || !deferred {
		return false, err
	}
	var attempted bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM event_delivery_attempts WHERE delivery_id=$1)`, row.DeliveryID).Scan(&attempted)
	return !attempted && err == nil, err
}
