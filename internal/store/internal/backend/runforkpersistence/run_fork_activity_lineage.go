package runforkpersistence

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/division-sh/swarm/internal/events"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/store/internal/backend/eventrecord"
	eventrecordpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventrecordsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
)

type selectedActivityOwedProof struct {
	events          map[string]bool
	decisionParents map[string]bool
	authority       effects.Authority
	predecessor     string
	readOnly        bool
}

func (p *selectedActivityOwedProof) ownsDelivery(a runtimedelivery.ExecutionAuthority) bool {
	s := p.authority.SelectedFork
	return a.Kind() == runtimedelivery.ExecutionAuthoritySelectedContractFork && a.ForkRunID() == s.ForkRunID &&
		(a.ExecutionID() == s.ExecutionID && a.Generation() == s.Generation ||
			p.predecessor != "" && a.ExecutionID() == p.predecessor && a.Generation()+1 == s.Generation)
}

func (p *selectedActivityOwedProof) admitsRequest(id string, event events.Event) bool {
	return p == nil || p.events[id] || p.events[event.ParentEventID()] || p.decisionParents[event.ParentEventID()]
}

func (p *selectedActivityOwedProof) admitsParentDelivery(snapshot runtimedelivery.Snapshot) bool {
	return snapshot.Status == runtimedelivery.StatusDelivered && (p == nil || p.ownsDelivery(snapshot.Authority))
}

func (p *selectedActivityOwedProof) admitsFreshExecution(id string, executions []pipeline.ActivityParentExecution) bool {
	return p == nil || p.events[id] || len(executions) != 0
}

func (p *selectedActivityOwedProof) locksPostgresRows(postgres bool) bool {
	return postgres && (p == nil || !p.readOnly)
}

func (p *selectedActivityOwedProof) record(id string, validated bool) {
	if p != nil && validated {
		p.events[id] = true
	}
}

func (p *selectedActivityOwedProof) admitsDiagnostic(id string, event events.Event, diagnostic bool, requests map[string]pipeline.ActivityRequestLineage) bool {
	if p == nil || !diagnostic || p.events[id] {
		return true
	}
	_, known := requests[event.ParentEventID()]
	return known
}

func (p *selectedActivityOwedProof) admitsResult(request pipeline.ActivityRequestLineage, event events.Event) bool {
	return request.OwnsResultType(event.Type()) && (p == nil || request.OwnsResultIdentity(event))
}

// The activity owner validates facts; this adapter supplies one transactional
// snapshot and returns exact fresh request IDs, never a platform-name exemption.
func selectedContractActivityLineage(ctx context.Context, tx *sql.Tx, postgres bool, runID string, allowedSourceIDs []string, source semanticview.Source, owed *selectedActivityOwedProof) ([]string, error) {
	reject := func(eventID string, err error) ([]string, error) {
		return nil, runForkReplayResumeError("fork_events_not_selected_contract_lineage", runfork.RunForkReplayResumeFactForkReplayState,
			fmt.Sprintf("fork activity lineage %s: %v", eventID, err))
	}
	rows, err := tx.QueryContext(ctx, `SELECT CAST(event_id AS TEXT) FROM events WHERE run_id = $1 ORDER BY created_at, event_id`, runID)
	if err != nil {
		return nil, err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	deliveries := sqliteDeliveryAdapter
	var records []eventrecord.Record
	if postgres {
		deliveries = postgresDeliveryAdapter
		records, err = eventrecordpostgres.LoadMany(ctx, tx, ids)
	} else {
		records, err = eventrecordsqlite.LoadMany(ctx, tx, ids)
	}
	if err != nil {
		return reject("", err)
	}
	eventsByID := make(map[string]events.Event, len(records))
	for _, record := range records {
		admitted, err := record.Decode()
		if err != nil {
			return reject(record.EventID, err)
		}
		eventsByID[record.EventID] = admitted.Event()
	}
	rows, err = tx.QueryContext(ctx, `SELECT CAST(fork_event_id AS TEXT), CAST(COALESCE(source_obligation_event_id,source_event_id) AS TEXT) FROM run_fork_selected_contract_executions WHERE fork_run_id = $1`, runID)
	if err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, id := range allowedSourceIDs {
		allowed[id] = true
	}
	roots := map[string]bool{}
	for rows.Next() {
		var forkID, sourceID string
		if err := rows.Scan(&forkID, &sourceID); err != nil {
			rows.Close()
			return nil, err
		}
		if allowed[sourceID] {
			roots[forkID] = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	requests := map[string]pipeline.ActivityRequestLineage{}
	freshIDs := []string{}
	for _, id := range ids {
		event := eventsByID[id]
		if event.Type() != "platform.activity_requested" {
			continue
		}
		if !owed.admitsRequest(id, event) {
			continue
		}
		var lineage pipeline.ActivityRequestLineage
		if roots[id] {
			lineage, err = pipeline.SelectedActivityRequestLineage(event)
		} else {
			bundle, _ := semanticview.Bundle(source)
			hash, sourceErr := runtimecontracts.BundleHash(bundle)
			if sourceErr != nil {
				return reject(id, sourceErr)
			}
			var runHash string
			if err := tx.QueryRowContext(ctx, `SELECT bundle_hash FROM runs WHERE run_id = $1`, runID).Scan(&runHash); err != nil {
				return nil, err
			}
			if hash != runHash {
				return reject(id, fmt.Errorf("activity execution source differs from selected run"))
			}
			parent := eventsByID[event.ParentEventID()]
			if parent.ID() == "" {
				return reject(id, fmt.Errorf("activity parent is absent from fork"))
			}
			snapshots, readErr := deliveries.SnapshotsForEvent(ctx, tx, parent.ID())
			if readErr != nil {
				return reject(id, readErr)
			}
			executions := make([]pipeline.ActivityParentExecution, 0, len(snapshots))
			for _, snapshot := range snapshots {
				if !owed.admitsParentDelivery(snapshot) {
					continue
				}
				selection, readErr := snapshot.FinalSelection.Fact()
				if readErr != nil {
					return reject(id, readErr)
				}
				executions = append(executions, pipeline.ActivityParentExecution{Delivery: snapshot, RuleSelection: selection})
			}
			routingSource := event.RoutingSource()
			route := routingSource.Route()
			flowID := route.FlowID
			if routingSource.Kind() == events.RoutingSourceRoot {
				flowID = "."
			}
			if !owed.admitsFreshExecution(id, executions) {
				continue
			}
			activations, readErr := loadRunForkEntityActivations(ctx, tx, owed.locksPostgresRows(postgres), runID, route.EntityID, route.FlowInstance, flowID)
			if readErr != nil {
				return reject(id, readErr)
			}
			lineage, err = pipeline.FreshActivityRequestLineage(event, parent, source, executions, activations)
			freshIDs = append(freshIDs, id)
		}
		if err != nil {
			return reject(id, err)
		}
		requests[id] = lineage
		owed.record(id, true)
	}
	for _, id := range ids {
		event := eventsByID[id]
		subject, diagnostic, err := pipeline.ActivityDiagnosticSubject(event)
		if !owed.admitsDiagnostic(id, event, diagnostic, requests) {
			continue
		}
		if err != nil {
			return reject(id, err)
		}
		if diagnostic {
			request, ok := requests[subject]
			if !ok {
				return reject(id, fmt.Errorf("activity diagnostic subject is not an admitted request"))
			}
			if err := request.ValidateDiagnostic(event); err != nil {
				return reject(id, err)
			}
			owed.record(id, true)
		}
		if roots[id] {
			// These are exact selected physical inputs, not newly emitted
			// results under a reminted journal identity. Recheck their source
			// partition through the publication owner before final settlement.
			binding, err := loadRunForkSelectedContractBinding(ctx, tx, runID)
			if err != nil {
				return reject(id, err)
			}
			lineage, selected := event.SelectedForkLineage()
			if !selected || lineage.SourceRunID() != binding.SourceRunID {
				return reject(id, fmt.Errorf("selected input has foreign publication binding"))
			}
			if err := requireSelectedActivityResultPublishedTx(ctx, tx, binding, lineage.SourceEventID(), postgres); err != nil {
				return reject(id, err)
			}
			continue
		}
		resultType, validResult := false, false
		for _, request := range requests {
			if !owed.admitsResult(request, event) {
				continue
			}
			resultType = true
			if request.ValidateResult(event) == nil {
				validResult = true
				break
			}
		}
		if resultType && !validResult {
			return reject(id, fmt.Errorf("activity result is not owned by an admitted request"))
		}
		owed.record(id, validResult)
	}
	return freshIDs, nil
}
