package pipelinepersistence

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/genericschedule"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
)

// The publication command remains sealed. Only the winning attempt writes
// these coordinates, together with the stage and its settlement.
func armStageEntry(ctx context.Context, tx *sql.Tx, postgres bool, state pipeline.WorkflowEngineStateRecord, plan pipeline.WorkflowLifecycleMutationPlan) (pipeline.WorkflowEngineStateRecord, pipeline.WorkflowLifecycleMutationPlan, error) {
	if plan.StageEntry == nil {
		return state, plan, nil
	}
	entered := time.Now().UTC().Truncate(time.Microsecond)
	plan, err := armStageEntryTimers(ctx, tx, postgres, plan, entered)
	if err != nil || len(plan.Schedules) == 0 {
		return state, plan, err
	}
	updated, err := armEntryJoins(&state, &plan, entered, nil)
	if err != nil || !updated {
		return state, plan, err
	}
	return state, plan, plan.ValidateState(state)
}

func armEntryJoins(state *pipeline.WorkflowEngineStateRecord, plan *pipeline.WorkflowLifecycleMutationPlan, entered time.Time, retained map[string]any) (bool, error) {
	var raw map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(state.Accumulator, &raw); err != nil {
		return false, err
	}
	buckets, err := joinruntime.PersistedBuckets(raw)
	if err != nil {
		return false, err
	}
	joins, err := joinruntime.List(buckets)
	if err != nil {
		return false, err
	}
	changed := false
	for _, arm := range joins {
		if arm.JoinRef().StageEntry() != *plan.StageEntry || arm.DeadlineAt.IsZero() {
			continue
		}
		if !changed {
			plan.Schedules = slices.Clone(plan.Schedules)
			changed = true
		}
		if entered.IsZero() {
			entered, err = retainedJoinEntryTime(retained, arm)
			if err != nil {
				return false, err
			}
		}
		if err := armEntryJoin(arm, buckets, plan.Schedules, entered); err != nil {
			return false, err
		}
	}
	if changed {
		state.Accumulator, err = canonicaljson.MarshalPreservingNumberKinds(raw)
	}
	return changed, err
}

// Replay uses only the first projection of this life. The original plan still
// supplies both offsets, so a changed deadline cannot be hidden by readback.
func retainedJoinEntryTime(raw map[string]any, planned joinruntime.Activation) (time.Time, error) {
	buckets, err := joinruntime.PersistedBuckets(raw)
	if err != nil {
		return time.Time{}, err
	}
	actual, found, err := joinruntime.Load(buckets, planned.JoinRef().Node(), planned.Key())
	if err != nil {
		return time.Time{}, err
	}
	if !found || !actual.JoinRef().Equal(planned.JoinRef()) || actual.ArmedAt.IsZero() {
		return time.Time{}, fmt.Errorf("restart lost its exact initial join arm")
	}
	return actual.ArmedAt, nil
}

func armEntryJoin(arm joinruntime.Activation, buckets map[string]map[string]any, schedules []pipeline.WorkflowScheduleMutation, entered time.Time) error {
	for i, mutation := range schedules {
		if mutation.Kind != pipeline.WorkflowScheduleMutationUpsert || mutation.Command.TaskID != arm.TimerTaskID() {
			continue
		}
		expected, err := genericschedule.WorkflowJoinAdmission(arm, mutation.Command.ExecutionMode)
		if err != nil {
			return err
		}
		want, err := expected.ImmutableHash()
		if err != nil {
			return err
		}
		got, err := mutation.Command.ImmutableHash()
		if err != nil || got != want {
			return fmt.Errorf("join schedule differs from the prepared entry")
		}
		arm.DeadlineAt = entered.Add(arm.DeadlineAt.Sub(arm.ArmedAt))
		arm.FireAt = entered.Add(arm.FireAt.Sub(arm.ArmedAt))
		arm.ArmedAt = entered
		schedules[i].Command, err = genericschedule.WorkflowJoinAdmission(arm, mutation.Command.ExecutionMode)
		if err != nil {
			return err
		}
		return joinruntime.Store(buckets, arm)
	}
	return fmt.Errorf("new join deadline lacks its exact admission")
}
