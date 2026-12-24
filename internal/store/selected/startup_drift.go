package selected

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
)

type startupDriftReader interface {
	ActiveNonStandingRunBundleAvailabilities(context.Context) ([]runbundle.Availability, error)
	InspectRunMutationDrift(context.Context, string) (mutationlog.DriftReport, error)
}

type StartupRunDrift struct {
	Run      runbundle.Availability
	Report   mutationlog.DriftReport
	Ordinary bool
}

func readStartupRunDrift(ctx context.Context, reader startupDriftReader) ([]StartupRunDrift, error) {
	runs, err := reader.ActiveNonStandingRunBundleAvailabilities(ctx)
	if err != nil {
		return nil, err
	}
	var drift []StartupRunDrift
	for _, run := range runs {
		report, err := reader.InspectRunMutationDrift(ctx, run.RunID)
		if err != nil {
			return nil, fmt.Errorf("inspect history of run %s: %w", run.RunID, err)
		}
		if report.RunID != run.RunID {
			return nil, errors.New("startup drift report differs from its run")
		}
		if len(report.Rows) != 0 {
			drift = append(drift, StartupRunDrift{Run: run, Report: report})
		}
	}
	return drift, ctx.Err()
}

func (s *AdmissionSnapshot) InspectStartupRunDrift(ctx context.Context) ([]StartupRunDrift, error) {
	return readStartupRunDrift(ctx, s)
}

type ownedStartupDriftReader interface {
	startupDriftReader
	InspectSnapshot(context.Context, func(context.Context) error) error
	InspectAuthority(context.Context) (startupownership.AuthorityInspection, error)
	ObserveOrdinaryRunSource(context.Context, correlation.SourceArtifactFact, string) (bool, error)
}

// InspectStartupRunDrift reads the current survivors of this activated store.
// Neither the snapshot nor a partial census can escape the owner.
func (o *Owner) InspectStartupRunDrift(ctx context.Context, capability startupownership.ProcessCapability) ([]StartupRunDrift, error) {
	if o == nil || capability == nil {
		return nil, errors.New("startup drift requires the activated store and process")
	}
	o.lifetime.mu.Lock()
	process, active := o.lifetime.process, o.lifetime.state == ownershipActivated
	reader, readable := o.lifetime.resource.(ownedStartupDriftReader)
	o.lifetime.mu.Unlock()
	if !active || process == nil || !readable {
		return nil, errors.New("startup drift requires the original activated store reader")
	}
	lease, err := process.Begin(ctx)
	if err != nil {
		return nil, err
	}
	stamp, _ := process.OriginalProcess()
	drift, err := inspectOwnedStartupRunDrift(lease.Context(), stamp, reader, capability)
	if err := errors.Join(err, lease.Done()); err != nil {
		return nil, err
	}
	return drift, nil
}

func inspectOwnedStartupRunDrift(ctx context.Context, stamp processbinding.LeaseStamp, reader ownedStartupDriftReader, capability startupownership.ProcessCapability) ([]StartupRunDrift, error) {
	evidence, err := capability.Evidence()
	if err != nil {
		return nil, err
	}
	if stamp.Validate() != nil || stamp != evidence.LeaseStamp() {
		return nil, errors.New("startup drift process differs from the original activated owner")
	}
	if err := capability.ProveCurrent(ctx); err != nil {
		return nil, err
	}
	var drift []StartupRunDrift
	if err := reader.InspectSnapshot(ctx, func(ctx context.Context) error {
		var err error
		drift, err = readFencedStartupRunDrift(ctx, stamp, reader)
		return err
	}); err != nil {
		return nil, err
	}
	if err := capability.ProveCurrent(ctx); err != nil {
		return nil, err
	}
	return drift, ctx.Err()
}

func readFencedStartupRunDrift(ctx context.Context, stamp processbinding.LeaseStamp, reader ownedStartupDriftReader) ([]StartupRunDrift, error) {
	authority, err := reader.InspectAuthority(ctx)
	if err != nil {
		return nil, err
	}
	if authority.Authority == nil || authority.Authority.LeaseStamp() != stamp {
		return nil, errors.New("startup drift snapshot has a different native process generation")
	}
	drift, err := readStartupRunDrift(ctx, reader)
	if err != nil {
		return nil, err
	}
	for i := range drift {
		run := drift[i].Run
		if !run.Available() {
			return nil, fmt.Errorf("startup drift run %s lacks its retained source: %s", run.RunID, run.DetailString())
		}
		fact, err := correlation.NewSourceArtifactFact(run.BundleHash)
		if err != nil {
			return nil, err
		}
		drift[i].Ordinary, err = reader.ObserveOrdinaryRunSource(ctx, fact, run.RunID)
		if err != nil {
			return nil, err
		}
	}
	return drift, ctx.Err()
}
