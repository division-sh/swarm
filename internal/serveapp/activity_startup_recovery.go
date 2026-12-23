package serveapp

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
)

func buildRecoveredSelectedAPICapabilities(ctx context.Context, stores *storeselected.Owner, req selectedAPICapabilityRequest, contexts []serveRuntimeBundleContext) (selectedAPICapabilities, func(*runtime.Runtime) error, string, error) {
	publish, err := recoverServeDisplacedHTTPActivities(ctx, req.ProcessCapability, contexts)
	if err != nil {
		return selectedAPICapabilities{}, nil, "activity_startup_recovery", err
	}
	caps, err := buildSelectedAPICapabilities(stores, req)
	return caps, publish, "runtime_context", err
}

// Native recovery settles the journal at the early startup cut. The returned
// publication is held until each exact runtime has admitted its delivery owner.
func recoverServeDisplacedHTTPActivities(ctx context.Context, capability startupownership.ProcessCapability, contexts []serveRuntimeBundleContext) (func(*runtime.Runtime) error, error) {
	if ctx == nil {
		return nil, fmt.Errorf("activity startup recovery requires its process context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	targets, err := serveActivityRecoveryTargets(contexts)
	if err != nil {
		return nil, err
	}
	for _, candidate := range contexts {
		if err := candidate.runtime.PrepareAuthorActivityCatalog(); err != nil {
			return nil, err
		}
	}
	summary, err := startupownership.ReconcileDisplacedHTTPActivities(ctx, capability)
	if err != nil {
		return nil, err
	}
	// Validate the complete returned routing set before publishing any result.
	for _, recovered := range summary.Results {
		if targets[recovered.BundleHash] == nil {
			return nil, fmt.Errorf("recovered activity %s in run %s has no exact admitted source context", recovered.ActivityID, recovered.RunID)
		}
	}
	return func(rt *runtime.Runtime) error {
		for _, recovered := range summary.Results {
			if targets[recovered.BundleHash] != rt {
				continue
			}
			publicationCtx := worklifetime.WithProcess(ctx, rt.Options.ProcessWorkOwner)
			publicationCtx = correlation.WithRuntimeInstanceID(publicationCtx, rt.Options.RuntimeInstanceID)
			publicationCtx = correlation.WithSourceArtifactFact(publicationCtx, rt.Options.SourceArtifactFact)
			publicationCtx = authoractivity.WithScope(publicationCtx, authoractivity.BundleScope(rt.Options.RuntimeInstanceID, recovered.BundleHash))
			if err := rt.Pipeline.PublishRecoveredHTTPActivity(publicationCtx, recovered); err != nil {
				return &activityStartupPublicationError{cause: fmt.Errorf("publish recovered activity %s in run %s: %w", recovered.ActivityID, recovered.RunID, err)}
			}
		}
		return nil
	}, nil
}

type activityStartupPublicationError struct{ cause error }

func (e *activityStartupPublicationError) Error() string { return e.cause.Error() }
func (e *activityStartupPublicationError) Unwrap() error { return e.cause }

func serveRuntimeReleaseFailureStage(err error) string {
	var publicationErr *activityStartupPublicationError
	if errors.As(err, &publicationErr) {
		return "activity_startup_recovery"
	}
	return "channel_onboarding"
}

func serveActivityRecoveryTargets(contexts []serveRuntimeBundleContext) (map[string]*runtime.Runtime, error) {
	targets := make(map[string]*runtime.Runtime, len(contexts))
	var process *worklifetime.Process
	var instance string
	for _, candidate := range contexts {
		rt := candidate.runtime
		if candidate.sourceArtifactFact.Validate() != nil || rt == nil || rt.Pipeline == nil ||
			!candidate.sourceArtifactFact.Matches(rt.Options.SourceArtifactFact) ||
			rt.Options.ProcessWorkOwner == nil || strings.TrimSpace(rt.Options.RuntimeInstanceID) == "" {
			return nil, fmt.Errorf("activity recovery source requires its exact constructed runtime context")
		}
		if process != nil && (process != rt.Options.ProcessWorkOwner || instance != rt.Options.RuntimeInstanceID) {
			return nil, fmt.Errorf("activity recovery sources belong to different process runtimes")
		}
		process, instance = rt.Options.ProcessWorkOwner, rt.Options.RuntimeInstanceID
		bundle := candidate.sourceArtifactFact.BundleHash()
		if targets[bundle] != nil {
			return nil, fmt.Errorf("activity recovery source has ambiguous runtime contexts")
		}
		targets[bundle] = rt
	}
	return targets, nil
}
