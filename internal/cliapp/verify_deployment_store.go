package cliapp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/platform"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/bootverify"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/destructivereset"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/runtime/timerobligation"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
)

func verifyAbsentSQLiteStoreCause(err error) *bootverify.AdmissionNotRunCause {
	var absent *storeselected.AbsentSQLiteStore
	if !errors.As(err, &absent) {
		return nil
	}
	return &bootverify.AdmissionNotRunCause{Kind: bootverify.AdmissionAbsentSQLiteStore, Path: absent.Path}
}

type serveStoreInspection struct {
	selection    storebackend.Selection
	dryRun       bool
	input        **storeselected.BootCheckInput
	reset        *destructivereset.Operation
	construction *bootverify.ConstructionTarget
}

func inspectVerifySelectedStore(ctx context.Context, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, swarmDir cliSwarmDirOptions, source semanticview.Source, opts runtime.WorkflowContractValidationOptions, packBases packartifact.PlatformPackBaseResolver, workspaces workspace.Resolver, workspaceOK bool, result *runtime.WorkflowContractValidationResult, serve ...serveStoreInspection) *verifyRetainedAdmissionInventory {
	subject := "project:" + repo
	var selected *storeselected.AdmissionInspection
	var schemaRequest store.SchemaBootstrapRequest
	storeBudget := verifyLocalDeadline
	defer func() {
		if selected == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), verifyCleanupDeadline)
		defer cancel()
		verifyDeploymentObservation(cleanup, result, "selected_store_cleanup", "internal/store/selected.AdmissionInspection.Close", subject, failures.ClassDependencyUnavailable, func(context.Context) error {
			return selected.Close()
		})
	}()
	opened := verifyDeploymentObservation(ctx, result, "selected_store_access", bootverify.SelectedStoreAccessOwner, subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		var selections []storebackend.Selection
		if len(serve) != 0 {
			selections = append(selections, serve[0].selection)
		}
		request, schema, err := prepareVerifySelectedStoreInspection(ctx, repo, paths, cfg, swarmDir, source, selections...)
		if err != nil {
			return err
		}
		if len(serve) != 0 {
			request.CheckTarget = serve[0].construction
		}
		schemaRequest = schema
		if request.Selection.Backend == storebackend.BackendPostgres {
			storeBudget = verifyRemoteDeadline
		}
		bounded, cancel := context.WithTimeout(ctx, storeBudget)
		defer cancel()
		selected, err = storeselected.OpenAdmissionInspection(bounded, request)
		captureServeAbsentInput(err, schema, serve)
		if bounded.Err() != nil {
			return bounded.Err()
		}
		return err
	})
	if !opened {
		accountVerifyStoreAccessFailure(result, subject)
		return nil
	}
	if !accountVerifyServePossession(result, subject, serve) && verifyDeploymentBoundedObservation(ctx, storeBudget, result, "startup_process_possession", "internal/store/selected.AdmissionInspection.ProbePossession", subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		possession, err := selected.ProbePossession(ctx)
		if err != nil {
			var acquisition *startupownership.AcquisitionError
			if errors.As(err, &acquisition) {
				return failures.Wrap(failures.ClassLifecycleConflict, "verify_possession_refused", "verify", "possession", nil, err)
			}
			return err
		}
		if !possession.Available {
			return failures.New(failures.ClassLifecycleConflict, "verify_possession_refused", "verify", "possession", map[string]any{"reason": "selected store possession is currently held"})
		}
		return possession.Validate()
	}) {
		result.BootReport.Observations[len(result.BootReport.Observations)-1].Reason = "momentary possession was available and released; this is not authority, MVCC evidence, or a guarantee of later boot acquisition"
		result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
			ID: "startup_process_acquisition", Owner: "internal/runtime/startupownership.Store.AcquireProcessCapability", Subject: subject,
			Reason: "boot must independently acquire and retain possession and record its authority; verification leaves no capability or lock",
		})
	}
	tailAccounted := false
	var retained *verifyRetainedAdmissionInventory
	schemaOK := verifyDeploymentBoundedObservation(ctx, storeBudget, result, "selected_store_schema", "internal/store/selected.AdmissionInspection.Inspect", subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		inspection, err := selected.Inspect(ctx, schemaRequest, func(snapshot *storeselected.AdmissionSnapshot) error {
			var err error
			retained, tailAccounted, err = inspectVerifyAdmissionSnapshot(ctx, snapshot, subject, repo, paths, cfg, source, opts, packBases, result, serve)
			return err
		})
		if err == nil && !inspection.Fresh && len(inspection.MissingDeploymentTables) != 0 {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "store_schema_preparation", Owner: "internal/store.SchemaBootstrapper.BootstrapSchema", Subject: subject,
				Reason: "boot must prepare missing deployment tables: " + strings.Join(inspection.MissingDeploymentTables, ", ") + "; verification never creates tables",
			})
		}
		return err
	})
	if !tailAccounted {
		blockVerifyStoreTail(result, subject, "selected store schema inspection did not complete")
	}
	if retained != nil && (len(serve) == 0 || serve[0].reset == nil || serve[0].reset.Cleanup != nil) {
		inspectVerifyRetainedDependencies(ctx, retained, schemaOK, cfg, source, opts, workspaces, workspaceOK, result)
	}
	return retained
}

func accountVerifyServePossession(result *runtime.WorkflowContractValidationResult, subject string, serve []serveStoreInspection) bool {
	if len(serve) == 0 || (serve[0].construction == nil && !serve[0].dryRun) {
		return false
	}
	owner, reason := "internal/store/selected.AdmissionInspection.ProbePossession", "boot must independently acquire and retain possession and record its authority; verification leaves no capability or lock"
	if serve[0].construction != nil {
		owner, reason = "internal/store/construction", "the native constructor retains physical exclusion; no separate availability probe is performed and no process generation has been admitted"
	}
	result.BootReport.Observations = append(result.BootReport.Observations, bootverify.AdmissionObservation{
		CheckID: "startup_process_possession", Owner: owner, Subject: subject,
		Class: bootverify.AdmissionDeploymentObservation, Status: bootverify.AdmissionNotApplicable, Reason: reason,
	})
	if serve[0].construction == nil {
		result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
			ID: "startup_process_acquisition", Owner: "internal/runtime/startupownership.Store.AcquireProcessCapability", Subject: subject, Reason: reason,
		})
	}
	return true
}

func captureServeAbsentInput(err error, schema store.SchemaBootstrapRequest, serve []serveStoreInspection) {
	if err == nil || len(serve) == 0 || serve[0].input == nil {
		return
	}
	var absent *storeselected.AbsentSQLiteStore
	if errors.As(err, &absent) {
		*serve[0].input = absent.BootInput(schema)
	}
}

func inspectVerifyAdmissionSnapshot(ctx context.Context, snapshot *storeselected.AdmissionSnapshot, subject, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, source semanticview.Source, opts runtime.WorkflowContractValidationOptions, packBases packartifact.PlatformPackBaseResolver, result *runtime.WorkflowContractValidationResult, serve []serveStoreInspection) (*verifyRetainedAdmissionInventory, bool, error) {
	if len(serve) != 0 && serve[0].input != nil {
		input, err := snapshot.CaptureBootInput(ctx)
		if err != nil {
			return nil, false, err
		}
		*serve[0].input = input
	}
	fresh, err := snapshot.RequiresSchemaPreparation()
	if err != nil {
		return nil, false, err
	}
	if fresh {
		if len(serve) != 0 && serve[0].reset != nil {
			return nil, false, destructivereset.ErrOperationChanged
		}
		accountVerifyStoreTail(result, subject, "canonical schema inspection proves the fresh store has no retained platform state", true)
		result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
			ID: "store_schema_preparation", Owner: "internal/store.SchemaBootstrapper.BootstrapSchema", Subject: subject,
			Reason: "fresh store schema must be prepared by boot; verification never creates tables",
		})
		return nil, true, nil
	}
	if len(serve) != 0 {
		if err := matchServeCheckReset(ctx, snapshot, serve[0].reset); err != nil {
			return nil, false, err
		}
		if serve[0].reset != nil {
			if serve[0].reset.Cleanup != nil {
				if _, err := inspectServeResetDiscard(ctx, snapshot, *serve[0].reset); err != nil {
					return nil, false, err
				}
				return inspectVerifyRecoverySnapshot(ctx, snapshot, repo, paths, cfg, source, opts, packBases, result), true, nil
			}
			retained, err := inspectServeResetSnapshot(ctx, snapshot, *serve[0].reset, cfg.Config.Runtime.RecoveryOnStartup, result)
			return retained, true, err
		}
	}
	return inspectVerifyRecoverySnapshot(ctx, snapshot, repo, paths, cfg, source, opts, packBases, result), true, nil
}

func accountVerifyStoreAccessFailure(result *runtime.WorkflowContractValidationResult, subject string) {
	access := result.BootReport.Observations[len(result.BootReport.Observations)-1]
	if access.NotRunCause != nil {
		for _, check := range bootverify.SelectedStoreAbsentAdmissionChecks() {
			result.BootReport.Observations = append(result.BootReport.Observations, bootverify.AdmissionObservation{
				CheckID: check.ID, Owner: check.Owner, Subject: access.Subject, Class: bootverify.AdmissionDeploymentObservation,
				Status: bootverify.AdmissionNotRun, Reason: access.Reason, Dependencies: []string{"selected_store_access"},
			})
		}
		return
	}
	blockVerifyStoreTail(result, subject, "selected store access did not complete")
	result.BootReport.Observations = append(result.BootReport.Observations, bootverify.AdmissionObservation{
		CheckID: "startup_process_possession", Owner: "internal/store/selected.AdmissionInspection.ProbePossession", Subject: subject,
		Class: bootverify.AdmissionDeploymentObservation, Status: bootverify.AdmissionNotRun,
		Reason: "selected store access did not complete", Dependencies: []string{"selected_store_access"},
	})
}

func prepareVerifySelectedStoreInspection(ctx context.Context, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, swarmDirOpts cliSwarmDirOptions, source semanticview.Source, selected ...storebackend.Selection) (storeselected.AuthorityRequest, store.SchemaBootstrapRequest, error) {
	var selection storebackend.Selection
	if len(selected) != 0 {
		selection = selected[0]
	} else {
		root, err := NewInvocationRoot(repo)
		if err != nil {
			return storeselected.AuthorityRequest{}, store.SchemaBootstrapRequest{}, err
		}
		swarmDir, err := resolveCLISwarmDirFromConfig(root, swarmDirOpts, cfg.cli)
		if err != nil {
			return storeselected.AuthorityRequest{}, store.SchemaBootstrapRequest{}, err
		}
		local, err := ResolveLocalRuntimeState(LocalRuntimeStateOptions{
			RepoRoot: repo, ResolvedPaths: paths, SwarmDir: swarmDir, Config: cfg.Config, EnforceLegacySQLite: true,
		})
		if err != nil {
			return storeselected.AuthorityRequest{}, store.SchemaBootstrapRequest{}, err
		}
		selection = local.StoreSelection
	}
	request, err := selectedAuthorityRequest(ctx, selection, cfg.Config)
	if err != nil {
		return request, store.SchemaBootstrapRequest{}, err
	}
	schema, err := serveCheckPlatformSchema()
	return request, schema, err
}

type verifyRetainedAdmissionInventory struct {
	forks    []runforkexecution.InspectedSelectedForkRecovery
	actors   manager.RetainedActorInspection
	channels channelonboarding.RetainedActivationInventory
	forksOK  bool
	actorsOK bool
}

func inspectSecretsCheckChannels(ctx context.Context, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, source semanticview.Source, observe func(context.Context, channelonboarding.RetainedActivationReader, []channelonboarding.Operation) error) (err error) {
	request, schema, err := prepareVerifySelectedStoreInspection(ctx, repo, paths, cfg, cliSwarmDirOptions{}, source)
	if err != nil {
		return err
	}
	bound := verifyLocalDeadline
	sqlite := request.Selection.Backend == storebackend.BackendSQLite
	if !sqlite {
		bound = verifyRemoteDeadline
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	selected, err := storeselected.OpenAdmissionInspection(ctx, request)
	var absent *storeselected.AbsentSQLiteStore
	if errors.As(err, &absent) {
		return observe(ctx, nil, nil)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, selected.Close()) }()
	_, err = selected.Inspect(ctx, schema, func(snapshot *storeselected.AdmissionSnapshot) error {
		fresh, err := snapshot.RequiresSchemaPreparation()
		if err != nil {
			return err
		}
		if sqlite && fresh {
			return observe(ctx, nil, nil)
		}
		registered, err := snapshot.ListDeploymentChannelOnboardingOperations(ctx)
		if err != nil {
			return err
		}
		return observe(ctx, snapshot, registered)
	})
	return err
}

func inspectVerifyRecoverySnapshot(ctx context.Context, snapshot *storeselected.AdmissionSnapshot, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, source semanticview.Source, opts runtime.WorkflowContractValidationOptions, packBases packartifact.PlatformPackBaseResolver, result *runtime.WorkflowContractValidationResult) *verifyRetainedAdmissionInventory {
	retained := &verifyRetainedAdmissionInventory{}
	hash := result.BootReport.SourceArtifactHash
	subject := "source:" + hash
	ctx = inspectVerifyRunDrift(ctx, snapshot, result, subject)
	var emptySourceErr error
	if source == nil {
		emptySourceErr = inspectServeEmptySourcePopulation(ctx, snapshot)
	}
	verifyDeploymentObservation(ctx, result, "startup_process_generation", "internal/runtime/startupownership.AdmitAuthorityInspection", subject, failures.ClassLifecycleConflict, func(ctx context.Context) error {
		inspection, err := snapshot.InspectAuthority(ctx)
		if err != nil {
			return err
		}
		return startupownership.AdmitAuthorityInspection(inspection)
	})
	verifyDeploymentObservation(ctx, result, "pinned_source_admission", "internal/runtime/runbundle.AdmitPinnedSources", subject, failures.ClassLifecycleConflict, func(ctx context.Context) error {
		if source == nil {
			return emptySourceErr
		}
		_, err := PrepareBundleUpgrade(ctx, snapshot, snapshot, repo, source, packBases)
		return err
	})
	inspectVerifyRetainedSources(ctx, snapshot, repo, subject, packBases, result)
	verifyDeploymentObservation(ctx, result, "startup_recovery_admission", "internal/runtime.InspectStartupRecoveryAdmission", subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		if source == nil {
			return inspectVerifyEmptySourceTimerRecovery(ctx, snapshot, emptySourceErr, cfg)
		}
		fact, err := correlation.NewSourceArtifactFact(hash)
		if err != nil {
			return err
		}
		_, err = runtime.InspectStartupRecoveryAdmission(ctx, runtime.StartupRecoveryReadRequest{
			SourceArtifact: fact, RecoveryOnStartup: cfg.Config.Runtime.RecoveryOnStartup,
			ObservedAt: time.Now().UTC(), Delivery: snapshot, Timers: snapshot, FlowRuns: snapshot,
			ReadManagerState: func(ctx context.Context) (manager.RecoverableStateSnapshot, error) {
				return manager.InspectRecoverableStateSnapshot(ctx, fact, snapshot)
			},
		})
		return err
	})
	verifyDeploymentObservation(ctx, result, "pending_reset_admission", "internal/runtime/destructivereset.InspectPendingOperations", subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		pending, err := destructivereset.InspectPendingOperations(ctx, snapshot)
		if err != nil {
			return err
		}
		for _, operation := range pending {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "pending_reset_recovery", Owner: "internal/runtime/destructivereset.Coordinator.RecoverPending",
				Subject: "reset:" + operation.Request.OperationID,
				Reason:  "boot must settle the inspected " + string(operation.Phase) + " reset under current process authority before source ingestion",
			})
		}
		return nil
	})
	verifyDeploymentObservation(ctx, result, "retained_route_admission", "internal/runtime/manager.InspectSelectedContractRouteRecoveries", subject, failures.ClassLifecycleConflict, func(ctx context.Context) error {
		_, err := manager.InspectSelectedContractRouteRecoveries(ctx, snapshot)
		return err
	})
	retained.channels = inspectVerifyRetainedChannels(ctx, snapshot, subject, result)
	retained.forksOK = verifyDeploymentObservation(ctx, result, "selected_fork_recovery_admission", "internal/runtime/runforkexecution.InspectSelectedForkRecoveries", subject, failures.ClassLifecycleConflict, func(ctx context.Context) error {
		loader, err := verifyRetainedSourceLoader(repo, packBases)
		if err != nil {
			return err
		}
		forks, err := runforkexecution.InspectSelectedForkRecoveries(ctx, snapshot, loader)
		if err != nil {
			return err
		}
		retained.forks = forks
		for _, fork := range forks {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "selected_fork_recovery_settlement", Owner: "internal/runtime/runforkexecution.SelectedContractExecutionOwner.RecoverSelectedForkContexts",
				Subject: "fork:" + fork.Entry.Binding.ForkRunID,
				Reason:  "boot must independently admit current process ownership and settle the inspected " + string(fork.Evidence.Plan.Disposition) + " plan; inspection never fences, resumes or hydrates",
			})
		}
		return nil
	})
	retained.actorsOK = verifyDeploymentObservation(ctx, result, "retained_actor_admission", "internal/runtime/manager.InspectRetainedActors", subject, failures.ClassLifecycleConflict, func(ctx context.Context) error {
		if source == nil {
			return emptySourceErr
		}
		fact, err := correlation.NewSourceArtifactFact(hash)
		if err != nil {
			return err
		}
		inspection, err := manager.InspectRetainedActors(ctx, snapshot, source, fact, manager.AgentManagerOptions{
			ExecutionPosture: executionposture.Live, LLMBackend: opts.LLMProfile.ID,
			ModelAliases: opts.ModelAliases, RequireModelResolution: true,
		})
		if err != nil {
			return err
		}
		retained.actors = inspection
		if inspection.Observed != 0 {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "retained_actor_reconciliation_and_hydration", Owner: "internal/runtime/manager.AgentManager.PrepareStaticTopologyForStartup",
				Subject: subject, Reason: "boot must independently acquire lifecycle authority, reconcile projected declarations and hydrate only owned actors; no actor is created by verification",
			})
		}
		return nil
	})
	return retained
}

func inspectVerifyEmptySourceTimerRecovery(ctx context.Context, snapshot *storeselected.AdmissionSnapshot, emptySourceErr error, cfg RuntimeConfigLoadResult) error {
	if emptySourceErr != nil {
		return emptySourceErr
	}
	timers, err := snapshot.ReadTimerObligations(ctx, timerobligation.All(), time.Now().UTC())
	if err != nil {
		return err
	}
	return runtime.InspectSurvivingTimerRecoveryAdmission(ctx, timers, cfg.Config.Runtime.RecoveryOnStartup)
}

func inspectVerifyRunDrift(ctx context.Context, snapshot *storeselected.AdmissionSnapshot, result *runtime.WorkflowContractValidationResult, subject string) context.Context {
	const owner = "internal/store/selected.AdmissionSnapshot.InspectStartupRunDrift"
	var ids []string
	verifyDeploymentObservation(ctx, result, "run_mutation_drift", owner, subject, failures.ClassSchemaInvalid, func(ctx context.Context) error {
		drift, err := snapshot.InspectStartupRunDrift(ctx)
		if err != nil {
			return err
		}
		for _, item := range drift {
			ids = append(ids, item.Run.RunID)
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "hold_drifted_run", Owner: owner, Subject: "run:" + item.Run.RunID,
				Reason: describeStartupRunDrift(item.Report),
			})
		}
		return nil
	})
	return mutationlog.WithStartupHeldRuns(ctx, mutationlog.NewStartupRunHolds(ids))
}

func describeStartupRunDrift(report mutationlog.DriftReport) string {
	var detail strings.Builder
	fmt.Fprintf(&detail, "%s (%d mismatches across %d checked entities); boot rechecks before holding the run", mutationlog.StartupHoldReason, len(report.Rows), report.EntitiesChecked)
	for _, row := range report.Rows {
		fmt.Fprintf(&detail, "; %s entity=%q", row.Kind, row.EntityID)
		if row.Path != nil {
			fmt.Fprintf(&detail, " domain=%s path=%q", row.Domain, *row.Path)
		}
	}
	return detail.String()
}

func PrepareBundleUpgrade(ctx context.Context, reader runbundle.UpgradeReader, artifacts runforkexecution.SourceArtifactSelectedContractSourceStore, repo string, candidate semanticview.Source, packBases packartifact.PlatformPackBaseResolver) (*runbundle.UpgradePlan, error) {
	return runbundle.AdmitPinnedSources(ctx, reader, candidate, func(ctx context.Context, reference sourceartifact.RootAdmissionReference) (semanticview.Source, error) {
		rooted, err := artifacts.GetRootedSource(ctx, reference)
		if err != nil {
			return nil, err
		}
		if rooted.Admission().Reference() != reference {
			return nil, fmt.Errorf("bundle upgrade artifact disagrees with its admitted root")
		}
		retained, err := contracts.LoadWorkflowContractBundleFromRootedSource(repo, rooted, platform.PlatformSpecDisplayPath, contracts.WorkflowContractLoadOptions{
			PlatformPackBases: packBases, AdmitPackInventory: packadmission.AdmitInventory,
		})
		return semanticview.Wrap(retained), err
	})
}

func verifyRetainedSourceLoader(repo string, packBases packartifact.PlatformPackBaseResolver) (runforkexecution.SourceArtifactSelectedContractSourceLoader, error) {
	if packBases == nil {
		return runforkexecution.SourceArtifactSelectedContractSourceLoader{}, fmt.Errorf("invocation-selected platform pack generation is required for retained inspection")
	}
	return runforkexecution.SourceArtifactSelectedContractSourceLoader{
		RepoRoot: repo, PlatformPackBases: packBases,
	}, nil
}

func inspectVerifyRetainedChannels(ctx context.Context, snapshot *storeselected.AdmissionSnapshot, subject string, result *runtime.WorkflowContractValidationResult, readers ...channelonboarding.RetainedActivationReader) (retained channelonboarding.RetainedActivationInventory) {
	verifyDeploymentObservation(ctx, result, "retained_channel_admission", "internal/channelonboarding.InspectRetainedActivations", subject, failures.ClassDependencyUnavailable, func(ctx context.Context) error {
		var reader channelonboarding.RetainedActivationReader = snapshot
		if len(readers) != 0 {
			reader = readers[0]
		}
		inventory, err := channelonboarding.InspectRetainedActivations(ctx, reader)
		if err != nil {
			if errors.Is(err, channelonboarding.ErrConflict) {
				return fmt.Errorf("%s: %w", err.Error(), failures.Wrap(failures.ClassLifecycleConflict, "retained_channel_ownership_conflict", "verify", "channel-inspection", nil, err))
			}
			return err
		}
		retained = inventory
		teardowns, err := channelonboarding.InspectPendingTeardowns(ctx, snapshot)
		if err != nil {
			if errors.Is(err, channelonboarding.ErrConflict) {
				return fmt.Errorf("%s: %w", err.Error(), failures.Wrap(failures.ClassLifecycleConflict, "retained_channel_teardown_conflict", "verify", "channel-inspection", nil, err))
			}
			return err
		}
		if len(inventory.Operations) != 0 || len(inventory.Activations) != 0 || len(teardowns) != 0 {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "connected_channel_reconciliation", Owner: "internal/channelonboarding.Service.ReconcileLocal/Recover", Subject: subject,
				Reason: "boot must independently reconcile exact successor contexts, credentials, identities and provider effects; durable row inspection is not activation or readiness",
			})
		}
		for _, operation := range teardowns {
			result.BootReport.ExecutionObligations = append(result.BootReport.ExecutionObligations, bootverify.AdmissionExecutionObligation{
				ID: "connected_channel_teardown", Owner: "internal/channelonboarding.DestructiveService.Recover", Subject: "channel-teardown:" + operation.TeardownID,
				Reason: "boot must settle the inspected " + string(operation.Phase) + " teardown; verification never retires authority or removes credentials",
			})
		}
		return nil
	})
	return retained
}

func blockVerifyStoreTail(result *runtime.WorkflowContractValidationResult, subject, reason string) {
	accountVerifyStoreTail(result, subject, reason, false)
}

func accountVerifyStoreTail(result *runtime.WorkflowContractValidationResult, subject, reason string, fresh bool) {
	for _, blocked := range bootverify.SelectedStoreDependentAdmissionChecks() {
		observation := bootverify.AdmissionObservation{
			CheckID: blocked.ID, Owner: blocked.Owner, Subject: subject, Class: bootverify.AdmissionDeploymentObservation,
			Status: bootverify.AdmissionNotRun, Reason: reason, Dependencies: []string{"selected_store_access"},
		}
		if fresh {
			observation.Dependencies = []string{"selected_store_schema"}
			observation.Status = bootverify.AdmissionNotApplicable
		}
		result.BootReport.Observations = append(result.BootReport.Observations, observation)
	}
}
