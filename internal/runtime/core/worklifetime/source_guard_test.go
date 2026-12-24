package worklifetime

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/checkoutsource"
)

type asyncSiteClass string

const (
	asyncSiteCanonicalOwner  asyncSiteClass = "canonical_typed_owner"
	asyncSiteSynchronousJoin asyncSiteClass = "synchronously_joined_different_concept"
)

type asyncSiteLedgerEntry struct {
	count     int
	class     asyncSiteClass
	rationale string
}

// This inventory records review classifications, not executable ownership proof.
// Keys are launch kind, repository-relative file, and receiver/function; count
// preserves multiplicity without coupling identity to source formatting. Replacing
// a launch within a function can preserve the count: behavioral tests and review
// must still establish cancellation, joining, and exactly-once settlement.
var productionAsyncSiteLedger = map[string]asyncSiteLedgerEntry{
	"after_func|internal/runtime/runforkexecution/live_execution.go|selectedContractForkLocalRuntimeContainer.finishLiveSelectedWork": {1, asyncSiteCanonicalOwner, "the bridge only forwards idempotent cancellation to the private handoff context; cleanup stops the bridge, cancels the context and settles the acquired ordinary runtime use under retained selection custody without joining the callback"},

	"after_func|internal/runtime/core/worklifetime/stop_deadline.go|WithStopDeadline":                                    {1, asyncSiteCanonicalOwner, "one cancellation-only site binds the exact stop reservation and the original work context; local cleanup stops both subscriptions and the existing owners join their work"},
	"after_func|internal/runtime/publicingress/exposure.go|Controller.beginUpdate":                                       {1, asyncSiteCanonicalOwner, "an enrolled writer's private context receives idempotent cancellation; finish stops the bridge and counts the writer's completion in the Controller join"},
	"after_func|internal/runtime/publicingress/exposure.go|Controller.SealUpdates":                                       {1, asyncSiteCanonicalOwner, "the original deadline forwards idempotent cancellation to the retained Controller context while the existing writer and supervisor joins run; the callback itself is not joined"},
	"after_func|internal/cliapp/channel_confirmation_input_unix.go|channelConfirmationReader":                            {1, asyncSiteSynchronousJoin, "command cancellation writes one byte to its owned input wake pipe; command teardown stops or joins the callback before closing those pipes, while the read stays on the command goroutine and borrowed stdin is never closed"},
	"go|internal/serveapp/channel_session_bootstrap_unix.go|serveSessionBootstrap.openSessionAttempt":                    {1, asyncSiteCanonicalOwner, "the exact runtime selection retains counted construction work before launch; the original cached attempt joins construction and cleanup, settles the selection once, and exposes completion for retirement while individual callers may cancel their waits"},
	"after_func|internal/runtime/workspace/worker/remote.go|runRemote":                                                   {2, asyncSiteSynchronousJoin, "the native subprocess cancellation/deadline callbacks only close its exact input; RunWorker joins that entire subprocess, including its attachment observer, before returning"},
	"after_func|internal/runtime/workspace/worker_remote_execution.go|runDockerWorker":                                   {1, asyncSiteSynchronousJoin, "caller cancellation closes the exact attachment pipe; the worker owner closes its pipes, waits for the client and proves remote worker absence before successful return"},
	"go|internal/cliapp/doctor_gateway.go|probeDoctorGateway":                                                            {1, asyncSiteSynchronousJoin, "the free probe owns its temporary HTTP server and joins Serve through its result channel after Close before returning"},
	"go|internal/runtime/workspace/worker/remote.go|runRemote":                                                           {1, asyncSiteSynchronousJoin, "the acknowledged native worker closes its exact input and waits for the attachment observer's joined channel before publishing a result"},
	"go|internal/runtime/effects/turn_execution.go|observeTurnLaunch":                                                    {1, asyncSiteSynchronousJoin, "the admitted logical turn owns its deadline observer; TurnExecution.Finish stops and joins it after provider cleanup and before origin settlement"},
	"after_func|internal/runtime/startupownership/fan_out_capacity.go|FanOutServingRegistration.BeginTurn":               {1, asyncSiteCanonicalOwner, "exact generation cancellation reaches the admitted finite turn; permit Done stops or joins the bridge before settling its lease"},
	"after_func|internal/runtime/startupownership/fan_out_capacity.go|FanOutServingRegistration.Drain":                   {1, asyncSiteCanonicalOwner, "the deadline cancels the exact registration; turns.Wait and Close join finite turns, registration and observer, then stop or channel-join accounts for the callback before return"},
	"after_func|internal/runtime/mcp/gateway.go|Gateway.AcquireAcceptedRuntimeRequest":                                   {1, asyncSiteCanonicalOwner, "the bridge only idempotently cancels a private context derived from an already registered turn; the child lease is acquired after bridge installation; error cleanup or success release stops the bridge and cancels context, and success settles the retained lease without claiming a callback join"},
	"after_func|internal/runtime/startupownership/fan_out_serving.go|FanOutServingRegistration.ResumeRunFanOut":          {1, asyncSiteCanonicalOwner, "the exact registration occurrence and counted turn retain native resume; caller cancellation reaches its lease context, and return stops or joins the bridge before turn and lease settlement"},
	"go|internal/runtime/startupownership/fan_out_capacity.go|RegisterFanOutServing":                                     {1, asyncSiteCanonicalOwner, "registration owns a runtime standing lease; close or exact generation/process loss cancels and joins the registration monitor"},
	"go|internal/runtime/startupownership/fan_out_serving.go|StartFanOutServing":                                         {1, asyncSiteCanonicalOwner, "retained process owns one standing shared service; process release cancels and joins it and all admitted turns before releasing store possession"},
	"go|internal/runtime/startupownership/fan_out_serving.go|fanOutServingService.refill":                                {1, asyncSiteCanonicalOwner, "an exact runtime finite lease and shared permit are acquired before launch; disposition and required handoff finish before permit settlement and process join"},
	"go|internal/runtime/startupownership/fan_out_serving.go|fanOutServingService.run":                                   {2, asyncSiteCanonicalOwner, "the process standing service cancels and joins its independent opportunity observer and process-loss bridge before settling its standing lease"},
	"after_func|internal/runtime/channelactivation/presentation.go|BindPresentation":                                     {1, asyncSiteCanonicalOwner, "the existing activation owner revokes a transport binding on parent cancellation; binding close joins retained requests and the root joins their leases"},
	"after_func|internal/runtime/channelactivation/presentation.go|Owner.retainPresentation":                             {1, asyncSiteCanonicalOwner, "an exact parent cancels the retained child; child release stops the bridge and parent release joins children before publication retirement"},
	"after_func|internal/runtime/channelactivation/presentation.go|PresentationBinding.Acquire":                          {1, asyncSiteCanonicalOwner, "token revocation cancels each admitted request; request release stops the bridge and joins its lease before registry close can finish"},
	"after_func|internal/apiv1/handler.go|webSocketSession.run":                                                          {1, asyncSiteCanonicalOwner, "session lease cancellation closes the socket and the owned subscription joins before release"},
	"after_func|internal/runtime/channelactivation/owner.go|Owner.AcquirePresentationContext":                            {1, asyncSiteSynchronousJoin, "presentation acquisition stops the cancellation wakeup bridge before returning with an exact publication lease or error"},
	"after_func|internal/runtime/core/eventreceiver/execution.go|NewContext":                                             {1, asyncSiteCanonicalOwner, "the closed receiver context binds cancellation to its explicit lifetime input and cleanup releases the bridge"},
	"after_func|internal/runtime/core/worklifetime/worklifetime.go|gate.beginOwnedWithRunRefusal":                        {1, asyncSiteCanonicalOwner, "the canonical gate binds lease cancellation to its typed occurrence, including the purpose-bound process reservation"},
	"after_func|internal/runtime/bus/public_completion.go|EventBus.beginPublicCompletion":                                {1, asyncSiteSynchronousJoin, "the precommit caller context observes exact lease retirement; both public entry points stop or join this bridge before lease disposition or return after acknowledged transfer"},
	"go|internal/runtime/bus/eventbus_publish.go|EventBus.PublishAPIEventWithRunCreationAcknowledged":                    {1, asyncSiteCanonicalOwner, "public admission retains one purpose-bound process slot and exact occurrence before COMMIT; its acknowledged worker disposes the exact claim and joins actual handoff before lease/slot settlement"},
	"go|internal/runtime/bus/eventbus_publish.go|EventBus.publishDeploymentFeedsAcknowledged":                            {1, asyncSiteCanonicalOwner, "eventless activation retains the same pre-COMMIT public reservation through acknowledged attachment or recoverable failure disposition; occurrence retirement cancels and joins the worker before source/store release"},
	"after_func|internal/runtime/inboundpublication/inboundpublication.go|CommitCommand.WithNativeLifetime":              {1, asyncSiteCanonicalOwner, "the sealed native input lifetime cancels its admitted domain-mutation context; the sole callback only invokes idempotent context cancellation, cleanup stops the bridge, and synchronous native currentness still fences commit; TestWhatsAppBusinessCommitTemporalFencesBothStores proves release and cancellation refuse without receipt or events"},
	"after_func|internal/runtime/llm/completion_authority.go|completionProviderContext":                                  {1, asyncSiteSynchronousJoin, "the invocation stop function retires the caller-to-provider cancellation bridge before the provider primitive returns; the process-owned settlement context remains separate"},
	"after_func|internal/runtime/manager/lifecycle_coordinator.go|agentLifecycleCoordinator.acquireExecutionLocked":      {1, asyncSiteCanonicalOwner, "the exact agent generation cancels and joins the acquired execution lease"},
	"after_func|internal/runtime/manager/runtime.go|AgentManager.launchExecutionLoop":                                    {1, asyncSiteCanonicalOwner, "the exact agent-generation cancellation is bridged into the pre-admitted Manager lease and joined with that loop"},
	"after_func|internal/runtime/runforkexecution/operation_lifetime.go|beginSelectedContractOperation":                  {1, asyncSiteCanonicalOwner, "process lease cancellation reaches preparation; Finish stops or joins the cancellation bridge before settling the process lease"},
	"after_func|internal/runtime/runforkexecution/decision_control.go|bindSelectedDecisionCaller":                        {1, asyncSiteCanonicalOwner, "the retained selected control turn stops or joins its caller cancellation bridge before settling the exact occurrence lease"},
	"go|cmd/swarm-test/main.go|runTestArgs":                                                                              {2, asyncSiteSynchronousJoin, "the test harness joins process-tree signal forwarding after command completion; the test harness stops and joins its queue/child signal relay before return"},
	"go|cmd/swarm-test/completion.go|runCompletionWithSignals":                                                           {1, asyncSiteSynchronousJoin, "the completion parent stops signal admission, drains accepted signals and joins the relay before publishing its result"},
	"go|cmd/swarm-test/preflight_process.go|joinPreflightDescendants":                                                    {1, asyncSiteSynchronousJoin, "the local static preflight owner reads its inherited lifetime descriptor to EOF and joins this reader before return; unresolved descendants fail completion, including redirected-stdio work and cancellation"},
	"go|cmd/swarm-test/completion_workers.go|executeCompletionWorkers":                                                   {1, asyncSiteSynchronousJoin, "the bounded completion pool receives every started worker result after its descendant, service and signal-relay joins before publishing aggregate evidence"},
	"go|cmd/swarm-test/completion_workers.go|runCompletionWorker":                                                        {1, asyncSiteSynchronousJoin, "the planned subprocess owns cancellation and descendant settlement; its parent waits for the subprocess and stops and joins the cancellation relay before returning"},
	"go|internal/apiv1/handler.go|webSocketSession.run":                                                                  {1, asyncSiteCanonicalOwner, "the process-owned websocket session settles after the writer goroutine exits"},
	"go|internal/apiv1/operator_conversation_fork.go|executeConversationForkChatWithHeartbeat":                           {1, asyncSiteCanonicalOwner, "the operation heartbeat has a typed lease and is canceled and joined by the enclosing call"},
	"go|internal/apiv1/subscriptions.go|ownedSubscriptionWork.Start":                                                     {1, asyncSiteCanonicalOwner, "owned subscription work settles its process lease after the polling loop exits"},
	"go|internal/cliapp/events.go|subscribeEvents":                                                                       {1, asyncSiteSynchronousJoin, "the CLI subscription closes and joins its read loop"},
	"go|internal/cliapp/logs.go|subscribeRuntimeLogs":                                                                    {1, asyncSiteSynchronousJoin, "the CLI log subscription closes and joins its read loop"},
	"go|internal/cliapp/run_command.go|closeRunTraceWebSocketOnContext":                                                  {1, asyncSiteSynchronousJoin, "the trace cancellation closer is stopped and joined when subscription acquisition returns"},
	"go|internal/cliapp/run_command.go|startForegroundRunTraceObserver":                                                  {1, asyncSiteSynchronousJoin, "the foreground trace observer is cancelled and joined before command teardown"},
	"go|internal/cliapp/run_command.go|startForegroundRunTraceRenderer":                                                  {2, asyncSiteSynchronousJoin, "the run-start rendering controller joins its bounded stdout trace worker before teardown; the run-start rendering controller joins its reserved stderr detach-fact worker before teardown"},
	"go|internal/cliapp/run_command.go|subscribeRunTrace":                                                                {1, asyncSiteSynchronousJoin, "the CLI run trace subscription closes and joins its read loop"},
	"go|internal/runtime/bus/eventbus_publish.go|EventBus.DispatchPreparedPublishAsync":                                  {2, asyncSiteCanonicalOwner, "exclusive node-handoff diagnostic and full-dispatch branches retain the pre-acquired occurrence lease, close the accepted context and settle exactly once; diagnostic work retains no SQL claim"},
	"go|internal/runtime/bus/sweeper.go|EventBus.StartOutboxSweeper":                                                     {1, asyncSiteCanonicalOwner, "the outbox sweeper owns a runtime lease and exposes an exact completion channel"},
	"go|internal/runtime/deliverycontinuation/coordinator.go|Coordinator.Start":                                          {2, asyncSiteCanonicalOwner, "the normal-generation coordinator acquires standing ownership before launching its bounded workers and exact scan loop, then joins both"},
	"go|internal/runtime/deliverycontinuation/coordinator.go|Coordinator.DispatchPublished":                              {1, asyncSiteCanonicalOwner, "each committed route acquires its occurrence before asynchronous dispatch; the exact continuation election excludes duplicate attempts, dispatchAttempt settles the occurrence, and Close joins the registered workers"},
	"go|internal/runtime/deliverylifecycle/heartbeat.go|startClaimHeartbeatWithRenewal":                                  {1, asyncSiteCanonicalOwner, "the delivery claim heartbeat acquires its runtime occurrence before launch and exposes an exact stop-and-wait owner"},
	"go|internal/runtime/genericschedule/owner.go|Lifecycle.startRecovery":                                               {1, asyncSiteSynchronousJoin, "projection recovery retains and leases its exact contextual occurrence; instance clocks cannot borrow runtime/successor ownership; distinct control recovery and every lease settle before Lifecycle.Stop joins"},
	"go|internal/runtime/genericschedule/owner.go|Lifecycle.startTerminalRetirementRecovery":                             {1, asyncSiteSynchronousJoin, "exact terminal wakeup retirement recovery is canceled by lifecycle shutdown and joined by Lifecycle.Stop"},
	"go|internal/runtime/genericschedule/owner.go|Lifecycle.Stop":                                                        {1, asyncSiteSynchronousJoin, "the lifecycle stop wait adapter is joined before scheduler and claim shutdown"},
	"go|internal/runtime/llm/cli_runtime_process.go|ClaudeCLIRuntime.runStreamingPrepared":                               {2, asyncSiteSynchronousJoin, "stdout collection is joined before the subprocess call returns; stderr collection is joined before the subprocess call returns"},
	"go|internal/runtime/llm/cli_runtime_startup_probe.go|ClaudeCLIRuntime.runUntilCLIStartupInit":                       {2, asyncSiteSynchronousJoin, "startup stdout collection is joined before probe completion; startup stderr collection is joined before probe completion"},
	"go|internal/runtime/llm/completion_authority.go|startCompletionAttemptHeartbeatWithTiming":                          {1, asyncSiteCanonicalOwner, "the completion heartbeat owns an explicit stop-and-wait handle"},
	"go|internal/runtime/llm/session_watchdog.go|newSessionWatchdogMonitorWriter":                                        {1, asyncSiteSynchronousJoin, "the watchdog writer is closed and joined by its owning monitor"},
	"go|internal/runtime/manager/runtime.go|AgentManager.executePreparedDirectiveOperation":                              {1, asyncSiteCanonicalOwner, "the directive heartbeat owns a lease and is canceled and joined by the directive operation"},
	"go|internal/runtime/manager/runtime.go|AgentManager.launchExecutionLoop":                                            {1, asyncSiteCanonicalOwner, "the pre-admitted Manager generation and exact agent generation jointly own and joins the execution loop"},
	"go|internal/runtime/manager/runtime.go|AgentManager.resetRuntimeState":                                              {1, asyncSiteCanonicalOwner, "the pre-reserved outer-runtime executor joins the fenced Manager generation before reset cleanup"},
	"go|internal/runtime/manager/runtime.go|AgentManager.startReadinessReconciliation":                                   {1, asyncSiteCanonicalOwner, "ordinary and authoritative-only readiness acquire the exact Manager standing lease before launch; shutdown joins retryDone after lease settlement"},
	"go|internal/runtime/manager/runtime.go|AgentManager.shutdownWithBudget":                                             {1, asyncSiteCanonicalOwner, "the pre-reserved outer-runtime executor joins the fenced Manager generation and settles before shutdown returns"},
	"go|internal/runtime/manager/runtime.go|AgentManager.startShutdownWatcher":                                           {1, asyncSiteCanonicalOwner, "the pre-reserved outer-runtime executor completes the retained transition after all accepted Manager work settles"},
	"go|internal/runtime/manager/terminal_retirement.go|AgentManager.launchTerminalFlowCompletion":                       {1, asyncSiteCanonicalOwner, "the typed terminal completion retains a pre-admitted finite Manager lease with the exact standing/fork companion; it joins only predecessor routes/loops and is itself joined by the reserved shutdown executor"},
	"go|internal/runtime/manager/terminal_retirement.go|AgentManager.launchProcessFlowRetirement":                        {1, asyncSiteCanonicalOwner, "the pre-admitted Manager lease owns exact process-only activation retirement; settlement joins fenced predecessor execution and the reserved shutdown executor joins the lease"},
	"go|internal/runtime/manager/flow_attachment_execution.go|AgentManager.reconcileDeclaredDynamicFlowRuntimeReadiness": {1, asyncSiteCanonicalOwner, "the exact keyed readiness attempt owns a pre-admitted Manager lease; retirement releases dependent callers before joining predecessor execution, and shutdown joins the attempt"},
	"go|internal/runtime/mcp/client.go|newStdioRPCClient":                                                                {1, asyncSiteSynchronousJoin, "the stdio client read loop is canceled and joined by client close"},
	"go|internal/runtime/mcp/client.go|stdioRPCClient.Call":                                                              {1, asyncSiteSynchronousJoin, "request cancellation notification is bounded by the call completion context"},
	"go|internal/runtime/pipeline/scheduler.go|Scheduler.startTask":                                                      {1, asyncSiteCanonicalOwner, "the scheduler task owns one inert wakeup occurrence plus exact parkable projection, linearized fire state, and done channel"},
	"go|internal/runtime/pipeline/workflow_timer_owner.go|WorkflowTimerLifecycle.startRecovery":                          {1, asyncSiteCanonicalOwner, "timer recovery acquires its runtime occurrence before launch and settles on return"},
	"after_func|internal/runtime/pipeline/workflow_timer_owner.go|WorkflowTimerLifecycle.startRecovery":                  {1, asyncSiteCanonicalOwner, "the existing timer recovery owner forwards cancellation without replacing the original context; admission refusal or recovery completion stops the bridge before settling its exact recovery lease"},
	"go|internal/runtime/publicingress/exposure.go|Controller.Start":                                                     {2, asyncSiteSynchronousJoin, "the exposure controller shuts down the ingress-only HTTP server before Stop returns; the exposure controller cancels and joins its supervisor through the exact done channel"},
	"go|internal/runtime/publicingress/exposure.go|execManagedLauncher.Launch":                                           {1, asyncSiteSynchronousJoin, "the managed process wait loop closes the exact process completion channel consumed by controller shutdown"},
	"go|internal/runtime/pythonmodule/runtime.go|newInterpreterModuleForContext":                                         {1, asyncSiteSynchronousJoin, "the interpreter stderr collector is joined when module startup completes"},
	"go|internal/runtime/pythonmodule/runtime.go|runHarness":                                                             {1, asyncSiteSynchronousJoin, "the harness execution result is joined before the call returns"},
	"go|internal/runtime/runforkexecution/agent_runtime_materialization.go|serveSelectedContractGateway":                 {1, asyncSiteCanonicalOwner, "the gateway receives an admitted process-preparation or execution-occurrence lease; Close joins handlers and Serve before settling it"},
	"go|internal/runtime/runforkexecution/runtime_container.go|selectedContractForkLocalRuntimeContainer.Serve":          {1, asyncSiteCanonicalOwner, "the admitted retained attachment owns its serving worker; shutdown cancels that exact execution and joins executionDone before preparation retirement"},
	"go|internal/runtime/runforkexecution/runtime_container.go|selectedContractForkLocalRuntimeContainer.serveRetained":  {1, asyncSiteSynchronousJoin, "the exact retained serving worker stops and joins its heartbeat before publishing its serving result or retiring the preparation"},
	"go|internal/runtime/runlifecycle/executor.go|Executor.installReserved":                                              {1, asyncSiteCanonicalOwner, "the run-lifecycle executor owns each pre-admitted completion candidate until the exact lease settles"},
	"go|internal/runtime/runlifecycle/executor.go|Executor.Wait":                                                         {1, asyncSiteCanonicalOwner, "the retired completion executor owns the accepted chain wait; caller cancellation is not a successful join, and successful Wait observes complete chain settlement"},
	"go|internal/runtime/runtime.go|Runtime.releaseAutonomousStartupProducers":                                           {1, asyncSiteCanonicalOwner, "pipeline background nodes acquire runtime leases after completed topology and settle on exit"},
	"go|internal/runtime/runtime.go|Runtime.startSystemNodesAndWaitForSubscriptions":                                     {1, asyncSiteCanonicalOwner, "system-node runners acquire standing/runtime ownership and publish readiness before return"},
	"go|internal/runtime/sessions/heartbeat.go|StartLeaseHeartbeatWithErrorHandler":                                      {1, asyncSiteCanonicalOwner, "the session heartbeat exposes a stop-and-wait owner and cannot outlive it"},
	"go|internal/runtime/startupownership/process_capability.go|processCapability.startPossessionMonitor":                {1, asyncSiteCanonicalOwner, "the retained process capability owns and joins its exact selected-store possession monitor"},
	"go|internal/serveapp/main.go|buildRuntimeHost":                                                                      {1, asyncSiteCanonicalOwner, "the shared composition admits its MCP listener under the process owner and joins it before selected-store release"},
	"go|internal/serveapp/process_probe.go|startServeProcessProbe":                                                       {1, asyncSiteCanonicalOwner, "the early API listener owns a process lease; probe Close joins Serve before selected-store release, including partial construction"},
	"after_func|internal/serveapp/main.go|Run":                                                                           {1, asyncSiteSynchronousJoin, "the actual child stop is forwarded to the outer process-exit owner; Run stops or joins this notification before return, without acknowledging internal resource joins"},
	"after_func|internal/serveapp/main.go|buildRuntimeHost":                                                              {1, asyncSiteCanonicalOwner, "boot cancellation reaches the retained runtime context through one idempotent cancel callback; the bridge is stopped before producers are released, ownership loss still cancels that context directly, and teardown joins accepted work before final cancellation; TestProviderGracefulStopAndStandbyHandoffBothStores covers the process boundary"},
	"go|cmd/swarm/main.go|withServingExitDeadline":                                                                       {1, asyncSiteSynchronousJoin, "normal serving return joins its process-exit observer; actual stop expiry exits this process, never releasing possession or pretending an internal join completed"},
	"go|internal/serveapp/main.go|startServeOwnershipWatch":                                                              {1, asyncSiteCanonicalOwner, "the served-process root joins the exact process-capability terminal watcher before store release"},
	"go|internal/serveapp/channel_delivery_worker.go|startServeChannelDelivery":                                          {1, asyncSiteCanonicalOwner, "the channel delivery worker owns one served-process lease and settles it on cancellation"},
	"go|internal/serveapp/public_ingress.go|startServePublicIngressRenewal":                                              {1, asyncSiteCanonicalOwner, "the public-ingress renewal loop owns one served-process lease and settles it on cancellation"},
	"go|internal/serveapp/run_stalled_monitor.go|startServeRunStalledEscalation":                                         {1, asyncSiteCanonicalOwner, "the stalled-run monitor has a process lease and exact stop-and-wait completion"},
	"go|internal/serveapp/process_run_continue.go|processLifecycleSupervisor.continueRunRuntime":                         {1, asyncSiteCanonicalOwner, "the admitted Continue target has a process lease reserved before native commit; the worker settles it after target load and recovery, and serve finalization joins the process before store closure"},
	"after_func|internal/serveapp/process_run_continue.go|processLifecycleSupervisor.recheckPausedRunHandlersLocked":     {1, asyncSiteCanonicalOwner, "the exact process lease and acquired runtime use retain the synchronous recheck; return stops or joins caller cancellation before releasing the runtime use and process lease"},
	"go|internal/serveapp/process_run_continue.go|lockContinueOperation":                                                 {1, asyncSiteCanonicalOwner, "the caller-cancelable waiter transfers the existing lifecycle mutex or releases it when the process-owned startup operation completes; it never admits another operation after cancellation"},
	"go|internal/serveapp/serve_author_activity.go|newServeAuthorActivityFollower":                                       {1, asyncSiteCanonicalOwner, "the author-activity follower has a process lease and exact close/join path"},
	"after_func|internal/runtime/channelactivation/owner.go|Owner.replaceContext":                                        {1, asyncSiteSynchronousJoin, "both structural and admitted replacement stop the cancellation wakeup bridge before returning after the predecessor lease fence"},
	"go|internal/runtime/mcp/client.go|Client.Close":                                                                     {1, asyncSiteSynchronousJoin, "the existing discovery client retains an exact cleanup completion channel; Close joins owned transports and refresh before success, and incomplete cleanup returns an error"},
	"go|internal/runtime/mcp/client.go|stdioRPCClient.Close":                                                             {1, asyncSiteSynchronousJoin, "the stdio client kills and closes its exact process and pipes, joins stderr and Wait, and publishes cleanup completion before successful Close"},
	"after_func|internal/runtime/mcp/client.go|stdioRPCClient.Call":                                                      {1, asyncSiteSynchronousJoin, "call cancellation closes the owned stdio transport; the call defer stops or joins this bridge before returning"},

	"after_func|internal/runtime/startupownership/selected_fork_mutation_context.go|generationGrant.requireSelectedChildParent": {1, asyncSiteCanonicalOwner, "the exact issuing-parent proof retains A custody while incoming cancellation invokes only idempotent context cancellation; the synchronous proof stops the bridge and cancels its private read context before returning"},
}

var retiredLifetimeOwners = []string{
	"inFlightPublishes",
	"inFlightEventIDs",
	"runtimeQuiescenceStableChecks",
	"PendingAgentRouteDeliveries",
	"PendingAgentDeliveries",
	"dispatchCommittedPublishAsync",
}

func TestProductionAsyncSitesAreClassified(t *testing.T) {
	found := map[string][]int{}
	walkProductionWorkLifetimeFiles(t, func(path, relative string) {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", relative, err)
		}
		collectAsyncSites(fset, file, relative, found)
	})
	if err := compareAsyncSiteLedger(found, productionAsyncSiteLedger); err != nil {
		t.Fatal(err)
	}
}

func TestProductionWorkLifetimeBoundaries(t *testing.T) {
	walkProductionWorkLifetimeFiles(t, func(path, relative string) {
		checkProductionWorkLifetimeFile(t, path, relative)
	})
}

// Preserve the existing scan scope. This is not a whole-program async analysis:
// store and other unlisted directories, test files, package-level initializers,
// indirect callbacks, and timers are outside the async-site inventory.
func walkProductionWorkLifetimeFiles(t *testing.T, visit func(path, relative string)) {
	t.Helper()
	repoRoot := workLifetimeRepositoryRoot(t)
	if err := walkProductionWorkLifetimeFilesAtRoot(repoRoot, visit); err != nil {
		t.Fatal(err)
	}
}

func TestWorkLifetimeSourceCensusExcludesNestedCheckout(t *testing.T) {
	repo := t.TempDir()
	var locals []string
	for _, rootName := range []string{"cmd", "internal/runtime", "internal/serveapp", "internal/apiv1", "internal/cliapp"} {
		root := filepath.Join(repo, rootName)
		local := filepath.Join(root, "current", "hostile.go")
		foreign := filepath.Join(root, "foreign")
		for _, path := range []string{local, filepath.Join(foreign, "hostile.go")} {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("package hostile\nfunc run() { go func() {}() }\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(foreign, ".git"), []byte("gitdir: elsewhere\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		locals = append(locals, local)
	}
	var selected []string
	if err := walkProductionWorkLifetimeFilesAtRoot(repo, func(path, _ string) { selected = append(selected, path) }); err != nil {
		t.Fatal(err)
	}
	if len(selected) != len(locals) {
		t.Fatalf("selected source = %v, want %d current-local files", selected, len(locals))
	}
	for _, path := range locals {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	selected = nil
	if err := walkProductionWorkLifetimeFilesAtRoot(repo, func(path, _ string) { selected = append(selected, path) }); err != nil || len(selected) != 0 {
		t.Fatalf("foreign-only source received work-lifetime credit: %v, %v", selected, err)
	}
}

func walkProductionWorkLifetimeFilesAtRoot(repoRoot string, visit func(path, relative string)) error {
	for _, rootName := range []string{"cmd", "internal/runtime", "internal/serveapp", "internal/apiv1", "internal/cliapp"} {
		root := filepath.Join(repoRoot, rootName)
		if err := checkoutsource.WalkDir(repoRoot, root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			relative, err := filepath.Rel(repoRoot, path)
			if err != nil {
				return err
			}
			relative = filepath.ToSlash(relative)
			visit(path, relative)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func TestAsyncSiteInventoryRejectsUnclassifiedGoroutine(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", `package fixture
func launch() { go func() {}() }
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string][]int{}
	collectAsyncSites(fset, file, "fixture.go", found)
	if err := compareAsyncSiteLedger(found, nil); err == nil || !strings.Contains(err.Error(), "unclassified async sites") {
		t.Fatalf("unclassified goroutine inventory error = %v, want unclassified async site", err)
	}
}

func checkProductionWorkLifetimeFile(t *testing.T, path, relative string) {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", relative, err)
	}
	eventAliases := importAliases(file, "github.com/division-sh/swarm/internal/events")
	workAliases := importAliases(file, "github.com/division-sh/swarm/internal/runtime/core/worklifetime")
	var registrationRoot *ast.BlockStmt
	if relative == "internal/cliapp/channel_deployment.go" {
		for _, declaration := range file.Decls {
			if function, ok := declaration.(*ast.FuncDecl); ok && function.Recv == nil && function.Name.Name == "openDeploymentChannelStore" {
				registrationRoot = function.Body
			}
		}
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", relative, err)
	}
	for _, retired := range retiredLifetimeOwners {
		if strings.Contains(string(raw), retired) {
			t.Fatalf("%s retains retired process-local lifetime owner %q", relative, retired)
		}
	}

	ast.Inspect(file, func(node ast.Node) bool {
		switch value := node.(type) {
		case *ast.BlockStmt:
			for index := 0; index+1 < len(value.List); index++ {
				settle, settleOK := value.List[index].(*ast.DeferStmt)
				signal, signalOK := value.List[index+1].(*ast.DeferStmt)
				if settleOK && signalOK && deferredCallContainsDone(settle) && deferredCallIsClose(signal) {
					t.Fatalf("%s:%d defers work settlement before completion signaling; defer execution would signal first", relative, fset.Position(settle.Pos()).Line)
				}
			}
		case *ast.ChanType:
			if isImportedType(value.Value, eventAliases, "Event") {
				t.Fatalf("%s:%d uses raw events.Event as an asynchronous carrier", relative, fset.Position(value.Pos()).Line)
			}
		case *ast.CallExpr:
			selector, ok := value.Fun.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "NewProcess" || !isPackageIdent(selector.X, workAliases) {
				return true
			}
			if relative != "internal/serveapp/main.go" && !(registrationRoot != nil && registrationRoot.Pos() <= value.Pos() && value.End() <= registrationRoot.End()) {
				t.Fatalf("%s:%d creates a private process work owner outside the serve or standalone channel invocation root", relative, fset.Position(value.Pos()).Line)
			}
		}
		return true
	})
}

func collectAsyncSites(fset *token.FileSet, file *ast.File, relative string, found map[string][]int) {
	contextAliases := importAliases(file, "context")
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Body == nil {
			continue
		}
		functionName := declaredFunctionName(function)
		ast.Inspect(function.Body, func(node ast.Node) bool {
			switch value := node.(type) {
			case *ast.GoStmt:
				key := asyncSiteKey("go", relative, functionName)
				found[key] = append(found[key], fset.Position(value.Go).Line)
			case *ast.CallExpr:
				name, packageName := calledFunctionName(value.Fun)
				line := fset.Position(value.Pos()).Line
				switch {
				case name == "AfterFunc" && packageName != "" && containsAlias(contextAliases, packageName):
					key := asyncSiteKey("after_func", relative, functionName)
					found[key] = append(found[key], line)
				case isOwnerActionRegistration(name):
					key := asyncSiteKey("owner_action", relative, functionName)
					found[key] = append(found[key], line)
				}
			}
			return true
		})
	}
}

func asyncSiteKey(kind, relative, function string) string {
	return fmt.Sprintf("%s|%s|%s", kind, relative, function)
}

func declaredFunctionName(function *ast.FuncDecl) string {
	name := function.Name.Name
	if function.Recv == nil || len(function.Recv.List) == 0 {
		return name
	}
	receiver := function.Recv.List[0].Type
	if star, ok := receiver.(*ast.StarExpr); ok {
		receiver = star.X
	}
	switch generic := receiver.(type) {
	case *ast.IndexExpr:
		receiver = generic.X
	case *ast.IndexListExpr:
		receiver = generic.X
	}
	if identifier, ok := receiver.(*ast.Ident); ok {
		return identifier.Name + "." + name
	}
	return name
}

func calledFunctionName(expression ast.Expr) (string, string) {
	switch value := expression.(type) {
	case *ast.Ident:
		return value.Name, ""
	case *ast.SelectorExpr:
		identifier, _ := value.X.(*ast.Ident)
		if identifier == nil {
			return value.Sel.Name, ""
		}
		return value.Sel.Name, identifier.Name
	default:
		return "", ""
	}
}

func containsAlias(aliases map[string]struct{}, alias string) bool {
	_, ok := aliases[alias]
	return ok
}

func isOwnerActionRegistration(name string) bool {
	switch name {
	case "QueuePipelinePostCommitAction", "queuePipelinePostCommitAction",
		"QueuePipelineRollbackAction", "queuePipelineRollbackAction":
		return true
	default:
		return false
	}
}

func compareAsyncSiteLedger(found map[string][]int, ledger map[string]asyncSiteLedgerEntry) error {
	unclassified := make([]string, 0)
	missing := make([]string, 0)
	invalid := make([]string, 0)
	counts := make([]string, 0)
	for key, lines := range found {
		entry, ok := ledger[key]
		if !ok {
			unclassified = append(unclassified, fmt.Sprintf("%s: found %d (lines %v)", key, len(lines), lines))
			continue
		}
		if len(lines) != entry.count {
			counts = append(counts, fmt.Sprintf("%s: expected %d, found %d (lines %v)", key, entry.count, len(lines), lines))
		}
	}
	for key, entry := range ledger {
		if entry.count <= 0 || (entry.class != asyncSiteCanonicalOwner && entry.class != asyncSiteSynchronousJoin) || strings.TrimSpace(entry.rationale) == "" {
			invalid = append(invalid, key)
		}
		if _, ok := found[key]; !ok {
			missing = append(missing, fmt.Sprintf("%s: expected %d, found 0", key, entry.count))
		}
	}
	sort.Strings(unclassified)
	sort.Strings(missing)
	sort.Strings(invalid)
	sort.Strings(counts)
	if len(unclassified) == 0 && len(missing) == 0 && len(invalid) == 0 && len(counts) == 0 {
		return nil
	}
	return fmt.Errorf("async-site inventory mismatch\nunclassified async sites:\n%s\nmissing ledger sites:\n%s\nchanged launch counts:\n%s\ninvalid ledger entries (require positive count, known class, and rationale):\n%s",
		strings.Join(unclassified, "\n"), strings.Join(missing, "\n"), strings.Join(counts, "\n"), strings.Join(invalid, "\n"))
}

func deferredCallContainsDone(statement *ast.DeferStmt) bool {
	found := false
	ast.Inspect(statement.Call, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if ok && selector.Sel.Name == "Done" {
			found = true
			return false
		}
		return true
	})
	return found
}

func deferredCallIsClose(statement *ast.DeferStmt) bool {
	identifier, ok := statement.Call.Fun.(*ast.Ident)
	return ok && identifier.Name == "close"
}

func importAliases(file *ast.File, importPath string) map[string]struct{} {
	aliases := map[string]struct{}{}
	for _, imported := range file.Imports {
		if strings.Trim(imported.Path.Value, `"`) != importPath {
			continue
		}
		name := filepath.Base(importPath)
		if imported.Name != nil {
			name = imported.Name.Name
		}
		if name != "_" && name != "." {
			aliases[name] = struct{}{}
		}
	}
	return aliases
}

func isImportedType(expr ast.Expr, aliases map[string]struct{}, name string) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	return ok && selector.Sel.Name == name && isPackageIdent(selector.X, aliases)
}

func isPackageIdent(expr ast.Expr, aliases map[string]struct{}) bool {
	identifier, ok := expr.(*ast.Ident)
	if !ok {
		return false
	}
	_, ok = aliases[identifier.Name]
	return ok
}

func workLifetimeRepositoryRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve work lifetime source path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", ".."))
}
