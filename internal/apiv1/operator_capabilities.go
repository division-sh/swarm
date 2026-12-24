package apiv1

import (
	"context"
	"encoding/json"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/budgetspend"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type TestSetupStore interface {
	SetupScenarioEntities(context.Context, runtimepipeline.ScenarioSetupRequest) (runtimepipeline.ScenarioSetupResult, error)
}

type DecisionCardAuthority interface {
	CommitDecisionCardMutation(
		context.Context,
		apiidempotency.Request,
		runtimepipeline.DecisionCardMutation,
	) (json.RawMessage, bool, error)
}

type DecisionCardCompletionReplay interface {
	ReplayDecisionCardMutation(context.Context, apiidempotency.Request, runtimepipeline.DecisionCardMutation) (json.RawMessage, bool, error)
}

type RuntimePublicationReader interface {
	CurrentPublication() (runtime.RuntimeContextPublicationSnapshot, error)
}

// Each handler family receives only the capabilities needed to execute its
// declared methods. Runtime selection remains explicit on the families that
// can target a loaded bundle context.
type HealthHandlerOptions struct {
	IngressStatus    func(context.Context) (string, bool, error)
	ExecutionPosture executionposture.Posture
	Now              func() time.Time
	Ready            func() bool
	Database         Pinger
	Publication      RuntimePublicationReader
}

type RuntimeIdentityHandlerOptions struct {
	Identity    RuntimeIdentityResult
	Publication RuntimePublicationReader
}

type RunReadHandlerOptions struct {
	Runs             RunReadStore
	RuntimeReadiness func(context.Context, string) (*RunRuntimeReadiness, error)
	MonthlyBudget    func(context.Context, string) ([]budgetspend.MonthlyScope, error)
	// Optional process-local enrichment. Store-only readers remain explicitly unavailable.
	FanOutRuntime func(context.Context, fanoutobligation.ListPage) (fanoutobligation.ListPage, error)
}

type DataHandlerOptions struct {
	Store DurableDataStore
}

type AgentConversationHandlerOptions struct {
	Agents            AgentReadStore
	Conversations     ConversationReadStore
	DeliveryLifecycle AgentDeliveryLifecycleReadStore
	Usage             AgentUsageReadStore
}

type AgentFrameInspectionHandlerOptions = AgentFrameHandlerOptions

type EntityHandlerOptions struct {
	Entities EntityReadStore
}

type ObservabilityHandlerOptions struct {
	Observability ObservabilityReadStore
}

type EventPublicationOptions struct {
	SelectedForkControls      SelectedForkControlAdmission
	ExecutionPosture          executionposture.Posture
	Now                       func() time.Time
	Idempotency               APIIdempotencyStore
	Events                    EventPublisher
	Acknowledged              AcknowledgedEventPublisher
	RecipientPlans            EventRecipientPlanChecker
	SourceArtifact            SourceArtifactAdmitter
	Runs                      RunReadStore
	LiveRuns                  runlifecycle.LiveRunReader
	Entities                  EntityReadStore
	Instances                 runtimepipeline.FlowInstanceIndexReader
	Observability             ObservabilityReadStore
	RunBundleContext          RunBundleContextStore
	RuntimeContexts           *runtime.RuntimeContextManager
	Source                    semanticview.Source
	Bundle                    runtimecontracts.BundleIdentity
	EffectiveSourceIdentity   scenarioexecution.EffectiveSourceIdentity
	ScenarioProfileCatalog    *scenarioexecution.Catalog
	ScenarioExecutionProfiles runtimepipeline.ScenarioExecutionProfileReader
}

type RunStartHandlerOptions struct {
	Publication EventPublicationOptions
}

type EventPublishHandlerOptions struct {
	Publication EventPublicationOptions
}

type EventReplayHandlerOptions struct {
	SelectedForkControls SelectedForkControlAdmission
	ExecutionPosture     executionposture.Posture
	Now                  func() time.Time
	Idempotency          APIIdempotencyStore
	Events               EventReplayOwner
	Observability        ObservabilityReadStore
	AgentIdentities      AgentIdentityResolver
	RuntimeContexts      *runtime.RuntimeContextManager
}

type ConversationForkHandlerOptions struct {
	Now              func() time.Time
	Reads            ConversationForkReadStore
	Lifecycle        ConversationForkLifecycleStore
	Chat             ForkChatExecutor
	Idempotency      APIIdempotencyStore
	ExecutionPosture executionposture.Posture
}

type DecisionCardHandlerOptions struct {
	SelectedForkControls  SelectedForkControlAdmission
	SelectedForkDecisions SelectedForkDecisionControlOwner
	Now                   func() time.Time
	Cards                 decisioncard.Store
	ProposedEffects       decisioncard.ProposedEffectStore
	Mailbox               MailboxAPIStore
	NoticeAcknowledgment  MailboxNoticeAcknowledgmentStore
	Authority             DecisionCardAuthority
	CompletionReplay      DecisionCardCompletionReplay
	SourceArtifact        SourceArtifactAdmitter
	RuntimeContexts       *runtime.RuntimeContextManager
}

type AgentControlHandlerOptions struct {
	SelectedForkControls SelectedForkControlAdmission
	Now                  func() time.Time
	Controller           AgentControlController
	Idempotency          APIIdempotencyStore
	RuntimeContexts      *runtime.RuntimeContextManager
}

type RunControlHandlerOptions struct {
	PrepareRunRuntime    func(context.Context, string) error
	ContinueRunRuntime   func(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error)
	SelectedForkControls SelectedForkControlAdmission
	SelectedForkStop     SelectedForkStopOwner
	Now                  func() time.Time
	Controller           RunControlController
	Idempotency          APIIdempotencyStore
	RuntimeContexts      *runtime.RuntimeContextManager
}

type RunForkHandlerOptions struct {
	SourceArtifacts sourceartifact.Reader
	ReadLanding     func(context.Context, string) (runlifecycle.LandingRun, bool, error)
	Now             func() time.Time
	Availability    RunForkAvailabilityStore
	Operations      RunForkOperationReader
	Executor        RunForkExecutor
	Idempotency     APIIdempotencyStore
}

type RuntimeControlHandlerOptions struct {
	Now             func() time.Time
	Ingress         RuntimeIngressController
	Idempotency     APIIdempotencyStore
	RuntimeContexts *runtime.RuntimeContextManager
}

type RuntimeNukeHandlerOptions struct {
	Now         func() time.Time
	Coordinator DestructiveResetCoordinator
	Idempotency APIIdempotencyStore
}

type TestSetupHandlerOptions struct {
	Now                       func() time.Time
	Idempotency               APIIdempotencyStore
	RunBundleContext          RunBundleContextStore
	RuntimeContexts           *runtime.RuntimeContextManager
	SourceArtifact            SourceArtifactAdmitter
	Source                    semanticview.Source
	ExecutionPosture          executionposture.Posture
	EffectiveSourceIdentity   scenarioexecution.EffectiveSourceIdentity
	ScenarioProfileCatalog    *scenarioexecution.Catalog
	ScenarioExecutionProfiles runtimepipeline.ScenarioExecutionProfileReader
}

type SubscriptionOptions struct {
	IngressStatus    func(context.Context) (string, bool, error)
	ExecutionPosture executionposture.Posture
	Now              func() time.Time
	Ready            func() bool
	Database         Pinger
	Observability    ObservabilityReadStore
	DecisionCards    decisioncard.Store
	ProposedEffects  decisioncard.ProposedEffectStore
	Publication      RuntimePublicationReader
}

func MergeOperatorHandlers(groups ...map[string]MethodHandler) map[string]MethodHandler {
	handlers := make(map[string]MethodHandler)
	for _, group := range groups {
		for method, handler := range group {
			handlers[method] = handler
		}
	}
	return handlers
}
