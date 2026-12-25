//go:build linux || darwin

package sessionprovider

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packs"
	contracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	credentials "github.com/division-sh/swarm/internal/runtime/credentials"
	effects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/registration"
	"github.com/division-sh/swarm/internal/sessionprovider/authority"
	"github.com/division-sh/swarm/internal/sessionprovider/execution"
	"github.com/division-sh/swarm/internal/sessionprovider/internal/executionfact"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
)

var errRuntimeConnection = errors.New("WhatsApp connection requires its retained operation and live runtime source")
var errRuntimeIngressUnavailable = errors.New("WhatsApp runtime incoming publication is not installed")
var errTerminalAccountRefusal = errors.New("WhatsApp account transport has a terminal refusal")

type RuntimeConnectionOptions struct {
	operatorAccount    channelonboarding.AccountReference
	operatorBinding    func(context.Context, channelonboarding.Operation) (channelonboarding.Result, error)
	Directory          string
	InvocationState    *InvocationState
	OperationID        string
	Store              channelonboarding.Store
	Credentials        operatorchannel.CredentialCurrentness
	Plan               packs.SatisfactionPlan
	Incoming           *RuntimeIncomingOptions
	RegisteredBusiness RegisteredBusinessSelector
	AwaitRuns          func(ctx context.Context, account string) error // nil: runs already take messages
	ProcessBinding     processbinding.Binding
}

// RuntimeConnection owns the actual SDK state and socket, not a registration
// promise. Neither its zero value nor its readback can manufacture execution.
type RuntimeConnection struct {
	operatorAccount    channelonboarding.AccountReference
	operatorBinding    func(context.Context, channelonboarding.Operation) (channelonboarding.Result, error)
	lifecycle          chan struct{}
	parent             sessionWorkParent
	work               *worklifetime.Lease
	ctx                context.Context
	cancel             context.CancelFunc
	closed             chan struct{}
	closeErr           error
	state              *sessionState
	captures           *captureStore
	directory          string
	store              channelonboarding.Store
	operations         channelonboarding.OperationStore
	operation          channelonboarding.Operation
	account            atomic.Pointer[operatorchannel.SessionAccountAdmission]
	claimCodeNotice    atomic.Pointer[claimCodeObservation]
	incoming           *runtimeIncoming
	registeredBusiness RegisteredBusinessSelector
	awaitRuns          func(ctx context.Context, account string) error
	plan               packs.SatisfactionPlan
	credentials        operatorchannel.CredentialCurrentness
	processBinding     processbinding.Binding
}

// OpenRuntimeConnection resumes paired state only after its original selected
// operation and runtime source are verified. Unpaired bootstrap has a separate
// reservation/QR path; this constructor cannot adopt a new provider account.
func OpenRuntimeConnection(ctx context.Context, opts RuntimeConnectionOptions) (*RuntimeConnection, error) {
	return openRuntimeConnection(ctx, opts, false)
}

// OpenRuntimeBootstrap opens only the existing reserved pairing responsibility.
// It cannot resume an admitted account or manufacture an enabled business run.
func OpenRuntimeBootstrap(ctx context.Context, opts RuntimeConnectionOptions) (*RuntimeConnection, error) {
	return openRuntimeConnection(ctx, opts, true)
}

func openRuntimeConnection(ctx context.Context, opts RuntimeConnectionOptions, bootstrap bool) (*RuntimeConnection, error) {
	parent, op, err := runtimeConnectionReservation(ctx, opts)
	if err != nil {
		return nil, err
	}
	if bootstrap {
		if op.Phase != channelonboarding.PhaseActivatingProvider || op.SessionAccount != (operatorchannel.SessionAccountAdmission{}) {
			return nil, errRuntimeConnection
		}
	} else if op.SessionAccount.Validate() != nil {
		return nil, errRuntimeConnection
	}
	return openOwnedConnection(ctx, parent, opts, opts.Store, op)
}

func openOwnedConnection(ctx context.Context, parent sessionWorkParent, opts RuntimeConnectionOptions, operations channelonboarding.OperationStore, op channelonboarding.Operation) (*RuntimeConnection, error) {
	// This is a non-transient process-control lease, not a standing service or
	// enabled business binding. Runtime retirement still joins the whole owner.
	work, err := parent.BeginStanding(ctx)
	if err != nil {
		return nil, err
	}
	if opts.InvocationState != nil {
		opts.Directory, err = opts.InvocationState.directory(work.Context())
		if err != nil {
			return nil, errors.Join(err, work.Done())
		}
	}
	owned, cancel := context.WithCancel(work.Context())
	c := &RuntimeConnection{parent: parent, work: work, ctx: owned, cancel: cancel, closed: make(chan struct{}), lifecycle: make(chan struct{}, 1), operations: operations,
		store: opts.Store, operation: op, plan: opts.Plan, credentials: opts.Credentials, directory: opts.Directory, processBinding: opts.ProcessBinding, registeredBusiness: opts.RegisteredBusiness, awaitRuns: opts.AwaitRuns,
		operatorAccount: opts.operatorAccount, operatorBinding: opts.operatorBinding}
	c.account.Store(&op.SessionAccount)
	go c.joinRetirement()
	if err := c.open(opts.Incoming); err != nil {
		return c, errors.Join(err, c.Close(context.WithoutCancel(ctx)))
	}
	return c, nil
}

func runtimeConnectionReservation(ctx context.Context, opts RuntimeConnectionOptions) (*worklifetime.RuntimeOccurrence, channelonboarding.Operation, error) {
	var empty channelonboarding.Operation
	if ctx == nil || ctx.Err() != nil || opts.Store == nil || (opts.Directory == "") == (opts.InvocationState == nil) || uuid.Validate(opts.OperationID) != nil {
		return nil, empty, errRuntimeConnection
	}
	parent, ok := worklifetime.RuntimeOccurrenceFromContext(ctx)
	source, sourceOK := correlation.SourceArtifactFactFromContext(ctx)
	if !ok || !sourceOK || source.Validate() != nil {
		return nil, empty, errRuntimeConnection
	}
	op, err := opts.Store.GetChannelOnboarding(ctx, opts.OperationID)
	if err != nil {
		return nil, empty, err
	}
	identity := parent.Identity()
	if ctx.Err() != nil || op.OperationID != opts.OperationID || op.Provider != "whatsapp" ||
		op.Posture != channelonboarding.ActivationSessionConnection || op.Revision < 1 ||
		op.Phase == channelonboarding.PhaseFailed || op.Phase == channelonboarding.PhaseRetired ||
		op.ValidateSessionAccount() != nil ||
		op.Coordinate.ValidateContext() != nil || op.Interface.Validate() != nil || uuid.Validate(op.PrincipalID) != nil ||
		op.Coordinate.RuntimeInstanceID != identity.RuntimeInstanceID || op.Coordinate.BundleHash != identity.BundleHash ||
		source.BundleHash() != identity.BundleHash {
		return nil, empty, errRuntimeConnection
	}
	if err := validateRuntimeConnectionPlan(opts.Plan, op); err != nil {
		return nil, empty, err
	}
	if err := validateRuntimeIncoming(ctx, opts.Incoming, opts.Store, op); err != nil {
		return nil, empty, err
	}
	if err := validateRuntimeConnectionProcessBinding(opts.ProcessBinding, op); err != nil {
		return nil, empty, err
	}
	return parent, op, nil
}

func validateRuntimeConnectionProcessBinding(binding processbinding.Binding, op channelonboarding.Operation) error {
	if binding.IsZero() {
		return nil
	}
	if binding.Validate() != nil || binding.BundleHash != op.Coordinate.BundleHash || binding.RuntimeInstanceID != op.Coordinate.RuntimeInstanceID {
		return errRuntimeConnection
	}
	return nil
}

func validateRuntimeConnectionPlan(plan packs.SatisfactionPlan, op channelonboarding.Operation) error {
	generation, err := plan.Generation()
	if err != nil {
		return err
	}
	identity, err := plan.InterfaceIdentity()
	if err != nil {
		return err
	}
	if plan.Transport() != packs.ChannelTransportSession || plan.Provider() != op.Provider ||
		!generation.Equal(op.Coordinate.PlanGeneration) || identity.Normalized() != op.Interface.Normalized() {
		return errRuntimeConnection
	}
	return QualifyBootstrapPlan(plan)
}

// QualifyBootstrapPlan checks the concrete shipped SDK implementation for
// pairing only. It grants no native account, output seal or business readiness.
func QualifyBootstrapPlan(plan packs.SatisfactionPlan) error {
	if plan.Transport() != packs.ChannelTransportSession || plan.Provider() != "whatsapp" || len(plan.OperationNames()) == 0 {
		return errRuntimeConnection
	}
	for _, name := range plan.OperationNames() {
		id, tool, err := plan.ConnectorOperation(name)
		if err != nil {
			return err
		}
		target, native := tool.InProcess()
		if !native || target != contracts.ToolInProcessWhatsAppSendText || tool.ValidateDeclarationName(id) != nil {
			return fmt.Errorf("WhatsApp runtime operation %q has no owned native implementation", name)
		}
	}
	return nil
}

func (c *RuntimeConnection) open(incoming *RuntimeIncomingOptions) error {
	if err := c.lockLifecycle(c.ctx); err != nil {
		return err
	}
	defer func() { <-c.lifecycle }()
	if c.ctx.Err() != nil {
		return errRuntimeConnection
	}
	var err error
	c.state, err = openSessionState(c.ctx, c.directory, c.operation.SessionConnectionID, c.operation.SessionAccount.AccountRef)
	if err != nil {
		if missingSessionDevice(err) {
			return channelonboarding.ErrSessionNotLinked
		}
		return err
	}
	c.captures, err = newCaptureStore(c.ctx, c.state.database, c.operation.SessionConnectionID)
	if err != nil {
		return err
	}
	if incoming != nil {
		c.incoming, err = newRuntimeIncoming(c, *incoming)
		if err != nil {
			return err
		}
	}
	occurrence, err := c.state.newOccurrence(c.ctx, uuid.NewString())
	if err != nil {
		return err
	}
	if c.operation.SessionAccount == (operatorchannel.SessionAccountAdmission{}) && occurrence.client.Store.ID == nil {
		if _, err := occurrence.bindPairing(pairingQRScope{PrincipalID: c.operation.PrincipalID,
			OperationID: c.operation.OperationID, ConnectionID: c.operation.SessionConnectionID,
			OccurrenceID: occurrence.occurrenceID, Coordinate: c.operation.Coordinate, DeploymentRegistration: c.operation.DeploymentRegistration}); err != nil {
			return err
		}
	}
	_, err = occurrence.bindCallbacks(c.receive, c.captures.recordFailure)
	return err
}

func (c *RuntimeConnection) begin(ctx context.Context) (*worklifetime.Lease, error) {
	if c == nil || c.parent == nil || c.ctx == nil || c.ctx.Err() != nil || ctx == nil || ctx.Err() != nil {
		return nil, errRuntimeConnection
	}
	return c.parent.Begin(ctx)
}

func (c *RuntimeConnection) currentOperation(ctx context.Context) (channelonboarding.Operation, error) {
	op, err := c.currentOperationScope(ctx)
	if err != nil {
		return op, err
	}
	if op.SessionAccount != c.sessionAccount() {
		return op, errRuntimeConnection
	}
	return op, nil
}

func (c *RuntimeConnection) sessionAccount() operatorchannel.SessionAccountAdmission {
	if account := c.account.Load(); account != nil {
		return *account
	}
	return operatorchannel.SessionAccountAdmission{}
}

func (c *RuntimeConnection) currentOperationScope(ctx context.Context) (channelonboarding.Operation, error) {
	op, err := c.operations.GetChannelOnboarding(ctx, c.operation.OperationID)
	if err != nil {
		return op, err
	}
	if ctx.Err() != nil || c.ctx.Err() != nil || op.OperationID != c.operation.OperationID ||
		op.Revision < c.operation.Revision ||
		op.Provider != c.operation.Provider || op.Posture != c.operation.Posture ||
		op.PrincipalID != c.operation.PrincipalID || op.Interface.Normalized() != c.operation.Interface.Normalized() ||
		op.TargetSelector != c.operation.TargetSelector ||
		op.SessionConnectionID != c.operation.SessionConnectionID ||
		op.DeploymentRegistration != c.operation.DeploymentRegistration ||
		op.DeploymentRegistration && (op.Coordinate != c.operation.Coordinate || op.ExpectedAccount != c.operation.ExpectedAccount) ||
		!op.DeploymentRegistration && !op.Coordinate.MatchesRuntimeContext(c.operation.Coordinate) ||
		op.Phase == channelonboarding.PhaseFailed || op.Phase == channelonboarding.PhaseRetired || op.ValidateSessionAccount() != nil {
		return op, errRuntimeConnection
	}
	return op, nil
}

func (c *RuntimeConnection) Connect(ctx context.Context) (err error) {
	work, err := c.begin(ctx)
	if err != nil {
		return err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			err = errors.Join(err, work.Done())
		}
	}()
	if _, err := c.currentOperation(work.Context()); err != nil {
		return err
	}
	occurrence := c.state.currentOccurrence()
	if occurrence == nil {
		return errClientOccurrenceFenced
	}
	// Cancellation may stop the caller's wait before the SDK's handshake wait
	// exits. The attempt retains this transient lease through its complete
	// occurrence join; no dial or cleanup is abandoned on caller return.
	done := make(chan error, 1)
	handedOff = true
	go func() {
		err := occurrence.connect(work.Context())
		done <- errors.Join(err, work.Done())
	}()
	select {
	case err := <-done:
		return errors.Join(err, context.Cause(ctx))
	case <-ctx.Done():
		occurrence.fenceFailure("connection attempt cancelled")
		return context.Cause(ctx)
	case <-c.ctx.Done():
		occurrence.intentionalDisconnect()
		occurrence.fenceAfterDisconnect(false, "")
		return context.Cause(c.ctx)
	}
}

func (c *RuntimeConnection) CurrentValueMatchesSeal(ctx context.Context, expected credentials.ValueEvidence) (bool, error) {
	if c == nil || c.credentials == nil {
		return false, fmt.Errorf("native connection has no credential snapshot owner")
	}
	return c.credentials.CurrentValueMatchesSeal(ctx, expected)
}

func (c *RuntimeConnection) AwaitSessionAccount(ctx context.Context) (err error) {
	work, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	op, err := c.currentOperation(work.Context())
	if err != nil {
		return err
	}
	if op.SessionAccount == (operatorchannel.SessionAccountAdmission{}) {
		return errRuntimeConnection
	}
	occurrence := c.state.currentOccurrence()
	if occurrence == nil {
		return errClientOccurrenceFenced
	}
	if err := occurrence.awaitConnected(work.Context()); err != nil {
		return err
	}
	admission, err := c.AdmitSessionAccount(work.Context(), op.SessionAccount)
	admission.Close()
	return err
}

func (c *RuntimeConnection) ConnectionID() string {
	if c == nil {
		return ""
	}
	return c.operation.SessionConnectionID
}

// CheckSessionReuse is a connection-reuse decision, not account or business
// admission. A current connected occurrence still consumes the selected reader;
// an observation error is not an instruction to reconnect.
func (c *RuntimeConnection) CheckSessionReuse(ctx context.Context, expected channelonboarding.Operation) (bool, error) {
	if ctx == nil {
		return false, errRuntimeConnection
	}
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	if c == nil || c.ctx == nil || c.ctx.Err() != nil || c.state == nil ||
		expected.OperationID != c.operation.OperationID || expected.PrincipalID != c.operation.PrincipalID ||
		expected.SessionConnectionID != c.operation.SessionConnectionID || expected.SessionAccount != c.sessionAccount() ||
		expected.DeploymentRegistration != c.operation.DeploymentRegistration ||
		expected.DeploymentRegistration && expected.Coordinate != c.operation.Coordinate ||
		!expected.DeploymentRegistration && !expected.Coordinate.MatchesRuntimeContext(c.operation.Coordinate) {
		return false, nil
	}
	err := c.CheckBootstrap(ctx)
	if errors.Is(err, errClientOccurrenceFenced) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if expected.SessionAccount == (operatorchannel.SessionAccountAdmission{}) {
		occurrence := c.state.currentOccurrence()
		if occurrence == nil {
			return false, errClientOccurrenceFenced
		}
		occurrence.mu.Lock()
		pairing := occurrence.pairing
		loginReconnect := occurrence.loginReconnect
		occurrence.mu.Unlock()
		if loginReconnect {
			return false, nil
		}
		if pairing != nil {
			view, err := pairing.read(pairingQRScope{PrincipalID: expected.PrincipalID,
				OperationID: expected.OperationID, ConnectionID: expected.SessionConnectionID,
				OccurrenceID: occurrence.occurrenceID, Coordinate: expected.Coordinate, DeploymentRegistration: expected.DeploymentRegistration})
			if err != nil {
				return false, err
			}
			// A live unpaired socket cannot renew an exhausted QR batch.
			// Only explicit resume owns retirement and successor construction.
			if !view.Paired && view.Status == pairingExpired {
				return false, nil
			}
		}
	}
	return true, nil
}

// CheckBootstrap proves this original attempt remains connected. A retained
// pointer, completed Close or failed Connect is never successful bootstrap.
func (c *RuntimeConnection) CheckBootstrap(ctx context.Context) (err error) {
	work, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	if err := c.lockLifecycle(work.Context()); err != nil {
		return err
	}
	defer func() { <-c.lifecycle }()
	if _, err := c.currentOperation(work.Context()); err != nil {
		return err
	}
	occurrence := c.state.currentOccurrence()
	if occurrence == nil {
		return errClientOccurrenceFenced
	}
	occurrence.mu.Lock()
	current := occurrence.started && !occurrence.fenced && occurrence.ctx.Err() == nil && occurrence.client.IsConnected()
	occurrence.mu.Unlock()
	if !current {
		return errClientOccurrenceFenced
	}
	return nil
}

func (c *RuntimeConnection) AdmitSessionAccount(ctx context.Context, expected operatorchannel.SessionAccountAdmission) (authority.Admission, error) {
	if c == nil || c.ctx == nil || c.ctx.Err() != nil || ctx == nil || ctx.Err() != nil {
		return authority.Admission{}, errRuntimeConnection
	}
	op, err := c.currentOperation(ctx)
	if err != nil {
		return authority.Admission{}, err
	}
	owner, err := newSessionAuthorityOwner(c.state, c.operations, op, c.credentials, c.parent)
	if err != nil {
		return authority.Admission{}, err
	}
	return owner.AdmitSessionAccount(ctx, expected)
}

// Only pre-activity admission can retry a positively observed transport refusal.
func (c *RuntimeConnection) AdmitActivityAccount(ctx context.Context, expected operatorchannel.SessionAccountAdmission) (authority.Admission, error) {
	admission, err := c.AdmitSessionAccount(ctx, expected)
	if err == nil || ctx == nil || ctx.Err() != nil || c == nil || c.ctx == nil || c.ctx.Err() != nil || c.state == nil {
		return admission, err
	}
	occurrence := c.state.currentOccurrence()
	if occurrence == nil || !occurrence.transientAdmissionRefusal(err) {
		return admission, err
	}
	return authority.Admission{}, failures.Wrap(failures.ClassDependencyUnavailable, "dependency_unavailable", "whatsapp", "admit_activity", nil, err)
}

func (c *RuntimeConnection) ChannelExecution(ctx context.Context) (execution.Channel, error) {
	if c == nil {
		return execution.Channel{}, errRuntimeConnection
	}
	if c.operation.DeploymentRegistration {
		op, err := c.currentOperation(ctx)
		if err != nil || !op.AccountConfirmed || op.Phase != channelonboarding.PhaseSucceeded &&
			op.Phase != channelonboarding.PhaseAwaitingExternalIdentity && op.Phase != channelonboarding.PhaseAwaitingOperatorConfirmation {
			return execution.Channel{}, errors.Join(errRuntimeConnection, err)
		}
	}
	admitted, err := c.AdmitSessionAccount(ctx, c.sessionAccount())
	if err != nil {
		return execution.Channel{}, err
	}
	defer admitted.Close()
	return executionfact.SealOwnedChannel(c.operation.OperationID, c), nil
}

func (c *RuntimeConnection) SessionDiagnostic(ctx context.Context) (fact SessionDiagnostic, account string, err error) {
	work, err := c.begin(ctx)
	if err != nil {
		return fact, "", err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	op, err := c.currentOperation(work.Context())
	if err != nil {
		return fact, "", err
	}
	if occurrence := c.state.currentOccurrence(); occurrence != nil {
		fact = occurrence.diagnosticSnapshot()
		if fact.ConnectionID != op.SessionConnectionID || uuid.Validate(fact.OccurrenceID) != nil {
			return SessionDiagnostic{}, "", errRuntimeConnection
		}
		if fact.Down || fact.Socket != "" || fact.Lifecycle != "" {
			// A captured fact describes its original owner, not a still-present SDK device.
			jid, parseErr := types.ParseJID(op.SessionAccount.AccountRef)
			if parseErr != nil || jid.User == "" || jid.Server != types.DefaultUserServer || jid.ToNonAD().String() != op.SessionAccount.AccountRef {
				return SessionDiagnostic{}, "", errSessionAccount
			}
			return fact, "+" + jid.User, errors.Join(context.Cause(work.Context()), context.Cause(c.ctx))
		}
	}
	device, err := c.state.device(work.Context())
	if err != nil {
		return fact, "", err
	}
	if device.ID == nil || op.SessionAccount.AccountRef != device.ID.ToNonAD().String() {
		return fact, "", errSessionAccount
	}
	account = "+" + device.ID.User
	return fact, account, nil
}

func (d SessionDiagnostic) StoppedRefusalOnly(err error) bool {
	_, typed := failures.As(err)
	return d.Stopped && !typed && failures.OnlyBranches(err, func(branch error) bool {
		return branch == errClientOccurrenceFenced || branch == errTerminalAccountRefusal
	})
}

func (c *RuntimeConnection) UnclaimedCount(ctx context.Context) (count int64, err error) {
	work, err := c.begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	if _, err := c.currentOperation(work.Context()); err != nil {
		return 0, err
	}
	return c.captures.owner.UnclaimedCount(work.Context())
}

// ObserveSession returns held admission plus this SDK occurrence's observation.
// The readiness owner must still join source, activation, principal and receipts.
func (c *RuntimeConnection) ObserveSession(ctx context.Context) (operatorchannel.ProviderAuthority, operatorchannel.SessionConnectionObservation, error) {
	var empty operatorchannel.SessionConnectionObservation
	if c == nil {
		return operatorchannel.ProviderAuthority{}, empty, errRuntimeConnection
	}
	account := c.sessionAccount()
	provider := operatorchannel.ProviderAuthority{Kind: operatorchannel.ProviderAuthoritySession, Session: account}
	if c.operation.DeploymentRegistration {
		provider.Scope = authority.DeploymentParent
	}
	admitted, current, err := provider.AdmitExecution(ctx, c)
	if err != nil || !current {
		return operatorchannel.ProviderAuthority{}, empty, errors.Join(errRuntimeConnection, err)
	}
	occurrence := c.state.currentOccurrence()
	if occurrence == nil || !c.state.ownsConnectedOccurrence(ctx, occurrence) || admitted.RequireExecutable() != nil {
		admitted.CloseExecution()
		return operatorchannel.ProviderAuthority{}, empty, errClientOccurrenceFenced
	}
	return admitted, operatorchannel.SessionConnectionObservation{Admission: account,
		OccurrenceID: occurrence.occurrenceID, Connected: true, ObservedAt: time.Now().UTC()}, nil
}

func (c *RuntimeConnection) ExecuteChannelWrite(ctx context.Context, operation, toolID string, tool contracts.ToolSchemaEntry, input map[string]any, lineage map[string]string, kind effects.AuthorityKind) (result registration.DeliveryResult, err error) {
	if c == nil {
		return result, errRuntimeConnection
	}
	work, err := c.begin(ctx)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	op, err := c.currentOperation(work.Context())
	if err != nil {
		return result, err
	}
	owner, err := newSessionAuthorityOwner(c.state, c.operations, op, c.credentials, c.parent)
	if err != nil {
		return result, err
	}
	executor := sessionChannelExecutor{owner: owner, plan: c.plan}
	if op.DeploymentRegistration {
		executor.deployment = c.operatorBinding
		if executor.deployment == nil {
			return result, errRuntimeConnection
		}
	}
	return executor.ExecuteChannelWrite(work.Context(), operation, toolID, tool, input, lineage, kind)
}

func (c *RuntimeConnection) ExecuteChannelActivity(ctx context.Context, operation, toolID string, tool contracts.ToolSchemaEntry, input map[string]any) (result any, err error) {
	if c == nil {
		return nil, errRuntimeConnection
	}
	work, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, work.Done()) }()
	op, err := c.currentOperation(work.Context())
	if err != nil {
		return nil, err
	}
	owner, err := newSessionAuthorityOwner(c.state, c.operations, op, c.credentials, c.parent)
	if err != nil {
		return nil, err
	}
	return (sessionChannelExecutor{owner: owner, plan: c.plan}).ExecuteChannelActivity(work.Context(), operation, toolID, tool, input)
}

func (c *RuntimeConnection) joinRetirement() {
	select {
	case <-c.ctx.Done():
		_ = c.Close(context.Background()) // Close retains the error and unreleased responsibility.
	case <-c.closed:
	}
}

// Closed reports completed SDK cleanup and work release, not cancellation or
// transport disconnection. It never starts or waits for retirement.
func (c *RuntimeConnection) Closed() bool {
	if c == nil {
		return false
	}
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *RuntimeConnection) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if ctx == nil || c.closed == nil || c.cancel == nil || c.work == nil || c.lifecycle == nil {
		return errRuntimeConnection
	}
	// Request retirement independently of this caller's bounded join wait. The
	// existing counted owner retains possession until SDK cleanup completes.
	c.cancel()
	if err := c.lockLifecycle(ctx); err != nil {
		return err
	}
	defer func() { <-c.lifecycle }()
	select {
	case <-c.closed:
		return c.closeErr
	default:
	}
	if c.state != nil {
		if err := c.state.close(ctx); err != nil {
			c.closeErr = err
			return err
		}
	}
	if err := c.work.Done(); err != nil {
		c.closeErr = err
		return err
	}
	c.closeErr = nil
	close(c.closed)
	return nil
}

// The cleanup owner retains resources while joining. Other callers only wait
// for serialization and may cancel that wait without canceling its cleanup.
func (c *RuntimeConnection) lockLifecycle(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	select {
	case c.lifecycle <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-c.lifecycle
			return context.Cause(ctx)
		}
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

var _ operatorchannel.SessionAdmissionOwner = (*RuntimeConnection)(nil)
var _ operatorchannel.CredentialCurrentness = (*RuntimeConnection)(nil)
