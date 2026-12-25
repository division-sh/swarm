package serveapp

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/runtime"
	runtimebootverify "github.com/division-sh/swarm/internal/runtime/bootverify"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/ingress"
	runtimepublicingress "github.com/division-sh/swarm/internal/runtime/publicingress"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	runtimestartupownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
)

type serveLifecycleWorkspaceFact struct {
	Context  string
	Decision cliapp.WorkspaceBackendSelection
}

type serveLifecycleIngressFact struct {
	Provider   string
	Alias      string
	URL        string
	BundleHash string
	Subject    packs.Subject
}

type serveLifecyclePackFact struct {
	BundleHash      string
	BaseMode        packartifact.SelectionMode
	BaseDigest      string
	BaseDirectories []string
	EffectiveDigest string
	PackCount       int
	ProjectPacks    []string
}

type serveLifecycleReadyFacts struct {
	PauseReason                string
	RestartRequired            bool
	ProjectName                string
	BundleCount                int
	FlowCount                  int
	AgentCount                 int
	ToolCount                  int
	APIListener                string
	MCPListener                string
	ReadyAfter                 time.Duration
	Standing                   []serveLifecycleIngressFact
	Accounts                   []channelonboarding.AccountStatus
	Packs                      []serveLifecyclePackFact
	UnreadInformationalNotices int
}

type serveLifecycleNoticeKind string

const (
	serveLifecycleNoticeUnavailableClosed serveLifecycleNoticeKind = "unavailable_work_closed"
)

type serveLifecycleNotice struct {
	Kind serveLifecycleNoticeKind
}

// serveLifecyclePresenter is the sole human presentation owner for serve
// boot, readiness, standing ingress, and shutdown facts.
type serveLifecyclePresenter struct {
	mu sync.Mutex

	out     io.Writer
	errOut  io.Writer
	dev     bool
	verbose bool
	waiting func(string) string

	bootEvents        map[int]runtime.BootProgressEvent
	store             *storebackend.Selection
	bypassedStorePath string
	recoveryNext      []string
	workspaces        []serveLifecycleWorkspaceFact
	credentialSources []runtimecredentials.SourceFact
	warnings          []runtimebootverify.Finding
	operatorWarnings  []string
	notices           []serveLifecycleNotice

	ready              bool
	failed             bool
	failure            *runtime.BootProgressEvent
	failureDiagnostic  string
	cleanupErr         error
	runtimeFailureErr  error
	runtimeFailureName string
	ownershipTerminal  string
	shutdownErr        error
	continuationCauses map[error]struct{}
	warningsWritten    bool
	bootWritten        bool
	terminalWritten    bool
	webhookLine        string
	webhookSampled     time.Time
}

func newServeLifecyclePresenter(opts cliapp.ServeOptions) *serveLifecyclePresenter {
	out := opts.Output
	if out == nil {
		out = io.Discard
	}
	errOut := opts.ErrorOutput
	if errOut == nil {
		errOut = out
	}
	renderOptions := serveAuthorActivityRenderOptions(out, opts.NoColor)
	return &serveLifecyclePresenter{
		out:        out,
		errOut:     errOut,
		dev:        opts.Dev,
		verbose:    opts.Verbose,
		waiting:    renderOptions.Palette.Warning,
		bootEvents: map[int]runtime.BootProgressEvent{},
	}
}

func (p *serveLifecyclePresenter) runtimeSink() func(runtime.BootProgressEvent) {
	if p == nil {
		return nil
	}
	return p.observeBoot
}

func (p *serveLifecyclePresenter) recordCredentialSources(facts []runtimecredentials.SourceFact) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.credentialSources = append(p.credentialSources, facts...)
}

func (p *serveLifecyclePresenter) boot(step int, name, status, detail string) {
	if p == nil {
		return
	}
	p.observeBoot(runtime.BootProgressEvent{
		Step:   step,
		Total:  runtime.BootProgressTotalSteps,
		Name:   strings.TrimSpace(name),
		Status: strings.TrimSpace(status),
		Detail: strings.TrimSpace(detail),
		At:     time.Now().UTC(),
	})
}

func (p *serveLifecyclePresenter) observeBoot(event runtime.BootProgressEvent) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	event.Name = strings.TrimSpace(event.Name)
	event.Status = strings.TrimSpace(event.Status)
	event.Detail = strings.TrimSpace(event.Detail)
	if event.Total == 0 {
		event.Total = runtime.BootProgressTotalSteps
	}
	if event.Status == "" {
		event.Status = "ok"
	}
	p.bootEvents[event.Step] = event
	if strings.EqualFold(event.Status, "failed") {
		if p.failed {
			return
		}
		p.failed = true
		copy := event
		p.failure = &copy
	}
}

func (p *serveLifecyclePresenter) fail(step int, name string, err error) {
	if err == nil {
		return
	}
	p.failWithDiagnostic(step, name, err, nil)
}

func (p *serveLifecyclePresenter) failWithDiagnostic(step int, name string, err error, render func(io.Writer) bool) {
	if p == nil || err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed {
		return
	}
	p.failed = true
	event := runtime.BootProgressEvent{
		Step:   step,
		Total:  runtime.BootProgressTotalSteps,
		Name:   strings.TrimSpace(name),
		Status: "FAILED",
		Detail: strings.TrimSpace(err.Error()),
		At:     time.Now().UTC(),
	}
	p.bootEvents[step] = event
	copy := event
	p.failure = &copy
	if render != nil {
		var rendered bytes.Buffer
		if render(&rendered) {
			p.failureDiagnostic = rendered.String()
		}
	}
}

func (p *serveLifecyclePresenter) writeFailureContextLocked(out io.Writer) {
	if !p.verbose && p.store != nil {
		if p.store.Backend == storebackend.BackendSQLite {
			fmt.Fprintf(out, "  store                      sqlite · %s\n", strings.TrimSpace(p.store.SQLitePath))
		} else {
			fmt.Fprintf(out, "  store                      %s · path not applicable\n", p.store.Backend.String())
		}
	}
	if p.bypassedStorePath != "" {
		fmt.Fprintf(out, "  store mode                 scratch store; retained store %s is not used\n", p.bypassedStorePath)
	}
	for _, detail := range p.workspaceDetailsLocked() {
		if detail == "not required" {
			continue
		}
		fmt.Fprintf(out, "  workspace                  %s\n", detail)
	}
	for _, notice := range p.notices {
		fmt.Fprintf(out, "  recovery action            %s\n", serveLifecycleNoticeDetail(notice))
	}
}

func (p *serveLifecyclePresenter) recordStore(selection storebackend.Selection) {
	if p == nil {
		return
	}
	p.mu.Lock()
	copy := selection
	p.store = &copy
	p.mu.Unlock()

	detail := "backend=" + selection.Backend.String()
	if selection.Backend == storebackend.BackendSQLite {
		detail += " path=" + strings.TrimSpace(selection.SQLitePath)
	} else {
		detail += " path=not_applicable"
	}
	p.boot(3, "db_connection", "ok", detail)
}

func (p *serveLifecyclePresenter) recordStandby(line string, err error) {
	if err != nil || !strings.HasPrefix(line, "waiting:") {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintln(p.out, line)
}

func (p *serveLifecyclePresenter) recordStartupContext(req runtimeCompositionRequest) {
	quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'" }
	command := "swarm --swarm-dir " + quote(req.SwarmDir.Path)
	config := ""
	if req.Config.Path != "" {
		config = " --config " + quote(req.Config.Path)
	}
	doctor := command + " doctor" + config
	if req.Options.Backend != "" {
		doctor += " --backend " + quote(req.Options.Backend)
	}
	next := []string{"Check configuration (not an automatic repair): cd " + quote(req.Repo) + " && " + doctor}
	directory := req.Repo
	projectDefault := req.StoreSelection.Backend == storebackend.BackendSQLite && req.StoreSelection.SQLitePathSource == storebackend.SourceProjectDefault && req.LocalState.Project.CanonicalProjectRoot != ""
	if projectDefault {
		directory = req.LocalState.Project.CanonicalProjectRoot
	}
	if req.StoreSelection.Backend != storebackend.BackendSQLite || req.StoreSelection.SQLitePathSource == storebackend.SourceRuntimeConfig || projectDefault {
		next = append(next, "Inspect the selected store: cd "+quote(directory)+" && "+command+" store status --store "+quote(req.StoreSelection.Backend.String())+config)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recoveryNext = next
	if req.Options.Dev && !req.Options.LocalRun && req.StoreSelection.SQLitePathSource == storebackend.SourceProjectScratch {
		p.bypassedStorePath = req.LocalState.StoreSelection.SQLitePath
	}
}

func (p *serveLifecyclePresenter) recordWorkspace(contextLabel string, decision cliapp.WorkspaceBackendSelection) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.workspaces = append(p.workspaces, serveLifecycleWorkspaceFact{
		Context:  strings.TrimSpace(contextLabel),
		Decision: decision,
	})
	if decision.UnsafeHost {
		p.operatorWarnings = append(p.operatorWarnings, "host workspace lets agents execute on this machine")
	}
}

func (p *serveLifecyclePresenter) recordDefaultAPITokenWarning() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.operatorWarnings = append(p.operatorWarnings, "using the built-in development API token on loopback; configure serve.api_token_file before exposing the listener")
}

func (p *serveLifecyclePresenter) recordWhatsAppAccountMismatch() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.operatorWarnings = append(p.operatorWarnings, whatsAppAccountMismatchWarning)
}

func (p *serveLifecyclePresenter) recordPublicIngressDisabledHint() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.operatorWarnings = append(p.operatorWarnings, "declared ingress is local only; use --dev --expose or --public-webhook-base-url <https-origin> --public-webhook-listen <loopback:port>")
	p.mu.Unlock()
}

func (p *serveLifecyclePresenter) recordNoConnectedChannels(httpRegistrations int, accounts []channelonboarding.AccountStatus) {
	if p == nil || httpRegistrations > 0 {
		return
	}
	for _, account := range accounts {
		if account.Linked && account.State == "live" {
			return
		}
	}
	p.mu.Lock()
	p.operatorWarnings = append(p.operatorWarnings, "No channels connected yet. Run: swarm channel connect telegram")
	p.mu.Unlock()
}

func (p *serveLifecyclePresenter) recordIneligibleIngress(bindings []runtime.StandingIngressIneligibility) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, binding := range bindings {
		if binding.BlockReason == runtimerunlifecycle.StandingBindingSessionRequired {
			if binding.Provider == "whatsapp" {
				p.operatorWarnings = append(p.operatorWarnings, "Not linked: run swarm channel connect whatsapp")
				continue
			}
			p.operatorWarnings = append(p.operatorWarnings, fmt.Sprintf(
				"DORMANT ingress %s/%s (%s): session admission required; no business target, route or standing retention. Run swarm channel connect %s and complete pairing and the authenticated operator ceremony, or resume the exact pending operation.",
				binding.FlowPath, binding.Provider, binding.SourcePath, binding.Provider))
			continue
		}
		if binding.BlockReason == runtimerunlifecycle.StandingBindingRecoveryRequired {
			missing := ""
			if len(binding.MissingCredentials) > 0 {
				missing = " Missing keys: " + strings.Join(binding.MissingCredentials, ", ") + "."
			}
			p.operatorWarnings = append(p.operatorWarnings, fmt.Sprintf(
				"RECOVERY REQUIRED ingress %s/%s (%s): retained channel authority is not executable; no affected route or provider effects. Run %s with fresh credentials and complete the required ceremony.%s",
				binding.FlowPath, binding.Provider, binding.SourcePath, binding.RecoveryCommand, missing))
			continue
		}
		commands := make([]string, 0, len(binding.MissingCredentials))
		for _, key := range binding.MissingCredentials {
			commands = append(commands, fmt.Sprintf("swarm secrets set %q", key))
		}
		p.operatorWarnings = append(p.operatorWarnings, fmt.Sprintf(
			"DORMANT ingress %s/%s (%s): missing credential keys %s in the file tier; environment/tool inventory does not satisfy provider/channel admission; no ingress route or retention. Run %s then restart, or use the declared channel connect flow.",
			binding.FlowPath, binding.Provider, binding.SourcePath, strings.Join(binding.MissingCredentials, ", "), strings.Join(commands, "; ")))
	}
}

func (p *serveLifecyclePresenter) recordOperatorChannelProofReuse(binding operatorchannel.Binding) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.operatorWarnings = append(p.operatorWarnings, fmt.Sprintf(
		"operator channel %s restored from machine-local verified proof for %s (%s)",
		binding.Interface.ChannelPackID,
		operatorchannel.ClaimantPresentation(binding.AccountPresentation, binding.ExternalAccountRef),
		binding.ConversationScope,
	))
	p.mu.Unlock()
}

func (p *serveLifecyclePresenter) recordClosedUnavailableWork() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.notices = append(p.notices, serveLifecycleNotice{Kind: serveLifecycleNoticeUnavailableClosed})
}

func (p *serveLifecyclePresenter) ownershipLost(result runtimestartupownership.TerminalResult) {
	if p == nil {
		return
	}
	message := "This serve can no longer verify project ownership and is shutting down."
	if result.Cause == runtimestartupownership.TerminalOwnershipSuperseded && strings.TrimSpace(result.SuccessorAuthorityID) != "" {
		message = "This serve lost ownership to a newer serve and is shutting down."
	}
	p.mu.Lock()
	p.ownershipTerminal = message
	p.runtimeFailureName = "project ownership"
	p.runtimeFailureErr = errors.New(message)
	p.mu.Unlock()
}

func (p *serveLifecyclePresenter) recordBootWarnings(report runtimebootverify.Report) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.warnings = append(p.warnings, report.Warnings()...)
}

func (p *serveLifecyclePresenter) readyPresentation(facts serveLifecycleReadyFacts) {
	p.commitReady(facts, nil, nil)
}

func (p *serveLifecyclePresenter) commitReady(facts serveLifecycleReadyFacts, publish func() bool, exposure *runtimepublicingress.Controller) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// A listener can fail after Start but before its fatal callback gets this lock.
	if p.failed || p.ready || exposure.ListenerFailure() != nil {
		return false
	}
	if publish != nil && !publish() {
		return false
	}
	p.ready = true
	if !p.verbose {
		p.writeConciseReadyLocked(facts)
	} else {
		p.writeBootEventsLocked(p.out, runtime.BootProgressTotalSteps)
		p.writeResolvedFactsLocked(facts)
	}
	if facts.PauseReason != "" {
		fmt.Fprintln(p.out, ingress.PauseNotice(facts.PauseReason, facts.RestartRequired))
	}
	p.writeWarningsLocked()
	return true
}

func (p *serveLifecyclePresenter) runtimeFailure(subject string, err error) {
	if p == nil || err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.runtimeFailureErr == nil {
		p.runtimeFailureName = displayServeLifecycleName(subject)
	}
	p.runtimeFailureErr = errors.Join(p.runtimeFailureErr, err)
	if !p.ready && !p.failed {
		p.failed = true
		event := runtime.BootProgressEvent{
			Step:   runtime.BootProgressTotalSteps,
			Total:  runtime.BootProgressTotalSteps,
			Name:   strings.TrimSpace(subject),
			Status: "FAILED",
			At:     time.Now().UTC(),
		}
		p.bootEvents[event.Step] = event
		copy := event
		p.failure = &copy
	}
}

func (p *serveLifecyclePresenter) writeFeedReady() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	waiting := "waiting"
	if p.waiting != nil {
		waiting = p.waiting(waiting)
	}
	_, err := fmt.Fprintln(p.out, "ready — "+waiting+" for events")
	return err
}

func (p *serveLifecyclePresenter) writeStory(rendered []byte) error {
	if p == nil || len(rendered) == 0 {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	written, err := p.out.Write(rendered)
	if err == nil && written != len(rendered) {
		return io.ErrShortWrite
	}
	return err
}

func (p *serveLifecyclePresenter) storyWarning(err error) {
	if p == nil || err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.errOut, "WARNING: author story feed unavailable · %s · inspect with swarm logs --follow\n", strings.TrimSpace(err.Error()))
}

func (p *serveLifecyclePresenter) cleanupFailure(subject string, err error) {
	if p == nil || err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cleanupErr = errors.Join(p.cleanupErr, fmt.Errorf("%s: %w", displayServeLifecycleName(subject), err))
}

func (p *serveLifecyclePresenter) shutdown(err error) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		if p.ready {
			p.shutdownErr = errors.Join(p.shutdownErr, err)
		} else {
			p.cleanupErr = errors.Join(p.cleanupErr, err)
		}
	}
}

func (p *serveLifecyclePresenter) finish() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.terminalWritten {
		return
	}
	p.terminalWritten = true
	if p.continuationCauses != nil {
		return
	}
	p.writeWarningsLocked()

	if p.failed {
		if p.verbose {
			failureStep := runtime.BootProgressTotalSteps
			if p.failure != nil && p.failure.Step > 0 {
				failureStep = p.failure.Step
			}
			p.writeBootEventsLocked(p.errOut, failureStep)
		}
		if p.failureDiagnostic != "" {
			p.writeFailureContextLocked(p.errOut)
			_, _ = io.WriteString(p.errOut, p.failureDiagnostic)
			p.writeCleanupContextLocked()
			return
		}
		name := "startup"
		var primary error
		if p.failure != nil {
			name = p.failure.Name
			if strings.TrimSpace(p.failure.Detail) != "" {
				primary = errors.New(strings.TrimSpace(p.failure.Detail))
			}
		}
		p.writeFailureLocked(p.errOut, name, errors.Join(primary, p.runtimeFailureErr, p.cleanupErr))
		p.writeFailureContextLocked(p.errOut)
		return
	}
	if p.runtimeFailureErr != nil {
		if p.ownershipTerminal != "" {
			fmt.Fprintln(p.errOut, p.ownershipTerminal)
			return
		}
		detail := serveLifecycleErrorDetail(errors.Join(p.runtimeFailureErr, p.shutdownErr, p.cleanupErr))
		fmt.Fprintf(p.errOut, "ERROR: runtime failed · %s", p.runtimeFailureName)
		if detail != "" {
			fmt.Fprintf(p.errOut, " · %s", detail)
		}
		fmt.Fprintln(p.errOut)
		return
	}
	if p.ready {
		if err := errors.Join(p.shutdownErr, p.cleanupErr); err != nil {
			fmt.Fprintf(p.errOut, "ERROR: shutdown · failed · %s\n", serveLifecycleErrorDetail(err))
			return
		}
		fmt.Fprintln(p.out, "shutdown · complete")
		return
	}
	if p.cleanupErr != nil {
		fmt.Fprintf(p.errOut, "ERROR: serve failed · cleanup · %s\n", serveLifecycleErrorDetail(p.cleanupErr))
	}
}

func (p *serveLifecyclePresenter) writeBootEventsLocked(out io.Writer, throughStep int) {
	if p.bootWritten {
		return
	}
	p.bootWritten = true
	for step := 1; step <= throughStep && step <= runtime.BootProgressTotalSteps; step++ {
		event, ok := p.bootEvents[step]
		if !ok {
			continue
		}
		event.Step = step
		if canonical := runtime.CanonicalBootProgressName(step); canonical != "" {
			event.Name = canonical
		}
		p.writeBootEventLocked(out, event)
	}
}

func (p *serveLifecyclePresenter) writeBootEventLocked(out io.Writer, event runtime.BootProgressEvent) {
	detail := strings.TrimSpace(event.Detail)
	if detail != "" {
		detail = "  (" + detail + ")"
	}
	fmt.Fprintf(out, "[%d/%d] %-34s %s%s\n", event.Step, runtime.BootProgressTotalSteps, event.Name, event.Status, detail)
}

func (p *serveLifecyclePresenter) writeFailureLocked(out io.Writer, name string, err error) {
	if name == "startup_recovery" {
		fmt.Fprintf(out, "ERROR: startup recovery refused · step %d (%s)", p.failure.Step, displayServeLifecycleName(name))
	} else {
		fmt.Fprintf(out, "ERROR: serve failed · %s", displayServeLifecycleName(name))
	}
	if detail := serveLifecycleErrorDetail(err); detail != "" {
		fmt.Fprintf(out, " · %s", detail)
	}
	fmt.Fprintln(out)
	if name == "startup_recovery" {
		for _, next := range p.recoveryNext {
			fmt.Fprintf(out, "  %s\n", next)
		}
	}
}

func (p *serveLifecyclePresenter) writeCleanupContextLocked() {
	if detail := serveLifecycleErrorDetail(errors.Join(p.runtimeFailureErr, p.cleanupErr)); detail != "" {
		fmt.Fprintf(p.errOut, "  cleanup                    %s\n", detail)
	}
}

func (p *serveLifecyclePresenter) writeConciseReadyLocked(facts serveLifecycleReadyFacts) {
	command := "swarm serve"
	if p.dev {
		command += " --dev"
	}
	project := strings.TrimSpace(facts.ProjectName)
	if project == "" {
		project = "runtime"
	}
	fmt.Fprintf(p.out, "%s · %s\n\n", command, project)
	bundleLabel := "bundle"
	if facts.BundleCount > 1 {
		bundleLabel = fmt.Sprintf("%d bundles", facts.BundleCount)
	}
	fmt.Fprintf(p.out, "  config · %-16s ready · %d %s · %d %s · %d %s\n",
		bundleLabel,
		facts.FlowCount, serveCountLabel(facts.FlowCount, "flow"),
		facts.AgentCount, serveCountLabel(facts.AgentCount, "agent"),
		facts.ToolCount, serveCountLabel(facts.ToolCount, "tool"),
	)
	p.writeResolvedFactsLocked(facts)
	fmt.Fprintf(p.out, "\n  ready in %s\n", facts.ReadyAfter.Round(time.Millisecond))
	if len(facts.Standing) > 0 {
		fmt.Fprintln(p.out)
	}
	p.writeStandingIngressLocked(facts.Standing, facts.Accounts)
	fmt.Fprintln(p.out)
}

func (p *serveLifecyclePresenter) writeResolvedFactsLocked(facts serveLifecycleReadyFacts) {
	for _, line := range cliapp.CredentialSourceLines(p.credentialSources) {
		fmt.Fprintln(p.out, line)
	}
	if p.store != nil {
		state := "retained"
		if p.dev {
			state = "scratch; replaced by --dev"
			if p.bypassedStorePath != "" {
				state = "scratch store; retained store " + p.bypassedStorePath + " is not used"
			}
		}
		if p.store.Backend == storebackend.BackendSQLite {
			p.writeResolvedFactLocked("store", "sqlite · "+strings.TrimSpace(p.store.SQLitePath)+" · "+state)
		} else {
			p.writeResolvedFactLocked("store", p.store.Backend.String()+" · path not applicable · "+state)
		}
	}
	for _, detail := range p.workspaceDetailsLocked() {
		p.writeResolvedFactLocked("workspace", detail)
	}
	status, detail := p.recoveryDetailLocked()
	recovery := status
	if detail != "" {
		recovery += " · " + detail
	}
	p.writeResolvedFactLocked("recovery", recovery)
	for index, fact := range facts.Packs {
		label := "packs"
		if len(facts.Packs) > 1 {
			label = fmt.Sprintf("packs %d", index+1)
		}
		detail := fmt.Sprintf("%s · %d packs", fact.BaseMode, fact.PackCount)
		if fact.BaseMode == packartifact.SelectionDevelopmentOverride {
			detail = fmt.Sprintf("development override active: %d packs (replacing the embedded inventory)", fact.PackCount)
		}
		if p.verbose {
			detail += fmt.Sprintf(" · base %s · effective %s", fact.BaseDigest, fact.EffectiveDigest)
			if fact.BaseMode == packartifact.SelectionDevelopmentOverride {
				detail += " · directories " + strings.Join(fact.BaseDirectories, ", ")
			}
		}
		if len(fact.ProjectPacks) > 0 {
			detail += " · project " + strings.Join(fact.ProjectPacks, ",")
		}
		if hash := strings.TrimSpace(fact.BundleHash); p.verbose && hash != "" && len(facts.Packs) > 1 {
			detail += " · bundle " + hash
		}
		p.writeResolvedFactLocked(label, detail)
	}
	p.writeResolvedFactLocked("listeners", "api "+strings.TrimSpace(facts.APIListener)+" · mcp "+strings.TrimSpace(facts.MCPListener))
	p.writeResolvedFactLocked("operator notices", fmt.Sprintf("⚠ %d unread", facts.UnreadInformationalNotices))
	for _, notice := range p.notices {
		p.writeResolvedFactLocked("recovery action", serveLifecycleNoticeDetail(notice))
	}
	if p.verbose {
		p.writeStandingIngressLocked(facts.Standing, facts.Accounts)
	}
}

func (p *serveLifecyclePresenter) writeResolvedFactLocked(label, value string) {
	left := lipgloss.NewStyle().Width(28).Render("  " + strings.TrimSpace(label))
	fmt.Fprintf(p.out, "%s %s\n", left, strings.TrimSpace(value))
}

func (p *serveLifecyclePresenter) workspaceDetailsLocked() []string {
	contextsByDetail := map[string][]string{}
	for _, fact := range p.workspaces {
		detail := serveLifecycleWorkspaceDetail(fact.Decision)
		contextsByDetail[detail] = append(contextsByDetail[detail], fact.Context)
	}
	if len(contextsByDetail) == 0 {
		return []string{"not required"}
	}
	details := make([]string, 0, len(contextsByDetail))
	for detail, contexts := range contextsByDetail {
		if len(contextsByDetail) > 1 {
			labels := serveUniqueSortedStrings(contexts)
			if len(labels) > 0 {
				detail = strings.Join(labels, ", ") + " · " + detail
			}
		}
		details = append(details, detail)
	}
	sort.Strings(details)
	return details
}

func (p *serveLifecyclePresenter) recoveryDetailLocked() (string, string) {
	event, ok := p.bootEvents[7]
	if !ok {
		return "clean start", ""
	}
	switch strings.TrimSpace(event.Detail) {
	case "recovery_disabled_no_persisted_work", "recovery_enabled_no_persisted_work", "no_active_run":
		return "clean start", ""
	case "recovery_enabled_with_persisted_work":
		return "persisted work recovery enabled", ""
	case "recovery_disabled_with_manager_snapshot_work":
		return "started without manager replay", ""
	}
	switch strings.ToLower(strings.TrimSpace(event.Status)) {
	case "clean_start":
		return "clean start", ""
	case "degraded":
		return "completed with warnings", ""
	case "skipped":
		return "not required", ""
	default:
		return "complete", ""
	}
}

func (p *serveLifecyclePresenter) writeStandingIngressLocked(facts []serveLifecycleIngressFact, accounts []channelonboarding.AccountStatus) {
	if len(facts) == 0 {
		fmt.Fprintln(p.out, "  standing ingress           none configured")
	}
	sorted := append([]serveLifecycleIngressFact(nil), facts...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Provider != sorted[j].Provider {
			return sorted[i].Provider < sorted[j].Provider
		}
		if sorted[i].URL != sorted[j].URL {
			return sorted[i].URL < sorted[j].URL
		}
		return sorted[i].BundleHash < sorted[j].BundleHash
	})
	for _, fact := range sorted {
		label := " webhook"
		if sessionIngressFact(fact) {
			label = " session"
		}
		fmt.Fprintf(p.out, "  %-27s %s\n", strings.TrimSpace(fact.Provider)+label, strings.TrimSpace(fact.URL))
		if !serveSessionAdmissionObserved(fact, accounts) {
			fmt.Fprintf(p.out, "  %-27s %s\n", "capability", packs.RenderEffectiveTriggerReadiness(fact.Subject))
		}
	}
	for _, account := range accounts {
		provider := account.Provider
		switch provider {
		case "whatsapp":
			provider = "WhatsApp"
		case "telegram":
			provider = "Telegram"
		}
		label := provider + " " + account.Account
		if len(account.Holders) == 1 {
			label += " (" + account.Holders[0].Flow + ")"
		}
		state := account.State
		if state == "live" {
			state = "connected"
		}
		if account.Health == "error" {
			state = "error: " + account.Cause
			if account.Reason == "competing_holders" {
				state += " · " + account.Reason
			}
		} else if account.Reason != "" {
			state += ": " + account.Reason
		}
		fmt.Fprintf(p.out, "  %s: %s\n", label, state)
	}
}

func serveSessionAdmissionObserved(fact serveLifecycleIngressFact, accounts []channelonboarding.AccountStatus) bool {
	if !sessionIngressFact(fact) || fact.Subject.Status != packs.StatusNotReady ||
		fact.Subject.TriggerAdmission.BindingBlockReason != "" && fact.Subject.TriggerAdmission.BindingBlockReason != string(runtimerunlifecycle.StandingBindingSessionRequired) {
		return false
	}
	if _, err := packs.NormalizeSubjects([]packs.Subject{fact.Subject}); err != nil {
		return false
	}
	for _, account := range accounts {
		if account.Provider != fact.Provider || !account.Linked || account.State != "live" || account.Reason != "" || len(account.Holders) != 1 {
			continue
		}
		holder := account.Holders[0]
		if holder.BundleHash == fact.BundleHash && holder.Flow == fact.Subject.TriggerAdmission.FlowPath {
			return true
		}
	}
	return false
}

func (p *serveLifecyclePresenter) writeWarningsLocked() {
	if p.warningsWritten {
		return
	}
	p.warningsWritten = true
	for _, warning := range serveUniqueSortedStrings(p.operatorWarnings) {
		fmt.Fprintf(p.errOut, "WARNING: %s\n", warning)
	}
	for _, finding := range p.warnings {
		fmt.Fprintln(p.errOut, runtimebootverify.FormatTypedDiagnosticFinding(runtimebootverify.TypedDiagnosticFinding{
			CheckID:     strings.TrimSpace(finding.CheckID),
			Severity:    strings.TrimSpace(finding.Severity),
			Location:    strings.TrimSpace(finding.Location),
			Message:     strings.TrimSpace(finding.Message),
			Remediation: strings.TrimSpace(finding.Remediation),
			Evidence:    append([]string(nil), finding.Evidence...),
		}, false))
	}
}

func serveLifecycleWorkspaceDetail(decision cliapp.WorkspaceBackendSelection) string {
	if decision.NoWorkspace || strings.TrimSpace(decision.Backend) == cliapp.WorkspaceBackendNone {
		return "not required"
	}
	backend := strings.TrimSpace(decision.Backend)
	if backend == "" {
		backend = "unknown"
	}
	agents := make([]string, 0, len(decision.Reasons))
	for _, reason := range decision.Reasons {
		if agent := strings.TrimSpace(reason.AgentID); agent != "" {
			agents = append(agents, agent)
		}
	}
	agents = serveUniqueSortedStrings(agents)
	subject := "agent work"
	verb := "runs"
	if len(agents) == 1 {
		subject = fmt.Sprintf("agent %q", agents[0])
	} else if len(agents) > 1 {
		subject = fmt.Sprintf("%d agents", len(agents))
		verb = "run"
	}
	switch backend {
	case "docker":
		container := "a container"
		if len(agents) > 1 {
			container = "containers"
		}
		return fmt.Sprintf("docker · %s %s in %s", subject, verb, container)
	case "host":
		return fmt.Sprintf("host · %s %s on this machine", subject, verb)
	default:
		return backend
	}
}

func serveLifecycleNoticeDetail(notice serveLifecycleNotice) string {
	switch notice.Kind {
	case serveLifecycleNoticeUnavailableClosed:
		return "unfinished work could not be resumed and was closed"
	default:
		return "completed"
	}
}

func serveLifecycleErrorDetail(err error) string {
	if err == nil {
		return ""
	}
	lines := strings.Split(strings.TrimSpace(err.Error()), "\n")
	parts := make([]string, 0, len(lines))
	for _, line := range lines {
		if line = strings.TrimSpace(line); line != "" {
			parts = append(parts, line)
		}
	}
	return strings.Join(parts, "; ")
}

func displayServeLifecycleName(value string) string {
	value = strings.TrimSpace(value)
	value = strings.ReplaceAll(value, "_", " ")
	if value == "" {
		return "startup"
	}
	return value
}

func serveCountLabel(count int, singular string) string {
	if count == 1 {
		return singular
	}
	return singular + "s"
}

func serveUniqueSortedStrings(values []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
