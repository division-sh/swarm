package cliapp

import (
	"context"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/runtime/authoringview"
	runtimebootverify "github.com/division-sh/swarm/internal/runtime/bootverify"
	"github.com/division-sh/swarm/internal/runtime/routingtopology"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/spf13/cobra"
)

type describeCommandOptions struct {
	sourceRoot string
	configPath string
	graph      bool
	output     cliOutputOptions
	logging    cliLoggingOptions
}

type describeCommandOutput struct {
	authoringview.View
	ValidationScope string                         `json:"validation_scope"`
	LiveReadiness   string                         `json:"live_readiness"`
	Providers       []packartifact.PackageProvider `json:"providers,omitempty"`
}

type describeRoutesCommandOptions struct {
	sourceRoot string
	configPath string
	output     cliOutputOptions
	logging    cliLoggingOptions
}

func defaultDescribeCommandOptions() describeCommandOptions {
	return describeCommandOptions{
		logging: defaultCLILoggingOptions(),
	}
}

func newDescribeCommand(ctx context.Context, root InvocationRoot, rootOpts rootCommandOptions) *cobra.Command {
	opts := defaultDescribeCommandOptions()
	cmd := &cobra.Command{
		Use:   "describe [directory]",
		Short: "Render the expanded authoring view for an admitted Swarm source tree.",
		Args:  argcount.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := opts.logging.validate(); err != nil {
				return returnCLIValidationError(cmd.ErrOrStderr(), err)
			}
			if err := opts.output.validate(); err != nil {
				return returnCLIValidationError(cmd.ErrOrStderr(), err)
			}
			if len(args) == 1 {
				opts.sourceRoot = args[0]
			}
			if rootOpts.rootFlags != nil && rootOpts.rootFlags.configPathSet {
				opts.configPath = rootOpts.rootFlags.configPath
			}
			code := runDescribeCommandWithOutput(ctx, root.Path(), opts, cmd.OutOrStdout(), cmd.ErrOrStderr())
			if code != 0 {
				return commandExitError{code: code}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&opts.graph, "graph", opts.graph, "Render the per-flow lifecycle stage graph")
	bindCLIOutputFlags(cmd, &opts.output)
	bindCLILoggingFlags(cmd, &opts.logging)
	cmd.AddCommand(newDescribeRoutesCommand(ctx, root, rootOpts), newDescribePackCommand(ctx, root, rootOpts))
	return cmd
}

func newDescribeRoutesCommand(ctx context.Context, root InvocationRoot, rootOpts rootCommandOptions) *cobra.Command {
	opts := describeRoutesCommandOptions{logging: defaultCLILoggingOptions()}
	cmd := &cobra.Command{
		Use:   "routes [directory]",
		Short: "Render the frozen authored routing topology.",
		Args:  argcount.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 {
				opts.sourceRoot = args[0]
			}
			if rootOpts.rootFlags != nil && rootOpts.rootFlags.configPathSet {
				opts.configPath = rootOpts.rootFlags.configPath
			}
			code := runDescribeRoutesCommandWithOutput(ctx, root.Path(), opts, cmd.OutOrStdout(), cmd.ErrOrStderr())
			if code != 0 {
				return commandExitError{code: code}
			}
			return nil
		},
	}
	bindCLIOutputFlags(cmd, &opts.output)
	bindCLILoggingFlags(cmd, &opts.logging)
	return cmd
}

func runDescribeRoutesCommandWithOutput(ctx context.Context, repo string, opts describeRoutesCommandOptions, out, errOut io.Writer) int {
	if err := opts.logging.validate(); err != nil {
		writeDescribeRoutesError(errOut, "describe routes failed: %v\n", err)
		return 2
	}
	if err := opts.output.validate(); err != nil {
		writeDescribeRoutesError(errOut, "describe routes failed: %v\n", err)
		return 2
	}
	configResult, err := LoadRuntimeConfigWithOptions(RuntimeConfigLoadOptions{RepoRoot: repo, ExplicitPath: opts.configPath})
	if err != nil {
		writeCLIAPIError(errOut, err)
		return CLIExitValidation
	}
	_, bundle, _, err := loadCLIWorkflowModuleWithRuntimeConfig(repo, CLISourcePathOptions{
		SourceRoot: opts.sourceRoot, ConfigPath: opts.configPath,
	}, configResult)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return CLIExitValidation
	}
	source, validationOpts, err := admitStructuralSource(configResult, bundle)
	if err != nil {
		writeDescribeRoutesError(errOut, "describe routes failed: %v\n", err)
		return CLIExitValidation
	}
	// Describe renders invalid sources too; the structural owner records every
	// validation failure in BootReport rather than leaving an error-only result.
	result, _ := verifyBundleResultWithOptions(ctx, source, validationOpts)
	effectiveBundle, _ := semanticview.Bundle(source)
	topology := authoringview.BuildRoutingTopologyWithReport(source, effectiveBundle, &result.BootReport)
	if err := renderCLIOutput(out, errOut, opts.output, topology, func(w io.Writer) {
		writeRoutingTopologyText(w, topology)
	}, func() ([]string, error) {
		values := make([]string, 0, len(topology.RootInputSources)+len(topology.Edges)+len(topology.Issues))
		for _, source := range topology.RootInputSources {
			values = append(values, source.ID)
		}
		for _, edge := range topology.Edges {
			values = append(values, edge.ID)
		}
		for _, issue := range topology.Issues {
			values = append(values, issue.ID)
		}
		return values, nil
	}); err != nil {
		return 2
	}
	return 0
}

func writeDescribeConstructors(out io.Writer, constructors []authoringview.FlowConstructorView, indent string) {
	for _, constructor := range constructors {
		if constructor.NoArguments {
			fmt.Fprintf(out, "%sconstructor: (no arguments)\n", indent)
		} else {
			fmt.Fprintf(out, "%sconstructor: %s key=%s supplied=[%s]\n", indent, constructor.Input, constructor.KeyField, strings.Join(constructor.SuppliedFields, ", "))
		}
	}
}

func writeDescribeRoutesError(out io.Writer, format string, args ...any) {
	if out != nil {
		fmt.Fprintf(out, format, args...)
	}
}

func runDescribeCommandWithOutput(ctx context.Context, repo string, opts describeCommandOptions, out, errOut io.Writer) int {
	if err := opts.logging.validate(); err != nil {
		if errOut != nil {
			fmt.Fprintf(errOut, "describe failed: %v\n", err)
		}
		return 2
	}
	if err := opts.output.validate(); err != nil {
		if errOut != nil {
			fmt.Fprintf(errOut, "describe failed: %v\n", err)
		}
		return 2
	}
	configResult, err := LoadRuntimeConfigWithOptions(RuntimeConfigLoadOptions{RepoRoot: repo, ExplicitPath: opts.configPath})
	if err != nil {
		writeCLIAPIError(errOut, err)
		return CLIExitValidation
	}
	_, bundle, _, err := loadCLIWorkflowModuleWithRuntimeConfig(repo, CLISourcePathOptions{
		SourceRoot: opts.sourceRoot,
		ConfigPath: opts.configPath,
	}, configResult)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return CLIExitValidation
	}
	source, validationOpts, err := admitStructuralSource(configResult, bundle)
	if err != nil {
		if errOut != nil {
			fmt.Fprintf(errOut, "describe failed: admit source: %v\n", err)
		}
		return 1
	}
	result, _ := verifyBundleResultWithOptions(ctx, source, validationOpts)
	view, err := authoringview.Build(ctx, source, authoringview.BuildOptions{BootReport: &result.BootReport, IncludeStageGraph: opts.graph})
	if err != nil {
		if errOut != nil {
			fmt.Fprintf(errOut, "describe failed: %v\n", err)
		}
		return 1
	}
	output := describeCommandOutput{
		View:            view,
		ValidationScope: "structural",
		LiveReadiness:   "not_evaluated",
		Providers:       describeProjectProviders(bundle.SourceArtifact),
	}
	if err := renderCLIOutput(out, errOut, opts.output, output, func(w io.Writer) {
		writeDescribeText(w, view)
		if len(output.Providers) != 0 {
			fmt.Fprintln(w, "providers:")
			for _, provider := range output.Providers {
				fmt.Fprintf(w, "  - %s %s at %s\n", provider.Name, provider.Version, provider.Path)
			}
		}
	}, func() ([]string, error) {
		return describeQuietValues(view), nil
	}); err != nil {
		return 2
	}
	return 0
}

func describeProjectProviders(artifact *sourceartifact.AdmittedSourceArtifact) []packartifact.PackageProvider {
	var providers []packartifact.PackageProvider
	for _, directory := range artifact.ProviderDirectories() {
		providers = append(providers, packartifact.PackageProvider{
			Name: path.Base(directory.Path()), Path: directory.Path(), Version: directory.Manifest().Version,
		})
	}
	return providers
}

func writeDescribeText(out io.Writer, view authoringview.View) {
	if out == nil {
		return
	}
	fmt.Fprintf(out, "describe: source=%s\n", humanSourceIdentity(view.SourceHash, view.SourceLabel))
	fmt.Fprintf(out, "source authority: %s\n", view.SourceAuthority)
	fmt.Fprintln(out, "validation: structural; live readiness: not evaluated")
	writeDescribeEvents(out, view.Root.Events, "")
	writeDescribeDataWrites(out, view.Root.DataWrites, "")
	if view.Root.PrimaryEntity != nil {
		fmt.Fprintf(out, "root primary entity: %s\n", view.Root.PrimaryEntity.Type)
		writeDescribeEmbeddedSources(out, view.Root.PrimaryEntity.EmbeddedSources, "  ")
	}
	writeDescribeConstructors(out, view.Root.Constructors, "root ")
	if len(view.Flows) > 0 {
		fmt.Fprintln(out, "flows:")
		for _, flow := range view.Flows {
			label := strings.TrimSpace(flow.ID)
			if flow.Mode != "" {
				label += " (" + flow.Mode + ")"
			}
			fmt.Fprintf(out, "  - %s\n", label)
			writeDescribeFlowDetails(out, flow)
		}
	}
	writeRoutingTopologyText(out, view.RoutingTopology)
	writeDescribeClockSchedules(out, view.ClockSchedules)
	writeDescribeStageGraphs(out, view.StageGraphs)
	writeDescribeDiagnostics(out, view.Diagnostics)
}

func writeDescribeClockSchedules(out io.Writer, schedules []semanticview.ClockSchedule) {
	if len(schedules) == 0 {
		return
	}
	fmt.Fprintln(out, "schedules (declared; arms on deployment):")
	for _, schedule := range schedules {
		cadence := "every=" + schedule.Declaration.Every
		if schedule.Declaration.Cron != "" {
			cadence = "cron=" + schedule.Declaration.Cron + " UTC"
		}
		fmt.Fprintf(out, "  - %s:%s %s emit=%s\n", schedule.FlowID, schedule.Name, cadence, schedule.Declaration.Emit)
	}
}

func writeDescribeFlowDetails(out io.Writer, flow authoringview.FlowView) {
	writeDescribeEvents(out, flow.Events, "    ")
	writeDescribeDataWrites(out, flow.DataWrites, "    ")
	writeDescribeIngress(out, flow.Ingress)
	if flow.PrimaryEntity != nil {
		fmt.Fprintf(out, "    primary entity: %s\n", flow.PrimaryEntity.Type)
		writeDescribeEmbeddedSources(out, flow.PrimaryEntity.EmbeddedSources, "      ")
	}
	if flow.TemplateInstance != nil {
		fmt.Fprintf(out, "    instance: field=%s identity=%s\n", flow.TemplateInstance.Field, flow.TemplateInstance.Identity)
	}
	writeDescribeConstructors(out, flow.Constructors, "    ")
	if flow.SingletonCoordinator != nil {
		fmt.Fprintf(out, "    singleton coordinator: primary_entity=%s contained_fields=%d\n", flow.SingletonCoordinator.PrimaryEntity, len(flow.SingletonCoordinator.ContainedState))
	}
	if len(flow.ContainedOperations) > 0 {
		fmt.Fprintf(out, "    contained operations: %d\n", len(flow.ContainedOperations))
	}
}

func writeDescribeDataWrites(out io.Writer, writes []authoringview.DataWriteView, indent string) {
	if len(writes) == 0 {
		return
	}
	fmt.Fprintf(out, "%sdata writes:\n", indent)
	for _, write := range writes {
		fmt.Fprintf(out, "%s  - node=%s event=%s scope=%s target=%s", indent, write.NodeID, write.Event, write.Scope, write.Target)
		if write.SourceEvent != "" {
			fmt.Fprintf(out, " source_event=%s", write.SourceEvent)
		}
		if write.Operation != "" {
			fmt.Fprintf(out, " op=%s", write.Operation)
		}
		if write.Value != nil {
			fmt.Fprintf(out, " value=%s", describeWriteExpression(write.Value))
		}
		if write.Key != nil {
			fmt.Fprintf(out, " key=%s", describeWriteExpression(write.Key))
		}
		if write.Index != nil {
			fmt.Fprintf(out, " index=%s", describeWriteExpression(write.Index))
		}
		fmt.Fprintln(out)
	}
}

func describeWriteExpression(value *authoringview.WriteExpressionView) string {
	switch value.Kind {
	case "literal":
		return fmt.Sprintf("literal(%#v)", value.Literal)
	case "ref":
		return fmt.Sprintf("ref(%q)", value.Ref)
	case "cel":
		return fmt.Sprintf("cel(%q)", value.CEL)
	default:
		return string(value.Kind)
	}
}

func writeDescribeIngress(out io.Writer, ingress *authoringview.StandingIngressView) {
	if ingress != nil {
		fmt.Fprintf(out, "    ingress: alias=%s\n", ingress.Alias)
		for _, provider := range ingress.Providers {
			fmt.Fprintf(out, "      - provider=%s admission=%s", provider.Provider, provider.AdmissionKind)
			if provider.PackID != "" {
				fmt.Fprintf(out, " pack_id=%s", provider.PackID)
			}
			if provider.RequestAuthentication != "" {
				fmt.Fprintf(out, " authentication=%s", provider.RequestAuthentication)
			}
			if provider.Event != "" {
				fmt.Fprintf(out, " event=%s", provider.Event)
			}
			if provider.SigningSecret != "" {
				fmt.Fprintf(out, " signing_secret=%s", provider.SigningSecret)
			}
			fmt.Fprintln(out)
		}
	}
}

func writeDescribeStageNodes(out io.Writer, nodes []authoringview.StageGraphNodeView) {
	if len(nodes) > 0 {
		fmt.Fprintln(out, "    nodes:")
		for _, node := range nodes {
			markers := make([]string, 0, 2)
			if node.Initial {
				markers = append(markers, "initial")
			}
			if node.Final {
				markers = append(markers, "final")
			}
			suffix := ""
			if len(markers) > 0 {
				suffix = " [" + strings.Join(markers, ",") + "]"
			}
			if strings.TrimSpace(node.Description) != "" {
				suffix += " - " + strings.TrimSpace(node.Description)
			}
			fmt.Fprintf(out, "      - %s%s\n", node.ID, suffix)
		}
	}
}

func writeDescribeStageEdges(out io.Writer, edges []authoringview.StageGraphEdgeView) {
	if len(edges) > 0 {
		fmt.Fprintln(out, "    edges:")
		for _, edge := range edges {
			from := strings.Join(edge.From, ",")
			if from == "" {
				from = "<none>"
			}
			detail := strings.TrimSpace(edge.Source)
			if strings.TrimSpace(edge.NodeID) != "" {
				detail += " " + strings.TrimSpace(edge.NodeID)
			}
			if strings.TrimSpace(edge.EventType) != "" {
				detail += " on " + strings.TrimSpace(edge.EventType)
			}
			if strings.TrimSpace(edge.After) != "" {
				detail += " after " + strings.TrimSpace(edge.After)
			}
			if strings.TrimSpace(edge.TimerID) != "" {
				detail += " timer " + strings.TrimSpace(edge.TimerID)
			}
			if strings.TrimSpace(edge.LoopID) != "" {
				detail += " loop " + edge.LoopID + " " + edge.LoopOperation
				if edge.MaxAttempts != "" {
					detail += " max_attempts=" + edge.MaxAttempts
				}
				if edge.LoopEscape {
					detail += " escape"
				}
			}
			if strings.TrimSpace(edge.DecisionID) != "" {
				detail += " decision " + edge.DecisionID + " verdict " + edge.Verdict
			}
			fmt.Fprintf(out, "      - %s -> %s (%s)\n", from, edge.To, strings.TrimSpace(detail))
		}
	}
}

func writeDescribeStageTimers(out io.Writer, timers []authoringview.StageGraphTimerView) {
	if len(timers) > 0 {
		fmt.Fprintln(out, "    timers:")
		for _, timer := range timers {
			parts := []string{
				strings.TrimSpace(timer.Stage),
				"after " + strings.TrimSpace(timer.After),
			}
			if strings.TrimSpace(timer.Emit) != "" {
				parts = append(parts, "emit "+strings.TrimSpace(timer.Emit))
			}
			if strings.TrimSpace(timer.AdvancesTo) != "" {
				parts = append(parts, "advances_to "+strings.TrimSpace(timer.AdvancesTo))
			}
			if strings.TrimSpace(timer.TimerID) != "" {
				parts = append(parts, "(timer "+strings.TrimSpace(timer.TimerID)+")")
			}
			fmt.Fprintf(out, "      - %s\n", strings.Join(parts, " "))
		}
	}
}

func writeDescribeStageJoins(out io.Writer, joins []authoringview.StageGraphJoinView) {
	if len(joins) == 0 {
		return
	}
	fmt.Fprintln(out, "    joins:")
	for _, join := range joins {
		parts := []string{join.NodeID + ":" + join.HandlerEvent}
		if join.MembersFromFanOut {
			parts = append(parts, "members from_fan_out")
		} else {
			parts = append(parts, "stage "+join.Stage)
			if join.MemberCount != nil {
				parts = append(parts, fmt.Sprintf("members count %d by %s", *join.MemberCount, strings.TrimSpace(join.MembersBy)))
			} else {
				parts = append(parts, "members "+join.MembersFrom+" by "+strings.TrimSpace(join.MembersBy))
			}
			parts = append(parts, "output "+join.Output)
		}
		if join.DeadlineAfter != "" {
			parts = append(parts, "deadline "+join.DeadlineAfter+" from "+join.DeadlineFrom)
		}
		if join.Until != "" {
			parts = append(parts, "until "+join.Until)
		}
		parts = append(parts, "("+join.NodeID+" on "+join.HandlerEvent+")")
		fmt.Fprintf(out, "      - %s\n", strings.Join(parts, " "))
	}
}

func writeDescribeStageFanOuts(out io.Writer, fanOuts []authoringview.StageGraphFanOutView) {
	if len(fanOuts) > 0 {
		fmt.Fprintln(out, "    fan_out:")
		for _, fanOut := range fanOuts {
			from := strings.Join(fanOut.From, ",")
			if from == "" {
				from = "<none>"
			}
			parts := []string{
				fmt.Sprintf("%s ->xN %s", from, strings.TrimSpace(fanOut.Emit)),
				"items_from " + strings.TrimSpace(fanOut.ItemsFrom),
			}
			if strings.TrimSpace(fanOut.ItemAlias) != "" {
				parts = append(parts, "as "+strings.TrimSpace(fanOut.ItemAlias))
			}
			if strings.TrimSpace(fanOut.Identity) != "" {
				parts = append(parts, "identity "+strings.TrimSpace(fanOut.Identity))
			}
			if fanOut.MaxItems > 0 {
				parts = append(parts, fmt.Sprintf("max_items %d", fanOut.MaxItems))
			}
			detail := strings.TrimSpace(fanOut.Source)
			if strings.TrimSpace(fanOut.NodeID) != "" {
				detail += " " + strings.TrimSpace(fanOut.NodeID)
			}
			if strings.TrimSpace(fanOut.EventType) != "" {
				detail += " on " + strings.TrimSpace(fanOut.EventType)
			}
			if detail != "" {
				parts = append(parts, "("+strings.TrimSpace(detail)+")")
			}
			fmt.Fprintf(out, "      - %s\n", strings.Join(parts, " "))
		}
	}
}

func writeDescribeStageGates(out io.Writer, gates []authoringview.StageGraphGateView) {
	if len(gates) > 0 {
		fmt.Fprintln(out, "    gates:")
		for _, gate := range gates {
			fmt.Fprintf(out, "      - %s decision %s authority=%s reminder=%s draft_ttl=%s\n", gate.Stage, gate.Decision, gate.Authority, gate.ReminderInterval, gate.InputDraftTTL)
			for _, outcome := range gate.Outcomes {
				detail := outcome.Verdict + " -> " + outcome.AdvancesTo
				if outcome.Emit != "" {
					detail += " emit " + outcome.Emit
				}
				fmt.Fprintf(out, "        - %s\n", detail)
			}
		}
	}
}

func writeDescribeStageGraphs(out io.Writer, graphs []authoringview.StageGraphView) {
	if len(graphs) > 0 {
		fmt.Fprintln(out, "stage graph:")
		for _, graph := range graphs {
			label := strings.TrimSpace(graph.FlowID)
			if label == "" {
				label = "root"
			}
			if strings.TrimSpace(graph.FlowPath) != "" {
				label += " (" + strings.TrimSpace(graph.FlowPath) + ")"
			}
			fmt.Fprintf(out, "  flow %s:\n", label)
			writeDescribeStageNodes(out, graph.Nodes)
			writeDescribeStageEdges(out, graph.Edges)
			writeDescribeStageTimers(out, graph.Timers)
			writeDescribeStageJoins(out, graph.Joins)
			writeDescribeStageFanOuts(out, graph.FanOuts)
			writeDescribeStageGates(out, graph.Gates)
		}
	}
}

func writeDescribeDiagnostics(out io.Writer, diagnostics []authoringview.DiagnosticView) {
	if len(diagnostics) > 0 {
		fmt.Fprintln(out, "diagnostics:")
		for _, diagnostic := range diagnostics {
			location := strings.TrimSpace(diagnostic.AuthoredLocation)
			if location == "" {
				location = strings.TrimSpace(diagnostic.Location)
			}
			rendered := runtimebootverify.FormatTypedDiagnosticFinding(runtimebootverify.TypedDiagnosticFinding{
				CheckID:     diagnostic.CheckID,
				Severity:    diagnostic.Severity,
				Location:    location,
				Message:     diagnostic.Message,
				Remediation: diagnostic.Remediation,
				Evidence:    diagnostic.Evidence,
			}, false)
			fmt.Fprintf(out, "  - %s\n", strings.ReplaceAll(rendered, "\n", "\n    "))
		}
	}
}

func writeRoutingTopologyText(out io.Writer, topology routingtopology.Topology) {
	if out == nil {
		return
	}
	fmt.Fprintf(out, "routing topology: %s\n", topology.SchemaVersion)
	fmt.Fprintf(out, "  source authority: %s\n", topology.SourceAuthority)
	if len(topology.RootInputSources) > 0 {
		fmt.Fprintln(out, "  root input sources:")
		for _, source := range topology.RootInputSources {
			fmt.Fprintf(out, "    - [%s] %s/%s -> flow %s admission=%s", source.Kind, source.Alias, source.Provider, source.Target.FlowPath, source.Admission.Kind)
			if source.Admission.PackID != "" {
				fmt.Fprintf(out, " pack_id=%s", source.Admission.PackID)
			}
			if source.Admission.DeclaredAuthentication != "" {
				fmt.Fprintf(out, " authentication=%s", source.Admission.DeclaredAuthentication)
			}
			if source.Admission.Event != "" {
				fmt.Fprintf(out, " event=%s", source.Admission.Event)
			}
			fmt.Fprintf(out, " (%s)\n", source.AuthoredLocation)
		}
	}
	pubsub, inter := 0, 0
	for _, edge := range topology.Edges {
		if edge.Scope == routingtopology.DeliveryScopeInterFlowConnect {
			inter++
		} else {
			pubsub++
		}
	}
	if len(topology.Edges) == 0 {
		fmt.Fprintln(out, "  routes: none")
	} else if inter == 0 {
		fmt.Fprintf(out, "  connect routes: none (%d typed pub/sub routes)\n", pubsub)
	}
	for _, edge := range topology.Edges {
		fmt.Fprintf(out, "  - [%s] %s: %s -> %s\n", edge.Scope, edge.Event.Canonical, routingEndpointText(edge.Producer), routingEndpointText(edge.Consumer))
		if edge.TypedPubSub != nil {
			fmt.Fprintf(out, "    typed pub/sub: match=%s boundary=%s\n", formatCLIHumanCode(cliHumanCodeRoutingTopology, edge.TypedPubSub.Match), formatCLIHumanCode(cliHumanCodeRoutingTopology, edge.TypedPubSub.Boundary))
		}
		if edge.Boundary != nil {
			fmt.Fprintf(out, "    connect: %s -> %s (%s)\n", edge.Boundary.From, edge.Boundary.To, edge.Boundary.AuthoredLocation)
		}
		if edge.Resolution != nil {
			fmt.Fprintf(out, "    resolution: mode=%s target=%s%s\n", formatCLIHumanCode(cliHumanCodeRoutingTopology, edge.Resolution.Mode), formatCLIHumanCode(cliHumanCodeRoutingTopology, edge.Resolution.TargetKind), routingResolutionDetail(edge.Resolution))
		}
	}
	if len(topology.BoundaryExposures) > 0 {
		fmt.Fprintln(out, "  boundary exposures:")
		for _, exposure := range topology.BoundaryExposures {
			fmt.Fprintf(out, "    - %s: %s -> output %s.%s\n", exposure.Event.Canonical, routingEndpointText(exposure.Producer), routingFlowLabel(exposure.Output.FlowID), exposure.Output.PinName)
		}
	}
	if len(topology.Issues) > 0 {
		fmt.Fprintln(out, "  route issues:")
		for _, issue := range topology.Issues {
			if issue.CheckID != "" {
				fmt.Fprintf(out, "    - %s [%s] at %s: %s\n", issue.CheckID, issue.Severity, firstNonEmpty(issue.AuthoredLocation, issue.Location), issue.Message)
			} else {
				fmt.Fprintf(out, "    - %s: %s -> %s at %s: %s\n", issue.Failure, issue.From, issue.To, firstNonEmpty(issue.AuthoredLocation, issue.Location), firstNonEmpty(issue.Message, issue.Detail))
			}
			if issue.Remediation != "" {
				fmt.Fprintf(out, "      remediation: %s\n", issue.Remediation)
			}
		}
	}
}

func routingEndpointText(endpoint routingtopology.Endpoint) string {
	actor := endpoint.NodeID
	if actor == "" {
		actor = endpoint.AgentID
	}
	if actor == "" {
		actor = endpoint.Role
	}
	if actor == "" {
		actor = endpoint.TimerID
	}
	if actor == "" {
		actor = endpoint.PinName
	}
	if actor == "" {
		actor = string(endpoint.Kind)
	}
	return routingFlowLabel(endpoint.FlowID) + "." + actor
}

func routingFlowLabel(flowID string) string {
	if flowID = strings.TrimSpace(flowID); flowID != "" {
		return flowID
	}
	return "root"
}

func routingResolutionDetail(resolution *routingtopology.Resolution) string {
	if resolution == nil {
		return ""
	}
	if resolution.InstanceKey != nil {
		return fmt.Sprintf(" field=%s source_kind=%s source=%s derived_from=%q", resolution.InstanceKey.Field, resolution.InstanceKey.SourceKind, resolution.InstanceKey.SourcePath, resolution.InstanceKey.DerivedFrom)
	}
	if resolution.Reply != nil {
		return fmt.Sprintf(" reply=%s correlation=%s", resolution.Reply.Role, resolution.Reply.CorrelationKey)
	}
	return ""
}

func writeDescribeEvents(out io.Writer, events []authoringview.EventView, indent string) {
	if len(events) == 0 {
		return
	}
	fmt.Fprintf(out, "%sevents:\n", indent)
	for _, event := range events {
		fields := "no fields"
		if len(event.Fields) > 0 {
			fields = "fields: " + strings.Join(event.Fields, ", ")
		}
		fmt.Fprintf(out, "%s  - %s (%s)\n", indent, event.Name, fields)
		writeDescribeEmbeddedSources(out, event.EmbeddedSources, indent+"    ")
	}
}

func writeDescribeEmbeddedSources(out io.Writer, sources map[string]string, indent string) {
	fields := make([]string, 0, len(sources))
	for field := range sources {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	for _, field := range fields {
		fmt.Fprintf(out, "%s%s: %s\n", indent, field, sources[field])
	}
}

func describeQuietValues(view authoringview.View) []string {
	values := make([]string, 0, len(view.Flows)+1)
	if strings.TrimSpace(view.SourceHash) != "" {
		values = append(values, humanSourceIdentity(view.SourceHash, view.SourceLabel))
	}
	for _, flow := range view.Flows {
		if id := strings.TrimSpace(flow.ID); id != "" {
			values = append(values, id)
		}
	}
	return values
}
