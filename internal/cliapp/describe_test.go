package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/authoringview"
	runtimebootverify "github.com/division-sh/swarm/internal/runtime/bootverify"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	"github.com/division-sh/swarm/internal/runtime/routingtopology"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/templateflowpilot"
)

func writeStandingTelegramServeFixture(t testing.TB, telegramBaseURL string) string {
	t.Helper()
	_ = telegramBaseURL
	return canonicalrouting.CopyExample(t, canonicalrouting.TelegramAgent)
}

func TestDescribeProjectProviders(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	root := canonicalrouting.CopyExample(t, canonicalrouting.RootIngress)
	read := func(want []string) {
		t.Helper()
		code, out, errOut := runPacksCommand(t, root, "describe", "--json")
		var report describeCommandOutput
		if err := json.Unmarshal([]byte(out), &report); err != nil || code != 0 || errOut != "" {
			t.Fatalf("describe JSON: exit=%d, stdout=%q, stderr=%q, decode=%v", code, out, errOut, err)
		}
		var paths []string
		for _, provider := range report.Providers {
			if provider.Name != filepath.Base(provider.Path) || provider.Version != "0.1.0" {
				t.Fatalf("wrong provider identity: %+v", provider)
			}
			paths = append(paths, provider.Path)
		}
		code, text, errOut := runPacksCommand(t, root, "describe")
		if !reflect.DeepEqual(paths, want) || code != 0 || errOut != "" ||
			(len(want) == 0 && (strings.Contains(out, `"providers":`) || strings.Contains(text, "\nproviders:\n"))) {
			t.Fatalf("paths=%v want=%v; text exit=%d stdout=%q stderr=%q", paths, want, code, text, errOut)
		}
		for _, path := range want {
			if !strings.Contains(text, "\n  - "+filepath.Base(path)+" 0.1.0 at "+path+"\n") {
				t.Errorf("missing path %q in %s", path, text)
			}
		}
	}
	read(nil)
	for _, child := range []string{"left", "right", "inherits"} {
		if err := os.CopyFS(filepath.Join(root, child), os.DirFS(filepath.Join(RepoRoot(), "examples/routing/root-ingress"))); err != nil {
			t.Fatal(err)
		}
	}
	for _, provider := range []string{"left/notion", "right/notion", "stripe"} {
		if err := os.CopyFS(filepath.Join(root, provider), os.DirFS(filepath.Join(RepoRoot(), "packs/providers", filepath.Base(provider)))); err != nil {
			t.Fatal(err)
		}
	}
	read([]string{"left/notion", "right/notion", "stripe"})
}

func TestDescribeCommandJSONRendersExpandedAuthoringView(t *testing.T) {
	sourceRoot := templateflowpilot.Write(t, templateflowpilot.Options{})
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if stderr.String() != "" {
		t.Fatalf("describe --json stderr = %q, want empty", stderr.String())
	}
	var view authoringview.View
	if err := json.Unmarshal(stdout.Bytes(), &view); err != nil {
		t.Fatalf("decode describe json: %v\n%s", err, stdout.String())
	}
	if view.SourceAuthority != "projection_only_existing_contract_owners" {
		t.Fatalf("source authority = %q, want projection marker", view.SourceAuthority)
	}
	if view.Root.PrimaryEntity != nil || view.Root.PrimaryEntityError != "" {
		t.Fatalf("root primary entity for valid no-root fixture = entity %#v error %q, want none", view.Root.PrimaryEntity, view.Root.PrimaryEntityError)
	}
	if view.RoutingTopology.SchemaVersion != "routing-topology/v1" || !view.RoutingTopology.ProjectionOnly {
		t.Fatalf("routing topology identity = %#v, want routing-topology/v1 projection", view.RoutingTopology)
	}
	if len(view.RoutingTopology.Edges) == 0 {
		t.Fatalf("routing topology edges = %#v, want routed template edge", view.RoutingTopology.Edges)
	}
	if len(view.Flows) != 2 {
		t.Fatalf("flow count = %d, want 2", len(view.Flows))
	}
}

func TestDescribeCommandShowsLoweredPayloadWrites(t *testing.T) {
	root := t.TempDir()
	write := func(path, content string) {
		t.Helper()
		full := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	write("schema.yaml", "stages: []\n")
	write("alpha/manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	write("alpha/schema.yaml", "stages: []\ninputs:\n  - observed\n")
	write("alpha/state.yaml", "id: text\nitem_id: text\nmaybe: text?\n")
	write("alpha/events.yaml", "observed:\n  id: text\n  item_id: text\n  maybe: text?\n  unrelated: text\n")
	write("alpha/nodes.yaml", "indexer:\n  observed:\n    data_accumulation:\n      from: payload\n      writes:\n        - source_field: id\n          target_field: id\n")
	var stdout, stderr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", root, "--json"}, &stdout, &stderr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe JSON code=%d stderr=%s", code, stderr.String())
	}
	var view authoringview.View
	if err := json.Unmarshal(stdout.Bytes(), &view); err != nil {
		t.Fatalf("decode describe JSON: %v", err)
	}
	if len(view.Flows) != 1 || len(view.Flows[0].DataWrites) != 2 || view.Flows[0].DataWrites[1].Value == nil || view.Flows[0].DataWrites[1].Value.Ref != "payload.item_id" {
		t.Fatalf("describe lowered writes = %#v", view.Flows)
	}
	stdout.Reset()
	stderr.Reset()
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", root}, &stdout, &stderr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe text code=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "data writes:") || !strings.Contains(stdout.String(), `target=item_id source_event=observed value=ref("payload.item_id")`) {
		t.Fatalf("describe text omitted lowered write:\n%s", stdout.String())
	}
}

func TestDescribeCommandRendersStandingIngressDeclaration(t *testing.T) {
	sourceRoot := writeStandingTelegramServeFixture(t, "http://127.0.0.1:1")
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe standing ingress code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var view authoringview.View
	if err := json.Unmarshal(stdout.Bytes(), &view); err != nil {
		t.Fatalf("decode standing describe json: %v\n%s", err, stdout.String())
	}
	if len(view.Flows) != 1 || view.Flows[0].ID != "telegram-chat" {
		t.Fatalf("standing describe flows = %#v", view.Flows)
	}
	if view.Root.Ingress == nil || view.Root.Ingress.Alias != filepath.Base(sourceRoot) || len(view.Root.Ingress.Providers) != 1 {
		t.Fatalf("standing describe root = %#v", view.Root)
	}
	provider := view.Root.Ingress.Providers[0]
	if provider.Provider != "telegram" || provider.SigningSecret != "telegram.webhook_signing_secret" || provider.AdmissionKind != "pack" || provider.PackID != "telegram" || provider.RequestAuthentication != "TOKEN_EQUALITY" {
		t.Fatalf("standing describe provider = %#v", provider)
	}
	if len(view.RoutingTopology.RootInputSources) != 1 {
		t.Fatalf("standing root input sources = %#v", view.RoutingTopology.RootInputSources)
	}
	source := view.RoutingTopology.RootInputSources[0]
	if source.Kind != routingtopology.RootInputSourceStandingIngress || source.Alias != filepath.Base(sourceRoot) || source.Provider != "telegram" || source.Target.FlowPath != "." || source.Admission.Kind != "pack" || source.Admission.PackID != "telegram" {
		t.Fatalf("standing root input source = %#v", source)
	}
	for _, edge := range view.RoutingTopology.Edges {
		if edge.Scope != routingtopology.DeliveryScopeTypedPubSub && edge.Scope != routingtopology.DeliveryScopeInterFlowConnect {
			t.Fatalf("standing ingress created third delivery scope: %#v", edge)
		}
	}
}

func TestDescribeRoutesProjectsStandingIngressAsRootInputAdmission(t *testing.T) {
	sourceRoot := writeStandingTelegramServeFixture(t, "http://127.0.0.1:1")
	var jsonOut, jsonErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot, "--json"}, &jsonOut, &jsonErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes --json code=%d stdout=%s stderr=%s", code, jsonOut.String(), jsonErr.String())
	}
	var topology routingtopology.Topology
	if err := json.Unmarshal(jsonOut.Bytes(), &topology); err != nil {
		t.Fatalf("decode standing routes topology: %v\n%s", err, jsonOut.String())
	}
	if len(topology.RootInputSources) != 1 || topology.RootInputSources[0].ID == "" {
		t.Fatalf("standing route root input sources = %#v", topology.RootInputSources)
	}

	var humanOut, humanErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes code=%d stdout=%s stderr=%s", code, humanOut.String(), humanErr.String())
	}
	for _, want := range []string{"root input sources:", fmt.Sprintf("[standing_ingress] %s/telegram -> flow . admission=pack", filepath.Base(sourceRoot))} {
		if !strings.Contains(humanOut.String(), want) {
			t.Fatalf("standing routes human output missing %q:\n%s", want, humanOut.String())
		}
	}
}

func TestDescribeRoutesUsesVersionedTopologyAndMatchesFullDescribe(t *testing.T) {
	sourceRoot := templateflowpilot.Write(t, templateflowpilot.Options{})
	var routeJSON, routeErr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", "routes", sourceRoot, "--json",
	}, &routeJSON, &routeErr, defaultRootCommandOptions())
	if code != 0 || routeErr.Len() != 0 {
		t.Fatalf("describe routes --json code=%d stdout=%s stderr=%s", code, routeJSON.String(), routeErr.String())
	}
	var topology routingtopology.Topology
	if err := json.Unmarshal(routeJSON.Bytes(), &topology); err != nil {
		t.Fatalf("decode routes topology: %v\n%s", err, routeJSON.String())
	}
	if topology.SchemaVersion != routingtopology.SchemaVersion || !topology.ProjectionOnly {
		t.Fatalf("topology identity = %#v", topology)
	}
	if len(topology.Edges) == 0 {
		t.Fatalf("topology edges = %#v, want executable routes", topology.Edges)
	}

	var fullJSON, fullErr bytes.Buffer
	code = executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot, "--json",
	}, &fullJSON, &fullErr, defaultRootCommandOptions())
	if code != 0 || fullErr.Len() != 0 {
		t.Fatalf("describe --json code=%d stdout=%s stderr=%s", code, fullJSON.String(), fullErr.String())
	}
	var full describeCommandOutput
	if err := json.Unmarshal(fullJSON.Bytes(), &full); err != nil {
		t.Fatalf("decode full describe: %v", err)
	}
	if !reflect.DeepEqual(full.RoutingTopology, topology) {
		t.Fatalf("full describe routing topology diverged from describe routes\nfull=%#v\nroutes=%#v", full.RoutingTopology, topology)
	}
}

func TestDescribeRoutesHumanAndJSONAreDeterministic(t *testing.T) {

	sourceRoot := templateflowpilot.Write(t, templateflowpilot.Options{})
	var firstJSON, firstHuman string
	for i := 0; i < 5; i++ {
		var jsonOut, jsonErr bytes.Buffer
		if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot, "--json"}, &jsonOut, &jsonErr, defaultRootCommandOptions()); code != 0 {
			t.Fatalf("iteration %d json code=%d stderr=%s", i, code, jsonErr.String())
		}
		var humanOut, humanErr bytes.Buffer
		if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
			t.Fatalf("iteration %d human code=%d stderr=%s", i, code, humanErr.String())
		}
		if i == 0 {
			firstJSON, firstHuman = jsonOut.String(), humanOut.String()
		} else if jsonOut.String() != firstJSON || humanOut.String() != firstHuman {
			t.Fatalf("describe routes output changed on iteration %d", i)
		}
	}
	for _, want := range []string{"routing topology: routing-topology/v1", "typed_pubsub", "typed pub/sub: match=exact boundary=same_flow", "inter_flow_connect", "resolution:"} {
		if !strings.Contains(firstHuman, want) {
			t.Fatalf("human routes missing %q:\n%s", want, firstHuman)
		}
	}
}

func TestDescribeRoutesCarriesExistingDanglingEventDiagnostic(t *testing.T) {
	sourceRoot := filepath.Join(RepoRoot(), "tests", "tier8-boot-verification", "test-boot-event-no-consumer")
	var jsonOut, jsonErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot, "--json"}, &jsonOut, &jsonErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes --json code=%d stderr=%s", code, jsonErr.String())
	}
	var topology routingtopology.Topology
	if err := json.Unmarshal(jsonOut.Bytes(), &topology); err != nil {
		t.Fatalf("decode routes topology: %v", err)
	}
	if len(topology.Issues) != 1 || topology.Issues[0].CheckID != "event_consumer_exists" || topology.Issues[0].Severity != runtimebootverify.SeveritySemanticDriftWarn {
		t.Fatalf("dangling route issues = %#v, want existing event_consumer_exists warning", topology.Issues)
	}

	var humanOut, humanErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes code=%d stderr=%s", code, humanErr.String())
	}
	for _, want := range []string{"event_consumer_exists [semantic_drift_warning]", "orphan.unconsumed", "route issues:"} {
		if !strings.Contains(humanOut.String(), want) {
			t.Fatalf("human dangling route output missing %q:\n%s", want, humanOut.String())
		}
	}
}

func TestDescribeRoutesHumanRendersTypedConnectIssueWithExactSource(t *testing.T) {
	sourceRoot := canonicalrouting.CopyCompositionConnect(t, canonicalrouting.CompositionConnectMissingReceiverPin)
	var humanOut, humanErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes code=%d stderr=%s", code, humanErr.String())
	}
	for _, want := range []string{"route issues:", "receiver_input_pin_missing", "schema.yaml:"} {
		if !strings.Contains(humanOut.String(), want) {
			t.Fatalf("human route issue missing %q:\n%s", want, humanOut.String())
		}
	}
}

func TestDescribeRoutesRendersCanonicalRootConnectWithoutLegacyDebt(t *testing.T) {
	sourceRoot := filepath.Join(RepoRoot(), "tests", "tier11-flow-composition", "test-child-flow-absolute-path")
	var jsonOut, jsonErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot, "--json"}, &jsonOut, &jsonErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes --json code=%d stderr=%s", code, jsonErr.String())
	}
	var topology routingtopology.Topology
	if err := json.Unmarshal(jsonOut.Bytes(), &topology); err != nil {
		t.Fatalf("decode routes topology: %v", err)
	}
	foundConnect := false
	for _, edge := range topology.Edges {
		if edge.Scope == routingtopology.DeliveryScopeInterFlowConnect && edge.Boundary != nil && edge.Boundary.To == ".task.done" {
			foundConnect = true
		}
	}
	if !foundConnect {
		t.Fatalf("topology edges = %#v, want canonical root connect", topology.Edges)
	}

	var humanOut, humanErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes code=%d stderr=%s", code, humanErr.String())
	}
	for _, want := range []string{"[inter_flow_connect]", "connect: child.task.done -> .task.done"} {
		if !strings.Contains(humanOut.String(), want) {
			t.Fatalf("human routes missing %q:\n%s", want, humanOut.String())
		}
	}
	if strings.Contains(humanOut.String(), "legacy qualified subscriptions:") {
		t.Fatalf("human routes retained legacy debt projection:\n%s", humanOut.String())
	}
}

func TestDescribeRoutesRendersDerivedInstanceIdentitySource(t *testing.T) {
	sourceRoot := canonicalrouting.CopyExample(t, canonicalrouting.TemplateCreateMintedKey)
	var jsonOut, jsonErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot, "--json"}, &jsonOut, &jsonErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes --json code=%d stderr=%s", code, jsonErr.String())
	}
	var topology routingtopology.Topology
	if err := json.Unmarshal(jsonOut.Bytes(), &topology); err != nil {
		t.Fatalf("decode routes topology: %v", err)
	}
	var identity *routingtopology.InstanceKey
	for _, edge := range topology.Edges {
		if edge.Scope == routingtopology.DeliveryScopeInterFlowConnect && edge.Resolution != nil && edge.Resolution.Mode == "create" {
			identity = edge.Resolution.InstanceKey
			break
		}
	}
	if identity == nil {
		t.Fatalf("topology edges = %#v, want derived create route", topology.Edges)
	}
	if identity.Field != "validation_case_id" || identity.SourceKind != "generated_uuid" || identity.SourcePath != "generated.uuid" || identity.DerivedFrom == "" {
		t.Fatalf("derived identity readback = %#v", identity)
	}

	var humanOut, humanErr bytes.Buffer
	if code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", "routes", sourceRoot}, &humanOut, &humanErr, defaultRootCommandOptions()); code != 0 {
		t.Fatalf("describe routes code=%d stderr=%s", code, humanErr.String())
	}
	for _, want := range []string{"field=validation_case_id", "source_kind=generated_uuid", "source=generated.uuid", "derived_from="} {
		if !strings.Contains(humanOut.String(), want) {
			t.Fatalf("human routes missing %q:\n%s", want, humanOut.String())
		}
	}
	if strings.Contains(humanOut.String(), "mint=") || strings.Contains(humanOut.String(), " as=") {
		t.Fatalf("human routes retained retired mint/as authority:\n%s", humanOut.String())
	}
}

func TestDescribeCommandDiagnosticsCarryRemediationAndEvidence(t *testing.T) {
	sourceRoot := writeVerifyBootTimerCommandFixture(t, "state:done")

	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var output describeCommandOutput
	if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
		t.Fatalf("decode describe json: %v\n%s", err, stdout.String())
	}
	if len(output.Diagnostics) == 0 {
		t.Fatalf("describe diagnostics = %#v, want timer_validation", output.Diagnostics)
	}
	var timerDiagnostic *authoringview.DiagnosticView
	for i := range output.Diagnostics {
		if output.Diagnostics[i].CheckID == "timer_validation" {
			timerDiagnostic = &output.Diagnostics[i]
			break
		}
	}
	if timerDiagnostic == nil {
		t.Fatalf("describe diagnostics = %#v, want timer_validation", output.Diagnostics)
	}
	if strings.TrimSpace(timerDiagnostic.Remediation) == "" {
		t.Fatalf("timer diagnostic missing remediation: %#v", *timerDiagnostic)
	}
	if len(timerDiagnostic.Evidence) == 0 || !strings.Contains(strings.Join(timerDiagnostic.Evidence, "\n"), "cancel_on: state:done") {
		t.Fatalf("timer diagnostic evidence = %#v, want cancel_on evidence", timerDiagnostic.Evidence)
	}

	stdout.Reset()
	stderr.Reset()
	code = executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	text := stdout.String()
	for _, want := range []string{
		"[BLOCKER] timer_validation @",
		"remediation:",
		"evidence:",
		"cancel_on: state:done",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("describe text missing %q:\n%s", want, text)
		}
	}
}

func TestDescribeMissingContractsIsValidationExit(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	repo := t.TempDir()

	var stdout, stderr bytes.Buffer
	missing := filepath.Join(repo, "missing-source")
	code := executeRootCommandWithOptions(context.Background(), repo, []string{"describe", missing}, &stdout, &stderr, defaultRootCommandOptions())
	if code != CLIExitValidation {
		t.Fatalf("describe missing contracts code = %d, want %d stdout=%s stderr=%s", code, CLIExitValidation, stdout.String(), stderr.String())
	}
	if stdout.String() != "" {
		t.Fatalf("describe missing contracts stdout = %q, want empty", stdout.String())
	}
	if got := stderr.String(); !strings.Contains(got, missing) {
		t.Fatalf("describe missing contracts stderr = %q", got)
	}
}

func TestDescribeCommandRendersScalarTemplateInstanceIdentity(t *testing.T) {
	sourceRoot := writeDescribeScalarTemplateInstanceContracts(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if stderr.String() != "" {
		t.Fatalf("describe stderr = %q, want empty", stderr.String())
	}
	if !strings.Contains(stdout.String(), "instance: field=account_id identity=run + flow + instance_key") {
		t.Fatalf("describe output missing scalar instance readback:\n%s", stdout.String())
	}
}

func TestDescribeCommandJSONRendersRunScopedTemplateInstanceIdentity(t *testing.T) {
	contractsRoot := writeDescribeScalarTemplateInstanceContracts(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", contractsRoot, "--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var output describeCommandOutput
	if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
		t.Fatalf("decode describe json: %v", err)
	}
	if len(output.Flows) != 1 || output.Flows[0].TemplateInstance == nil || output.Flows[0].TemplateInstance.Identity != "run + flow + instance_key" {
		t.Fatalf("describe template identity = %#v", output.Flows)
	}
}

func TestDescribeCommandJSONRendersRootPrimaryEntity(t *testing.T) {
	sourceRoot := writeDescribeRootPrimaryEntityContracts(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if stderr.String() != "" {
		t.Fatalf("describe --json stderr = %q, want empty", stderr.String())
	}
	var view authoringview.View
	if err := json.Unmarshal(stdout.Bytes(), &view); err != nil {
		t.Fatalf("decode describe json: %v\n%s", err, stdout.String())
	}
	if view.Root.PrimaryEntity == nil {
		t.Fatalf("root primary entity missing: %#v", view.Root)
	}
	if view.Root.PrimaryEntity.Type != "state" {
		t.Fatalf("root primary entity type = %q, want state", view.Root.PrimaryEntity.Type)
	}
	if view.Root.PrimaryEntity.Fields["org_id"] != "text" {
		t.Fatalf("root primary entity fields = %#v, want org_id text", view.Root.PrimaryEntity.Fields)
	}
	writeDescribeTestFile(t, filepath.Join(sourceRoot, "types.yaml"), "Identity:\n  org_id: text\n")
	writeDescribeTestFile(t, filepath.Join(sourceRoot, "state.yaml"), "_embed: [Identity]\nregion: text\n")
	writeDescribeTestFile(t, filepath.Join(sourceRoot, "events.yaml"), "org.ready:\n  _embed: [Identity]\n  _key: org_id\n  own: integer\n")
	stdout.Reset()
	stderr.Reset()
	code = executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", sourceRoot}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 || stderr.Len() != 0 {
		t.Fatalf("describe expanded fields: code=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
	if got := strings.Count(stdout.String(), "org_id: derived from _embed[0], types.yaml:2"); got != 2 {
		t.Fatalf("event/state field provenance count=%d: %s", got, stdout.String())
	}
	if strings.Contains(stdout.String(), "own: derived") || strings.Contains(stdout.String(), "region: derived") {
		t.Fatalf("own fields acquired embed provenance: %s", stdout.String())
	}
	stdout.Reset()
	stderr.Reset()
	code = executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"describe", sourceRoot, "--json"}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 || stderr.Len() != 0 || strings.Contains(stdout.String(), "derived from") || strings.Contains(stdout.String(), "EmbeddedSources") {
		t.Fatalf("embed changed JSON field-list format: code=%d out=%s err=%s", code, stdout.String(), stderr.String())
	}
}

func TestDescribeCommandGraphRendersStageGraph(t *testing.T) {
	sourceRoot := writeDescribeStageGraphContracts(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--graph",
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --graph --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var output describeCommandOutput
	if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
		t.Fatalf("decode describe graph json: %v\n%s", err, stdout.String())
	}
	if len(output.StageGraphs) != 1 {
		t.Fatalf("stage graphs = %#v, want one support graph", output.StageGraphs)
	}
	graph := output.StageGraphs[0]
	if graph.FlowID != "support" || graph.FlowPath != "support" {
		t.Fatalf("graph identity = %#v, want support namespace", graph)
	}
	if len(graph.Nodes) != 4 {
		t.Fatalf("graph nodes = %#v, want waiting/active/review/timed_out", graph.Nodes)
	}
	if !graph.Nodes[0].Initial || graph.Nodes[0].ID != "waiting" {
		t.Fatalf("first graph node = %#v, want waiting initial", graph.Nodes[0])
	}
	var finalReview bool
	for _, node := range graph.Nodes {
		if node.ID == "review" && node.Final {
			finalReview = true
		}
	}
	if !finalReview {
		t.Fatalf("graph nodes = %#v, want final review", graph.Nodes)
	}
	if len(graph.Edges) == 0 {
		t.Fatalf("graph edges missing: %#v", graph)
	}
	var foundOpenedAdvance bool
	var foundJoinComplete bool
	var foundJoinTimeout bool
	var foundTimedAdvance bool
	supportNodeID := identitytest.FlowNode(t, "support", "support-node").Key()
	for _, edge := range graph.Edges {
		if edge.Source == "handler.advances_to" && edge.NodeID == supportNodeID && edge.EventType == "ticket.opened" && edge.To == "active" {
			foundOpenedAdvance = true
		}
		if edge.Source == "handler.join.on_complete" && edge.NodeID == supportNodeID && edge.EventType == "ticket.closed" && edge.To == "review" {
			foundJoinComplete = true
		}
		if edge.Source == "handler.join.on_deadline" && edge.NodeID == supportNodeID && edge.EventType == "platform.join_timeout" && edge.TimerID == "ticket.closed" && edge.After == "1h" && edge.To == "timed_out" {
			foundJoinTimeout = true
		}
		if edge.Source == "timer" && edge.TimerID == "support.active.timed_out" && edge.After == "72h" && edge.To == "timed_out" {
			foundTimedAdvance = true
		}
	}
	if !foundOpenedAdvance {
		t.Fatalf("graph edges = %#v, want ticket.opened handler.advances_to edge to active", graph.Edges)
	}
	if !foundJoinComplete {
		t.Fatalf("graph edges = %#v, want ticket.closed handler.join.on_complete edge to review", graph.Edges)
	}
	if !foundJoinTimeout {
		t.Fatalf("graph edges = %#v, want timed platform.join_timeout edge to timed_out", graph.Edges)
	}
	if !foundTimedAdvance {
		t.Fatalf("graph edges = %#v, want stage timer edge to timed_out with delay", graph.Edges)
	}
	if len(graph.Timers) != 2 {
		t.Fatalf("graph timers = %#v, want emit and advance stage timers", graph.Timers)
	}
	if len(graph.FanOuts) != 1 {
		t.Fatalf("graph fan_outs = %#v, want ticket.opened collection fan-out", graph.FanOuts)
	}
	fanOut := graph.FanOuts[0]
	if fanOut.NodeID != supportNodeID || fanOut.EventType != "ticket.opened" || fanOut.Emit != "line_item.requested" || fanOut.ItemsFrom != "payload.line_items" || fanOut.ItemAlias != "line_item" || fanOut.Identity != "line_item" {
		t.Fatalf("graph fan_out = %#v, want line_item multiplicity metadata", fanOut)
	}

	stdout.Reset()
	stderr.Reset()
	code = executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"describe", sourceRoot,
		"--graph",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("describe --graph code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	text := stdout.String()
	for _, want := range []string{
		"stage graph:",
		"flow support (support):",
		"waiting [initial]",
		"review [final]",
		fmt.Sprintf("handler.advances_to %s on ticket.opened", supportNodeID),
		fmt.Sprintf("handler.join.on_complete %s on ticket.closed", supportNodeID),
		fmt.Sprintf("handler.join.on_deadline %s on platform.join_timeout after 1h timer ticket.closed", supportNodeID),
		"timer runtime on timer:support.active.timed_out after 72h timer support.active.timed_out",
		"active after 48h emit ticket.sla_escalated (timer support.active.ticket.sla_escalated)",
		"active after 72h advances_to timed_out (timer support.active.timed_out)",
		fmt.Sprintf("waiting,active ->xN line_item.requested items_from payload.line_items as line_item identity line_item max_items 1000 (handler.fan_out %s on ticket.opened)", supportNodeID),
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("describe --graph output missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "[terminal]") {
		t.Fatalf("describe still exposes the retired end marker:\n%s", text)
	}
}

func TestDescribeFanInBarrierShowsEffectiveJoinProvenance(t *testing.T) {
	sourceRoot := canonicalrouting.ExampleRoot(t, canonicalrouting.FanInBarrier)

	t.Run("json", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
			"describe", sourceRoot, "--graph", "--json",
		}, &stdout, &stderr, defaultRootCommandOptions())
		if code != 0 {
			t.Fatalf("describe barrier json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
		}
		var output struct {
			StageGraphs []struct {
				FlowID string                             `json:"flow_id"`
				Joins  []authoringview.StageGraphJoinView `json:"joins"`
			} `json:"stage_graphs"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
			t.Fatalf("decode describe barrier json: %v\n%s", err, stdout.String())
		}
		var joins []authoringview.StageGraphJoinView
		for _, graph := range output.StageGraphs {
			if graph.FlowID == "portfolio/period" {
				joins = graph.Joins
				break
			}
		}
		if len(joins) != 1 {
			t.Fatalf("portfolio joins = %#v, want one", joins)
		}
		join := joins[0]
		if join.MembersBy != "payload.operating_id" || join.MembersFrom != "state.expected_operating_ids" ||
			join.DeadlineAfter != "5m" || join.DeadlineFrom != "stage_entry" {
			t.Fatalf("barrier json provenance = %#v", join)
		}
		for _, retired := range []string{"members_by_source", "window_by", "fan_in_pin", "resolution_aggregation"} {
			if strings.Contains(stdout.String(), `"`+retired+`"`) {
				t.Fatalf("retired semantic readback %s survives: %s", retired, stdout.String())
			}
		}
	})

	t.Run("human", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
			"describe", sourceRoot, "--graph",
		}, &stdout, &stderr, defaultRootCommandOptions())
		if code != 0 {
			t.Fatalf("describe barrier code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
		}
		for _, want := range []string{
			"members state.expected_operating_ids by payload.operating_id",
			"deadline 5m from stage_entry",
		} {
			if !strings.Contains(stdout.String(), want) {
				t.Fatalf("describe barrier output missing %q:\n%s", want, stdout.String())
			}
		}
	})
}

func TestVerifyCommandAcceptsJoinTransitionCarrierFixture(t *testing.T) {
	sourceRoot := writeDescribeStageGraphContracts(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"verify", sourceRoot, "--portable",
		"--config", writeTestVerifyRuntimeConfig(t),
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("verify --json code = %d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if stderr.String() != "" {
		t.Fatalf("verify --json stderr = %q, want empty", stderr.String())
	}
	output := decodeOutputJSON[verifyCommandResult](t, stdout.String())
	if !output.OK {
		t.Fatalf("verify --json output = %#v, want ok", output)
	}
	for _, warning := range output.Warnings {
		if warning.CheckID == "semantic_drift_unreachable_state" && (strings.Contains(warning.Message, "review") || strings.Contains(warning.Message, "timed_out")) {
			t.Fatalf("verify warnings = %#v, want accumulator carrier states reachable", output.Warnings)
		}
	}
}

func TestVerifyCommandRejectsTypeInvalidJoinCompletion(t *testing.T) {
	sourceRoot := writeDescribeStageGraphContracts(t)
	nodesPath := filepath.Join(sourceRoot, "support", "nodes.yaml")
	nodes, err := os.ReadFile(nodesPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := strings.Replace(string(nodes), "      on_complete:\n        advances_to: review", "      on_complete:\n        advances_to: review\n        emit:\n          event: line_item.requested\n          fields:\n            line_item_id: join.missing > 1\n            line_item_index: 0", 1)
	if updated == string(nodes) {
		t.Fatal("join fixture mutation did not match")
	}
	writeDescribeTestFile(t, nodesPath, updated)

	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"verify", sourceRoot, "--portable",
		"--config", writeTestVerifyRuntimeConfig(t),
		"--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code == 0 {
		t.Fatalf("verify --json code = 0 stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	if stderr.String() != "" {
		t.Fatalf("verify --json stderr = %q, want structured stdout failure", stderr.String())
	}
	output := decodeOutputJSON[verifyCommandResult](t, stdout.String())
	if output.OK || len(output.Errors) == 0 {
		t.Fatalf("verify --json output = %#v, want hard invalidity", output)
	}
	found := false
	for _, finding := range output.Errors {
		if finding.CheckID == "join_validation" && strings.Contains(finding.Message, "join.missing > 1") && strings.Contains(finding.Message, "no matching overload") {
			found = true
		}
	}
	if !found {
		t.Fatalf("verify --json errors = %#v, want typed join_validation rejection", output.Errors)
	}
}

func TestVerifyCommandRejectsTypeInvalidNamedJoinResult(t *testing.T) {
	sourceRoot := writeDescribeStageGraphContracts(t)
	flowRoot := filepath.Join(sourceRoot, "support")
	writeDescribeTestFile(t, filepath.Join(flowRoot, "types.yaml"), `
JoinResult:
  value: text
`)
	eventsPath := filepath.Join(flowRoot, "events.yaml")
	events, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	writeDescribeTestFile(t, eventsPath, strings.Replace(string(events), "  result: string", "  result: JoinResult", 1))
	nodesPath := filepath.Join(flowRoot, "nodes.yaml")
	nodes, err := os.ReadFile(nodesPath)
	if err != nil {
		t.Fatal(err)
	}
	updated := strings.Replace(string(nodes), "      on_complete:\n        advances_to: review", "      on_complete:\n        advances_to: review\n        emit:\n          event: line_item.requested\n          fields:\n            line_item_id: join.results.exists(r, r > 1)\n            line_item_index: 0", 1)
	if updated == string(nodes) {
		t.Fatal("join fixture mutation did not match")
	}
	writeDescribeTestFile(t, nodesPath, updated)

	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{
		"verify", sourceRoot, "--portable", "--config", writeTestVerifyRuntimeConfig(t), "--json",
	}, &stdout, &stderr, defaultRootCommandOptions())
	if code == 0 {
		t.Fatalf("verify --json code = 0 stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	output := decodeOutputJSON[verifyCommandResult](t, stdout.String())
	if !reportContainsVerifyError(output.Errors, "join_validation", "no matching overload") {
		t.Fatalf("verify --json errors = %#v, want named JoinResult typed rejection", output.Errors)
	}
}

func TestVerifyCommandRejectsRetiredJoinGrammar(t *testing.T) {
	for _, field := range []string{"window", "complete_when", "remaining", "timeout"} {
		t.Run(field, func(t *testing.T) {
			root := writeDescribeStageGraphContracts(t)
			path := filepath.Join(root, "support", "nodes.yaml")
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			updated := strings.Replace(string(contents), "    join:\n      stage: active", "    join:\n      "+field+": null\n      stage: active", 1)
			if updated == string(contents) {
				t.Fatal("retired join fixture mutation did not match")
			}
			writeDescribeTestFile(t, path, updated)
			var stdout, stderr bytes.Buffer
			code := executeRootCommandWithOptions(context.Background(), RepoRoot(), []string{"verify", root, "--portable", "--config", writeTestVerifyRuntimeConfig(t), "--json"}, &stdout, &stderr, defaultRootCommandOptions())
			output := decodeOutputJSON[verifyCommandResult](t, stdout.String())
			if code == 0 || !reportContainsVerifyError(output.Errors, "source_loading", "join field \""+field+"\" is not supported") || !reportContainsVerifyError(output.Errors, "source_loading", "Valid options:") {
				t.Fatalf("retired field %s accepted or misdiagnosed: code=%d stdout=%s stderr=%s", field, code, stdout.String(), stderr.String())
			}
		})
	}
}

func TestVerifyCommandRejectsCountJoinWithoutBoundedClosure(t *testing.T) {
	for _, count := range []int{0, 2} {
		t.Run(fmt.Sprintf("count_%d", count), func(t *testing.T) {
			root := writeDescribeStageGraphContracts(t)
			path := filepath.Join(root, "support", "nodes.yaml")
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			updated := strings.Replace(string(contents), "        from: state.expected_line_item_ids", fmt.Sprintf("        count: %d", count), 1)
			updated = strings.Replace(updated, "      deadline:\n        after: 1h\n        from: stage_entry\n      on_deadline:\n        advances_to: timed_out\n", "", 1)
			if strings.Contains(updated, "deadline:") || !strings.Contains(updated, fmt.Sprintf("count: %d", count)) {
				t.Fatal("unbounded count mutation did not match the admitted fixture")
			}
			writeDescribeTestFile(t, path, updated)
			var stdout, stderr bytes.Buffer
			code := executeRootCommandWithOptions(t.Context(), RepoRoot(), []string{"verify", root, "--portable", "--config", writeTestVerifyRuntimeConfig(t), "--json"}, &stdout, &stderr, defaultRootCommandOptions())
			if code == 0 || !strings.Contains(stdout.String()+stderr.String(), "count join requires deadline or until") {
				t.Fatalf("unbounded count admitted or misdiagnosed: code=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
			}
		})
	}
}

func reportContainsVerifyError(findings []verifyFindingOutput, checkID, message string) bool {
	for _, finding := range findings {
		if finding.CheckID == checkID && strings.Contains(finding.Message, message) {
			return true
		}
	}
	return false
}

func writeDescribeScalarTemplateInstanceContracts(t testing.TB) string {
	t.Helper()
	root := t.TempDir()

	writeDescribeTestFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeDescribeTestFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
	writeDescribeTestFile(t, filepath.Join(root, "scoring", "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeDescribeTestFile(t, filepath.Join(root, "scoring", "schema.yaml"), `
instance: account_id
`,
	)
	writeDescribeTestFile(t, filepath.Join(root, "scoring", "state.yaml"), `account_id: uuid
`)
	return root
}

func writeDescribeStageGraphContracts(t testing.TB) string {
	t.Helper()
	return canonicalrouting.CopyDescribeStageGraph(t)
}

func writeDescribeRootPrimaryEntityContracts(t testing.TB) string {
	t.Helper()
	root := t.TempDir()

	writeDescribeTestFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeDescribeTestFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
	writeDescribeTestFile(t, filepath.Join(root, "state.yaml"), `org_id: text
region: text
`)
	return root
}

func writeDescribeTestFile(t testing.TB, path, contents string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(strings.TrimLeft(contents, "\n")), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
