package serveapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/mailbox"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/telegramapi"
	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

func TestChannelDeliveryInboundDispositionE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:business")
		})
	}
}

func TestChannelDeliveryPagedCardActionsE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:action_pages")
		})
	}
}

func TestChannelDeliveryNoticeFirstE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:notice")
		})
	}
}

func TestChannelNoticeAcknowledgmentE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:notice_ack")
		})
	}
}

func TestChannelDeliveryNativeInboxE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "inbox")
		})
	}
}

func TestChannelDeliveryNativeInboxServedRestartE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_restart")
		})
	}
}

func TestChannelDeliveryNativeInboxRetiredReadbackConflictE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_restart_mismatch")
		})
	}
}

func TestChannelDeliveryNativeInboxLostAcknowledgmentE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_loss")
		})
	}
}

func TestChannelNativeInboxUnknownWriteBlocksReadinessE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_install_loss")
		})
	}
}

func TestChannelNativeInboxReadbackFailureBlocksReadinessE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_readback_failure")
		})
	}
}

func TestChannelNativeInboxForeignCommandsBlockReadinessE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_foreign_commands")
		})
	}
}

func TestChannelNativeInboxDelayedApplyDuringReconnectStartE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:inbox_delayed_apply")
		})
	}
}

func TestChannelDeliveryVerdictAcknowledgmentE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "verdict")
		})
		t.Run(backend+"-deployment", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:verdict")
		})
		t.Run(backend+"-deployment-unheld", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:unheld:verdict")
		})
		if backend == "sqlite" {
			t.Run(backend+"-deployment-rollback", func(t *testing.T) {
				runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:rollback:verdict")
			})
		}
	}
}

func TestChannelDeliveryVerdictAcknowledgmentLossE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:verdict_ack_loss")
		})
	}
}

func TestChannelDeliveryRequiredInputE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "required_input")
		})
		t.Run(backend+"-deployment", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:required_input")
		})
	}
}

func TestChannelDeliveryInvalidTypedInputE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "invalid_input")
		})
		t.Run(backend+"-deployment", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:invalid_input")
		})
	}
}

func TestChannelDeliveryOrderedInputE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:ordered_input")
		})
	}
}

func TestChannelDeliveryOrderedInputRetainedRestartE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "ordered_input_restart")
		})
		t.Run(backend+"-deployment", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:ordered_input_restart")
		})
	}
}

func TestChannelDeliveryCancelInputE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:cancel_input")
		})
	}
}

func TestChannelDeliverySkipFinalOptionalInputE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:skip_input")
		})
	}
}

func TestChannelDeliveryBareInputChooserE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:draft_chooser")
		})
	}
}

func TestChannelDeliveryChooserRetainedAnswerRestartE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "draft_chooser_restart")
		})
		t.Run(backend+"-deployment", func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:draft_chooser_restart")
		})
	}
}

func TestChannelDeliveryQuotedTwoDraftsE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:quoted_two")
		})
	}
}

func TestChannelDeliveryManualResendAfterLostResponseE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:delivery_loss_resend")
		})
	}
}

func TestChannelDeliveryManualResendAfterLostPromptEditE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:edit_loss_resend")
		})
	}
}

func TestChannelDeliverySharedAudienceE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:shared_audience")
		})
	}
}

func TestChannelDeliveryViewFullE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:view_full")
		})
	}
}

func TestChannelDeliveryBacklogSummaryOpenInboxE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:summary_open")
		})
	}
}

func TestChannelDeliveryUncertainNoticeSummaryReadbackE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:notice_uncertainty_readback")
		})
	}
}

func TestChannelDeliveryBacklogOpenInboxAcrossPublicPagesE2E(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:summary_open_many")
		})
	}
}

type telegramNoticeLLMRuntime struct{ telegramPhraseBotLLMRuntime }

func (r telegramNoticeLLMRuntime) ContinueManagedSession(ctx context.Context, session *runtimellm.Session, call runtimellm.ManagedCall) (*runtimellm.Response, error) {
	response, err := r.telegramPhraseBotLLMRuntime.ContinueManagedSession(ctx, session, call)
	if err != nil || len(response.ToolCalls) == 0 {
		return response, err
	}
	response.ToolCalls[0].Name = "notify_human"
	response.ToolCalls[0].Arguments = map[string]any{
		"summary": "Observed ordinary business text",
		"context": map[string]any{"source": "signed Telegram inbound"},
	}
	response.Message.ToolCalls = append([]runtimellm.ToolCall(nil), response.ToolCalls...)
	return response, nil
}

type telegramLongNoticeLLMRuntime struct{ telegramPhraseBotLLMRuntime }

func (r telegramLongNoticeLLMRuntime) ContinueManagedSession(ctx context.Context, session *runtimellm.Session, call runtimellm.ManagedCall) (*runtimellm.Response, error) {
	response, err := r.telegramPhraseBotLLMRuntime.ContinueManagedSession(ctx, session, call)
	if err != nil || len(response.ToolCalls) == 0 {
		return response, err
	}
	response.ToolCalls[0].Name = "notify_human"
	response.ToolCalls[0].Arguments = map[string]any{
		"summary": "Long detail", "context": map[string]any{"trace": strings.Repeat("A", 7500)},
	}
	response.Message.ToolCalls = append([]runtimellm.ToolCall(nil), response.ToolCalls...)
	return response, nil
}

// addElectedDecisionOutcome routes the retire outcome to a customer that a
// second event can construct first.
func addElectedDecisionOutcome(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, "schema.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	schema := string(raw)
	for _, change := range [][2]string{
		{"          advances_to: done\n", "          advances_to: done\n          emit: {event: service.retired, fields: {customer: \"ann\"}}\n"},
		{"inputs:\n", "inputs:\n  - visit.booked\n"},
		{"outputs:\n", "outputs:\n  - visit.booked\n  - service.retired\n"},
		{"connect:\n", "connect:\n  - {event: visit.booked, from: ., to: customers, resolution: select-or-create}\n  - {event: service.retired, from: ., to: customers, resolution: select-or-create}\n"},
	} {
		if strings.Count(schema, change[0]) != 1 {
			t.Fatalf("decision fixture lacks one %q", change[0])
		}
		schema = strings.Replace(schema, change[0], change[1], 1)
	}
	const count = "    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n"
	for name, body := range map[string]string{
		"schema.yaml": schema, "events.yaml": "visit.booked:\n  customer: text\nservice.retired:\n  customer: text\n",
		"customers/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"customers/schema.yaml":   "instance: customer\nstages: []\ninputs: [visit.booked, service.retired]\n",
		"customers/state.yaml":    "customer: text\nseen: 0\n",
		"customers/nodes.yaml":    "desk:\n  visit.booked:\n" + count + "  service.retired:\n" + count,
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
}

// competeForDecisionOutcome constructs the outcome's customer after the pressed
// decision planned it and before that outcome commits. The returned check
// waits for both events and requires the decision to have lost once.
func competeForDecisionOutcome(t *testing.T, rt *runtimepkg.Runtime, endpoint, sourceRoot string, election *firstEventsBarrier) func() {
	t.Helper()
	runs, err := readServedLandingRuns(t.Context(), rt)
	if err != nil || len(runs) != 1 {
		t.Fatalf("landing run=%+v err=%v", runs, err)
	}
	visit := map[string]any{"run_id": runs[0].RunID, "bundle_hash": servedEventPublishFixtureBundleHash(t, sourceRoot), "event_name": "visit.booked",
		"payload": map[string]any{"customer": "ann"}, "idempotency_key": "competing-visit"}
	competed := make(chan struct{})
	go func() {
		defer close(competed)
		election.between(t, func() {
			if response := requestServedJSONRPCWithTimeout(t, endpoint, "event.publish", visit, 30*time.Second); response.Error != nil {
				t.Errorf("competing first event was refused: %+v", response.Error)
			}
		})
	}()
	return func() {
		t.Helper()
		<-competed
		var seen []any
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runs[0].RunID)
			if err != nil {
				t.Fatal(err)
			}
			seen = nil
			for _, instance := range instances {
				if instance.WorkflowName == "customers" {
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, endpoint, "entity.get", map[string]any{"run_id": runs[0].RunID, "entity_id": instance.EntityID}, &entity)
					seen = append(seen, entity.Fields["seen"])
				}
			}
			if len(seen) == 1 && seen[0] == float64(2) || time.Now().After(deadline) {
				break
			}
		}
		if losers, _ := election.outcome(); len(seen) != 1 || seen[0] != float64(2) || losers != 1 {
			t.Fatalf("decision outcome lost: customers=%v losers=%d, want one customer with both events and one loser", seen, losers)
		}
	}
}

func runChannelDeliveryInboundDispositionE2E(t *testing.T, backend, scenario string) {
	t.Helper()
	var takeover *issue3214Takeover
	commandWins := scenario == "deployment:issue3214_command_wins"
	crashTakeover := scenario == "deployment:issue3214_abrupt_restart"
	orderedTakeover := scenario == "deployment:issue3214_ordered_restart" || commandWins
	if strings.HasPrefix(scenario, "deployment:issue3214") {
		if !crashTakeover {
			takeover = installIssue3214Takeover(t)
		}
		scenario = "deployment:verdict"
	}
	deploymentTransport := strings.HasPrefix(scenario, "deployment:")
	scenario = strings.TrimPrefix(scenario, "deployment:")
	unheld := strings.HasPrefix(scenario, "unheld:")
	scenario = strings.TrimPrefix(scenario, "unheld:")
	rollback := strings.HasPrefix(scenario, "rollback:")
	scenario = strings.TrimPrefix(scenario, "rollback:")
	retainedInteraction := scenario == "ordered_input_restart" || scenario == "draft_chooser_restart"
	if retainedInteraction {
		scenario = strings.TrimSuffix(scenario, "_restart")
	}
	nativeInboxScenario := scenario == "inbox" || scenario == "inbox_loss" || scenario == "inbox_restart"
	isolateCLIAPIConfigEnv(t)
	configureStandingLifecycleCredentials(t)
	provider := &telegramapi.Double{}
	var commandApplyArrived <-chan struct{}
	var releaseCommandApply func()
	if scenario == "inbox_delayed_apply" {
		commandApplyArrived, releaseCommandApply = provider.PauseNextCommandApply()
	}
	telegram := httptest.NewServer(provider)
	t.Cleanup(telegram.Close)
	if releaseCommandApply != nil {
		t.Cleanup(releaseCommandApply)
	}
	sourceRoot := writeStandingTelegramServeFixture(t, telegram.URL)
	if unheld {
		disableChannelOnboardingBusinessConsumers(t, sourceRoot)
		path := filepath.Join(sourceRoot, "schema.yaml")
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		writeStandingCandidateFile(t, path, canonicalrouting.WithoutStandingIngressPins(t, string(body)))
	}
	if scenario == "action_pages" || orderedTakeover {
		schemaPath := filepath.Join(sourceRoot, ".", "schema.yaml")
		raw, err := os.ReadFile(schemaPath)
		if err != nil {
			t.Fatal(err)
		}
		var extra strings.Builder
		choices := 9
		if orderedTakeover {
			choices = 1
		}
		for index := 1; index <= choices; index++ {
			fmt.Fprintf(&extra, "        choice%02d:\n          advances_to: done\n", index)
		}
		modified := strings.Replace(string(raw), "        retire:\n          advances_to: done",
			extra.String()+"        retire:\n          advances_to: done", 1)
		if modified == string(raw) {
			t.Fatal("standing Telegram fixture lacked the expected decision outcomes")
		}
		if err := os.WriteFile(schemaPath, []byte(modified), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if scenario == "draft_chooser" || scenario == "quoted_two" {
		sourceRoot = writeMixedStandingTelegramServeFixture(t, telegram.URL)
	}
	if takeover != nil || crashTakeover {
		addIssue3214HandledOutcome(t, sourceRoot)
	}
	// The plain button press also loses the election for its outcome's receiver.
	electedOutcome := scenario == "verdict" && deploymentTransport && !unheld && !rollback && takeover == nil && !crashTakeover
	election := &firstEventsBarrier{}
	if electedOutcome {
		addElectedDecisionOutcome(t, sourceRoot)
		election.expect(1)
		election.install(t)
	}
	if scenario == "required_input" || scenario == "invalid_input" || scenario == "ordered_input" || scenario == "edit_loss_resend" ||
		scenario == "cancel_input" || scenario == "skip_input" || scenario == "draft_chooser" || scenario == "quoted_two" {
		flowNames := []string{"."}
		if scenario == "draft_chooser" || scenario == "quoted_two" {
			flowNames = append(flowNames, "telegram-stopped")
		}
		for _, flowName := range flowNames {
			schemaPath := filepath.Join(sourceRoot, flowName, "schema.yaml")
			raw, err := os.ReadFile(schemaPath)
			if err != nil {
				t.Fatal(err)
			}
			inputType := "text"
			if scenario == "invalid_input" {
				inputType = "integer"
			}
			inputBlock := "reason: {type: " + inputType + ", required: true}\n"
			if scenario == "ordered_input" {
				inputBlock = "zeta: {type: integer, required: true}\nalpha: {type: boolean, required: true}\n"
			} else if scenario == "skip_input" {
				inputBlock = "reason: {type: text, required: false}\n"
			}
			var schema, input yaml.Node
			if err := yaml.Unmarshal(raw, &schema); err != nil {
				t.Fatal(err)
			}
			if err := yaml.Unmarshal([]byte(inputBlock), &input); err != nil {
				t.Fatal(err)
			}
			if len(schema.Content) != 1 || len(input.Content) != 1 {
				t.Fatal("standing Telegram fixture has invalid schema or input document")
			}
			outcome := schema.Content[0]
			for _, key := range []string{"stages", "active", "gate", "outcomes", "retire"} {
				var next *yaml.Node
				if outcome.Kind == yaml.MappingNode {
					for index := 0; index+1 < len(outcome.Content); index += 2 {
						if outcome.Content[index].Value == key {
							next = outcome.Content[index+1]
							break
						}
					}
				}
				if next == nil {
					t.Fatalf("standing Telegram fixture missing %q gate path", key)
				}
				outcome = next
			}
			if outcome.Kind != yaml.MappingNode {
				t.Fatal("standing Telegram retire outcome is not a mapping")
			}
			for index := 0; index+1 < len(outcome.Content); index += 2 {
				if outcome.Content[index].Value == "input" {
					t.Fatal("standing Telegram retire outcome already has input")
				}
			}
			outcome.Content = append(outcome.Content,
				&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "input"}, input.Content[0])
			modified, err := yaml.Marshal(&schema)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(schemaPath, modified, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	publicListener := reserveChannelOnboardingListener(t)
	publicListen := publicListener.Addr().String()
	redirectExternalHosts(t, map[string]string{"hooks.channel-onboarding.test": "http://" + publicListen, "api.telegram.org": telegram.URL})
	var configPath, observerDSN string
	if backend == "postgres" {
		dsn, _, _ := testutil.StartPostgres(t)
		observerDSN = dsn
		configPath = writeChannelOnboardingPostgresRuntimeConfig(t, dsn)
	} else {
		sqlitePath := filepath.Join(t.TempDir(), "channel-inbound.sqlite")
		observerDSN = sqlitePath
		configPath = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, "sqlite", sqlitePath, channelOnboardingHostWorkspaceFields())
	}
	enableChannelOnboardingRecoveryOnStartup(t, configPath)
	opts := cliapp.ServeOptions{
		SourceRoot: sourceRoot, ConfigPath: configPath,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		PublicWebhookBaseURL: "https://hooks.channel-onboarding.test", PublicWebhookListen: publicListen,
		PublicWebhookListener: publicListener, SelfCheck: true,
		WorkspaceBackend: "host", WorkspaceBackendSet: true, TestLLMRuntime: telegramPhraseBotLLMRuntime{},
		StoreMode: backend, StoreModeSet: true,
	}
	var manager *runtimepkg.RuntimeContextManager
	if orderedTakeover {
		opts.TestRuntimeContextsReadyHook = func(m *runtimepkg.RuntimeContextManager) { manager = m }
	}
	if scenario == "notice" || scenario == "notice_ack" || scenario == "shared_audience" || scenario == "summary_open" ||
		scenario == "summary_open_many" || scenario == "delivery_loss_resend" || scenario == "notice_uncertainty_readback" {
		opts.TestLLMRuntime = telegramNoticeLLMRuntime{}
	} else if scenario == "view_full" {
		opts.TestLLMRuntime = telegramLongNoticeLLMRuntime{}
	}
	observation := &channelReconcileObservation{}
	if scenario == "delivery_loss_resend" || scenario == "edit_loss_resend" || scenario == "notice_uncertainty_readback" {
		observation.configure(&opts)
	}
	var registered channelonboarding.Operation
	preconnectionBacklog := deploymentTransport && (scenario == "summary_open" || scenario == "summary_open_many" || scenario == "notice_uncertainty_readback")
	delayedOperatorClaim := preconnectionBacklog || deploymentTransport && scenario == "shared_audience"
	if scenario == "inbox" || delayedOperatorClaim {
		registered = registerChannelFixtureAccount(t, configPath, "bot-token", "420079")
	} else {
		registered = registerChannelFixtureAccount(t, configPath, "bot-token", "420079", provider)
	}
	if delayedOperatorClaim {
		configureChannelFixtureHITL(t, configPath, "420079")
	}
	if scenario == "inbox_install_loss" {
		provider.LoseNextCommandWriteAcknowledgment()
	} else if scenario == "inbox_readback_failure" {
		provider.FailCommandReadbackAfterWrite()
	} else if scenario == "inbox_foreign_commands" {
		if err := provider.SeedCommands("bot-token", map[string]any{"type": "chat", "chat_id": "1001"}, "",
			[]map[string]any{{"command": "foreign", "description": "Foreign owner"}}); err != nil {
			t.Fatal(err)
		}
	}
	var qualificationReader interface {
		ReadNativeInboxQualificationParent(context.Context, channelnative.TransportParent) (channelnative.Qualification, error)
	}
	if deploymentTransport && strings.HasPrefix(scenario, "inbox_") {
		captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
			qualificationReader, _ = p.channelOnboarding.(interface {
				ReadNativeInboxQualificationParent(context.Context, channelnative.TransportParent) (channelnative.Qualification, error)
			})
		})
	}
	process := startServeRuntimeTestProcess(t, opts)
	t.Cleanup(func() { _ = process.stop() })
	process.waitForReadyLine()
	endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
	if unheld {
		var out, errOut lockedBuffer
		if code := cliapp.Execute(t.Context(), channelFixtureArguments(configPath, "channel", "list", "--json", "--api-server", endpoint), &out, &errOut, nil, nil, OpenChannelRegistration); code != 0 {
			t.Fatalf("read unheld account exit=%d err=%s", code, errOut.String())
		}
		var listed struct {
			Accounts []channelonboarding.Result `json:"accounts"`
		}
		if json.Unmarshal([]byte(out.String()), &listed) != nil || len(listed.Accounts) != 1 || listed.Accounts[0].Status == nil ||
			len(listed.Accounts[0].Status.Holders) != 0 {
			t.Fatalf("unheld transport fixture has no exact public zero-holder account: %s", out.String())
		}
	}
	if scenario == "summary_open" || scenario == "summary_open_many" || scenario == "notice_uncertainty_readback" {
		rpcEndpoint := endpoint + "/v1/rpc"
		var identity apiv1.RuntimeIdentityResult
		requireServedJSONRPCResult(t, rpcEndpoint, "runtime.identity", map[string]any{}, &identity)
		if len(identity.SourceArtifacts) != 1 {
			t.Fatalf("preconnection runtime sources = %+v, want one", identity.SourceArtifacts)
		}
		count := 1
		if scenario == "summary_open_many" {
			count = 7
		}
		for index := 0; index < count; index++ {
			body, err := json.Marshal(map[string]any{
				"update_id": 9100 + index,
				"message": map[string]any{
					"message_id": 9100 + index, "text": "ordinary business text",
					"from": map[string]any{"id": 7000},
					"chat": map[string]any{"id": 9001, "type": "private"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			callback, signing, _ := provider.Registration()
			status, response := postProviderAliasUpdate(t, callback, "", signing, string(body))
			var publication standingTelegramPublication
			if status != http.StatusAccepted || json.Unmarshal(response, &publication) != nil || publication.Status != "accepted" ||
				publication.Provider != "telegram" || publication.ProviderEventID != channelFixtureProviderEventID(t, fmt.Sprint(9100+index)) ||
				publication.PublicationID == "" || len(publication.EventIDs) != 2 || len(publication.EventNames) != 2 {
				t.Fatalf("registered Telegram publication status=%d body=%s", status, response)
			}
			var published struct {
				Run operatorread.RunHeader `json:"run"`
			}
			requireServedJSONRPCResult(t, rpcEndpoint, "run.get", map[string]any{"run_id": publication.RunID}, &published)
			if published.Run.BundleHash != identity.SourceArtifacts[0].BundleHash {
				t.Fatalf("preconnection publication changed captured source: %+v", published.Run)
			}
			deadline := time.Now().Add(15 * time.Second)
			for {
				var listed map[string]any
				requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.list", map[string]any{"status": "pending"}, &listed)
				items, _ := listed["items"].([]any)
				notices := 0
				for _, raw := range items {
					item, _ := raw.(map[string]any)
					if item["kind"] == "notice" {
						notices++
					}
				}
				if notices >= index+1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("preconnection notice %d did not commit: %v", index+1, listed)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}
	if delayedOperatorClaim {
		h := &channelOnboardingE2EHarness{registration: registered, opts: opts, provider: provider, endpoint: endpoint, process: process, storeDSN: observerDSN}
		chat, kind := 1001, "private"
		if scenario == "shared_audience" {
			chat, kind = -1001, "group"
		}
		registered = connectDeploymentChannelFixtureOperator(t, h, "bot-token", 901109, chat, 7000, kind)
	}
	if registered.DeploymentRegistration && scenario != "inbox" && !deploymentTransport {
		h := &channelOnboardingE2EHarness{registration: registered, opts: opts, provider: provider, endpoint: endpoint, process: process, storeDSN: observerDSN}
		runRegisteredChannelCLIInbox(t, h, scenario, retainedInteraction)
		process = h.process
		return
	}
	chatID, chatType := int64(1001), "private"
	if scenario == "shared_audience" {
		chatID, chatType = -1001, "group"
	}
	if scenario == "inbox" {
		callback, signing, _ := provider.Registration()
		registrations, confirmations := provider.OnboardingCounts()
		out, errOut := &lockedBuffer{}, &lockedBuffer{}
		restoreInput := installChannelOnboardingCLIInput(t, "bot-token\n")
		code := executeCLI(t.Context(), []string{"--config", configPath, "channel", "connect", "telegram", "--yes", "--client-language", "en",
			"--idempotency-key", "registered-enrollment-refusal", "--api-server", endpoint}, out, errOut, nil)
		restoreInput()
		if code == 0 || !strings.Contains(errOut.String(), "telegram account 420079 is registered to this deployment") || strings.Contains(out.String(), "READY") {
			t.Fatalf("registered account enrollment exit=%d out=%s err=%s", code, out.String(), errOut.String())
		}
		var refused channelonboarding.Result
		// The public idempotency owner returns the same terminal operation;
		// channel list intentionally omits failed enrollment attempts.
		requireServedJSONRPCResult(t, endpoint+"/v1/rpc", "channel.onboarding_start", map[string]any{
			"provider": "telegram", "verb": "connect", "save_proof": true, "client_language": "en",
			"idempotency_key": "registered-enrollment-refusal", "provider_credential": "bot-token",
		}, &refused)
		if refused.Operation.OperationID == "" || refused.Operation.Provider != "telegram" || refused.Operation.DeploymentRegistration ||
			!strings.HasSuffix(refused.Operation.TargetSelector, ":telegram") || refused.Operation.Phase != channelonboarding.PhaseFailed ||
			refused.Operation.FailureCode != "registered_account_enrollment_refused" || refused.Operation.ActivationRevision != 0 || refused.IdentityOperation != nil {
			t.Fatalf("runtime enrollment was not a typed non-executable refusal: %+v", refused.Operation)
		}
		afterCallback, afterSigning, _ := provider.Registration()
		afterRegistrations, afterConfirmations := provider.OnboardingCounts()
		if afterCallback != callback || afterSigning != signing || afterRegistrations != registrations || afterConfirmations != confirmations {
			t.Fatal("refused enrollment replaced the registered receiver or sent a confirmation")
		}
		status, response := postProviderAliasUpdate(t, callback, "", signing, `{"update_id":9991,"message":{"message_id":91,"from":{"id":9001},"chat":{"id":9001,"type":"private"},"text":"customer after refused enrollment"}}`)
		var publication standingTelegramPublication
		if status != http.StatusAccepted || json.Unmarshal(response, &publication) != nil || len(publication.EventIDs) != 2 {
			t.Fatalf("refused enrollment disturbed held-account customer ingress: status=%d body=%s", status, response)
		}
		return
	}
	connectedOperationID := registered.OperationID
	if !deploymentTransport {
		connected := runChannelOnboardingCLIJourney(t, configPath, endpoint, provider, "connect", "bot-token", chatID, chatType, 0)
		connectedOperationID = connected.Operation.OperationID
	}
	var preRestartDeliveries int
	if scenario == "inbox_restart" && deploymentTransport {
		requireDeploymentLocaleRevisionRPC(t, endpoint+"/v1/rpc", registered)
	}
	if scenario == "inbox_restart" || scenario == "inbox_restart_mismatch" {
		deadline := time.Now().Add(15 * time.Second)
		for provider.Delivery(1) == nil {
			if time.Now().After(deadline) {
				t.Fatal("initial card was not delivered before served restart")
			}
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(250 * time.Millisecond)
		_, preRestartDeliveries = provider.Counts()
		if code := process.stop(); code != 0 {
			t.Fatalf("first serve exited %d: %s", code, process.outputString())
		}
		if scenario == "inbox_restart_mismatch" {
			if err := provider.SeedCommands("bot-token", map[string]any{"type": "chat", "chat_id": "1001"}, "",
				[]map[string]any{{"command": "foreign", "description": "Foreign owner"}}); err != nil {
				t.Fatal(err)
			}
		}
		process = startServeRuntimeTestProcess(t, opts)
		process.waitForReadyLine()
		endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
		if scenario == "inbox_restart_mismatch" {
			time.Sleep(5500 * time.Millisecond)
			_, after := provider.Counts()
			if after != preRestartDeliveries || len(provider.CommandWrites()) != 1 {
				t.Fatalf("conflicting retired command was reused or overwritten: deliveries=%d before=%d writes=%v",
					after, preRestartDeliveries, provider.CommandWrites())
			}
			return
		}
	}
	if scenario == "shared_audience" {
		callbackURL, signing, _ := provider.Registration()
		proveChannelSharedAudience(t, provider, callbackURL, signing)
		return
	}
	if scenario == "inbox_delayed_apply" {
		select {
		case <-commandApplyArrived:
		case <-time.After(15 * time.Second):
			t.Fatal("native setting write did not launch")
		}
		h := &channelOnboardingE2EHarness{registration: registered, opts: opts, provider: provider, endpoint: endpoint, process: process, storeDSN: observerDSN}
		logoutDeploymentChannelFixtureAccount(t, h)
		var delayedParent channelnative.TransportParent
		h.registration = connectDeploymentChannelFixtureOperator(t, h, "bot-token", 901209, 1002, 7002, "private", func() {
			var out, errOut lockedBuffer
			if code := cliapp.Execute(t.Context(), channelFixtureArguments(configPath, "channel", "list", "--api-server", endpoint, "--json"), &out, &errOut, nil, nil, OpenChannelRegistration); code != 0 {
				t.Fatalf("read pending successor exit=%d err=%s", code, errOut.String())
			}
			var pending struct {
				Accounts []channelonboarding.Result `json:"accounts"`
			}
			if json.Unmarshal([]byte(out.String()), &pending) != nil || len(pending.Accounts) != 1 ||
				pending.Accounts[0].Operation.OperationID == registered.OperationID ||
				pending.Accounts[0].Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity ||
				pending.Accounts[0].IdentityOperation == nil || pending.Accounts[0].IdentityOperation.State != operatorchannel.StateAwaitingClaim {
				t.Fatalf("deployment successor did not require its own ceremony: %s", out.String())
			}
			if writes := provider.CommandWrites(); len(writes) != 0 {
				t.Fatalf("replacement wrote before delayed predecessor release: %v", writes)
			}
			reader := openChannelFixtureObservation(t, backend, observerDSN)
			parent, err := reader.NativeConsumerParent(t.Context(), registered.OperationID, false)
			if err != nil || qualificationReader == nil || parent.ID != registered.OperationID || parent.Revision != registered.Revision {
				t.Fatalf("launched predecessor lost exact parent evidence: %+v err=%v", parent, err)
			}
			delayedParent = parent
			qualification, err := qualificationReader.ReadNativeInboxQualificationParent(t.Context(), parent)
			if err != nil || qualification.State == channelnative.QualificationQualified {
				t.Fatalf("retired predecessor became usable before settlement: %+v err=%v", qualification, err)
			}
			releaseCommandApply()
		})
		reader := openChannelFixtureObservation(t, backend, observerDSN)
		var qualification channelnative.Qualification
		deadline := time.Now().Add(15 * time.Second)
		for {
			writes := provider.CommandWrites()
			byChat := map[string]int{}
			for _, write := range writes {
				scope, _ := write["scope"].(map[string]any)
				if scope["type"] != "chat" {
					t.Fatalf("replacement used a non-chat command scope: %v", writes)
				}
				byChat[fmt.Sprint(scope["chat_id"])]++
			}
			cardDelivered := false
			for index := 0; ; index++ {
				delivery := provider.Delivery(index)
				if delivery == nil {
					break
				}
				if strings.HasPrefix(fmt.Sprint(delivery["text"]), "Retire service") {
					if fmt.Sprint(delivery["chat_id"]) != "1002" {
						t.Fatalf("retired operator received a decision card: %v", delivery)
					}
					cardDelivered = true
				}
			}
			// Logout ends the predecessor's authority; the new destination must
			// qualify its own installation rather than inherit a cumulative write.
			if len(writes) == 2 && byChat["1001"] == 1 && byChat["1002"] == 1 && cardDelivered {
				parent, err := reader.NativeConsumerParent(t.Context(), h.registration.OperationID, false)
				if err != nil || parent.ID != h.registration.OperationID || parent.Revision != h.registration.Revision {
					t.Fatalf("fresh installation lost its own parent: %+v err=%v", parent, err)
				}
				qualification, err = qualificationReader.ReadNativeInboxQualificationParent(t.Context(), parent)
				if err != nil {
					t.Fatal(err)
				}
				if qualification.State == channelnative.QualificationQualified {
					t.Logf("delayed native writes by physical scope: %v; fresh parent independently qualified; card delivered only to new operator", byChat)
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("delayed predecessor did not converge: writes=%v card=%v fresh_qualification=%+v", writes, cardDelivered, qualification)
			}
			time.Sleep(20 * time.Millisecond)
		}
		retiredQualification, err := qualificationReader.ReadNativeInboxQualificationParent(t.Context(), delayedParent)
		if err != nil || retiredQualification.State == channelnative.QualificationQualified {
			t.Fatalf("late physical apply revived the retired parent's qualification: %+v err=%v", retiredQualification, err)
		}
		return
	}
	if scenario == "inbox_install_loss" || scenario == "inbox_readback_failure" || scenario == "inbox_foreign_commands" {
		time.Sleep(5500 * time.Millisecond)
		wantWrites := 1
		if scenario == "inbox_foreign_commands" {
			wantWrites = 0
		}
		if writes := provider.CommandWrites(); len(writes) != wantWrites {
			t.Fatalf("non-usable native setting caused %d writes, want %d: %v", len(writes), wantWrites, writes)
		}
		reader := openChannelFixtureObservation(t, backend, observerDSN)
		parent, err := reader.NativeConsumerParent(t.Context(), connectedOperationID, false)
		if err != nil || parent.ID != registered.OperationID || parent.Revision != registered.Revision || qualificationReader == nil {
			t.Fatalf("native fault lacks its original deployment parent: %+v err=%v", parent, err)
		}
		qualification, err := qualificationReader.ReadNativeInboxQualificationParent(t.Context(), parent)
		if err != nil || qualification.State != channelnative.QualificationInvalid || qualification.SettingID == "" || qualification.SettingGeneration <= 0 {
			t.Fatalf("non-usable native setting lost exact qualification refusal: %+v err=%v", qualification, err)
		}
		if scenario == "inbox_readback_failure" {
			if reads, failures := provider.CommandReadbackCounts(); failures == 0 {
				t.Fatalf("native readback failure cut was not reached: readbacks=%d failures=%d", reads, failures)
			}
		}
		return
	}
	if scenario == "summary_open" || scenario == "summary_open_many" {
		callbackURL, signing, _ := provider.Registration()
		count := 1
		if scenario == "summary_open_many" {
			count = 7
		}
		proveChannelBacklogSummaryOpenInbox(t, provider, callbackURL, signing, count)
		return
	}
	cardMessages := map[string]int{}
	if scenario == "draft_chooser" || scenario == "quoted_two" || scenario == "notice_uncertainty_readback" {
		reader := openChannelFixtureObservation(t, backend, observerDSN)
		h := &channelOnboardingE2EHarness{process: process, endpoint: endpoint}
		cardMessages["."] = waitObservedChannelCardMessage(t, h, reader, ".")
		if scenario == "draft_chooser" || scenario == "quoted_two" {
			cardMessages["telegram-stopped"] = waitObservedChannelCardMessage(t, h, reader, "telegram-stopped")
			if cardMessages["."] == cardMessages["telegram-stopped"] {
				t.Fatal("independent standing cards share one provider message")
			}
		}
	}
	inputText := "ordinary business text"
	if nativeInboxScenario {
		deadline := time.Now().Add(15 * time.Second)
		for {
			for _, write := range provider.CommandWrites() {
				scope, _ := write["scope"].(map[string]any)
				if scope["type"] != "chat" || fmt.Sprint(scope["chat_id"]) != "1001" {
					continue
				}
				commands, _ := write["commands"].([]map[string]any)
				if len(commands) == 1 {
					inputText = "/" + fmt.Sprint(commands[0]["command"])
					break
				}
			}
			if inputText != "ordinary business text" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("native Open inbox command was not installed: %v", provider.CommandWrites())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if scenario == "inbox_loss" {
		deadline := time.Now().Add(15 * time.Second)
		for provider.Delivery(1) == nil {
			if time.Now().After(deadline) {
				t.Fatal("initial card delivery did not settle before loss probe")
			}
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(250 * time.Millisecond)
		provider.LoseNextDeliveryAcknowledgment()
	}
	var preconnectionNoticeID string
	if scenario == "notice_uncertainty_readback" {
		preconnectionNoticeID = onlyPublicChannelNoticeID(t, endpoint+"/v1/rpc", "")
		channelUncertaintySummaryEntry(t, provider)
	}
	if scenario == "delivery_loss_resend" || scenario == "notice_uncertainty_readback" {
		deadline := time.Now().Add(15 * time.Second)
		for provider.Delivery(1) == nil {
			if time.Now().After(deadline) {
				t.Fatal("initial card delivery did not settle before notice loss probe")
			}
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(250 * time.Millisecond)
		provider.LoseNextDeliveryAcknowledgment()
	}
	callbackURL, signing, _ := provider.Registration()
	if takeover != nil || crashTakeover {
		reader := openChannelFixtureObservation(t, backend, observerDSN)
		run := observedChannelLanding(t, &channelOnboardingE2EHarness{process: process}, ".")
		if crashTakeover {
			if code := process.stop(); code != 0 {
				t.Fatalf("setup stop exited %d", code)
			}
			takeover = startIssue3214Crash(t, opts, telegram.URL)
			endpoint = takeover.crash.endpoint(t)
		}
		var first, second string
		if orderedTakeover {
			takeover.beforeRelease = func() {
				if err := manager.SealInboundExecution(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
		}
		if orderedTakeover || crashTakeover {
			takeover.restart = func(card issue3214Card) string {
				if commandWins {
					h := &channelOnboardingE2EHarness{opts: opts, endpoint: endpoint}
					registeredChannelMailboxCLI(t, h, true, "decide", card.CardID, "retire")
				}
				if code := process.stop(); code != 0 {
					t.Fatalf("takeover fixture stop exited %d", code)
				}
				for _, event := range []string{first, second} {
					if event == "" {
						continue
					}
					if n, state, _, err := reader.ProviderActionDisposition(t.Context(), event); err != nil || n != 1 || state != "pending" {
						t.Fatalf("input was not retained pending across stop: %d %s %v", n, state, err)
					}
				}
				process = startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				return "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			}
		}
		expectVerdict := "retire"
		decided := observeIssue3214Takeover(t, takeover, endpoint+"/v1/rpc", run.RunID, reader, func(card issue3214Card) string {
			if crashTakeover {
				callbackURL, signing, _ = provider.Registration()
			}
			message := waitObservedChannelReceipt(t, reader, card.CardID)
			token, ok := telegramCallbackToken(provider.Delivery(message-1), "Retire")
			if !ok {
				t.Fatalf("no real Telegram Retire button on the selected card: %v", provider.Delivery(message-1))
			}
			before := len(provider.Acknowledgments())
			_, sends := provider.Counts()
			edits := len(provider.Edits())
			const update = 32140001
			post := func(update int, quote bool, callbackID string) string {
				from, chat := map[string]any{"id": 7000}, map[string]any{"id": 1001, "type": "private"}
				payload := map[string]any{"update_id": update}
				if quote {
					payload["message"] = map[string]any{"message_id": update, "from": from, "chat": chat,
						"text": "Choice01", "reply_to_message": map[string]any{"message_id": message}}
				} else {
					payload["callback_query"] = map[string]any{"id": callbackID, "from": from, "data": token,
						"message": map[string]any{"message_id": message, "chat": chat}}
				}
				postChannelTelegramOperatorUpdate(t, callbackURL, signing, payload)
				return channelFixtureProviderEventID(t, fmt.Sprint(update))
			}
			firstUpdate, secondUpdate := update, update+1
			firstQuote := orderedTakeover && backend == "sqlite"
			if firstQuote && !commandWins {
				expectVerdict = "choice01"
			}
			if orderedTakeover {
				publication := func(id int) string {
					return uuid.NewSHA1(uuid.MustParse(registered.OperationID), []byte("deployment-operator-input:"+channelFixtureProviderEventID(t, fmt.Sprint(id)))).String()
				}
				if (publication(firstUpdate) > publication(secondUpdate)) != firstQuote {
					firstUpdate, secondUpdate = secondUpdate, firstUpdate
				}
			}
			first = post(firstUpdate, firstQuote, "issue3214-press")
			state := observeIssue3214Action(t, reader, first)
			if crashTakeover && state != "pending" {
				t.Fatalf("abrupt end did not capture a pending press: %s", state)
			}
			if orderedTakeover {
				second = post(secondUpdate, !firstQuote, "issue3214-press")
				if got := observeIssue3214Action(t, reader, second); state != "pending" || got != "pending" {
					t.Fatalf("two original inputs not pending: %s, %s", state, got)
				}
				var out, errorOut lockedBuffer
				code := cliapp.Execute(t.Context(), channelFixtureArguments(configPath, "mailbox", "decide", card.CardID, "retire", "--api-server", endpoint), &out, &errorOut, nil, nil, OpenChannelRegistration)
				if code != cliapp.CLIExitRuntime || out.String() != "" || !strings.Contains(errorOut.String(), "SELECTED_FORK_CONTROL_UNSUPPORTED: This fork is still finishing the work it took over from its source run. Nothing was changed. Try again later.") {
					t.Fatalf("mailbox takeover refusal exit=%d output=%q error=%q", code, out.String(), errorOut.String())
				}
			}
			acks := provider.Acknowledgments()
			_, afterSends := provider.Counts()
			t.Logf("Telegram action=%s callback acknowledgments=%v new sends=%d new edits=%d", state, acks[before:], afterSends-sends, len(provider.Edits())-edits)
			return state
		})
		if (orderedTakeover || crashTakeover) && decided.Verdict != expectVerdict {
			t.Fatalf("decision verdict %q, want %q", decided.Verdict, expectVerdict)
		}
		if orderedTakeover || crashTakeover {
			for index, event := range []string{first, second} {
				if event == "" {
					continue
				}
				applied, got := index == 0 && !commandWins, observeIssue3214Action(t, reader, event)
				if applied && got != "applied" || !applied && got != "stale" && got != "rejected" {
					t.Fatalf("input %d settled as %s; expected applied=%t", index, got, applied)
				}
			}
		}
		return
	}
	var restartInteraction func() (string, string)
	if retainedInteraction {
		restartInteraction = func() (string, string) {
			if code := process.stop(); code != 0 {
				t.Fatalf("interaction restart exited %d: %s", code, process.outputString())
			}
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			callback, secret, _ := provider.Registration()
			return callback, secret
		}
	}
	if scenario == "action_pages" {
		proveChannelPagedCardActions(t, provider, callbackURL, signing)
		return
	}
	update := map[string]any{
		"update_id": time.Now().UnixMilli(),
		"message": map[string]any{
			"message_id": 9101, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": inputText,
		},
	}
	if deploymentTransport && !nativeInboxScenario {
		update["message"].(map[string]any)["from"] = map[string]any{"id": 9001}
		update["message"].(map[string]any)["chat"] = map[string]any{"id": 9001, "type": "private"}
	}
	if scenario == "verdict" || scenario == "verdict_ack_loss" || scenario == "required_input" || scenario == "invalid_input" || scenario == "edit_loss_resend" ||
		scenario == "ordered_input" || scenario == "cancel_input" || scenario == "skip_input" || scenario == "draft_chooser" || scenario == "quoted_two" {
		cardMessageID := 2
		if deploymentTransport {
			reader := openChannelFixtureObservation(t, backend, observerDSN)
			cardMessageID = waitObservedChannelCardMessage(t, &channelOnboardingE2EHarness{process: process, endpoint: endpoint}, reader, ".")
		}
		if scenario == "quoted_two" || scenario == "draft_chooser" {
			cardMessageID = cardMessages["."]
		}
		deadline := time.Now().Add(15 * time.Second)
		for provider.Delivery(cardMessageID-1) == nil {
			if time.Now().After(deadline) {
				t.Fatal("card was not delivered before callback")
			}
			time.Sleep(20 * time.Millisecond)
		}
		cardMessage := provider.Delivery(cardMessageID - 1)
		markup, ok := cardMessage["reply_markup"].(map[string]any)
		if !ok {
			t.Fatalf("card has no callback controls: %v", cardMessage)
		}
		rows, ok := markup["inline_keyboard"].([]any)
		if !ok || len(rows) == 0 {
			t.Fatalf("card has no callback rows: %v", markup)
		}
		row, ok := rows[0].([]any)
		if !ok || len(row) == 0 {
			t.Fatalf("card has no first callback row: %v", rows)
		}
		control, ok := row[0].(map[string]any)
		if !ok || fmt.Sprint(control["callback_data"]) == "" {
			t.Fatalf("card has no callback token: %v", row)
		}
		update = map[string]any{
			"update_id": time.Now().UnixMilli(),
			"callback_query": map[string]any{
				"id": "callback-9102", "from": map[string]any{"id": 7000},
				"message": map[string]any{"message_id": cardMessageID, "chat": map[string]any{"id": 1001, "type": "private"}},
				"data":    control["callback_data"],
			},
		}
		if scenario == "verdict_ack_loss" {
			provider.LoseNextCallbackAcknowledgment()
		}
		if scenario == "edit_loss_resend" {
			provider.LoseNextEditAcknowledgment()
		}
	}
	requestBody, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	if unheld {
		selected := servedparity.BackendDefaultSQLite
		if backend == "postgres" {
			selected = servedparity.BackendExplicitPostgres
		}
		proveUnheldNonOperatorIsolation(t, &channelOnboardingE2EHarness{backend: selected, opts: cliapp.ServeOptions{ConfigPath: configPath},
			process: process, endpoint: endpoint, storeDSN: observerDSN}, registered, provider, callbackURL, signing, update)
	}
	if rollback {
		rt := servedTestProcessRuntime(t, process)
		proveDeploymentCallbackRollback(t, worklifetime.WithProcess(t.Context(), rt.Options.ProcessWorkOwner), rt.Bus.Store(), provider, callbackURL, signing, update, requestBody)
	}
	var requireElected func()
	if electedOutcome {
		requireElected = competeForDecisionOutcome(t, servedTestProcessRuntime(t, process), endpoint+"/v1/rpc", sourceRoot, election)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, callbackURL, strings.NewReader(string(requestBody)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Telegram-Bot-Api-Secret-Token", signing)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	_, operatorCallback := update["callback_query"]
	deploymentCallback := deploymentTransport && (operatorCallback || nativeInboxScenario)
	if deploymentCallback && (response.StatusCode != http.StatusOK || len(responseBody) != 0) {
		t.Fatalf("deployment callback admission status=%d body=%s", response.StatusCode, responseBody)
	}
	if !deploymentCallback && response.StatusCode != http.StatusAccepted {
		t.Fatalf("business text admission status=%d body=%s", response.StatusCode, responseBody)
	}
	var admitted struct {
		EventNames []string `json:"event_names"`
	}
	if err := json.Unmarshal(responseBody, &admitted); !deploymentCallback && err != nil {
		t.Fatal(err)
	}
	if scenario == "view_full" {
		if len(admitted.EventNames) == 0 {
			t.Fatal("view-full source did not enter the business flow")
		}
		proveChannelViewFullCallbackPages(t, provider, callbackURL, signing, endpoint+"/v1/rpc")
		return
	}
	if scenario == "notice_ack" {
		if len(admitted.EventNames) == 0 {
			t.Fatal("notice source did not enter the business flow")
		}
		proveChannelNoticeAcknowledgment(t, provider, callbackURL, signing, endpoint+"/v1/rpc")
		return
	}
	if scenario == "delivery_loss_resend" {
		if len(admitted.EventNames) == 0 {
			t.Fatal("lost-response notice source did not enter the business flow")
		}
		proveChannelManualResendAfterLostNotice(t, provider, callbackURL, signing, observation)
		return
	}
	if scenario == "notice_uncertainty_readback" {
		if len(admitted.EventNames) == 0 {
			t.Fatal("uncertain notice source did not enter the business flow")
		}
		proveChannelUncertainNoticeReadback(t, provider, backend, observerDSN, endpoint+"/v1/rpc", preconnectionNoticeID, observation, func() {
			if code := process.stop(); code != 0 {
				t.Fatalf("uncertain notice restart exited %d: %s", code, process.outputString())
			}
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
		})
		return
	}
	if scenario == "edit_loss_resend" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("lost prompt edit callback escaped into business events: %v", admitted.EventNames)
		}
		proveChannelEditLossResendQuotedInput(t, provider, callbackURL, signing, observation)
		return
	}
	if scenario == "required_input" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelRequiredInputText(t, provider, callbackURL, signing)
		return
	}
	if scenario == "invalid_input" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("typed draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelInvalidInputText(t, provider, callbackURL, signing)
		return
	}
	if scenario == "ordered_input" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("ordered draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelOrderedInputText(t, provider, callbackURL, signing, restartInteraction)
		return
	}
	if scenario == "cancel_input" || scenario == "skip_input" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelInputControl(t, provider, callbackURL, signing, scenario)
		return
	}
	if scenario == "draft_chooser" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelBareInputChooser(t, provider, callbackURL, signing, cardMessages["telegram-stopped"], cardMessages["."], restartInteraction)
		return
	}
	if scenario == "quoted_two" {
		if len(admitted.EventNames) != 0 {
			t.Fatalf("quoted-draft begin leaked business events: %v", admitted.EventNames)
		}
		proveChannelQuotedTwoDrafts(t, provider, callbackURL, signing, cardMessages["telegram-stopped"], cardMessages["."])
		return
	}
	if (nativeInboxScenario || scenario == "verdict" || scenario == "verdict_ack_loss") && len(admitted.EventNames) != 0 {
		t.Fatalf("native inbox entry leaked into business events: %v", admitted.EventNames)
	}
	if !nativeInboxScenario && scenario != "verdict" && scenario != "verdict_ack_loss" && len(admitted.EventNames) == 0 {
		t.Fatalf("ordinary text was consumed without a business event: status=%d events=%v", response.StatusCode, admitted.EventNames)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		if (scenario == "verdict" || scenario == "verdict_ack_loss") && len(provider.Acknowledgments()) > 0 && len(provider.Edits()) > 0 {
			if requireElected != nil {
				requireElected()
				acknowledgments, edits := provider.Acknowledgments(), provider.Edits()
				if len(acknowledgments) != 1 || acknowledgments[0]["text"] != nil || len(edits) != 1 ||
					!strings.Contains(fmt.Sprint(edits[0]["text"]), "\nDecision: retire\n") || fmt.Sprint(edits[0]["reply_markup"]) != "map[inline_keyboard:[]]" {
					t.Fatalf("elected decision answered the person with acknowledgments=%v edits=%v", acknowledgments, edits)
				}
			}
			if deploymentTransport {
				reader, err := storetest.OpenChannelObservation(backend, observerDSN)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reader.Close() }()
				requireDeploymentEffectActivity(t, reader,
					"serve_registration", "channel_native_setting", "channel_delivery", "channel_action_ack")
			}
			if scenario == "verdict_ack_loss" {
				time.Sleep(2300 * time.Millisecond)
				if got := len(provider.Acknowledgments()); got != 1 {
					t.Fatalf("lost callback acknowledgment was sent %d times", got)
				}
			}
			return
		}
		for index := 1; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			message := fmt.Sprint(delivery["text"])
			if nativeInboxScenario && fmt.Sprint(delivery["chat_id"]) == "1001" &&
				strings.HasPrefix(message, "Inbox\nUnread notices: ") && strings.Contains(message, "Retire service") {
				if scenario == "inbox_restart" {
					time.Sleep(time.Second)
					_, after := provider.Counts()
					if after != preRestartDeliveries+1 {
						t.Fatalf("served restart resent a card or lost inbox response: before=%d after=%d", preRestartDeliveries, after)
					}
				}
				if scenario == "inbox_loss" {
					_, before := provider.Counts()
					time.Sleep(2500 * time.Millisecond)
					_, after := provider.Counts()
					if after != before {
						t.Fatalf("uncertain native inbox response was resent: before=%d after=%d", before, after)
					}
				}
				return
			}
			businessChat := "1001"
			if deploymentTransport && scenario == "business" {
				businessChat = "9001"
			}
			if fmt.Sprint(delivery["chat_id"]) == businessChat && strings.Contains(message, "ordinary business text") {
				if scenario == "notice" && !strings.Contains(message, "Observed ordinary business text") {
					continue
				}
				if !nativeInboxScenario {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s flow did not answer %q; deliveries=%v acknowledgments=%v edits=%v", scenario, inputText, provider.Delivery(1), provider.Acknowledgments(), provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveUnheldNonOperatorIsolation(t *testing.T, h *channelOnboardingE2EHarness, registered channelonboarding.Operation,
	provider *telegramapi.Double, callback, signing string, operatorUpdate map[string]any) {
	t.Helper()
	read := func() channelonboarding.Result {
		var out, errOut lockedBuffer
		code := cliapp.Execute(t.Context(), []string{"--config", h.opts.ConfigPath, "channel", "list", "--json", "--api-server", h.endpoint},
			&out, &errOut, nil, nil, OpenChannelRegistration)
		var listed struct {
			Accounts []channelonboarding.Result `json:"accounts"`
		}
		if code != 0 || json.Unmarshal([]byte(out.String()), &listed) != nil || len(listed.Accounts) != 1 {
			t.Fatalf("unheld account observation exit=%d out=%s err=%s", code, out.String(), errOut.String())
		}
		current := listed.Accounts[0]
		if current.Operation.OperationID != registered.OperationID || current.Status == nil || len(current.Status.Holders) != 0 || current.Status.Unclaimed != nil ||
			current.Connection != nil && current.Connection.Unclaimed != nil || strings.Contains(out.String(), "account_unclaimed") {
			t.Fatal("unheld Telegram acquired a count or holder", out.String())
		}
		return current
	}
	before := read()
	beforeCards := receptionistPendingMailbox(t, h)
	reader := openChannelFixtureObservation(t, string(h.backend), h.storeDSN)
	entries, err := reader.CountEntryIntents(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	plain := `{"update_id":84531,"message":{"message_id":84531,"from":{"id":84531},"chat":{"id":84531,"type":"private"},"text":"unheld customer must not acquire authority"}}`
	status, body := postProviderAliasUpdate(t, callback, "", signing, plain)
	if status != http.StatusNotFound {
		t.Fatalf("unheld customer received business admission: status=%d body=%s", status, body)
	}
	original := operatorUpdate["callback_query"].(map[string]any)
	foreign := map[string]any{"update_id": 84532, "callback_query": map[string]any{
		"id": "unheld-foreign-84532", "from": map[string]any{"id": 84532},
		"message": original["message"], "data": original["data"],
	}}
	acknowledgments := len(provider.Acknowledgments())
	if names := postChannelTelegramOperatorUpdate(t, callback, signing, foreign); len(names) != 0 {
		t.Fatal("unheld foreign action acquired business authority", names)
	}
	waitReceptionistActionRejection(t, h, "84532")
	if len(provider.Acknowledgments()) != acknowledgments || !reflect.DeepEqual(beforeCards, receptionistPendingMailbox(t, h)) {
		t.Fatal("unheld foreign input acknowledged or changed an operator card")
	}
	after := read()
	if !reflect.DeepEqual(before.Operation, after.Operation) || !reflect.DeepEqual(before.IdentityOperation, after.IdentityOperation) ||
		!reflect.DeepEqual(before.Binding, after.Binding) {
		t.Fatal("unheld non-operator input changed registration or operator authority")
	}
	if afterEntries, err := reader.CountEntryIntents(t.Context()); err != nil || afterEntries != entries {
		t.Fatalf("unheld non-operator input created business entries: %d -> %d, err=%v", entries, afterEntries, err)
	}
}

func requireDeploymentLocaleRevisionRPC(t *testing.T, endpoint string, registered channelonboarding.Operation) {
	t.Helper()
	params := func(language string, revision any) map[string]any {
		return map[string]any{"scope": "deployment", "provider": "telegram", "operation_id": registered.OperationID,
			"client_language": language, "expected_locale_revision": revision}
	}
	for _, invalid := range []struct {
		value any
		code  int
	}{{-1, -32602}, {1.5, -32602}, {true, -32602}, {"1", -32602}, {1e30, -32600}} {
		response := requestServedJSONRPC(t, endpoint, "channel.onboarding_retry", params("fr", invalid.value))
		if response.Error == nil || response.Error.Code != invalid.code {
			t.Fatal("served deployment accepted an invalid locale revision", invalid.value, response.Error)
		}
	}
	var french, english channelonboarding.Result
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", params("fr", registered.ClientLocaleRevision), &french)
	if french.Operation.ClientLanguage != "fr" || french.Operation.ClientLocaleRevision != registered.ClientLocaleRevision+1 || french.Operation.Revision != registered.Revision {
		t.Fatal("served JSON-number locale update changed its operation or lost its revision", french.Operation)
	}
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", params("en", french.Operation.ClientLocaleRevision), &english)
	stale := requestServedJSONRPC(t, endpoint, "channel.onboarding_retry", params("fr", registered.ClientLocaleRevision))
	body, err := json.Marshal(stale.Error)
	if stale.Error == nil || err != nil || !strings.Contains(string(body), apiv1.ChannelRevisionConflictCode) {
		t.Fatal("served deployment did not retain the exact stale-locale refusal", stale.Error)
	}
	var unchanged channelonboarding.Result
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"scope": "deployment",
		"provider": "telegram", "operation_id": registered.OperationID}, &unchanged)
	if unchanged.Operation.ClientLanguage != "en" || unchanged.Operation.ClientLocaleRevision != english.Operation.ClientLocaleRevision || unchanged.Operation.Revision != registered.Revision {
		t.Fatal("stale locale revision changed current deployment state", unchanged.Operation)
	}
}

func proveDeploymentCallbackRollback(t *testing.T, ctx context.Context, selected any, provider *telegramapi.Double, callback, signing string, update map[string]any, body []byte) {
	t.Helper()
	id := channelFixtureProviderEventID(t, fmt.Sprint(update["update_id"]))
	// Inject only an abort after the genuine owner inserts this occurrence.
	// Neither the authenticated input nor its authority is manufactured.
	fault, err := storetest.OpenChannelCallbackRollbackFault(ctx, selected, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := fault.Close(); err != nil {
			t.Error(err)
		}
	}()
	acks := len(provider.Acknowledgments())
	status, _ := postProviderAliasUpdate(t, callback, "", signing, string(body))
	if status != http.StatusServiceUnavailable {
		t.Fatalf("aborted deployment callback status=%d", status)
	}
	token := update["callback_query"].(map[string]any)["data"].(string)
	evidence, err := fault.ReadEvidence(t.Context())
	if err != nil || evidence.Actions != 0 || evidence.Acknowledgments != 0 {
		t.Fatalf("aborted deployment callback retained mutation evidence: actions=%d acknowledgments=%d err=%v", evidence.Actions, evidence.Acknowledgments, err)
	}
	if len(provider.Acknowledgments()) != acks {
		t.Fatal("aborted deployment callback caused an external acknowledgment")
	}
	state, err := fault.CardState(t.Context(), token)
	if err != nil || state != "pending" {
		t.Fatalf("aborted callback changed its card: state=%s err=%v", state, err)
	}
}

func proveChannelPagedCardActions(t *testing.T, provider *telegramapi.Double, callbackURL, signing string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var card map[string]any
	for card == nil {
		card = provider.Delivery(1)
		if card != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("oversized card was not delivered: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	controls := func(message map[string]any) (map[string]string, int) {
		t.Helper()
		markup, _ := message["reply_markup"].(map[string]any)
		rows, _ := markup["inline_keyboard"].([]any)
		found := make(map[string]string)
		for _, raw := range rows {
			row, _ := raw.([]any)
			for _, item := range row {
				button, _ := item.(map[string]any)
				found[fmt.Sprint(button["text"])] = fmt.Sprint(button["callback_data"])
			}
		}
		return found, len(rows)
	}
	first, firstRows := controls(card)
	if firstRows != 8 || first["More choices"] == "" || first["Choice01"] == "" {
		t.Fatalf("first action page was not selected to Telegram capacity: %v", card)
	}
	sequence := int64(0)
	tap := func(token string) {
		t.Helper()
		sequence++
		if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
			"update_id": time.Now().UnixMilli() + sequence*1000,
			"callback_query": map[string]any{
				"id": fmt.Sprintf("paged-card-%d", sequence), "from": map[string]any{"id": 7000},
				"message": map[string]any{"message_id": 2, "chat": map[string]any{"id": 1001, "type": "private"}},
				"data":    token,
			},
		}); len(admitted) != 0 {
			t.Fatalf("card control escaped to business events: %v", admitted)
		}
	}
	waitEdit := func(after int) map[string]any {
		t.Helper()
		for {
			edits := provider.Edits()
			if len(edits) > after {
				edit := edits[after]
				if fmt.Sprint(edit["message_id"]) != "2" {
					t.Fatalf("action page changed the wrong message: %v", edit)
				}
				return edit
			}
			if time.Now().After(deadline) {
				t.Fatalf("card action page did not edit its receipt: %v", edits)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	before := len(provider.Edits())
	tap(first["More choices"])
	secondEdit := waitEdit(before)
	second, secondRows := controls(secondEdit)
	if secondRows != 4 || second["Retire"] == "" || second["More choices"] == "" || second["Choice01"] != "" {
		t.Fatalf("later action page did not expose remaining choices: %v", secondEdit)
	}
	tap(first["Choice01"])
	time.Sleep(200 * time.Millisecond)
	if edits := provider.Edits(); len(edits) != before+1 {
		t.Fatalf("stale first-page verdict mutated the card: %v", edits)
	}
	tap(second["More choices"])
	thirdEdit := waitEdit(before + 1)
	third, thirdRows := controls(thirdEdit)
	if thirdRows != 8 || third["More choices"] == first["More choices"] || third["Choice01"] == first["Choice01"] {
		t.Fatalf("revisited first page revived old callback tokens: %v", thirdEdit)
	}
	tap(third["More choices"])
	fourthEdit := waitEdit(before + 2)
	fourth, fourthRows := controls(fourthEdit)
	if fourthRows != 4 || fourth["Retire"] == second["Retire"] {
		t.Fatalf("revisited later page revived old callback tokens: %v", fourthEdit)
	}
	tap(fourth["Retire"])
	for {
		for _, edit := range provider.Edits() {
			if strings.Contains(fmt.Sprint(edit["text"]), "Decision: retire") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("later-page verdict did not decide card: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelRequiredInputText(t *testing.T, provider *telegramapi.Double, callbackURL, signing string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		prompted := false
		for _, edit := range provider.Edits() {
			prompted = prompted || strings.Contains(fmt.Sprint(edit["text"]), "Input: Reason (text) required")
		}
		if prompted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("required-input verdict did not enter a visible draft: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	answer := "the operator's private reason"
	admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1000,
		"message": map[string]any{
			"message_id": 9103, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
		},
	})
	if len(admitted) != 0 {
		t.Fatalf("required-input answer escaped into business events: %v", admitted)
	}
	for {
		decided := false
		for _, edit := range provider.Edits() {
			visible := fmt.Sprint(edit["text"])
			if strings.Contains(visible, answer) {
				t.Fatalf("private answer echoed in card edit: %v", edit)
			}
			decided = decided || strings.Contains(visible, "Decision: retire")
		}
		if decided {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("required-input answer did not decide card: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelInvalidInputText(t *testing.T, provider *telegramapi.Double, callbackURL, signing string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		prompted := false
		for _, edit := range provider.Edits() {
			prompted = prompted || strings.Contains(fmt.Sprint(edit["text"]), "Input: Reason (integer) required")
		}
		if prompted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("typed-input verdict did not enter a visible draft: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	answer := "not-a-number"
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1100,
		"message": map[string]any{
			"message_id": 9104, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
		},
	}); len(admitted) != 0 {
		t.Fatalf("invalid typed answer escaped into business events: %v", admitted)
	}
	for {
		for index := 2; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			visible := fmt.Sprint(delivery["text"])
			if strings.Contains(visible, answer) {
				t.Fatalf("rejected private answer echoed in response: %v", delivery)
			}
			if strings.Contains(visible, "That answer does not match the requested field") {
				for _, edit := range provider.Edits() {
					if strings.Contains(fmt.Sprint(edit["text"]), "Decision: retire") {
						t.Fatalf("invalid typed answer decided the card: %v", edit)
					}
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("invalid typed answer received no teaching response: deliveries=%v edits=%v", provider.Delivery(2), provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelOrderedInputText(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, restart func() (string, string)) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	waitForEdit := func(fragment string) {
		t.Helper()
		for {
			for _, edit := range provider.Edits() {
				visible := fmt.Sprint(edit["text"])
				if strings.Contains(visible, "private value") {
					t.Fatalf("ordered input echoed private answer: %v", edit)
				}
				if strings.Contains(visible, fragment) {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("ordered input did not reach %q: edits=%v", fragment, provider.Edits())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitForEdit("Input: Zeta (integer) required")
	postAnswer := func(messageID int, answer string) {
		t.Helper()
		if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
			"update_id": time.Now().UnixMilli() + int64(messageID),
			"message": map[string]any{
				"message_id": messageID, "from": map[string]any{"id": 7000},
				"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
			},
		}); len(admitted) != 0 {
			t.Fatalf("ordered answer escaped into business events: %v", admitted)
		}
	}
	postAnswer(9105, "7")
	waitForEdit("Input: Alpha (boolean) required")
	for _, edit := range provider.Edits() {
		if strings.Contains(fmt.Sprint(edit["text"]), "Decision: retire") {
			t.Fatalf("partial ordered answer decided card: %v", edit)
		}
	}
	if restart != nil {
		callbackURL, signing = restart()
		deadline = time.Now().Add(20 * time.Second)
	}
	postAnswer(9106, "true")
	waitForEdit("Decision: retire")
}

func proveChannelInputControl(t *testing.T, provider *telegramapi.Double, callbackURL, signing, scenario string) {
	t.Helper()
	label := "Cancel input"
	if scenario == "skip_input" {
		label = "Skip field"
	}
	deadline := time.Now().Add(20 * time.Second)
	var token string
	for token == "" {
		for _, edit := range provider.Edits() {
			if !strings.Contains(fmt.Sprint(edit["text"]), "Input: Reason (text)") {
				continue
			}
			markup, _ := edit["reply_markup"].(map[string]any)
			rows, _ := markup["inline_keyboard"].([]any)
			for _, raw := range rows {
				row, _ := raw.([]any)
				for _, item := range row {
					button, _ := item.(map[string]any)
					if button["text"] == label {
						token, _ = button["callback_data"].(string)
					}
				}
			}
		}
		if token != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s control was not rendered on current prompt: edits=%v", label, provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1200,
		"callback_query": map[string]any{
			"id": "callback-input-control", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": 2, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    token,
		},
	}); len(admitted) != 0 {
		t.Fatalf("%s control escaped into business events: %v", label, admitted)
	}
	for {
		for _, edit := range provider.Edits() {
			visible := fmt.Sprint(edit["text"])
			if scenario == "skip_input" && strings.Contains(visible, "Decision: retire") {
				return
			}
			if scenario == "cancel_input" && strings.Contains(visible, "Decision: pending") &&
				!strings.Contains(visible, "Input: Reason") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not converge through card mutation: edits=%v", label, provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelBareInputChooser(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, stoppedMessageID, ingressMessageID int, restart func() (string, string)) {
	t.Helper()
	beginOtherChannelDraft(t, provider, callbackURL, signing, ingressMessageID, stoppedMessageID)
	deadline := time.Now().Add(25 * time.Second)
	answer := "private chooser answer"
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1400,
		"message": map[string]any{
			"message_id": 9107, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
		},
	}); len(admitted) != 0 {
		t.Fatalf("ambiguous private answer escaped into business events: %v", admitted)
	}
	var chooserToken string
	chooserMessageID := 0
	for chooserToken == "" {
		for index := 0; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			visible := fmt.Sprint(delivery["text"])
			if strings.Contains(visible, answer) {
				t.Fatalf("chooser echoed private answer: %v", delivery)
			}
			if !strings.Contains(visible, "Choose the card for your reply") {
				continue
			}
			markup, _ := delivery["reply_markup"].(map[string]any)
			rows, _ := markup["inline_keyboard"].([]any)
			if len(rows) != 2 {
				t.Fatalf("chooser did not include exactly the two admitted drafts: %v", delivery)
			}
			choice, _ := rows[1].([]any)
			selected, _ := choice[0].(map[string]any)
			chooserToken, _ = selected["callback_data"].(string)
			chooserMessageID = index + 1
		}
		if chooserToken != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ambiguous answer did not produce a chooser: deliveries=%v edits=%v", provider.Delivery(3), provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if restart != nil {
		callbackURL, signing = restart()
		deadline = time.Now().Add(25 * time.Second)
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1500,
		"callback_query": map[string]any{
			"id": "callback-select-draft", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": chooserMessageID, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    chooserToken,
		},
	}); len(admitted) != 0 {
		t.Fatalf("draft selection escaped into business events: %v", admitted)
	}
	for {
		decided := 0
		for _, edit := range provider.Edits() {
			visible := fmt.Sprint(edit["text"])
			if strings.Contains(visible, answer) {
				t.Fatalf("chosen private answer echoed in card edit: %v", edit)
			}
			if strings.Contains(visible, "Decision: retire") {
				messageID := fmt.Sprint(edit["message_id"])
				if messageID != fmt.Sprint(stoppedMessageID) && messageID != fmt.Sprint(ingressMessageID) {
					t.Fatalf("chooser decided an unrelated standing card: %v", edit)
				}
				decided++
			}
		}
		if decided == 1 {
			return
		}
		if decided > 1 {
			t.Fatalf("chooser decided multiple cards: edits=%v", provider.Edits())
		}
		if time.Now().After(deadline) {
			t.Fatalf("chosen retained answer did not decide one card: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelCardMessageID(t *testing.T, db *sql.DB, backend, flowName string) int {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	runID := loadServedLandingRunByFlow(t, db, backend, flowName)
	flowInstance := flowName
	if flowName == "." {
		flowInstance = runID
	}
	cardID := waitChannelAnchorCard(t, db, runID, decisioncard.AnchorKindStageGate, flowInstance)
	messageID := waitChannelAnchorReceipt(t, db, cardID)
	if time.Now().After(deadline) {
		t.Fatalf("exact standing card %s/%s exceeded its delivery deadline", runID, flowInstance)
	}
	return messageID
}

func beginOtherChannelDraft(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, firstMessageID, cardMessageID int) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	var second map[string]any
	for second == nil {
		second = provider.Delivery(cardMessageID - 1)
		if second != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("second standing card was not delivered: deliveries=%v edits=%v", provider.Delivery(1), provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(fmt.Sprint(second["text"]), "Retire service") {
		t.Fatalf("second delivery is not a canonical card: %v", second)
	}
	markup, _ := second["reply_markup"].(map[string]any)
	rows, _ := markup["inline_keyboard"].([]any)
	if len(rows) == 0 {
		t.Fatalf("second card has no verdict action: %v", second)
	}
	row, _ := rows[0].([]any)
	if len(row) == 0 {
		t.Fatalf("second card first action is absent: %v", second)
	}
	button, _ := row[0].(map[string]any)
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1300,
		"callback_query": map[string]any{
			"id": "callback-second-draft", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": cardMessageID, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    button["callback_data"],
		},
	}); len(admitted) != 0 {
		t.Fatalf("second draft begin escaped into business events: %v", admitted)
	}
	for {
		prompts := map[string]bool{}
		for _, edit := range provider.Edits() {
			if strings.Contains(fmt.Sprint(edit["text"]), "Input: Reason (text) required") {
				prompts[fmt.Sprint(edit["message_id"])] = true
			}
		}
		if prompts[fmt.Sprint(firstMessageID)] && prompts[fmt.Sprint(cardMessageID)] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("two standing drafts were not prompted: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelQuotedTwoDrafts(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, stoppedMessageID, ingressMessageID int) {
	t.Helper()
	beginOtherChannelDraft(t, provider, callbackURL, signing, ingressMessageID, stoppedMessageID)
	deadline := time.Now().Add(25 * time.Second)
	for index, cardMessageID := range []int{stoppedMessageID, ingressMessageID} {
		answer := fmt.Sprintf("private quoted answer %d", cardMessageID)
		if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
			"update_id": time.Now().UnixMilli() + int64(1400+index*100),
			"message": map[string]any{
				"message_id": 9107 + index, "from": map[string]any{"id": 7000},
				"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
				"reply_to_message": map[string]any{"message_id": cardMessageID},
			},
		}); len(admitted) != 0 {
			t.Fatalf("quoted answer to card %d escaped into business events: %v", cardMessageID, admitted)
		}
		for {
			decided := map[string]bool{}
			for _, edit := range provider.Edits() {
				visible := fmt.Sprint(edit["text"])
				if strings.Contains(visible, "private quoted answer") {
					t.Fatalf("quoted private answer echoed in card edit: %v", edit)
				}
				if strings.Contains(visible, "Decision: retire") {
					decided[fmt.Sprint(edit["message_id"])] = true
				}
			}
			if decided[fmt.Sprint(cardMessageID)] {
				if index == 0 && decided[fmt.Sprint(ingressMessageID)] {
					t.Fatalf("quoted second-card answer decided the first card: %v", provider.Edits())
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("quoted answer for card %d did not decide that card: %v", cardMessageID, provider.Edits())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func proveChannelManualResendAfterLostNotice(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, observation *channelReconcileObservation) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	countNotice := func() int {
		count := 0
		for index := 0; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if strings.Contains(fmt.Sprint(delivery["text"]), "Notice: Observed ordinary business text") {
				count++
			}
		}
		return count
	}
	for countNotice() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("lost-response notice never reached provider: deliveries=%v", provider.Delivery(2))
		}
		time.Sleep(20 * time.Millisecond)
	}
	var original render.Candidate
	cut := observation.planCut(t, func(plan render.Candidate) bool {
		if plan.SourceKind != "notice" || plan.State != "uncertain" || plan.RecoveryPending {
			return false
		}
		original = plan
		return true
	})
	observation.twoAfter(t, cut, render.ReconcileOrdinary)
	if got := countNotice(); got != 1 {
		t.Fatalf("uncertain notice was resent without consent %d times", got)
	}
	resendToken, resendMessageID := requestChannelRecoveryAction(t, provider, callbackURL, signing, "Resend notice")
	update := map[string]any{
		"update_id": time.Now().UnixMilli() + 1700,
		"callback_query": map[string]any{
			"id": "callback-manual-resend", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": resendMessageID, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    resendToken,
		},
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, update); len(admitted) != 0 {
		t.Fatalf("manual resend escaped into business events: %v", admitted)
	}
	for countNotice() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("manual resend did not create one new notice delivery: count=%d", countNotice())
		}
		time.Sleep(20 * time.Millisecond)
	}
	postChannelTelegramUpdateStatus(t, callbackURL, signing, update, http.StatusOK)
	cut = observation.planCut(t, func(plan render.Candidate) bool {
		return plan.SourceKind == "notice" && plan.SourceID == original.SourceID && plan.DeliveryID != original.DeliveryID &&
			plan.State == "sent" && plan.CurrentReceiptID != "" && !plan.RecoveryPending
	})
	observation.twoAfter(t, cut, render.ReconcileOrdinary)
	if got := countNotice(); got != 2 {
		t.Fatalf("duplicate manual resend created %d notice deliveries, want 2", got)
	}
}

func requestChannelRecoveryAction(t *testing.T, provider *telegramapi.Double, callbackURL, signing, label string) (string, int) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	command := ""
	for _, write := range provider.CommandWrites() {
		scope, _ := write["scope"].(map[string]any)
		if scope["type"] != "chat" || fmt.Sprint(scope["chat_id"]) != "1001" {
			continue
		}
		commands, _ := write["commands"].([]map[string]any)
		if len(commands) == 1 {
			command = fmt.Sprint(commands[0]["command"])
		}
	}
	if command == "" {
		t.Fatalf("native recovery entry was not installed: %v", provider.CommandWrites())
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1600,
		"message": map[string]any{
			"message_id": 9110, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": "/" + command,
		},
	}); len(admitted) != 0 {
		t.Fatalf("native recovery entry escaped into business events: %v", admitted)
	}
	for {
		for index := 0; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if !strings.Contains(fmt.Sprint(delivery["text"]), "Uncertain deliveries - check the chat before resending") {
				continue
			}
			markup, _ := delivery["reply_markup"].(map[string]any)
			rows, _ := markup["inline_keyboard"].([]any)
			for _, raw := range rows {
				row, _ := raw.([]any)
				for _, item := range row {
					button, _ := item.(map[string]any)
					if strings.HasPrefix(fmt.Sprint(button["text"]), label) {
						token, _ := button["callback_data"].(string)
						if token != "" {
							return token, index + 1
						}
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("native inbox did not expose %s: deliveries=%v", label, provider.Delivery(3))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelEditLossResendQuotedInput(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, observation *channelReconcileObservation) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	lostPromptText := ""
	countPromptEdits := func() int {
		count := 0
		for _, edit := range provider.Edits() {
			if strings.Contains(fmt.Sprint(edit["text"]), "Input: Reason (text) required") {
				lostPromptText = fmt.Sprint(edit["text"])
				count++
			}
		}
		return count
	}
	for countPromptEdits() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("lost prompt edit never reached provider: %v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	cut := observation.planCut(t, func(plan render.Candidate) bool {
		return plan.SourceKind == "card" && plan.State == "uncertain" && plan.CurrentReceiptID != "" && !plan.RecoveryPending
	})
	observation.twoAfter(t, cut, render.ReconcileOrdinary)
	if got := countPromptEdits(); got != 1 {
		t.Fatalf("uncertain prompt edit retried without consent %d times", got)
	}
	token, responseMessageID := requestChannelRecoveryAction(t, provider, callbackURL, signing, "Resend card")
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1700,
		"callback_query": map[string]any{
			"id": "callback-resend-card", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": responseMessageID, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    token,
		},
	}); len(admitted) != 0 {
		t.Fatalf("resend-card action escaped into business events: %v", admitted)
	}
	resendMessageID := 0
	for resendMessageID == 0 {
		// Earlier standalone prompts are not the card copy requested above.
		for index := responseMessageID; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if fmt.Sprint(delivery["text"]) == lostPromptText {
				resendMessageID = index + 1
				break
			}
		}
		if resendMessageID != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("manual resend did not deliver the active prompt: deliveries=%v", provider.Delivery(3))
		}
		time.Sleep(20 * time.Millisecond)
	}
	answer := "private answer after explicit resend"
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1800,
		"message": map[string]any{
			"message_id": 9120, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": 1001, "type": "private"}, "text": answer,
			"reply_to_message": map[string]any{"message_id": resendMessageID},
		},
	}); len(admitted) != 0 {
		t.Fatalf("quoted answer escaped into business events: %v", admitted)
	}
	for {
		for _, edit := range provider.Edits() {
			visible := fmt.Sprint(edit["text"])
			if strings.Contains(visible, answer) {
				t.Fatalf("private answer echoed after resend: %v", edit)
			}
			if strings.Contains(visible, "Decision: retire") {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("quoted answer to resent card did not finish the draft: edits=%v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelSharedAudience(t *testing.T, provider *telegramapi.Double, callbackURL, signing string) {
	t.Helper()
	command := waitNativeInboxCommand(t, provider, "chat_member", "-1001", "7000")
	deadline := time.Now().Add(25 * time.Second)
	var card map[string]any
	for card == nil {
		card = provider.Delivery(1)
		if time.Now().After(deadline) {
			t.Fatal("shared destination received no initial card")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if fmt.Sprint(card["chat_id"]) != "-1001" || !strings.HasPrefix(fmt.Sprint(card["text"]), "Retire service") {
		t.Fatalf("shared card was not disclosed to the confirmed group: %v", card)
	}
	markup, _ := card["reply_markup"].(map[string]any)
	rows, _ := markup["inline_keyboard"].([]any)
	if len(rows) == 0 {
		t.Fatalf("shared card has no verdict controls: %v", card)
	}
	first, _ := rows[0].([]any)
	if len(first) == 0 {
		t.Fatalf("shared card has an empty verdict row: %v", card)
	}
	button, _ := first[0].(map[string]any)
	verdictToken, _ := button["callback_data"].(string)
	if verdictToken == "" {
		t.Fatalf("shared card has no verdict token: %v", card)
	}
	postGroupCallback := func(updateID int64, callbackID string, member int64) {
		t.Helper()
		if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
			"update_id": updateID,
			"callback_query": map[string]any{
				"id": callbackID, "from": map[string]any{"id": member},
				"message": map[string]any{"message_id": 2, "chat": map[string]any{"id": -1001, "type": "group"}},
				"data":    verdictToken,
			},
		}); len(admitted) != 0 {
			t.Fatalf("shared card callback escaped into business events: %v", admitted)
		}
	}
	postGroupCallback(time.Now().UnixMilli()+2000, "shared-foreign-member", 7001)
	time.Sleep(250 * time.Millisecond)
	for _, edit := range provider.Edits() {
		if strings.Contains(fmt.Sprint(edit["text"]), "Decision: retire") {
			t.Fatalf("foreign group member decided the card: %v", edit)
		}
	}
	beforeForeignEntry := 0
	for provider.Delivery(beforeForeignEntry) != nil {
		beforeForeignEntry++
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 2050,
		"message": map[string]any{
			"message_id": 9129, "from": map[string]any{"id": 7001},
			"chat": map[string]any{"id": -1001, "type": "group"},
			"text": "/" + command + "@SwarmTestBot",
		},
	}); len(admitted) != 0 {
		t.Fatalf("foreign group native entry escaped into business events: %v", admitted)
	}
	time.Sleep(350 * time.Millisecond)
	for index := beforeForeignEntry; ; index++ {
		delivery := provider.Delivery(index)
		if delivery == nil {
			break
		}
		if strings.HasPrefix(fmt.Sprint(delivery["text"]), "Inbox\n") {
			t.Fatalf("foreign group member received operator inbox: %v", delivery)
		}
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 2100,
		"message": map[string]any{
			"message_id": 9130, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": -1001, "type": "group"},
			"text": "/" + command + "@SwarmTestBot",
		},
	}); len(admitted) != 0 {
		t.Fatalf("shared native entry escaped into business events: %v", admitted)
	}
	for {
		for index := 2; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if strings.HasPrefix(fmt.Sprint(delivery["text"]), "Inbox\n") {
				if fmt.Sprint(delivery["chat_id"]) != "-1001" {
					t.Fatalf("shared inbox response escaped to another conversation: %v", delivery)
				}
				goto inboxVisible
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("shared native entry produced no visible inbox: %v", provider.Delivery(2))
		}
		time.Sleep(20 * time.Millisecond)
	}
inboxVisible:
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 2200,
		"message": map[string]any{
			"message_id": 9131, "from": map[string]any{"id": 7000},
			"chat": map[string]any{"id": -1001, "type": "group"},
			"text": "@SwarmTestBot ordinary business text",
		},
	}); len(admitted) != 0 {
		t.Fatal("operator conversation admitted business text")
	}
	if admitted := postChannelTelegramUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 2250,
		"message": map[string]any{
			"message_id": 9132, "from": map[string]any{"id": 9001},
			"chat": map[string]any{"id": -9001, "type": "group"},
			"text": "@SwarmTestBot ordinary business text",
		},
	}); len(admitted) == 0 {
		t.Fatal("addressed group business text did not enter the flow")
	}
	for {
		for index := 2; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if strings.Contains(fmt.Sprint(delivery["text"]), "Notice: Observed ordinary business text") {
				if fmt.Sprint(delivery["chat_id"]) != "-1001" {
					t.Fatalf("shared notice changed audience: %v", delivery)
				}
				goto noticeVisible
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("shared destination received no future notice: %v", provider.Delivery(3))
		}
		time.Sleep(20 * time.Millisecond)
	}
noticeVisible:
	postGroupCallback(time.Now().UnixMilli()+2300, "shared-authorized-member", 7000)
	for {
		for _, edit := range provider.Edits() {
			if strings.Contains(fmt.Sprint(edit["text"]), "Decision: retire") {
				if fmt.Sprint(edit["chat_id"]) != "-1001" {
					t.Fatalf("shared card update changed audience: %v", edit)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("authorized group verdict did not update its card: %v", provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelViewFullCallbackPages(t *testing.T, provider *telegramapi.Double, callbackURL, signing, rpcEndpoint string) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	messageIndex := -1
	for messageIndex < 0 {
		for index := 0; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if strings.Contains(fmt.Sprint(delivery["text"]), "Notice: Long detail") {
				messageIndex = index
				break
			}
		}
		if messageIndex < 0 {
			if time.Now().After(deadline) {
				t.Fatal("long notice was not delivered")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	originalText := channelLongNoticeSourceText(t, rpcEndpoint)
	var reconstructed strings.Builder
	pageCount := 0
	for {
		delivery := provider.Delivery(messageIndex)
		label := "View full"
		if pageCount > 0 {
			label = "Next page"
		}
		token, found := telegramCallbackToken(delivery, label)
		if !found {
			t.Fatalf("page %d lacks %q control: %v", pageCount, label, delivery)
		}
		update := map[string]any{
			"update_id": time.Now().UnixMilli() + int64(pageCount)*1000,
			"callback_query": map[string]any{
				"id": fmt.Sprintf("view-full-%d", pageCount), "from": map[string]any{"id": 7000},
				"message": map[string]any{"message_id": messageIndex + 1, "chat": map[string]any{"id": 1001, "type": "private"}},
				"data":    token,
			},
		}
		body, err := json.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, callbackURL, strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-Telegram-Bot-Api-Secret-Token", signing)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		responseBody, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || len(responseBody) != 0 {
			t.Fatalf("view-full callback status=%d body=%s err=%v", response.StatusCode, responseBody, err)
		}
		nextIndex := messageIndex + 1
		for {
			candidate := provider.Delivery(nextIndex)
			if candidate != nil && strings.HasPrefix(fmt.Sprint(candidate["text"]), fmt.Sprintf("Page %d/", pageCount+1)) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("view-full page %d was not delivered; acknowledgments=%v", pageCount+1, provider.Acknowledgments())
			}
			if candidate == nil {
				time.Sleep(20 * time.Millisecond)
			} else {
				nextIndex++
			}
		}
		page := provider.Delivery(nextIndex)
		words := []string{}
		if _, more := telegramCallbackToken(page, "Next page"); more {
			words = append(words, "Next page")
		}
		source, err := channelPageSourceText(fmt.Sprint(page["text"]), words)
		if err != nil {
			t.Fatal(err)
		}
		parts := strings.SplitN(source, "\n", 2)
		var ordinal, advertised int
		if len(parts) != 2 {
			t.Fatalf("view-full page lacks content: %v", page)
		}
		if _, err := fmt.Sscanf(parts[0], "Page %d/%d", &ordinal, &advertised); err != nil || ordinal != pageCount+1 {
			t.Fatalf("view-full page order changed: %q, err=%v", parts[0], err)
		}
		reconstructed.WriteString(parts[1])
		pageCount++
		messageIndex = nextIndex
		if _, more := telegramCallbackToken(page, "Next page"); !more {
			if pageCount != advertised || pageCount < 2 || reconstructed.String() != originalText ||
				len(provider.Acknowledgments()) != pageCount {
				t.Fatalf("view-full pages incomplete: pages=%d advertised=%d acknowledgments=%d", pageCount, advertised, len(provider.Acknowledgments()))
			}
			return
		}
	}
}

func channelLongNoticeSourceText(t *testing.T, rpcEndpoint string) string {
	t.Helper()
	var listed struct {
		Items []struct {
			Kind   string         `json:"kind"`
			Notice mailbox.V1Item `json:"notice"`
		} `json:"items"`
	}
	requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.list", map[string]any{"type": "operator_notice", "limit": 200}, &listed)
	var notices []mailbox.V1Item
	for _, item := range listed.Items {
		if item.Kind == "notice" {
			notices = append(notices, item.Notice)
		}
	}
	if len(notices) != 1 || notices[0].Payload["trace"] != strings.Repeat("A", 7500) {
		t.Fatalf("public long-notice source changed: %+v", listed)
	}
	var got struct {
		Kind   string               `json:"kind"`
		Notice mailbox.V1ItemDetail `json:"notice"`
	}
	requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.get", map[string]any{"mailbox_id": notices[0].MailboxID}, &got)
	if got.Kind != "notice" || len(got.Notice.History) != 1 || got.Notice.History[0].Action != "created" {
		t.Fatalf("long-notice source provenance is incomplete: %+v", got)
	}
	contextBytes, err := json.Marshal(got.Notice.Payload)
	if err != nil {
		t.Fatal(err)
	}
	// Audience cannot change source text; this pure projection grants no execution authority.
	frozen, err := render.FreezeNotice(render.Notice{ID: notices[0].MailboxID, Type: notices[0].Type, Summary: "Long detail",
		Priority: notices[0].Priority, Context: contextBytes, FromAgent: got.Notice.History[0].ActorTokenID,
		EntityID: notices[0].SourceEntityID, FlowInstance: notices[0].SourceFlow}, render.Audience{
		PrincipalID: uuid.NewString(), InterfaceKey: "oracle", DeliveryEpoch: 1, ExternalAccountRef: "oracle",
		ConversationRef: "oracle", ConversationScope: operatorchannel.ConversationScopeDirect})
	if err != nil {
		t.Fatal(err)
	}
	return frozen.FullText
}

func telegramCallbackToken(delivery map[string]any, label string) (string, bool) {
	markup, ok := delivery["reply_markup"].(map[string]any)
	if !ok {
		return "", false
	}
	rows, ok := markup["inline_keyboard"].([]any)
	if !ok {
		return "", false
	}
	for _, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok {
			continue
		}
		for _, rawControl := range row {
			control, ok := rawControl.(map[string]any)
			if ok && control["text"] == label {
				token, ok := control["callback_data"].(string)
				return token, ok && token != ""
			}
		}
	}
	return "", false
}

func postChannelTelegramUpdate(t *testing.T, callbackURL, signing string, update map[string]any) []string {
	return postChannelTelegramUpdateStatus(t, callbackURL, signing, update, http.StatusAccepted)
}

func postChannelTelegramOperatorUpdate(t *testing.T, callbackURL, signing string, update map[string]any) []string {
	t.Helper()
	return postChannelTelegramUpdateStatus(t, callbackURL, signing, update, http.StatusOK, true)
}

func postChannelTelegramUpdateStatus(t *testing.T, callbackURL, signing string, update map[string]any, expectedStatus int, empty ...bool) []string {
	t.Helper()
	body, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, callbackURL, strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Telegram-Bot-Api-Secret-Token", signing)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != expectedStatus {
		t.Fatalf("Telegram update status=%d body=%s err=%v", response.StatusCode, responseBody, err)
	}
	if len(empty) != 0 && empty[0] {
		if len(responseBody) != 0 {
			t.Fatalf("deployment operator update published a business receipt: %s", responseBody)
		}
		return nil
	}
	if expectedStatus == http.StatusOK && len(responseBody) == 0 {
		return nil
	}
	var admitted struct {
		EventNames []string `json:"event_names"`
	}
	if err := json.Unmarshal(responseBody, &admitted); err != nil {
		t.Fatal(err)
	}
	return admitted.EventNames
}

func proveChannelBacklogSummaryOpenInbox(t *testing.T, provider *telegramapi.Double, callbackURL, signing string, count int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	summaryIndex := -1
	for summaryIndex < 0 {
		for index := 0; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			if strings.Contains(fmt.Sprint(delivery["text"]), "Notice: Observed ordinary business text") {
				t.Fatalf("preconnection notice was sent individually: %v", delivery)
			}
			if strings.Contains(fmt.Sprint(delivery["text"]), fmt.Sprintf("%d earlier", count)) &&
				strings.Contains(fmt.Sprint(delivery["text"]), "waiting in your inbox") {
				summaryIndex = index
				break
			}
		}
		if summaryIndex < 0 {
			if time.Now().After(deadline) {
				t.Fatal("first connection did not deliver its bounded backlog summary")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	token, found := telegramCallbackToken(provider.Delivery(summaryIndex), "Open inbox")
	if !found {
		t.Fatalf("backlog summary has no Open inbox action: %v", provider.Delivery(summaryIndex))
	}
	admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, map[string]any{
		"update_id": time.Now().UnixMilli() + 1000,
		"callback_query": map[string]any{
			"id": "backlog-summary-open", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": summaryIndex + 1, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    token,
		},
	})
	if len(admitted) != 0 {
		t.Fatalf("summary callback leaked into business events: %v", admitted)
	}
	for {
		for index := summaryIndex + 1; ; index++ {
			delivery := provider.Delivery(index)
			if delivery == nil {
				break
			}
			message := fmt.Sprint(delivery["text"])
			if strings.HasPrefix(message, fmt.Sprintf("Inbox\nUnread notices: %d", count)) &&
				strings.Count(message, "- operator_notice") == count {
				if len(provider.Acknowledgments()) != 1 {
					t.Fatalf("summary callback acknowledgment count = %d", len(provider.Acknowledgments()))
				}
				return
			}
		}
		if time.Now().After(deadline) {
			var later []map[string]any
			for index := summaryIndex + 1; provider.Delivery(index) != nil; index++ {
				later = append(later, provider.Delivery(index))
			}
			t.Fatalf("summary action did not open unread inbox; summary=%v later=%v acknowledgments=%v", provider.Delivery(summaryIndex), later, provider.Acknowledgments())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func proveChannelNoticeAcknowledgment(t *testing.T, provider *telegramapi.Double, callbackURL, signing, rpcEndpoint string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	messageIndex := -1
	for messageIndex < 0 {
		for index := 0; provider.Delivery(index) != nil; index++ {
			if strings.Contains(fmt.Sprint(provider.Delivery(index)["text"]), "Notice: Observed ordinary business text") {
				messageIndex = index
				break
			}
		}
		if messageIndex < 0 {
			if time.Now().After(deadline) {
				t.Fatal("notice was not delivered before acknowledgment")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	var listed map[string]any
	requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.list", map[string]any{"status": "pending"}, &listed)
	if listed["unread_informational_notices"] != float64(1) {
		t.Fatalf("notice unread count before acknowledgment = %v", listed)
	}
	token, found := telegramCallbackToken(provider.Delivery(messageIndex), "Acknowledge")
	if !found {
		t.Fatalf("notice has no Acknowledge action: %v", provider.Delivery(messageIndex))
	}
	update := map[string]any{
		"update_id": time.Now().UnixMilli() + 2000,
		"callback_query": map[string]any{
			"id": "notice-ack-1", "from": map[string]any{"id": 7000},
			"message": map[string]any{"message_id": messageIndex + 1, "chat": map[string]any{"id": 1001, "type": "private"}},
			"data":    token,
		},
	}
	if admitted := postChannelTelegramOperatorUpdate(t, callbackURL, signing, update); len(admitted) != 0 {
		t.Fatalf("notice acknowledgment leaked into business events: %v", admitted)
	}
	for {
		requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.list", map[string]any{"status": "pending"}, &listed)
		edited := false
		for _, edit := range provider.Edits() {
			if strings.Contains(fmt.Sprint(edit["text"]), "Acknowledged") {
				if _, stale := telegramCallbackToken(edit, "Acknowledge"); stale {
					t.Fatalf("acknowledged notice retained its mutation control: %v", edit)
				}
				edited = true
			}
		}
		if listed["unread_informational_notices"] == float64(0) && len(provider.Acknowledgments()) == 1 && edited {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("notice did not acknowledge and edit through canonical state: list=%v callbacks=%v edits=%v", listed, provider.Acknowledgments(), provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if admitted := postChannelTelegramUpdateStatus(t, callbackURL, signing, update, http.StatusOK); len(admitted) != 0 {
		t.Fatalf("duplicate notice callback leaked into business events: %v", admitted)
	}
	requireServedJSONRPCResult(t, rpcEndpoint, "mailbox.list", map[string]any{"status": "pending"}, &listed)
	if listed["unread_informational_notices"] != float64(0) {
		t.Fatalf("duplicate acknowledgment changed unread state: %v", listed)
	}
}
