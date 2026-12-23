package cliapp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

func TestSingleDeploymentConfigSecretsSelectProvider(t *testing.T) {
	t.Run("registered_account_not_checked", testSecretsCheckRegisteredAccount)
	for _, selection := range []string{"deployment", "locator", "flag", "flag_over_invalid_locator"} {
		for _, profile := range []struct {
			backend string
			key     string
		}{
			{backend: "claude_cli", key: "CLAUDE_CODE_OAUTH_TOKEN"},
			{backend: "anthropic", key: "ANTHROPIC_API_KEY"},
			{backend: "openai_responses", key: "OPENAI_API_KEY"},
		} {
			for _, command := range []string{"list", "check"} {
				t.Run(selection+"/"+profile.backend+"/"+command, func(t *testing.T) {
					isolateCLIAPIConfigEnv(t)
					t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
					unsetSecretEnvForTest(t, "ANTHROPIC_API_KEY")
					unsetSecretEnvForTest(t, "OPENAI_API_KEY")
					unsetSecretEnvForTest(t, "CLAUDE_CODE_OAUTH_TOKEN")
					root := t.TempDir()
					writeSingleDeploymentConfig(t, filepath.Join(root, "swarm.yaml"), "ignored: [\n")
					writeSingleDeploymentConfig(t, ignoredUserGlobalConfigPath(t), "ignored: [\n")
					deployment := filepath.Join(root, ".swarm", "swarm.yaml")
					selected := deployment
					args := []string{"secrets", command, "--json"}
					if selection != "deployment" {
						writeSingleDeploymentConfig(t, deployment, "ignored: [\n")
						selected = filepath.Join(t.TempDir(), "selected.yaml")
						if selection == "locator" {
							t.Setenv("SWARM_CONFIG", selected)
						} else {
							locator := filepath.Join(t.TempDir(), "unselected.yaml")
							otherBackend := "claude_cli"
							if profile.backend == otherBackend {
								otherBackend = "anthropic"
							}
							body := "llm:\n  backend: " + otherBackend + "\n"
							if selection == "flag_over_invalid_locator" {
								body = "ignored: [\n"
							}
							writeSingleDeploymentConfig(t, locator, body)
							t.Setenv("SWARM_CONFIG", locator)
							args = append([]string{"--config", selected}, args...)
						}
					}
					writeSingleDeploymentConfig(t, selected, "llm:\n  backend: "+profile.backend+"\n")
					code, stdout, stderr := executeRootCommandWithInput(context.Background(), root, args, "")
					wantCode := 0
					if command == "check" {
						wantCode = CLIExitRuntime
					}
					if code != wantCode || stderr != "" {
						t.Fatalf("selected provider code=%d, want %d; stdout=%s stderr=%s", code, wantCode, stdout, stderr)
					}
					var records []secretRecord
					if command == "list" {
						var result secretsListResult
						if err := json.Unmarshal([]byte(stdout), &result); err != nil {
							t.Fatalf("decode list: %v; %s", err, stdout)
						}
						records = result.Secrets
					} else {
						var result secretsCheckResult
						if err := json.Unmarshal([]byte(stdout), &result); err != nil {
							t.Fatalf("decode check: %v; %s", err, stdout)
						}
						if result.OK {
							t.Fatalf("selected provider OK=%t for %s", result.OK, profile.backend)
						}
						records = result.Missing
					}
					if len(records) != 1 {
						t.Fatalf("selected provider requirements=%+v, want only %s", records, profile.key)
					}
					record := records[0]
					if record.Key != profile.key || record.Present || record.Source != "" || len(record.RequiredBy) != 1 || record.RequiredBy[0] != (secretRequirement{Kind: "provider", Name: profile.backend}) {
						t.Fatalf("selected provider requirement=%+v, want missing %s for %s", record, profile.key, profile.backend)
					}
				})
			}
		}
	}
}

func testSecretsCheckRegisteredAccount(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetSecretEnvForTest(t, "ANTHROPIC_API_KEY")
	root := t.TempDir()
	project := filepath.Join(root, "project")
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
	type result struct {
		code               int
		output, diagnostic string
	}
	run := func(args ...string) result {
		code, out, errOut := executeRootCommandWithInput(t.Context(), project, args, "")
		return result{code: code, output: out, diagnostic: errOut}
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(project, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeWorkflowValidationFixtureFile(t, filepath.Join(project, "schema.yaml"), "stages: []\ninputs: [inbound.telegram.raw]\n")
	if got := run("import", "telegram"); got.code != 0 {
		t.Fatalf("import fixture pack: code=%d\n%s%s", got.code, got.output, got.diagnostic)
	}
	selected := storetest.StartSQLiteRuntimeStore(t)
	writeWorkflowValidationFixtureFile(t, filepath.Join(project, ".swarm", "swarm.yaml"), fmt.Sprintf("store:\n  backend: sqlite\n  sqlite:\n    path: %q\n", selected.Path()))
	check := func() result { return run("secrets", "check", "--json") }
	const declaredKey = "telegram.webhook_signing_secret"
	assertDeclaredChecked := func(phase string) {
		t.Helper()
		got := check()
		if got.code != CLIExitRuntime || got.diagnostic != "" ||
			!strings.Contains(got.output, declaredKey) || strings.Contains(got.output, "not_checked") {
			t.Fatalf("%s must check the declared key: code=%d\n%s%s", phase, got.code, got.output, got.diagnostic)
		}
	}
	assertDeclaredChecked("no registration")
	lease, err := selected.AcquireProcessCapability(t.Context(), startupownership.AcquireRequest{
		OwnerID: "credential-check-fixture", BootID: uuid.NewString(), RuntimeInstanceID: uuid.NewString(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := lease.Release(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	ctx, err := startupownership.WithProcessMutationAuthority(t.Context(), lease)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	principal, err := selected.EnsureOperatorPrincipal(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	const registeredKey = "test.registration.signer"
	operations := selected.DeploymentChannelOperations()
	reserve := func(account string) channelonboarding.Operation {
		t.Helper()
		id := uuid.NewString()
		op, err := operations.ReserveChannelOnboarding(ctx, channelonboarding.StartRequest{
			DeploymentRegistration: true, ExpectedAccount: account, OperationID: id, RequestKeyHash: id, RequestHash: id, PrincipalID: principal.ID,
			Verb: channelonboarding.VerbConnect, Provider: "telegram", Posture: channelonboarding.ActivationWebhookRegistration, Ceremony: channelonboarding.CeremonyAccountLink,
			Interface: operatorchannel.InterfaceIdentity{InterfaceRef: operatorchannel.InterfaceHITLChannelV2, ChannelPackID: "provider.telegram.hitl_channel",
				ChannelPackVersion: "0.1.0", ChannelManifestHash: "sha256:manifest", SemanticGeneration: "sha256:plan"},
			CredentialReservations: []channelonboarding.CredentialReservation{{Role: "signing", StoreKey: registeredKey}}, RequestedAt: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		return op
	}
	advance := func(op channelonboarding.Operation, req channelonboarding.AdvanceRequest) channelonboarding.Operation {
		t.Helper()
		req.OperationID, req.ExpectedRevision, req.Now = op.OperationID, op.Revision, time.Now().UTC()
		next, err := operations.AdvanceChannelOnboarding(ctx, req)
		if err != nil {
			t.Fatalf("registration phase %s: %v", req.Phase, err)
		}
		return next
	}
	pair := func(op channelonboarding.Operation) channelonboarding.Operation {
		op = advance(op, channelonboarding.AdvanceRequest{Phase: channelonboarding.PhaseCredentialsAdmitted, ReplaceCredentialAdmissions: true,
			CredentialAdmissions: []channelonboarding.CredentialAdmission{{Role: "signing", StoreKey: registeredKey, Kind: channelonboarding.CredentialAdmissionObserved,
				ValueSeal: credentials.ValueSeal("credential-value-seal-v1:" + strings.Repeat("a", 64))}}})
		op = advance(op, channelonboarding.AdvanceRequest{Phase: channelonboarding.PhaseActivatingProvider})
		return advance(op, channelonboarding.AdvanceRequest{Phase: channelonboarding.PhaseAwaitingExternalIdentity, AccountReference: op.ExpectedAccount})
	}
	operation := reserve("420079")
	assertDeclaredChecked("reservation only")
	operation = pair(operation)
	assertDeclaredChecked("paired but unconfirmed")
	operation = advance(operation, channelonboarding.AdvanceRequest{Phase: operation.Phase, ConfirmAccount: true})
	if !operation.AccountConfirmed {
		t.Fatal("fixture did not confirm the registered account")
	}
	const notice = "not checked: telegram account at .; its credentials belong to the connection, and swarm serve checks them at start\n"
	textCheck := func() result { return run("secrets", "check") }
	if got := textCheck(); got.code != 0 || got.diagnostic != "" || got.output != notice+"all checked secrets are present\n" {
		t.Fatalf("registered account notice: code=%d\n%s%s", got.code, got.output, got.diagnostic)
	}
	var report struct {
		OK         bool
		Missing    []json.RawMessage
		NotChecked []struct{ Provider, Folder string } `json:"not_checked"`
	}
	got := check()
	if err := json.Unmarshal([]byte(got.output), &report); err != nil || got.code != 0 || got.diagnostic != "" || !report.OK ||
		len(report.Missing) != 0 || len(report.NotChecked) != 1 || report.NotChecked[0].Provider != "telegram" ||
		report.NotChecked[0].Folder != "." || strings.Contains(got.output, declaredKey) || strings.Contains(got.output, registeredKey) {
		t.Fatalf("registered account JSON: code=%d json=%v\n%s%s", got.code, err, got.output, got.diagnostic)
	}
	agentPath := filepath.Join(project, "agents.yaml")
	writeWorkflowValidationFixtureFile(t, agentPath, "reviewer:\n  model: regular\n  intent: {inline: 'Review the incoming message.'}\n  subscriptions: [inbound.telegram.raw]\n")
	got = textCheck()
	if got.code != CLIExitRuntime || got.diagnostic != "" ||
		!strings.Contains(got.output, "ANTHROPIC_API_KEY") || !strings.HasSuffix(got.output, notice) ||
		strings.Contains(got.output, declaredKey) || strings.Contains(got.output, registeredKey) {
		t.Fatalf("unchecked account hid a checked missing secret: code=%d\n%s%s", got.code, got.output, got.diagnostic)
	}
	after, err := operations.GetChannelOnboarding(ctx, operation.OperationID)
	if err != nil || after.Revision != operation.Revision || after.Phase != operation.Phase {
		t.Fatalf("check changed the registration: before=%d/%s after=%d/%s err=%v",
			operation.Revision, operation.Phase, after.Revision, after.Phase, err)
	}
	if err := os.Remove(agentPath); err != nil {
		t.Fatal(err)
	}
	advance(operation, channelonboarding.AdvanceRequest{Phase: channelonboarding.PhaseRetired, FailureCode: "native_account_revoked"})
	assertDeclaredChecked("retired confirmed account")
	failed := pair(reserve("420080"))
	failed = advance(failed, channelonboarding.AdvanceRequest{Phase: failed.Phase, ConfirmAccount: true})
	advance(failed, channelonboarding.AdvanceRequest{Phase: channelonboarding.PhaseFailed, FailureCode: "fixture_failure"})
	assertDeclaredChecked("failed confirmed account")
	badStore := filepath.Join(root, "bad.db")
	writeWorkflowValidationFixtureFile(t, badStore, "not a SQLite database")
	writeWorkflowValidationFixtureFile(t, filepath.Join(project, ".swarm", "swarm.yaml"), fmt.Sprintf("store:\n  backend: sqlite\n  sqlite:\n    path: %q\n", badStore))
	if got := check(); got.code != CLIExitRuntime || got.diagnostic == "" || json.Valid([]byte(got.output)) || strings.Contains(got.output+got.diagnostic, "not checked") {
		t.Fatalf("unreadable store became a successful or unchecked result: code=%d\n%s%s", got.code, got.output, got.diagnostic)
	}
}

func TestSingleDeploymentConfigSecretsExplicitProviderCredentialReadback(t *testing.T) {
	for _, profile := range []struct{ backend, key string }{
		{backend: "anthropic", key: "ANTHROPIC_API_KEY"},
		{backend: "openai_responses", key: "OPENAI_API_KEY"},
	} {
		t.Run(profile.backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			t.Setenv(profile.key, "unselected-environment-secret")
			root := t.TempDir()
			writeSingleDeploymentConfig(t, filepath.Join(root, ".swarm", "swarm.yaml"), "llm:\n  backend: claude_cli\n")
			selected := filepath.Join(t.TempDir(), "selected.yaml")
			writeSingleDeploymentConfig(t, selected, "llm:\n  backend: "+profile.backend+"\n")
			prefix := []string{"--config", selected, "secrets"}
			code, stdout, stderr := executeRootCommandWithInput(context.Background(), root, append(prefix, "check", "--json"), "")
			var missing secretsCheckResult
			if err := json.Unmarshal([]byte(stdout), &missing); err != nil || code != CLIExitRuntime || missing.OK || len(missing.Missing) != 1 || missing.Missing[0].Key != profile.key || missing.Missing[0].Present {
				t.Fatalf("environment must not satisfy selected provider: code=%d result=%+v error=%v stdout=%s stderr=%s", code, missing, err, stdout, stderr)
			}
			secret := "selected-file-provider-secret"
			code, stdout, stderr = executeRootCommandWithInput(context.Background(), root, append(prefix, "set", profile.key, "--stdin"), secret+"\n")
			if code != 0 || strings.Contains(stdout+stderr, secret) || strings.Contains(stdout+stderr, "unselected-environment-secret") {
				t.Fatalf("set failed/leaked value: code=%d stdout=%s stderr=%s", code, stdout, stderr)
			}
			code, stdout, stderr = executeRootCommandWithInput(context.Background(), root, append(prefix, "list", "--present", "--json"), "")
			var listed secretsListResult
			if err := json.Unmarshal([]byte(stdout), &listed); err != nil || code != 0 || len(listed.Secrets) != 2 {
				t.Fatalf("list readback: code=%d result=%+v error=%v stdout=%s stderr=%s", code, listed, err, stdout, stderr)
			}
			inventory := listed.Secrets[0]
			if inventory.Key != profile.key || !inventory.Present || inventory.Source != "env" || inventory.Writable || !inventory.Shadowed || len(inventory.RequiredBy) != 0 {
				t.Fatalf("environment inventory readback=%+v", inventory)
			}
			record := listed.Secrets[1]
			if record.Key != profile.key || !record.Present || record.Source != "file" || !record.Writable || len(record.RequiredBy) != 1 || record.RequiredBy[0] != (secretRequirement{Kind: "provider", Name: profile.backend}) {
				t.Fatalf("file-backed provider readback=%+v", record)
			}
			if strings.Contains(stdout+stderr, secret) || strings.Contains(stdout+stderr, "unselected-environment-secret") {
				t.Fatalf("readback leaked secret: stdout=%s stderr=%s", stdout, stderr)
			}
			code, stdout, stderr = executeRootCommandWithInput(context.Background(), root, append(prefix, "check", "--json"), "")
			var present secretsCheckResult
			if err := json.Unmarshal([]byte(stdout), &present); err != nil || code != 0 || !present.OK || len(present.Missing) != 0 || strings.Contains(stdout+stderr, secret) || strings.Contains(stdout+stderr, "unselected-environment-secret") {
				t.Fatalf("check after set: code=%d result=%+v error=%v stdout=%s stderr=%s", code, present, err, stdout, stderr)
			}
		})
	}
}

func TestSingleDeploymentConfigSecretsRefuseInvalidSelectedFile(t *testing.T) {
	for _, invalid := range []struct{ name, body, diagnostic string }{
		{name: "missing"},
		{name: "parse", body: "llm: [\n"},
		{name: "backend", body: "llm:\n  backend: unsupported_backend\n", diagnostic: "unsupported_backend"},
	} {
		for _, selection := range []string{"locator", "flag"} {
			for _, command := range []string{"list", "check"} {
				t.Run(selection+"/"+invalid.name+"/"+command, func(t *testing.T) {
					isolateCLIAPIConfigEnv(t)
					t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
					root := t.TempDir()
					deployment := filepath.Join(root, ".swarm", "swarm.yaml")
					writeSingleDeploymentConfig(t, deployment, "llm:\n  backend: claude_cli\n")
					selected := filepath.Join(t.TempDir(), "selected.yaml")
					if invalid.name != "missing" {
						writeSingleDeploymentConfig(t, selected, invalid.body)
					}
					args := []string{"secrets", command, "--json"}
					if selection == "locator" {
						t.Setenv("SWARM_CONFIG", selected)
					} else {
						t.Setenv("SWARM_CONFIG", deployment)
						args = append([]string{"--config", selected}, args...)
					}
					code, stdout, stderr := executeRootCommandWithInput(context.Background(), root, args, "")
					wantDiagnostic := invalid.diagnostic
					if wantDiagnostic == "" {
						wantDiagnostic = selected
					}
					if code != CLIExitRuntime || stdout != "" || !strings.Contains(stderr, wantDiagnostic) {
						t.Fatalf("invalid selected file must refuse without fallback: code=%d stdout=%s stderr=%s", code, stdout, stderr)
					}
				})
			}
		}
	}
}
