package releasee2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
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

func TestSingleDeploymentConfigReleaseSecretsReadback(t *testing.T) {
	binary := buildReleaseBinary(t, t.TempDir())
	t.Run("agentless_project", func(t *testing.T) {
		root := goldenReleaseRoot(t)
		project := filepath.Join(root, "project")
		env := append(goldenProcessEnv(t, root, "", 0), "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
		writeReleaseFile(t, filepath.Join(project, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeReleaseFile(t, filepath.Join(project, "schema.yaml"), "stages: []\ninputs: [inbound.github.raw.issues]\n")
		copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers/github"), filepath.Join(project, "github"))
		const key = "github.webhook_signing_secret"
		check := func() releaseCommandResult {
			return runReleaseCommand(t, goldenStartupTimeout, project, env, "", binary, "secrets", "check", "--json")
		}
		result := check()
		if exit, ok := result.err.(*exec.ExitError); !ok || exit.ExitCode() != 3 {
			t.Fatalf("missing project credential: %v\n%s", result.err, result.output)
		}
		var report struct {
			OK      bool
			Missing []struct {
				Key, Source string
				Present     bool
			}
		}
		if err := json.Unmarshal([]byte(result.output), &report); err != nil || report.OK || len(report.Missing) != 1 ||
			report.Missing[0].Key != key || report.Missing[0].Present {
			t.Fatalf("project credential census: %v\n%s", err, result.output)
		}
		const value = "synthetic-project-signing-secret"
		set := runReleaseCommand(t, goldenStartupTimeout, project, env, value+"\n", binary, "secrets", "set", key, "--stdin")
		if set.err != nil {
			t.Fatalf("store test credential: %v\n%s", set.err, set.output)
		}
		result = check()
		if err := json.Unmarshal([]byte(result.output), &report); err != nil || result.err != nil ||
			!report.OK || len(report.Missing) != 0 || strings.Contains(result.output, value) {
			t.Fatalf("project credential check: command=%v json=%v\n%s", result.err, err, result.output)
		}
		writeReleaseFile(t, filepath.Join(project, "agents.yaml"), "reviewer:\n  model: regular\n  intent: {inline: 'Review the incoming message.'}\n  subscriptions: [inbound.github.raw.issues]\n")
		assertDeploymentSecretReadback(t, check(), "check", "ANTHROPIC_API_KEY", "anthropic", false)
		if _, err := os.Stat(filepath.Join(project, ".swarm", "stores")); !os.IsNotExist(err) {
			t.Fatalf("check created a store: %v", err)
		}
	})
	t.Run("registered_account_not_checked", func(t *testing.T) {
		root := goldenReleaseRoot(t)
		project := filepath.Join(root, "project")
		env := append(goldenProcessEnv(t, root, "", 0), "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
		writeReleaseFile(t, filepath.Join(project, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeReleaseFile(t, filepath.Join(project, "schema.yaml"), "stages: []\ninputs: [inbound.telegram.raw]\n")
		copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers/telegram"), filepath.Join(project, "telegram"))
		selected := storetest.StartSQLiteRuntimeStore(t)
		writeReleaseFile(t, filepath.Join(project, ".swarm", "swarm.yaml"), fmt.Sprintf("store:\n  backend: sqlite\n  sqlite:\n    path: %q\n", selected.Path()))
		check := func() releaseCommandResult {
			return runReleaseCommand(t, goldenStartupTimeout, project, env, "", binary, "secrets", "check", "--json")
		}
		const declaredKey = "telegram.webhook_signing_secret"
		assertDeclaredChecked := func(phase string) {
			t.Helper()
			got := check()
			if exit, ok := got.err.(*exec.ExitError); !ok || exit.ExitCode() != 3 ||
				!strings.Contains(got.output, declaredKey) || strings.Contains(got.output, "not_checked") {
				t.Fatalf("%s must check the declared key: %v\n%s", phase, got.err, got.output)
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
		textCheck := func() releaseCommandResult {
			return runReleaseCommand(t, goldenStartupTimeout, project, env, "", binary, "secrets", "check")
		}
		if got := textCheck(); got.err != nil || got.output != notice+"all checked secrets are present\n" {
			t.Fatalf("registered account notice: %v\n%s", got.err, got.output)
		}
		var report struct {
			OK         bool
			Missing    []json.RawMessage
			NotChecked []struct{ Provider, Folder string } `json:"not_checked"`
		}
		got := check()
		if err := json.Unmarshal([]byte(got.output), &report); err != nil || got.err != nil || !report.OK ||
			len(report.Missing) != 0 || len(report.NotChecked) != 1 || report.NotChecked[0].Provider != "telegram" ||
			report.NotChecked[0].Folder != "." || strings.Contains(got.output, declaredKey) || strings.Contains(got.output, registeredKey) {
			t.Fatalf("registered account JSON: command=%v json=%v\n%s", got.err, err, got.output)
		}
		agentPath := filepath.Join(project, "agents.yaml")
		writeReleaseFile(t, agentPath, "reviewer:\n  model: regular\n  intent: {inline: 'Review the incoming message.'}\n  subscriptions: [inbound.telegram.raw]\n")
		got = textCheck()
		if exit, ok := got.err.(*exec.ExitError); !ok || exit.ExitCode() != 3 ||
			!strings.Contains(got.output, "ANTHROPIC_API_KEY") || !strings.HasSuffix(got.output, notice) ||
			strings.Contains(got.output, declaredKey) || strings.Contains(got.output, registeredKey) {
			t.Fatalf("unchecked account hid a checked missing secret: %v\n%s", got.err, got.output)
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
		writeReleaseFile(t, badStore, "not a SQLite database")
		writeReleaseFile(t, filepath.Join(project, ".swarm", "swarm.yaml"), fmt.Sprintf("store:\n  backend: sqlite\n  sqlite:\n    path: %q\n", badStore))
		if got := check(); got.err == nil || json.Valid([]byte(got.output)) || strings.Contains(got.output, "not checked") {
			t.Fatalf("unreadable store became a successful or unchecked result: %v\n%s", got.err, got.output)
		}
	})
	for _, profile := range []struct{ backend, key string }{
		{"claude_cli", "CLAUDE_CODE_OAUTH_TOKEN"},
		{"anthropic", "ANTHROPIC_API_KEY"},
		{"openai_responses", "OPENAI_API_KEY"},
	} {
		for _, mode := range []string{"deployment", "locator", "explicit"} {
			t.Run(profile.backend+"/"+mode, func(t *testing.T) {
				root := goldenReleaseRoot(t)
				env := goldenProcessEnv(t, root, "", 1)
				env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
				for _, path := range []string{"swarm.yaml", "home/.config/swarm/swarm.yaml", "home/.config/swarm/config.yaml"} {
					writeReleaseFile(t, filepath.Join(root, path), "llm: [\n")
				}
				selected := filepath.Join(root, ".swarm", "swarm.yaml")
				var selector []string
				if mode != "deployment" {
					writeReleaseFile(t, selected, "llm: [\n")
					selected = filepath.Join(root, "operator.yaml")
					if mode == "locator" {
						env = append(env, "SWARM_CONFIG=operator.yaml")
					} else {
						env = append(env, "SWARM_CONFIG=missing-unselected.yaml")
						selector = []string{"--config", "operator.yaml"}
					}
				}
				writeReleaseFile(t, selected, "llm:\n  backend: "+profile.backend+"\n")
				const environmentValue = "unselected-config-proof-environment-value"
				// API provider environment values require explicit delegation, not file selection.
				if profile.backend != "claude_cli" {
					env = append(env, profile.key+"="+environmentValue)
				}
				const fileValue = "selected-config-proof-file-value"
				run := func(command, input string, args ...string) releaseCommandResult {
					t.Helper()
					argv := append([]string{"secrets", command}, selector...)
					argv = append(argv, args...)
					result := runReleaseCommand(t, goldenStartupTimeout, root, env, input, binary, argv...)
					if strings.Contains(result.output, environmentValue) || strings.Contains(result.output, fileValue) {
						t.Fatal("compiled secrets command exposed a credential value")
					}
					return result
				}
				listed := run("list", "", "--json")
				assertDeploymentSecretReadback(t, listed, "list", profile.key, profile.backend, false)
				missing := run("check", "", "--json")
				assertDeploymentSecretReadback(t, missing, "check", profile.key, profile.backend, false)
				set := run("set", fileValue+"\n", profile.key, "--stdin")
				wantWriteMetadata := "source=file writable=yes shadowed=no present=yes"
				if profile.backend != "claude_cli" {
					wantWriteMetadata = "source=env writable=no shadowed=yes present=yes"
				}
				if set.err != nil || !strings.Contains(set.output, "key="+profile.key+" "+wantWriteMetadata) {
					t.Fatalf("compiled stdin credential write: %v\n%s", set.err, set.output)
				}
				present := run("list", "", "--present", "--json")
				assertDeploymentSecretReadback(t, present, "list", profile.key, profile.backend, true)
				checked := run("check", "", "--json")
				assertDeploymentSecretReadback(t, checked, "check", profile.key, profile.backend, true)
			})
		}
	}
	for _, invalid := range []struct{ name, body, diagnostic string }{
		{name: "missing"},
		{name: "parse", body: "llm: [\n"},
		{name: "backend", body: "llm:\n  backend: unsupported_backend\n", diagnostic: "unsupported_backend"},
	} {
		for _, mode := range []string{"locator", "explicit"} {
			t.Run("refusal/"+invalid.name+"/"+mode, func(t *testing.T) {
				root := goldenReleaseRoot(t)
				env := goldenProcessEnv(t, root, "", 1)
				env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
				writeReleaseFile(t, filepath.Join(root, ".swarm", "swarm.yaml"), "llm:\n  backend: claude_cli\n")
				selected := filepath.Join(root, "operator.yaml")
				if invalid.name != "missing" {
					writeReleaseFile(t, selected, invalid.body)
				}
				var selector []string
				if mode == "locator" {
					env = append(env, "SWARM_CONFIG=operator.yaml")
				} else {
					env = append(env, "SWARM_CONFIG=.swarm/swarm.yaml")
					selector = []string{"--config", "operator.yaml"}
				}
				for _, command := range []string{"list", "check"} {
					result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, append([]string{"secrets", command, "--json"}, selector...)...)
					exit, exited := result.err.(*exec.ExitError)
					want := invalid.diagnostic
					if want == "" {
						want = selected
					}
					if !exited || exit.ExitCode() != 3 || !strings.Contains(result.output, want) || json.Valid([]byte(result.output)) {
						t.Fatalf("compiled %s must refuse the selected config without fallback: %v\n%s", command, result.err, result.output)
					}
				}
			})
		}
	}
}

func assertDeploymentSecretReadback(t *testing.T, result releaseCommandResult, command, key, backend string, present bool) {
	t.Helper()
	var report struct {
		OK      bool
		Secrets []struct {
			Key, Source string
			Writable    bool
			Shadowed    bool
			Present     bool
			RequiredBy  []struct{ Kind, Name string } `json:"required_by"`
		}
		Missing []struct {
			Key, Source string
			Present     bool
			RequiredBy  []struct{ Kind, Name string } `json:"required_by"`
		}
	}
	if err := json.Unmarshal([]byte(result.output), &report); err != nil {
		t.Fatalf("decode compiled secrets %s: %v\n%s", command, err, result.output)
	}
	if command == "check" && !present {
		exit, exited := result.err.(*exec.ExitError)
		if !exited || exit.ExitCode() != 3 || report.OK || len(report.Missing) != 1 {
			t.Fatalf("compiled selected requirement: %v\n%s", result.err, result.output)
		}
		record := report.Missing[0]
		if record.Key != key || record.Present || record.Source != "" || len(record.RequiredBy) != 1 || record.RequiredBy[0].Kind != "provider" || record.RequiredBy[0].Name != backend {
			t.Fatalf("wrong selected missing requirement: %s", result.output)
		}
		return
	}
	if result.err != nil {
		t.Fatalf("compiled secrets %s: %v\n%s", command, result.err, result.output)
	}
	if command == "check" {
		if !report.OK || len(report.Missing) != 0 {
			t.Fatalf("compiled check lost file-backed credential: %s", result.output)
		}
		return
	}
	wantRecords := 1
	if present && backend != "claude_cli" {
		wantRecords = 2
	}
	if len(report.Secrets) != wantRecords {
		t.Fatalf("compiled list lost an exact consumer observation: %s", result.output)
	}
	if wantRecords == 2 {
		inventory := report.Secrets[0]
		if inventory.Key != key || inventory.Source != "env" || !inventory.Present || inventory.Writable || !inventory.Shadowed || len(inventory.RequiredBy) != 0 {
			t.Fatalf("wrong environment inventory readback: %s", result.output)
		}
	}
	record := report.Secrets[wantRecords-1]
	wantSource := ""
	if present {
		wantSource = "file"
	}
	if record.Key != key || record.Present != present || record.Source != wantSource || (present && !record.Writable) || len(record.RequiredBy) != 1 || record.RequiredBy[0].Kind != "provider" || record.RequiredBy[0].Name != backend {
		t.Fatalf("wrong selected provider credential readback: %s", result.output)
	}
}
