package cliapp

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/config"
)

func TestUnifiedConfigExplicitPathBeatsSWARMCONFIGLocator(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	envPath := filepath.Join(t.TempDir(), "env.yaml")
	writeRuntimeConfigText(t, envPath, "connection:\n  api_server: http://127.0.0.1:1111\n")
	explicitPath := filepath.Join(t.TempDir(), "explicit.yaml")
	writeRuntimeConfigText(t, explicitPath, "connection:\n  api_server: http://127.0.0.1:2222\n")
	t.Setenv("SWARM_CONFIG", envPath)

	got, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{ExplicitPath: explicitPath})
	if err != nil {
		t.Fatalf("loadUnifiedConfig: %v", err)
	}
	if got.CLI.Connection.APIServer != "http://127.0.0.1:2222" || got.Source != unifiedConfigSourceExplicit {
		t.Fatalf("connection.api_server/source = %q/%q, want explicit config", got.CLI.Connection.APIServer, got.Source)
	}
}

func TestGeneratedUnifiedConfigExampleMatchesCommittedFile(t *testing.T) {
	got, err := os.ReadFile(filepath.Join(RepoRoot(), "swarm.example.yaml"))
	if err != nil {
		t.Fatalf("read swarm.example.yaml: %v", err)
	}
	want := generatedUnifiedConfigExample()
	if string(got) != want {
		t.Fatalf("swarm.example.yaml drifted from generated config example metadata:\n%s", firstStringDiff(string(got), want))
	}
}

func firstStringDiff(got, want string) string {
	max := len(got)
	if len(want) < max {
		max = len(want)
	}
	for i := 0; i < max; i++ {
		if got[i] != want[i] {
			return fmt.Sprintf("first diff at byte %d\ngot:  %q\nwant: %q", i, got[i:unifiedConfigTestMin(i+120, len(got))], want[i:unifiedConfigTestMin(i+120, len(want))])
		}
	}
	return fmt.Sprintf("length differs: got %d want %d", len(got), len(want))
}

func unifiedConfigTestMin(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func TestGeneratedUnifiedConfigExampleValidationSampleLoads(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	path := filepath.Join(t.TempDir(), "swarm.yaml")
	writeRuntimeConfigText(t, path, generatedUnifiedConfigValidationSample())
	if _, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{ExplicitPath: path}); err != nil {
		t.Fatalf("generated validation sample failed unified parser: %v\n%s", err, generatedUnifiedConfigValidationSample())
	}
}

func TestGeneratedUnifiedConfigExampleAdvertisedDoctorCommandWorks(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), t.TempDir(), []string{"doctor", "--target", "--json"}, &stdout, &stderr, defaultRootCommandOptions())
	if code != 0 {
		t.Fatalf("doctor --target --json code=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), `"mode": "target"`) {
		t.Fatalf("doctor --target --json missing target mode:\n%s", stdout.String())
	}
	text := generatedUnifiedConfigExample()
	if !strings.Contains(text, "swarm doctor --target") {
		t.Fatalf("generated example missing advertised doctor command:\n%s", text)
	}
	if strings.Contains(text, "swarm doctor config") {
		t.Fatalf("generated example advertises nonexistent doctor command:\n%s", text)
	}
}

func TestGeneratedUnifiedConfigExampleHeaderFitsPublicContract(t *testing.T) {
	text := generatedUnifiedConfigExample()
	header, _, ok := strings.Cut(text, "\n\n")
	if !ok {
		t.Fatalf("generated example missing blank line after header:\n%s", text)
	}
	lines := strings.Split(strings.TrimRight(header, "\n"), "\n")
	if len(lines) > 4 {
		t.Fatalf("generated example header has %d lines, want <= 4:\n%s", len(lines), header)
	}
	for _, line := range lines {
		if !strings.HasPrefix(line, "# ") {
			t.Fatalf("generated example header line is not a comment: %q\n%s", line, header)
		}
	}
}

func TestGeneratedUnifiedConfigExampleMetadataCoversSupportedRules(t *testing.T) {
	entries := map[string]unifiedConfigExampleEntry{}
	for _, entry := range unifiedConfigExampleEntries() {
		if entry.Path == "" || entry.Value == "" || entry.Description == "" {
			t.Fatalf("incomplete example metadata: %#v", entry)
		}
		if _, exists := entries[entry.Path]; exists {
			t.Fatalf("duplicate example metadata for %q", entry.Path)
		}
		entries[entry.Path] = entry
		if entry.RequiresRuleLookup {
			rule, ok := unifiedConfigRule(strings.Split(entry.Path, "."))
			if !ok {
				t.Fatalf("example metadata path %q is not accepted by unified config rules", entry.Path)
			}
			if rule.Split != "" || rule.InlineSecret {
				t.Fatalf("example metadata path %q is not a supported configurable leaf: %#v", entry.Path, rule)
			}
		}
	}
	for path, rule := range config.SourceKeyRules() {
		if !rule.SupportedExampleLeaf() {
			continue
		}
		if _, ok := entries[path]; !ok {
			t.Fatalf("supported unified config key %q missing generated example metadata", path)
		}
	}
}

func TestGeneratedUnifiedConfigExampleOmitsSplitUnsupportedAndPlaintextSecrets(t *testing.T) {
	text := generatedUnifiedConfigExample()
	for _, forbidden := range []string{
		"runtime.max_concurrent_agents",
		"runtime.event_poll_interval",
		"llm.runtime_mode",
		"llm.claude_api.default_model",
		"llm.claude_api.haiku_model",
		"llm.claude_cli.retries",
		"llm.claude_cli.no_session_persistence",
		"llm.claude_cli.use_tmux",
		"llm.openai_compatible.default_model",
		"llm.openai_compatible.low_cost_model",
		"prompts_dir",
		"platform_spec_path",
		"tooling_lock_file",
		"verification_gates_file",
		"agent_config_map_file",
		"claude-3-5-sonnet",
		".swarm/dev.db",
		"sharding",
		"\n#   password:",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("generated example exposes unsupported or plaintext-secret key %q:\n%s", forbidden, text)
		}
	}
	for _, want := range []string{"password_secret_key", "password_file", "password_env", "never store plaintext secrets"} {
		if !strings.Contains(text, want) {
			t.Fatalf("generated example missing secret-reference guidance %q:\n%s", want, text)
		}
	}
}

func TestGeneratedUnifiedConfigExampleUsesPublicVocabulary(t *testing.T) {
	text := generatedUnifiedConfigExample()
	if !strings.Contains(text, "port: 443 # Default 443. Every port uses HTTPS. Telegram accepts 443, 80, 88 and 8443. An automatic certificate needs public port 443.") {
		t.Fatal("generated port setting does not carry the approved settings text")
	}
	lower := strings.ToLower(text)
	for _, forbidden := range []string{
		"unified",
		"presence",
		"authority",
		"precedence",
		"drain",
	} {
		if strings.Contains(lower, forbidden) {
			t.Fatalf("generated example exposes internal vocabulary %q:\n%s", forbidden, text)
		}
	}
	if regexp.MustCompile(`#\d+`).MatchString(text) {
		t.Fatalf("generated example exposes issue-number implementation context:\n%s", text)
	}
}

func TestUnifiedConfigSelectedFileAndExplicitReplacement(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	repo := t.TempDir()
	userPath := ignoredUserGlobalConfigPath(t)
	if err := os.MkdirAll(filepath.Dir(userPath), 0o755); err != nil {
		t.Fatalf("mkdir user config: %v", err)
	}
	writeRuntimeConfigText(t, userPath, strings.Join([]string{
		"runtime:",
		"serve:",
		"  api_listen_addr: 127.0.0.1:1111",
	}, "\n")+"\n")
	writeRuntimeConfigText(t, filepath.Join(repo, "swarm.yaml"), strings.Join([]string{
		"serve:",
		"  api_listen_addr: 127.0.0.1:2222",
	}, "\n")+"\n")
	localDir := filepath.Join(repo, ".swarm")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("mkdir local config: %v", err)
	}
	writeRuntimeConfigText(t, filepath.Join(localDir, "swarm.yaml"), strings.Join([]string{
		"serve:",
		"  api_listen_addr: 127.0.0.1:3333",
	}, "\n")+"\n")

	got, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{RepoRoot: repo})
	if err != nil {
		t.Fatalf("loadUnifiedConfig: %v", err)
	}
	if got.CLI.Serve.APIListenAddr != "127.0.0.1:3333" {
		t.Fatalf("serve api listen addr = %q, want local-operator override", got.CLI.Serve.APIListenAddr)
	}
	explicitPath := filepath.Join(t.TempDir(), "explicit.yaml")
	writeRuntimeConfigText(t, explicitPath, "serve:\n  api_listen_addr: 127.0.0.1:4444\n")
	got, err = loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{RepoRoot: repo, ExplicitPath: explicitPath})
	if err != nil {
		t.Fatalf("load explicit unified config: %v", err)
	}
	if got.CLI.Serve.APIListenAddr != "127.0.0.1:4444" || got.Source != unifiedConfigSourceExplicit {
		t.Fatalf("explicit serve api/source = %q/%q", got.CLI.Serve.APIListenAddr, got.Source)
	}
}

func TestUnifiedConfigRejectsLegacyFlatShapeAndSplitUnsupported(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	for _, tt := range []struct {
		name string
		body string
		want string
	}{
		{name: "retired artifact root", body: "paths:\n  artifact_root: /tmp/artifacts\n", want: "unknown config key \"paths.artifact_root\""},
		{name: "old flat", body: "api_server: http://127.0.0.1:8081\n", want: "unknown config key \"api_server\""},
		{name: "retired trigger consent", body: "triggers: {acme/trigger.yaml: {acknowledge: removed}}\n", want: "unknown config key \"triggers\""},
		{name: "split unsupported", body: "runtime:\n  max_concurrent_agents: 4\n", want: "recognized but not yet supported"},
		{name: "retired claude cli retries", body: "llm:\n  claude_cli:\n    retries: 2\n", want: "unknown config key \"llm.claude_cli.retries\""},
		{name: "retired claude cli no session persistence", body: "llm:\n  claude_cli:\n    no_session_persistence: true\n", want: "unknown config key \"llm.claude_cli.no_session_persistence\""},
		{name: "retired claude cli tmux", body: "llm:\n  claude_cli:\n    use_tmux: true\n", want: "unknown config key \"llm.claude_cli.use_tmux\""},
		{name: "retired prompt directory", body: "paths:\n  prompts_dir: ./prompts\n", want: "unknown config key \"paths.prompts_dir\""},
		{name: "sharding split unsupported", body: "sharding:\n  enabled: true\n", want: "config key \"sharding\" is recognized but not yet supported"},
		{name: "sharding dotted split unsupported", body: "sharding.foo: true\n", want: "config key \"sharding.foo\" is recognized but not yet supported"},
		{name: "sharding typo unknown", body: "shardingtypo:\n  enabled: true\n", want: "unknown config key \"shardingtypo\""},
		{name: "unknown budget key", body: "budget:\n  not_a_real_key: 1\n", want: "unknown config key \"budget.not_a_real_key\""},
		{name: "unknown human task budget typo", body: "budget:\n  human_tasks:\n    max_tasks_per_wek: 1\n", want: "unknown config key \"budget.human_tasks.max_tasks_per_wek\""},
		{name: "unknown provider limit profile policy typo", body: "llm:\n  provider_limits:\n    anthropic:\n      max_concurency: 2\n", want: "unknown config key \"llm.provider_limits.anthropic.max_concurency\""},
		{name: "unknown provider limit model policy typo", body: "llm:\n  provider_limits:\n    anthropic:\n      models:\n        sonnet:\n          rate_limt: 10/m\n", want: "unknown config key \"llm.provider_limits.anthropic.models.sonnet.rate_limt\""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "swarm.yaml")
			writeRuntimeConfigText(t, path, tt.body)
			_, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{ExplicitPath: path})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("loadUnifiedConfig error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestUnifiedConfigAllowsProviderLimitsDynamicProfilesAndModels(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	path := filepath.Join(t.TempDir(), "swarm.yaml")
	writeRuntimeConfigText(t, path, strings.Join([]string{
		"llm:",
		"  provider_limits:",
		"    anthropic:",
		"      max_concurrency: 2",
		"      max_concurrency_max_wait: 1s",
		"      models:",
		"        gpt-4.1:",
		"          rate_limit: 30/m",
		"          rate_limit_max_wait: 1s",
	}, "\n")+"\n")

	got, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{ExplicitPath: path})
	if err != nil {
		t.Fatalf("loadUnifiedConfig: %v", err)
	}
	if _, ok := got.Config.LLM.ProviderLimits["anthropic"].Models["gpt-4.1"]; !ok {
		t.Fatalf("provider limit model key gpt-4.1 missing: %#v", got.Config.LLM.ProviderLimits["anthropic"].Models)
	}
}

func TestUnifiedConfigModelPrices(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	const prefix = "budget:\n  model_prices:\n    anthropic:\n      test-model.1:\n"
	for _, row := range []struct {
		name, body, refusal string
	}{
		{"configured", prefix + "        input: 0\n        output: 1.25\n", ""},
		{"extra field", prefix + "        input: 0\n        output: 1\n        cached_input: 0\n", "unknown config key"},
		{"quoted rate", prefix + "        input: '0'\n        output: 1\n", "must be a YAML number"},
		{"missing output", prefix + "        input: 0\n", "output must be a finite nonnegative number"},
		{"not a model mapping", "budget: {model_prices: {anthropic: []}}\n", "must be a YAML mapping"},
	} {
		t.Run(row.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "swarm.yaml")
			writeRuntimeConfigText(t, path, row.body)
			got, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{ExplicitPath: path})
			if row.refusal == "" {
				if err != nil {
					t.Fatal(err)
				}
				price, known := got.Config.Budget().ConfiguredModelPrice("anthropic", "test-model.1")
				if !known || price.Input != 0 || price.Output != 1.25 {
					t.Fatalf("configured price = %+v, known = %v", price, known)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), row.refusal) {
				t.Fatalf("config error = %v, want %q", err, row.refusal)
			}
			if row.name == "extra field" {
				if len(got.Diagnostics) != 1 {
					t.Fatalf("diagnostics = %+v", got.Diagnostics)
				}
				diagnostic := got.Diagnostics[0]
				if diagnostic.Kind != unifiedConfigDiagnosticUnknownKey || diagnostic.Key != "budget.model_prices.anthropic.test-model.1.cached_input" ||
					diagnostic.Path != path || diagnostic.Line != 7 || diagnostic.Column == 0 || !slices.Equal(diagnostic.ValidOptions, []string{"input", "output"}) {
					t.Fatalf("price field diagnostic lost its location or options: %+v", diagnostic)
				}
			}
		})
	}
}

func TestUnifiedConfigIgnoresProjectConnectionAndPaths(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	t.Run("connection key in project config", func(t *testing.T) {
		repo := t.TempDir()
		writeRuntimeConfigText(t, filepath.Join(repo, "swarm.yaml"), "connection:\n  api_server: http://127.0.0.1:8081\n")
		loaded, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{RepoRoot: repo})
		if err != nil || loaded.CLI.Connection.APIServer != "" || loaded.Path != "" {
			t.Fatalf("ignored project connection affected defaults: %+v, error=%v", loaded.CLI.Connection, err)
		}
	})

	t.Run("project-contained symlink escape", func(t *testing.T) {
		repo := t.TempDir()
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(repo, "contracts-link")); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		writeRuntimeConfigText(t, filepath.Join(repo, "swarm.yaml"), "paths:\n  platform_spec_path: contracts-link\n")
		loaded, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{RepoRoot: repo})
		if err != nil || loaded.CLI != (cliCommandConfig{}) || loaded.Path != "" {
			t.Fatalf("ignored project path affected defaults: %+v, error=%v", loaded.CLI.Paths, err)
		}
	})
}

func TestUnifiedConfigIgnoresExecutableAdjacentConfigYAML(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	writeIgnoredExecutableConfig(t, "runtime:\n  recovery_on_startup: false\n")
	loaded, err := loadUnifiedConfigForTest(t, unifiedConfigLoadOptions{RepoRoot: t.TempDir()})
	if err != nil || !loaded.Config.Runtime.RecoveryOnStartup || loaded.Path != "" {
		t.Fatalf("legacy executable config affected defaults: %v", err)
	}
}
