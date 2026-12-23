package testtiming

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/platform"
	"gopkg.in/yaml.v3"
)

func TestReleaseWorkflowPlatformVersion(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(testTimingRepoRoot(t), ".github/workflows/release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		On struct {
			Dispatch struct {
				Inputs map[string]struct{ Default string } `yaml:"inputs"`
			} `yaml:"workflow_dispatch"`
		} `yaml:"on"`
		Jobs map[string]struct{ Steps []ciWorkflowStep } `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &workflow); err != nil {
		t.Fatal(err)
	}
	step := findWorkflowStep(workflow.Jobs["build"].Steps, "Start the binary outside the checkout and package only the allowlist")
	if step == nil || step.Run == "" || step.If != "" || step.ContinueOnError {
		t.Fatalf("release smoke gate must run and block packaging on failure: %+v", step)
	}
	rehearsal := workflow.On.Dispatch.Inputs["version"].Default
	if rehearsal == "" {
		t.Fatal("missing rehearsal version default")
	}
	embedded, err := platform.PlatformVersion()
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, version, platform, mismatch string
	}{
		{name: "stable", version: "v1.2.3", platform: "1.2.3"},
		{name: "prerelease", version: "v1.2.3-rc.4", platform: "1.2.3"},
		{name: "rehearsal_default", version: rehearsal, platform: embedded},
		{name: "stable_mismatch", version: "v1.2.4", platform: "1.2.3", mismatch: `"1.2.3"`},
		{name: "prerelease_mismatch", version: "v1.2.4-rc.4", platform: "1.2.3", mismatch: `"1.2.3"`},
		{name: "missing_platform", version: "v1.2.3", mismatch: "null"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			stage := filepath.Join(dir, "release-stage")
			for _, path := range []string{stage, filepath.Join(dir, "release-assets")} {
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			stub := "#!/bin/sh\nset -eu\ntest \"$#\" = 2 && test \"$1\" = version && test \"$2\" = --json || exit 2\nprintf '%s\\n' \"$VERSION_JSON\"\n"
			if err := os.WriteFile(filepath.Join(stage, "swarm"), []byte(stub), 0o700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"LICENSE", "README.md"} {
				if err := os.WriteFile(filepath.Join(stage, name), []byte(name), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			const sha, built = "0123456789abcdef0123456789abcdef01234567", "2026-01-01T00:00:00Z"
			version := map[string]string{
				"binary_version": tt.version, "commit": sha, "built": built, "goos": "linux", "goarch": "amd64",
			}
			if tt.platform != "" {
				version["platform_version"] = tt.platform
			}
			payload, err := json.Marshal(version)
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "bash", "-c", step.Run)
			cmd.Env = append(cmd.Environ(), "RUNNER_TEMP="+dir, "VERSION="+tt.version, "SOURCE_SHA="+sha,
				"BUILT="+built, "GOOS=linux", "GOARCH=amd64", "VERSION_JSON="+string(payload))
			output, runErr := cmd.CombinedOutput()
			info, statErr := os.Stat(filepath.Join(dir, "release-assets", "swarm_"+tt.version+"_linux_amd64.tar.gz"))
			if tt.mismatch != "" {
				if runErr == nil || !strings.Contains(string(output), tt.version) || !strings.Contains(string(output), tt.mismatch) {
					t.Errorf("release smoke must refuse with tag %s and platform %s: %v\n%s", tt.version, tt.mismatch, runErr, output)
				}
				if !errors.Is(statErr, os.ErrNotExist) {
					t.Errorf("refused release must not create an archive: %v", statErr)
				}
			} else if runErr != nil || statErr != nil || info.Size() == 0 {
				t.Fatalf("matching release did not produce an archive: run=%v archive=%v\n%s", runErr, statErr, output)
			}
		})
	}
}
