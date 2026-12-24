package releasee2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestSingleDeploymentConfigReleaseRelativePackSelection(t *testing.T) {
	binary := buildReleaseBinary(t, t.TempDir())
	type entry struct {
		ID, Version, Source, Directory string
		Bodies                         []string `json:"bodies"`
		ManifestHash                   string   `json:"manifest_hash"`
	}
	type inventory struct {
		BaseMode        string   `json:"base_mode"`
		BaseDigest      string   `json:"base_digest"`
		BaseDirectories []string `json:"base_directories"`
		EffectiveDigest string   `json:"effective_digest"`
		Packs           []entry
	}
	base := goldenReleaseRoot(t)
	source := filepath.Join(base, "source")
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "examples/routing/root-ingress"), source)
	verifyArgs := []string{"verify", source, "--portable", "--json"}
	readVerification := func(t *testing.T, cwd string, env, selector []string) (inventory, string) {
		t.Helper()
		args := append(append([]string(nil), verifyArgs...), selector...)
		result := runReleaseCommand(t, goldenStartupTimeout, cwd, env, "", binary, args...)
		var report struct {
			OK              bool      `json:"ok"`
			ValidationScope string    `json:"validation_scope"`
			LiveReadiness   string    `json:"live_readiness"`
			PackInventory   inventory `json:"pack_inventory"`
			BundleHash      string    `json:"bundle_hash"`
		}
		if err := json.Unmarshal([]byte(result.output), &report); err != nil || result.err != nil || !report.OK || report.ValidationScope != "structural" || report.LiveReadiness != "not_evaluated" {
			t.Fatalf("compiled portable verification: command=%v json=%v\n%s", result.err, err, result.output)
		}
		return report.PackInventory, report.BundleHash
	}
	initial := runReleaseCommand(t, goldenStartupTimeout, base, goldenProcessEnv(t, base, "", 1), "", binary, "describe", "pack", "--json")
	var embedded inventory
	if err := json.Unmarshal([]byte(initial.output), &embedded); err != nil || initial.err != nil || embedded.BaseMode != "embedded" || embedded.BaseDigest == "" || embedded.EffectiveDigest == "" || len(embedded.Packs) == 0 || len(embedded.BaseDirectories) != 0 {
		t.Fatalf("compiled embedded inventory: command=%v json=%v\n%s", initial.err, err, initial.output)
	}
	for _, mode := range []string{"deployment", "locator", "explicit"} {
		t.Run(mode, func(t *testing.T) {
			root := goldenReleaseRoot(t)
			env := goldenProcessEnv(t, root, "", 1)
			for _, path := range []string{"swarm.yaml", "home/.config/swarm/swarm.yaml", "home/.config/swarm/config.yaml"} {
				writeReleaseFile(t, filepath.Join(root, path), "runtime: null\n")
			}
			configPath := filepath.Join(root, ".swarm", "swarm.yaml")
			var selector []string
			if mode != "deployment" {
				writeReleaseFile(t, configPath, "runtime: null\n")
				configPath = filepath.Join(root, "operator", "deployment.yaml")
				if mode == "locator" {
					env = append(env, "SWARM_CONFIG=operator/deployment.yaml")
				} else {
					selector = []string{"--config", "operator/deployment.yaml"}
					env = append(env, "SWARM_CONFIG=missing-unselected.yaml")
				}
			}
			lines := []string{"platform:", "  packs:", "    platform_dirs:"}
			want := inventory{BaseMode: "development_override"}
			for _, pack := range embedded.Packs {
				if pack.Source != "embedded" || !filepath.IsLocal(pack.Directory) || pack.ID == "" || filepath.Base(pack.ID) != pack.ID || pack.ManifestHash == "" {
					t.Fatalf("invalid fixture pack coordinates: %+v", pack)
				}
				dir := filepath.Join(filepath.Dir(configPath), "selected-packs", pack.ID)
				copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs", pack.Directory), dir)
				lines = append(lines, "      - ./selected-packs/"+pack.ID)
				want.BaseDirectories = append(want.BaseDirectories, dir)
				pack.Directory, pack.Source = dir, "development_override"
				want.Packs = append(want.Packs, pack)
			}
			writeReleaseFile(t, configPath, strings.Join(lines, "\n")+"\n")
			result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, append([]string{"describe", "pack", "--json"}, selector...)...)
			var selected inventory
			if err := json.Unmarshal([]byte(result.output), &selected); err != nil || result.err != nil || selected.BaseDigest == "" || selected.EffectiveDigest != selected.BaseDigest {
				t.Fatalf("compiled selected inventory: command=%v json=%v\n%s", result.err, err, result.output)
			}
			want.BaseDigest, want.EffectiveDigest = selected.BaseDigest, selected.EffectiveDigest
			if actual, _ := readVerification(t, root, env, selector); !reflect.DeepEqual(actual, want) || actual.BaseDigest == embedded.BaseDigest || actual.EffectiveDigest == embedded.EffectiveDigest {
				t.Fatalf("selected-file relative pack identity and inventory: got %+v, want %+v", actual, want)
			}
			writeReleaseFile(t, configPath, "platform:\n  packs:\n    platform_dirs: [./missing-pack]\n")
			for _, command := range []struct {
				name string
				args []string
			}{
				{"list", []string{"describe", "pack"}},
				{"show", []string{"describe", "pack", embedded.Packs[0].ID, source}},
				{"verify", []string{"verify", source, "--portable"}},
			} {
				t.Run("missing/"+command.name, func(t *testing.T) {
					result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, append(command.args, selector...)...)
					exit, exited := result.err.(*exec.ExitError)
					path := filepath.Join(filepath.Dir(configPath), "missing-pack")
					if !exited || exit.ExitCode() != 2 || !strings.Contains(result.output, fmt.Sprintf("capture provider %s: file does not exist", filepath.Base(path))) {
						t.Fatalf("missing selected pack did not refuse at captured provider owner: %v\n%s", result.err, result.output)
					}
				})
			}
			t.Run("replacement", func(t *testing.T) {
				writeReleaseFile(t, configPath, "runtime:\n  recovery_on_startup: false\n")
				if actual, _ := readVerification(t, root, env, selector); !reflect.DeepEqual(actual, embedded) {
					t.Fatalf("omitted override retained another document's packs: %+v", actual)
				}
			})
			for _, path := range []string{filepath.Join(root, ".swarm", "stores"), filepath.Join(root, "home", ".swarm"), filepath.Join(source, ".swarm", "packs")} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("read command created state/imports %s: %v", path, err)
				}
			}
		})
	}
	t.Run("project", func(t *testing.T) {
		env := goldenProcessEnv(t, base, "", 1)
		telegram := filepath.Join(source, "telegram")
		copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers/telegram"), telegram)
		manifestPath := filepath.Join(telegram, "manifest.yaml")
		manifest, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, manifestPath, strings.Replace(string(manifest), "version: 0.1.0", "version: 0.1.9", 1))
		writeReleaseFile(t, filepath.Join(source, "acme-crm", "manifest.yaml"), `version: 1.0.0
platform_version: '*'
`)
		writeReleaseFile(t, filepath.Join(source, "acme-crm", "trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
		got := runReleaseCommand(t, goldenStartupTimeout, source, env, "", binary, "describe", "--json")
		type provider struct{ Name, Path, Version string }
		var view struct {
			Providers  []provider
			SourceHash string `json:"source_hash"`
		}
		actual, bundleHash := readVerification(t, base, env, nil)
		if err := json.Unmarshal([]byte(got.output), &view); err != nil || got.err != nil || bundleHash == "" || view.SourceHash != bundleHash ||
			!reflect.DeepEqual(view.Providers, []provider{{"acme-crm", "acme-crm", "1.0.0"}, {"telegram", "telegram", "0.1.9"}}) {
			t.Fatalf("project paths and admitted bytes: command=%v json=%v verify bundle=%q\n%s", got.err, err, bundleHash, got.output)
		}
		if !reflect.DeepEqual(actual, embedded) {
			t.Fatalf("project providers changed the installed inventory: %+v", actual)
		}
		writeReleaseFile(t, manifestPath, "not a pack manifest\n")
		invalid := runReleaseCommand(t, goldenStartupTimeout, source, env, "", binary, "describe", "pack", "telegram", "--json")
		if invalid.err == nil || !strings.Contains(invalid.output, "telegram/manifest.yaml") {
			t.Fatalf("invalid project pack fell back: %v\n%s", invalid.err, invalid.output)
		}
	})
}
