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
	initial := runReleaseCommand(t, goldenStartupTimeout, base, goldenProcessEnv(t, base, "", 1), "", binary, "packs", "list", source, "--json")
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
			for _, command := range []string{"packs", "verify"} {
				t.Run("inventory/"+command, func(t *testing.T) {
					args := []string{"packs", "list", source, "--json"}
					if command == "verify" {
						args = []string{"verify", source, "--portable", "--json"}
					}
					result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, append(args, selector...)...)
					payload := json.RawMessage(result.output)
					if command == "verify" {
						var report struct {
							OK              bool
							ValidationScope string          `json:"validation_scope"`
							LiveReadiness   string          `json:"live_readiness"`
							PackInventory   json.RawMessage `json:"pack_inventory"`
						}
						if err := json.Unmarshal(payload, &report); err != nil || !report.OK || report.ValidationScope != "structural" || report.LiveReadiness != "not_evaluated" {
							t.Fatalf("compiled portable verification: json=%v\n%s", err, result.output)
						}
						payload = report.PackInventory
					}
					var actual inventory
					if err := json.Unmarshal(payload, &actual); err != nil || result.err != nil || actual.BaseMode != want.BaseMode || actual.BaseDigest == "" || actual.BaseDigest == embedded.BaseDigest || actual.EffectiveDigest == "" || actual.EffectiveDigest == embedded.EffectiveDigest || !reflect.DeepEqual(actual.BaseDirectories, want.BaseDirectories) || !reflect.DeepEqual(actual.Packs, want.Packs) {
						t.Fatalf("selected-file relative pack inventory: command=%v json=%v\n%s", result.err, err, result.output)
					}
				})
			}
			for _, pack := range want.Packs {
				t.Run("show/"+pack.ID, func(t *testing.T) {
					args := append([]string{"packs", "show", pack.ID, source, "--json"}, selector...)
					result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, args...)
					var show struct {
						Pack         entry
						ManifestYAML string            `json:"manifest_yaml"`
						Bodies       map[string]string `json:"bodies"`
					}
					if err := json.Unmarshal([]byte(result.output), &show); err != nil || result.err != nil || !reflect.DeepEqual(show.Pack, pack) || show.ManifestYAML == "" || len(show.Bodies) != len(pack.Bodies) {
						t.Fatalf("compiled selected pack: command=%v json=%v\n%s", result.err, err, result.output)
					}
					files, err := os.ReadDir(pack.Directory)
					if err != nil || len(files) != len(pack.Bodies)+1 {
						t.Fatalf("pack fixture files: %v %v", files, err)
					}
					for _, file := range files {
						body, err := os.ReadFile(filepath.Join(pack.Directory, file.Name()))
						actual, present := show.Bodies[file.Name()]
						if file.Name() == "manifest.yaml" {
							actual, present = show.ManifestYAML, true
						}
						if err != nil || !present || actual != string(body) {
							t.Fatalf("show changed selected %s bytes: %v", file.Name(), err)
						}
					}
				})
			}
			writeReleaseFile(t, configPath, "platform:\n  packs:\n    platform_dirs: [./missing-pack]\n")
			for _, command := range []struct {
				name string
				args []string
			}{
				{"list", []string{"packs", "list", source}},
				{"show", []string{"packs", "show", embedded.Packs[0].ID, source}},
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
				args := append([]string{"packs", "list", source, "--json"}, selector...)
				result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, args...)
				var actual inventory
				if err := json.Unmarshal([]byte(result.output), &actual); err != nil || result.err != nil || !reflect.DeepEqual(actual, embedded) {
					t.Fatalf("omitted override retained another document's packs: command=%v json=%v\n%s", result.err, err, result.output)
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
capabilities: {can: {emit_events: [raw], verify_secret: webhook_signing_secret}, cannot: [execute code]}
`)
		writeReleaseFile(t, filepath.Join(source, "acme-crm", "trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
		got := runReleaseCommand(t, goldenStartupTimeout, source, env, "", binary, "packs", "list", "--json")
		var actual inventory
		if err := json.Unmarshal([]byte(got.output), &actual); err != nil || got.err != nil ||
			actual.BaseDigest != embedded.BaseDigest || actual.EffectiveDigest != embedded.EffectiveDigest || len(actual.Packs) != len(embedded.Packs)+1 {
			t.Fatalf("project inventory: command=%v json=%v\n%s", got.err, err, got.output)
		}
		byID := make(map[string]entry)
		for _, pack := range actual.Packs {
			byID[pack.ID] = pack
		}
		for _, want := range []struct{ id, version string }{{"acme-crm", "1.0.0"}, {"telegram", "0.1.9"}} {
			pack := byID[want.id]
			shown := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "packs", "show", want.id, source, "--json")
			var view struct {
				Pack         entry
				ManifestYAML string `json:"manifest_yaml"`
				Bodies       map[string]string
			}
			manifest, err := os.ReadFile(filepath.Join(source, want.id, "manifest.yaml"))
			if jsonErr := json.Unmarshal([]byte(shown.output), &view); err != nil || jsonErr != nil || shown.err != nil ||
				pack.Source != "project" || pack.Version != want.version || !reflect.DeepEqual(view.Pack, pack) || view.ManifestYAML != string(manifest) {
				t.Fatalf("project %s list=%+v show=%v json=%v file=%v\n%s", want.id, pack, shown.err, jsonErr, err, shown.output)
			}
			for _, name := range pack.Bodies {
				body, err := os.ReadFile(filepath.Join(source, want.id, name))
				if err != nil || view.Bodies[name] != string(body) {
					t.Fatalf("project %s changed body %s: %v", want.id, name, err)
				}
			}
		}
		for _, pack := range embedded.Packs {
			if pack.ID != "telegram" && !reflect.DeepEqual(byID[pack.ID], pack) {
				t.Fatalf("installed fallback for %s changed: %+v", pack.ID, byID[pack.ID])
			}
		}
		writeReleaseFile(t, manifestPath, "not a pack manifest\n")
		invalid := runReleaseCommand(t, goldenStartupTimeout, source, env, "", binary, "packs", "show", "telegram", "--json")
		if invalid.err == nil || !strings.Contains(invalid.output, "telegram/manifest.yaml") {
			t.Fatalf("invalid project pack fell back: %v\n%s", invalid.err, invalid.output)
		}
	})
}
