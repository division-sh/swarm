package cliapp

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
)

func TestCLITargetProjectUsesOnlyRegisterAndPresence(t *testing.T) {
	root := mustInvocationRootForTest(t.TempDir()).Path()
	parent := filepath.Join(root, "shop")
	child := filepath.Join(parent, "child")
	nested := filepath.Join(parent, "deployment")
	outside := filepath.Join(root, "shop-other")
	for _, path := range []string{child, filepath.Join(nested, ".swarm"), outside} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeMarker := func(path string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("not parsed: ["), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeMarker(filepath.Join(child, "manifest.yaml"))
	writeMarker(filepath.Join(nested, ".swarm", "swarm.yaml"))
	registered := []localContextEntry{{Descriptor: localContextDescriptor{ProjectRoot: parent}}}
	for _, tc := range []struct {
		name, cwd string
		entries   []localContextEntry
		want      cliAPITargetProject
	}{
		{"child flow belongs to registered project", child, registered, cliAPITargetProject{parent, true}},
		{"nearer deployment", nested, registered, cliAPITargetProject{nested, false}},
		{"sibling prefix not a project", outside, registered, cliAPITargetProject{}},
		{"manifest presence only", child, nil, cliAPITargetProject{child, false}},
		{"no downward search", root, nil, cliAPITargetProject{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := locateCLITargetProject(mustInvocationRootForTest(tc.cwd), tc.entries)
			if err != nil || got != tc.want {
				t.Fatalf("project facts = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestCLITargetProjectRefusesDeadAndAmbiguousWithoutFallingThrough(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	project := mustInvocationRootForTest(t.TempDir())
	swarmDir := t.TempDir()
	registry := newLocalContextRegistry(swarmDir)
	server := startCLIAPIRuntimeIdentityServer(t, "live")
	writeCLIAPITestContext(t, registry, "foreign", "live", server.URL, t.TempDir())
	if err := registry.SetCurrent("foreign"); err != nil {
		t.Fatal(err)
	}
	opts := rootCommandOptions{invocationRoot: project, swarmDir: swarmDir, apiCommandClass: cliAPICommandClassControl}
	peer := project.Path() + " "
	if err := os.Mkdir(peer, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(peer) })
	writeCLIAPITestContext(t, registry, "different-path", "live", server.URL, peer)
	writeCLIAPITestContext(t, registry, "one", "live", server.URL, project.Path())
	if target, err := resolveCLIAPITarget(opts, cliCommandConfig{}); err != nil || target.contextName != "one" {
		t.Fatalf("distinct project paths must not be grouped: context=%q, %v", target.contextName, err)
	}
	writeCLIAPITestContext(t, registry, "one", "old", server.URL, project.Path())
	if _, err := resolveCLIAPITarget(opts, cliCommandConfig{}); err == nil || !strings.Contains(err.Error(), "identity_mismatch") {
		t.Fatalf("stale project should not fall through: %v", err)
	}
	writeCLIAPITestContext(t, registry, "one", "live", server.URL, project.Path())
	writeCLIAPITestContext(t, registry, "two", "live", server.URL, project.Path())
	if _, err := resolveCLIAPITarget(opts, cliCommandConfig{}); err == nil ||
		!strings.Contains(err.Error(), "multiple live project contexts") ||
		!strings.Contains(err.Error(), `"one", "two"`) {
		t.Fatalf("ambiguous project should list choices without selecting: %v", err)
	}
}

func TestCLIProjectWriteFallbackChecksOwnedListenerWithoutDisclosingUserinfo(t *testing.T) {
	const userinfo = "user-canary:secret-canary"
	desc := testLocalContextDescriptor("other", "runtime-other")
	desc.ProjectRoot = t.TempDir()
	desc.APIServer = "http://" + userinfo + "@127.0.0.1:8081"
	project := t.TempDir()
	for _, tc := range []struct {
		name, client, listen, want string
		calls                      int
	}{
		{"default foreign listener", "", "", "refused", 1},
		{"scaffold foreign listener", "http://127.0.0.1:8081", "127.0.0.1:8081", "refused", 1},
		{"explicit client-only config", "http://127.0.0.1:8081", "", "http://127.0.0.1:8081/v1/rpc", 0},
		{"project has its own different listener", "http://127.0.0.1:8082", "127.0.0.1:8082", "http://127.0.0.1:8082/v1/rpc", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cliCommandConfig{Connection: cliConnectionConfig{APIServer: tc.client}, Serve: cliServeConfig{APIListenAddr: tc.listen}}
			caller := &fakeRuntimeIdentityCaller{result: apiv1.RuntimeIdentityResult{RuntimeInstanceID: desc.RuntimeInstanceID}}
			target, err := resolveCLIAPIProjectFallback(t.Context(), cfg, project, caller, []localContextEntry{{Descriptor: desc, Status: localContextStatusOK}})
			if caller.calls != tc.calls {
				t.Fatalf("identity calls = %d, want %d", caller.calls, tc.calls)
			}
			if tc.want == "refused" {
				if err == nil || target.rpcEndpoint != "" {
					t.Fatalf("known foreign listener returned a business target: %+v, %v", target, err)
				}
				for _, fact := range []string{project, desc.Name, "http://127.0.0.1:8081", "The command wasn't sent.", "--api-server"} {
					if !strings.Contains(err.Error(), fact) {
						t.Errorf("missing %q in %v", fact, err)
					}
				}
				if strings.Contains(err.Error(), "user-canary") || strings.Contains(err.Error(), "secret-canary") {
					t.Fatal("foreign address exposed userinfo")
				}
			} else if err != nil || target.rpcEndpoint != tc.want {
				t.Fatalf("fallback = %+v, %v; want %s", target, err, tc.want)
			}
		})
	}
}

func TestCLIProjectReadNoteKeepsMachineOutputAndRedactsAddress(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "manifest.yaml"), []byte("not parsed: ["), 0o600); err != nil {
		t.Fatal(err)
	}
	swarmDir := t.TempDir()
	registry := newLocalContextRegistry(swarmDir)
	server := startCLIAPIRuntimeIdentityServer(t, "foreign")
	address := "http://user-canary:secret-canary@" + strings.TrimPrefix(server.URL, "http://")
	writeCLIAPITestContext(t, registry, "foreign", "foreign", address, t.TempDir())
	if err := registry.SetCurrent("foreign"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"", "--json", "--quiet"} {
		var out, errOut bytes.Buffer
		args := []string{"--swarm-dir", swarmDir, "run", "list"}
		if mode != "" {
			args = append(args, mode)
		}
		if code := executeRootCommandWithOptions(t.Context(), cwd, args, &out, &errOut, defaultRootCommandOptions()); code != 0 {
			t.Fatalf("%s read failed: code=%d stderr=%s", mode, code, errOut.String())
		}
		text := errOut.String()
		if strings.Contains(text+out.String(), "user-canary") || strings.Contains(text+out.String(), "secret-canary") {
			t.Fatal("foreign address exposed userinfo")
		}
		if mode == "" && (!strings.Contains(text, server.URL) || strings.Count(text, "\n") != 1 || strings.Contains(out.String(), server.URL)) {
			t.Fatalf("expected one notice on stderr only: %q, %q", out.String(), text)
		}
		if mode != "" && text != "" {
			t.Fatalf("%s changed stderr: %q", mode, text)
		}
	}
}
