package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
)

func TestCommandProjectWritesTargetTheirOwnServers(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveCommandProjectTargets(t, filepath.Join(root, backend), binary, backend)
		})
	}
}

func proveCommandProjectTargets(t *testing.T, root, binary, backend string) {
	t.Helper()
	env := goldenProcessEnv(t, root, "", 0)
	source := filepath.Join(releaseE2ERepoRoot(t), "examples", "routing", "root-ingress")
	start := func(name, child string, dev bool, port int) (string, *releaseServeProcess) {
		t.Helper()
		working := filepath.Join(root, name)
		dir := filepath.Join(working, child)
		copyReleaseTree(t, source, dir)
		if child != "" {
			writeReleaseFile(t, filepath.Join(working, "manifest.yaml"), "not parsed: [")
		}
		spec := releaseProcessSpec{
			BinaryPath: binary, WorkingDir: working, Source: child, Store: "sqlite", Dev: dev, APIPort: port,
			DefaultExecutionSelection: true, Token: apiv1.DefaultLoopbackAPIToken, Env: env,
		}
		// Dev registration is only supported on the project-local SQLite scratch store.
		if !dev && backend == "postgres" {
			store := goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
			spec.Store, spec.Env = store.name, goldenProcessEnv(t, root, store.passwordEnv, 0)
			spec.ConfigPath = filepath.Join(root, name+".serve.yaml")
			writeReleaseFile(t, spec.ConfigPath, goldenRuntimeConfig(store))
		}
		process := startReleaseServe(t, spec)
		ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
		defer cancel()
		if err := process.waitReady(ctx); err != nil {
			t.Fatal(err)
		}
		return dir, process
	}
	command := func(dir string, args ...string) string {
		t.Helper()
		result := runReleaseCommand(t, goldenStartupTimeout, dir, env, "", binary, args...)
		if result.err != nil {
			t.Fatalf("%v: %v\n%s", args, result.err, result.output)
		}
		return result.output
	}
	publish := func(dir, marker string) string {
		t.Helper()
		out := command(dir, "event", "publish", "item.received", "--payload-json", fmt.Sprintf(`{"item_id":%q}`, marker))
		_, suffix, found := strings.Cut(out, " run_id=")
		if fields := strings.Fields(suffix); found && len(fields) != 0 {
			return fields[0]
		}
		t.Fatalf("no publication run: %s", out)
		return ""
	}
	list := func(dir string, args ...string) []string {
		t.Helper()
		out := command(dir, append([]string{"run", "list", "--json"}, args...)...)
		var reply struct {
			Runs []struct {
				ID string `json:"run_id"`
			} `json:"runs"`
		}
		if err := json.Unmarshal([]byte(out), &reply); err != nil {
			t.Fatalf("invalid run list: %v; %s", err, out)
		}
		var ids []string
		for _, run := range reply.Runs {
			ids = append(ids, run.ID)
		}
		return ids
	}
	requireRun := func(dir, id string, want bool, flags ...string) {
		t.Helper()
		if ids := list(dir, flags...); slices.Contains(ids, id) != want {
			t.Fatalf("run %q present=%v, want %v; got %v", id, !want, want, ids)
		}
	}
	a, serverA := start("shop-a", "flow", true, 0)
	b, serverB := start("shop-b", "", true, 0)
	runB := publish(b, "keep-b")
	runA := publish(filepath.Dir(a), "own-a")
	requireRun(a, runA, true)
	requireRun(a, runB, false)
	requireRun(b, runA, false, "--api-server", serverB.apiBase)
	command(filepath.Dir(a), "control", "nuke", "--yes")
	requireRun(a, runA, false, "--api-server", serverA.apiBase)
	requireRun(b, runB, true, "--api-server", serverB.apiBase)

	if err := serverA.killAndWait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	dead := runReleaseCommand(t, goldenStartupTimeout, a, env, "", binary, "control", "nuke", "--yes")
	if dead.err == nil || !strings.Contains(dead.output, "project context") || !strings.Contains(dead.output, "swarm context prune") {
		t.Fatalf("dead project did not refuse: %v\n%s", dead.err, dead.output)
	}
	requireRun(b, runB, true, "--api-server", serverB.apiBase)

	plain, plainServer := start("plain-configured", "", false, 0)
	writeReleaseFile(t, filepath.Join(plain, ".swarm", "swarm.yaml"), fmt.Sprintf("connection:\n  api_server: %q\n", plainServer.apiBase))
	plainRun := publish(plain, "own-plain")
	requireRun(plain, plainRun, true, "--api-server", plainServer.apiBase)
	command(plain, "control", "nuke", "--yes")
	requireRun(plain, plainRun, false, "--api-server", plainServer.apiBase)
	requireRun(b, runB, true, "--api-server", serverB.apiBase)

	unconfigured, defaultServer := start("plain-default", "", false, 8081)
	defaultRun := publish(unconfigured, "own-default")
	requireRun(unconfigured, defaultRun, true, "--api-server", defaultServer.apiBase)
	requireRun(b, runB, true, "--api-server", serverB.apiBase)
	if err := defaultServer.killAndWait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	foreign, foreignServer := start("foreign-default", "", true, 8081)
	foreignRun := publish(foreign, "keep-default")
	payload := filepath.Join(root, "run-start-payload.json")
	writeReleaseFile(t, payload, `{"item_id":"must-not-start"}`)
	blocked := runReleaseCommand(t, goldenStartupTimeout, plain, env, "", binary,
		"run", "start", "--event", "item.received", "--payload", payload, "--no-follow")
	if blocked.err == nil || !strings.Contains(blocked.output, fmt.Sprintf("project in %q", plain)) ||
		!strings.Contains(blocked.output, foreignServer.apiBase) || !strings.Contains(blocked.output, "The command wasn't sent.") ||
		!strings.Contains(blocked.output, "--connect or --api-port") || strings.Contains(blocked.output, "--context") {
		t.Fatalf("implicit run start did not refuse with its own flags: %v\n%s", blocked.err, blocked.output)
	}
	requireRun(foreign, foreignRun, true)
}
