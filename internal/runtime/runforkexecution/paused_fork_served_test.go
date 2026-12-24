package runforkexecution_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/serveapp"
	"github.com/division-sh/swarm/tests/support/testpostgres"
	"github.com/division-sh/swarm/tests/support/testutil"
)

func TestSelectedPausedForkServedContinueBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) { proveServedPausedForkContinue(t, backend) })
	}
}

func proveServedPausedForkContinue(t *testing.T, backend string) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	dsn, cfg := filepath.Join(dir, "paused.sqlite"), filepath.Join(dir, "swarm.yaml")
	config := fmt.Sprintf("runtime:\n  recovery_on_startup: true\nstore:\n  backend: sqlite\n  sqlite:\n    path: %q\n", dsn)
	if backend == "postgres" {
		dsn = testutil.StartPostgresDSN(t)
		pg, err := testpostgres.ParseConnectionParameters(dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("FORK_PAUSED_POSTGRES_PASSWORD", pg.Password)
		config = fmt.Sprintf("runtime:\n  recovery_on_startup: true\nstore:\n  backend: postgres\ndatabase:\n  host: %q\n  port: %d\n  name: %q\n  user: %q\n  password_env: FORK_PAUSED_POSTGRES_PASSWORD\n  sslmode: %q\n",
			pg.Host, pg.Port, pg.Database, pg.User, pg.SSLMode)
	}
	if err := os.WriteFile(cfg, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	runforkexecution.ServePausedForkCrashFixture(t, backend, dsn, func(repo, source, child, replacement string) {
		root, err := cliapp.NewInvocationRoot(repo)
		if err != nil {
			t.Fatal(err)
		}
		address := make(chan net.Addr, 1)
		opts := cliapp.DefaultServeOptions()
		opts.APIListenAddr, opts.MCPListenAddr = "127.0.0.1:0", "127.0.0.1:0"
		opts.TestAPIListenerBound = func(addr net.Addr) { address <- addr }
		opts.SourceRoot, opts.ConfigPath, opts.SwarmDir, opts.SwarmDirSet = source, cfg, dir, true
		opts.Output, opts.ErrorOutput = os.Stderr, os.Stderr
		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			if code := serveapp.Run(ctx, root, opts); code != 0 {
				t.Errorf("serve exit=%d", code)
			}
		}()
		defer func() {
			cancel()
			select {
			case <-stopped:
			case <-time.After(opts.ShutdownGrace):
				t.Error("serve did not stop")
			}
		}()
		deadline := time.NewTimer(15 * time.Second)
		defer deadline.Stop()
		var base string
		select {
		case addr := <-address:
			base = "http://" + addr.String()
		case <-stopped:
			t.Fatal("serve stopped before listener bind")
		case <-deadline.C:
			t.Fatal("serve did not bind API listener")
		}
		client := &http.Client{Timeout: 2 * time.Second}
		defer client.CloseIdleConnections()
		for {
			if response, err := client.Get(base + "/readyz"); err == nil {
				response.Body.Close()
				if response.StatusCode == http.StatusOK {
					break
				}
			}
			select {
			case <-stopped:
				t.Fatal("serve stopped before readiness")
			case <-deadline.C:
				t.Fatal("serve did not reach readiness with parked owed work")
			case <-time.After(20 * time.Millisecond):
			}
		}
		call := func(method, runID string) json.RawMessage {
			return callSelectedPauseRPC(t, client, base, method, fmt.Sprintf(`{"run_id":%q}`, runID), nil)
		}
		if failure := call("run.continue", child); !strings.Contains(string(failure), replacement) {
			t.Fatalf("continue did not name the live replacement: %s", failure)
		}
		if failure := call("run.pause", replacement); len(failure) != 0 {
			t.Fatalf("pause replacement: %s", failure)
		}
		if failure := call("run.continue", child); len(failure) != 0 {
			t.Fatalf("continue paused fork: %s", failure)
		}
		wait, release := context.WithTimeout(t.Context(), 15*time.Second)
		defer release()
		for {
			var page struct {
				Events []struct {
					EventName string `json:"event_name"`
				} `json:"events"`
			}
			if failure := callSelectedPauseRPC(t, client, base, "event.list", fmt.Sprintf(`{"filter":{"run_id":%q},"limit":100}`, child), &page); len(failure) != 0 {
				t.Fatalf("read continued fork: %s", failure)
			}
			count := 0
			for _, event := range page.Events {
				if event.EventName == "customer.settled" {
					count++
				}
			}
			if count != 0 {
				if count != 1 {
					t.Fatalf("waiting input emitted %d times", count)
				}
				break
			}
			select {
			case <-wait.Done():
				t.Fatal("waiting input did not settle on the served fork")
			case <-time.After(20 * time.Millisecond):
			}
		}
	})
}

func callSelectedPauseRPC(t *testing.T, client *http.Client, base, method, params string, target any) json.RawMessage {
	t.Helper()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/v1/rpc", bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiv1.DefaultLoopbackAPIToken)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var reply struct{ Result, Error json.RawMessage }
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil || len(reply.Result) == 0 && len(reply.Error) == 0 {
		t.Fatalf("%s HTTP %d: unexpected reply: %+v err=%v", method, res.StatusCode, reply, err)
	}
	if target != nil && len(reply.Error) == 0 {
		if err := json.Unmarshal(reply.Result, target); err != nil {
			t.Fatal(err)
		}
	}
	return reply.Error
}
