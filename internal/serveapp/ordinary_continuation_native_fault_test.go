package serveapp

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestOrdinaryContinuationNativeStoreFailureFencesRuntimeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			const secret = "r342-mocked-signing-secret"
			path := filepath.Join(t.TempDir(), "credentials.json")
			t.Setenv("SWARM_CREDENTIALS_FILE", path)
			file, err := credentials.NewFileStore(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Set(t.Context(), "partner.webhook_signing_secret", secret); err != nil {
				t.Fatal(err)
			}
			opts, start := clockDeploymentHarness(t, backend, canonicalrouting.CopyNestedConcurrentRawIngress(t, false))
			enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
			opts.TestLLMRuntime = servedNoopLLMRuntime{}
			opts.Verbose = backend == "postgres"
			stopping := make(chan struct{})
			opts.ProcessStop = func() { close(stopping) }
			managers := make(chan *runtimepkg.RuntimeContextManager, 2)
			opts.TestRuntimeContextsReadyHook = func(m *runtimepkg.RuntimeContextManager) { managers <- m }
			var selected any
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
				selected = p.deps.EventStore
			})
			process, served := start()
			manager := <-managers
			rt := servedTestProcessRuntime(t, process)
			coord, ok := rt.Bus.DeliveryContinuationOwner().(*deliverycontinuation.Coordinator)
			authority, err := rt.Bus.DeliveryAuthority()
			if !ok || err != nil || authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime || !rt.Manager.IsRunning() {
				t.Fatalf("expected a live ordinary continuation owner, kind=%v err=%v", authority.Kind(), err)
			}
			probe := storetest.CollectTransactions(t, selected, storetest.TransactionProbeOptions{})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			base := strings.TrimSuffix(served.Endpoint, "/v1/rpc")
			requireContinuationProbe(t, ctx, base+"/readyz", http.StatusOK)
			endpoint := base + "/webhooks/nested-shop/partner"
			status, body := a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"before-fault"}`)
			if status != http.StatusAccepted {
				t.Fatalf("healthy intake status %d: %s", status, body)
			}
			receipt := a9AliasReceipt(t, body)
			run := receipt["run_id"].(string)
			a9RequireNestedIngressSettlement(t, served.Endpoint, receipt["event_ids"].([]any)[0].(string))
			accepted, lookup, err := manager.AcquireBundleHash(ctx, served.BundleHash)
			if err != nil || accepted == nil || !lookup.Loaded() {
				t.Fatalf("hold accepted runtime work: loaded=%t err=%v", lookup.Loaded(), err)
			}
			defer accepted.Done()
			if err := coord.Synchronize(ctx); err != nil {
				t.Fatalf("healthy continuation scan: %v", err)
			}

			// Withhold only the scan column in this test's own database. The native
			// driver, read transaction and ordinary coordinator all remain real.
			if err := storetest.SetContinuationScanColumnUnavailable(ctx, selected, true); err != nil {
				t.Fatal(err)
			}
			restore := sync.OnceFunc(func() {
				restoreCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				if err := storetest.SetContinuationScanColumnUnavailable(restoreCtx, selected, false); err != nil {
					t.Errorf("restore scan column: %v", err)
				}
			})
			t.Cleanup(restore)
			code := requireContinuationNativeCode(t, backend, coord.Synchronize(ctx))
			select {
			case <-stopping:
			case <-ctx.Done():
				t.Fatal("fatal report did not arm the process stop")
			}
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for rt.Manager.IsRunning() {
				select {
				case <-ctx.Done():
					t.Fatal("runtime stayed live after its ordinary coordinator failed")
				case <-tick.C:
				}
			}
			lease, err := rt.WorkOccurrence().Begin(ctx)
			if lease != nil {
				_ = lease.Done()
			}
			if !errors.Is(err, worklifetime.ErrAdmissionFenced) {
				t.Fatalf("the failed runtime did not fence work: %v", err)
			}
			if err := probe.StopAndJoin(ctx); err != nil {
				t.Fatal(err)
			}
			scan := probe.Snapshot().ByOperation[storetest.TransactionDeliveryContinuationScan]
			if scan.ReadCommits == 0 || scan.Failed != 1 {
				t.Fatalf("native scan receipt: commits=%d failures=%d", scan.ReadCommits, scan.Failed)
			}
			restore()
			requireContinuationProbe(t, ctx, base+"/readyz", http.StatusServiceUnavailable)
			requireContinuationProbe(t, ctx, base+"/healthz", http.StatusOK)
			status, body = a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"during-fault-stop"}`)
			if status != http.StatusAccepted {
				t.Fatalf("stopping intake status %d: %s", status, body)
			}
			retained := a9AliasReceipt(t, body)
			if retained["run_id"] != run {
				t.Fatalf("retained input changed run: %v", retained)
			}
			if err := accepted.Done(); err != nil {
				t.Fatal(err)
			}
			if exit, joined := process.waitForExit(5 * time.Second); !joined || exit != 1 {
				t.Fatalf("fatal serve did not independently exit 1: joined=%t code=%d", joined, exit)
			}
			private, shareable, ok := strings.Cut(process.outputString(), "Swarm stopped because of an internal failure:")
			want := "SQLSTATE " + code
			if backend == "sqlite" {
				want = "SQLite result code 1"
			}
			if !ok || !strings.Contains(shareable, want) || !strings.Contains(shareable, "scan observation stack") ||
				strings.Contains(shareable, "continuation_handoff_at") || strings.Contains(process.outputString(), secret) ||
				strings.Contains(private, "continuation_handoff_at") != opts.Verbose {
				t.Fatalf("incorrect diagnostic projection:\n%s", process.outputString())
			}
			if opts.Verbose && !strings.Contains(private, "may contain private data; do not post") {
				t.Fatal("verbose error text has no private-data warning")
			}
			opts.ProcessStop = nil
			process, served = start()
			a9RequireNestedIngressSettlement(t, served.Endpoint, retained["event_ids"].([]any)[0].(string))
			instances, err := servedTestProcessRuntime(t, process).Pipeline.ListWorkflowInstances(t.Context(), run)
			if err != nil || len(instances) != 4 {
				t.Fatalf("wrong construction cardinality after restart: %v, %v", instances, err)
			}
			for _, instance := range instances {
				if instance.WorkflowName != "parent" && instance.WorkflowName != "parent/middle/leaf" {
					continue
				}
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": instance.EntityID}, &entity)
				if entity.Fields["seen"] != float64(2) {
					t.Fatalf("retained input did not settle once in %s: %+v", instance.WorkflowName, entity)
				}
			}
			if exit := process.stop(); exit != 0 {
				t.Fatalf("clean stop after recovery exited %d", exit)
			}
		})
	}
}

type unhashableContinuationError []string

func (e unhashableContinuationError) Error() string { return e[0] }

func TestServeContinuationFailureKeepsSharedLeafObservationsAndMarksLimits(t *testing.T) {
	for _, verbose := range []bool{false, true} {
		var out bytes.Buffer
		p := newServeLifecyclePresenter(cliapp.ServeOptions{Verbose: verbose, ErrorOutput: &out})
		first := &deliverycontinuation.FailureObservation{Phase: "dispatch", Cause: errors.Join(context.Canceled, fmt.Errorf("private one: %w", sql.ErrConnDone))}
		late := &deliverycontinuation.FailureObservation{Phase: "drain", Cause: fmt.Errorf("private two: %w", sql.ErrConnDone), StackIncomplete: true}
		p.continuationFailure(first)
		p.continuationFailure(errors.Join(first, late))
		p.continuationFailure(errors.Join(first, late))
		const unhashableText = "private unhashable cause"
		unhashable := unhashableContinuationError{unhashableText}
		p.continuationFailure(unhashable)
		p.continuationFailure(unhashable)
		tooMany := make([]error, 128)
		for i := range tooMany {
			tooMany[i] = errors.New("private overflow")
		}
		p.continuationFailure(errors.Join(tooMany...))
		for _, want := range []string{"Swarm stopped because of an internal failure: delivery continuation failed.", "dispatch observation stack", "drain observation stack", "observation stack incomplete", "cause chain incomplete"} {
			if strings.Count(out.String(), want) != 1 {
				t.Fatalf("wanted one %q in diagnostic (verbose=%t): %s", want, verbose, out.String())
			}
		}
		if strings.Count(out.String(), "connection closed (error text omitted)") != 2 ||
			strings.Contains(out.String(), "private two:") != verbose {
			t.Fatalf("lost shared cause or leaked verbose text (verbose=%t): %s", verbose, out.String())
		}
		wantPrivate := 0
		if verbose {
			wantPrivate = 2
		}
		if strings.Count(out.String(), "serveapp.unhashableContinuationError (error text omitted)") != 2 ||
			strings.Count(out.String(), unhashableText) != wantPrivate {
			t.Fatalf("unhashable cause was remembered or leaked (verbose=%t): %s", verbose, out.String())
		}
	}
	t.Run("unrelated_panic_escapes", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Error("map assignment panic was swallowed")
			}
		}()
		rememberContinuationCause(nil, errors.New("hashable error"))
	})
}

func requireContinuationProbe(t *testing.T, ctx context.Context, endpoint string, status int) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != status {
		t.Fatalf("probe %s status=%d, want %d", endpoint, resp.StatusCode, status)
	}
}

func requireContinuationNativeCode(t *testing.T, backend string, err error) string {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "scan delivery continuations") {
		t.Fatalf("ordinary coordinator did not return the native scan error: %v", err)
	}
	if backend == "postgres" {
		var pg interface{ SQLState() string }
		if !errors.As(err, &pg) || pg.SQLState() != "42703" {
			t.Fatalf("want PostgreSQL undefined-column SQLSTATE, got %v", err)
		}
		return pg.SQLState()
	}
	var sqlite interface{ Code() int }
	if !errors.As(err, &sqlite) || sqlite.Code() != 1 {
		t.Fatalf("want SQLite SQLITE_ERROR, got %v", err)
	}
	return "SQLITE_ERROR (1)"
}
