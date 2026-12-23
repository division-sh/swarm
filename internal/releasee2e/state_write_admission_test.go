package releasee2e

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStateWriteAdmissionAndDeadLetterBothStores(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
	if dsn == "" {
		t.Fatalf("%s required for the both-store write proof", goldenPostgresEnv)
	}
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			base := filepath.Join(root, backend)
			source, config, token := filepath.Join(base, "flow"), filepath.Join(base, "swarm.yaml"), filepath.Join(base, "api-token")
			store := goldenSQLiteStore(base)
			if backend == "postgres" {
				store = goldenPostgresStore(t, dsn)
			}
			writeReleaseFile(t, config, goldenRuntimeConfig(store))
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			writeReleaseFile(t, filepath.Join(source, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: {draft: {}, ready: {}}\ninputs: [work.opened, work.received]\n")
			writeReleaseFile(t, filepath.Join(source, "events.yaml"), "work.opened:\nwork.received: {candidate: json}\n")
			writeReleaseFile(t, filepath.Join(source, "state.yaml"), "seen: false\ncount: 0\n")
			writeNodes := func(value string) {
				writeReleaseFile(t, filepath.Join(source, "nodes.yaml"), `observer:
  work.opened: {advances_to: ready}
  work.received:
    data_accumulation:
      writes:
        - {target_field: count, value: 1}
        - {target_field: seen, value: `+value+`}
`)
			}
			env := goldenProcessEnv(t, base, store.passwordEnv, 0)
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, Source: source, ConfigPath: config, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env, Verbose: true}
			verify := func() releaseCommandResult {
				return runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "--config", config, "verify", source, "--portable")
			}
			checkRefusal := func(output string) {
				t.Helper()
				for _, part := range []string{"nodes.yaml", "observer", "work.received", "seen", "boolean", `"true"`, "remove the quotes: use true"} {
					if !strings.Contains(output, part) {
						t.Fatalf("refusal omitted %q: %s", part, output)
					}
				}
			}
			writeNodes("'true'")
			if result := verify(); result.err == nil {
				t.Fatal("verify accepted a fixed text value for a boolean")
			} else {
				checkRefusal(result.output)
			}
			refused := startReleaseServe(t, spec)
			ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
			err := refused.waitReady(ctx)
			cancel()
			select {
			case <-refused.exited:
				if err == nil || refused.waitError() == nil {
					t.Fatal("serve did not refuse the fixed mismatch at startup")
				}
			default:
				t.Fatal("serve did not exit on the fixed mismatch")
			}
			checkRefusal(refused.output.String())

			writeNodes("payload.candidate")
			if result := verify(); result.err != nil {
				t.Fatalf("verify refused the unknown type: %s", result.output)
			}
			process := startReleaseServe(t, spec)
			ctx, cancel = context.WithTimeout(t.Context(), goldenStartupTimeout)
			defer cancel()
			if err := process.waitReady(ctx); err != nil {
				t.Fatal(err)
			}
			hash := goldenServedBundleHash(t, process.rpc, "live")
			run := publishPresenceEvent(t, process.rpc, hash, "", "work.opened", map[string]any{})
			before := map[string]any{"seen": false, "count": float64(0)}
			entity := waitForPresenceEntity(t, process, run, "ready", before)
			const canary = "synthetic-bad-state-write"
			publishPresenceEvent(t, process.rpc, hash, run, "work.received", map[string]any{"candidate": canary})
			var failed goldenEvent
			readCtx, done := context.WithTimeout(t.Context(), 15*time.Second)
			defer done()
			if err := pollReleaseCondition(readCtx, 10*time.Millisecond, func() (bool, error) {
				events, err := listGoldenEvents(readCtx, process.rpc, run)
				for _, event := range events {
					if event.EventName == "work.received" && len(event.DeadLetters) > 0 {
						failed = event
						return true, nil
					}
				}
				return false, err
			}); err != nil {
				t.Fatalf("no dead letter: %v", err)
			}
			if len(failed.DeadLetters) != 1 || len(failed.Deliveries) != 1 || failed.EntityID != entity {
				t.Fatal("expected one terminal failure for the original entity")
			}
			delivery := failed.Deliveries[0]
			var receipt struct {
				DeliveryID string `json:"delivery_id"`
				Failure    struct {
					Message   string `json:"message"`
					Class     string `json:"class"`
					Retryable bool   `json:"retryable"`
				} `json:"failure"`
			}
			if err := json.Unmarshal(failed.DeadLetters[0], &receipt); err != nil ||
				delivery.Status != "dead_letter" || !delivery.Terminal || delivery.RetryCount != 0 || delivery.RetryScheduled ||
				receipt.DeliveryID != delivery.DeliveryID || receipt.Failure.Class != "platform.schema_invalid" || receipt.Failure.Retryable ||
				receipt.Failure.Message != "Field seen must fit declared type boolean" ||
				strings.Contains(string(failed.DeadLetters[0]), canary) {
				t.Fatal("dead letter did not preserve the value-free typed refusal")
			}
			if got := waitForPresenceEntity(t, process, run, "ready", before); got != entity {
				t.Fatal("failed write changed entity identity")
			}
			if err := process.stopAndWait(10 * time.Second); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(process.output.String(), canary) {
				t.Fatal("verbose serve printed the rejected runtime value")
			}
		})
	}
}
