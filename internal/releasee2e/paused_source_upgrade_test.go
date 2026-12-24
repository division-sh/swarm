package releasee2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/store/storetest"
)

func TestPausedLandingRemovedStageRefusesSourceUpgradeBothStores(t *testing.T) {
	binary := buildReleaseBinary(t, goldenReleaseRoot(t))
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			base := goldenReleaseRoot(t)
			source := filepath.Join(base, "contracts")
			writeStage := func(stage string) {
				writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: {"+stage+": {}}\ninputs: [probe.seed]\n")
			}
			writeStage("pending")
			for name, content := range map[string]string{
				"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":   "probe.seed:\n  note: text\n",
				"state.yaml":    "note: text\n",
				"nodes.yaml":    "record:\n  probe.seed:\n    data_accumulation:\n      writes: [{source_field: note, target_field: note}]\n",
			} {
				writeReleaseFile(t, filepath.Join(source, name), content)
			}
			store := goldenSQLiteStore(base)
			location := store.inspectionSQLitePath
			if backend == "postgres" {
				store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
				location = store.inspectionPostgresDSN
			}
			config, token := filepath.Join(base, "swarm.yaml"), filepath.Join(base, "api-token")
			writeReleaseFile(t, config, goldenRuntimeConfig(store))
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			env := goldenProcessEnv(t, base, store.passwordEnv, 0)
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, Source: source, ConfigPath: config, Env: env, Store: backend, TokenFile: token, Token: goldenAPIToken}
			ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
			defer cancel()
			ready := func() *releaseServeProcess {
				p := startReleaseServe(t, spec)
				if err := p.waitReady(ctx); err != nil {
					t.Fatal(err)
				}
				return p
			}
			first := ready()
			hash := goldenServedBundleHash(t, first.rpc, "live")
			run := waitForFullLifecycleStandingRun(t, first.rpc, hash, "").RunID
			seed := func(p *releaseServeProcess, note string) {
				params := map[string]any{"run_id": run, "bundle_hash": hash, "event_name": "probe.seed", "idempotency_key": note, "payload": map[string]any{"note": note}}
				if err := p.rpc.call(ctx, "event.publish", params, new(map[string]any)); err != nil {
					t.Fatal(err)
				}
				if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
					var got struct {
						Entity struct {
							Stage string `json:"current_state"`
						} `json:"entity"`
						Fields map[string]any `json:"fields"`
					}
					err := p.rpc.call(ctx, "entity.get", map[string]any{"run_id": run, "entity_id": run}, &got)
					return err == nil && got.Entity.Stage == "pending" && got.Fields["note"] == note, nil
				}); err != nil {
					t.Fatalf("run %s did not handle note %s in retained stage: %v", run, note, err)
				}
			}
			seed(first, "before")
			if err := first.rpc.call(ctx, "run.pause", map[string]any{"run_id": run, "idempotency_key": "pause-stage"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			waitForFullLifecycleRunStatus(t, first.rpc, run, "paused")
			if err := first.stopAndWait(12 * time.Second); err != nil {
				t.Fatal(err)
			}
			writeStage("other")
			refused := func(err error, output string) {
				if err == nil || !strings.Contains(output, "run "+run+" instance ") ||
					!strings.Contains(output, "stage_removed (pending) at schema.yaml:1:") {
					t.Fatalf("expected exact removed-stage refusal for %s: %v\n%s", run, err, output)
				}
			}
			verify := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "verify", source, "--config", config)
			refused(verify.err, verify.output)
			next := startReleaseServe(t, spec)
			refused(next.waitReady(ctx), next.output.String())
			inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["runs"])
			if closeErr := inspection.Close(); err != nil || closeErr != nil {
				t.Fatalf("inspect refused run: %v / %v", err, closeErr)
			}
			var intact bool
			for _, row := range rows {
				id, _ := row["run_id"].Text()
				stored, _ := row["bundle_hash"].Text()
				status, _ := row["status"].Text()
				intact = intact || (id == run && stored == hash && status == "paused")
			}
			if !intact {
				t.Fatal("refusal changed the paused landing run or its source")
			}
			writeStage("pending")
			restored := ready()
			if err := restored.rpc.call(ctx, "run.continue", map[string]any{"run_id": run, "idempotency_key": "continue-stage"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			waitForFullLifecycleRunStatus(t, restored.rpc, run, "live")
			seed(restored, "after")
		})
	}
}
