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
			copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/releasee2e/testdata/full_lifecycle/standing_telegram/telegram"), filepath.Join(source, "telegram"))
			writeStage := func(stage, approval, rejection string) {
				writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages:\n  "+stage+`: {}
  review:
    gate:
      decision: review_note
      outcomes:
        approve: {advances_to: `+approval+`}
        reject: {advances_to: `+rejection+`}
  done: {final: true}
  accepted: {final: true}
inputs: [probe.seed, probe.review]
`)
			}
			writeStage("pending", "done", "accepted")
			for name, content := range map[string]string{
				"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":   "probe.seed:\n  note: text\nprobe.review:\n",
				"state.yaml":    "note: text\n",
				"nodes.yaml":    "record:\n  probe.seed:\n    data_accumulation:\n      writes: [{source_field: note, target_field: note}]\n  probe.review: {advances_to: review}\n",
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
			stageAndNote := func(p *releaseServeProcess, stage, note string) {
				if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
					var got struct {
						Entity struct {
							Stage string `json:"current_state"`
						} `json:"entity"`
						Fields map[string]any `json:"fields"`
					}
					err := p.rpc.call(ctx, "entity.get", map[string]any{"run_id": run, "entity_id": run}, &got)
					return err == nil && got.Entity.Stage == stage && got.Fields["note"] == note, nil
				}); err != nil {
					t.Fatalf("run %s did not reach stage %s with note %s: %v", run, stage, note, err)
				}
			}
			seed := func(p *releaseServeProcess, note string) {
				params := map[string]any{"run_id": run, "bundle_hash": hash, "event_name": "probe.seed", "idempotency_key": note, "payload": map[string]any{"note": note}}
				if err := p.rpc.call(ctx, "event.publish", params, new(map[string]any)); err != nil {
					t.Fatal(err)
				}
				stageAndNote(p, "pending", note)
			}
			seed(first, "before")
			if err := first.rpc.call(ctx, "run.pause", map[string]any{"run_id": run, "idempotency_key": "pause-stage"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			waitForFullLifecycleRunStatus(t, first.rpc, run, "paused")
			if err := first.stopAndWait(12 * time.Second); err != nil {
				t.Fatal(err)
			}
			writeStage("other", "done", "accepted")
			refused := func(err error, output string) {
				if err == nil || !strings.Contains(output, "run "+run+" instance ") ||
					!strings.Contains(output, "stage_removed (pending) at schema.yaml:2:3") {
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
			writeStage("pending", "done", "accepted")
			restored := ready()
			if err := restored.rpc.call(ctx, "run.continue", map[string]any{"run_id": run, "idempotency_key": "continue-stage"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			waitForFullLifecycleRunStatus(t, restored.rpc, run, "live")
			seed(restored, "after")
			params := map[string]any{"run_id": run, "bundle_hash": hash, "event_name": "probe.review", "idempotency_key": "review-note", "payload": map[string]any{}}
			if err := restored.rpc.call(ctx, "event.publish", params, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			oldCard := waitForFullLifecycleCard(t, restored.rpc, run, "review_note")
			if err := restored.rpc.call(ctx, "run.pause", map[string]any{"run_id": run, "idempotency_key": "pause-gate"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			if err := restored.stopAndWait(12 * time.Second); err != nil {
				t.Fatal(err)
			}
			writeStage("pending", "accepted", "done")
			verify = runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "verify", source, "--config", config)
			if verify.err != nil {
				t.Fatalf("compatible gate update was refused: %v\n%s", verify.err, verify.output)
			}
			upgraded := ready()
			waitForFullLifecycleRunStatus(t, upgraded.rpc, run, "paused")
			stageAndNote(upgraded, "review", "after")
			card := waitForFullLifecycleCard(t, upgraded.rpc, run, "review_note")
			var predecessor fullLifecycleCardProjection
			if err := upgraded.rpc.call(ctx, "mailbox.get", map[string]any{"mailbox_id": oldCard.CardID}, &predecessor); err != nil ||
				card.CardID == oldCard.CardID || predecessor.DecisionCard.Status != "superseded" {
				t.Fatalf("paused upgrade did not replace its exact gate card: old=%+v new=%s err=%v", predecessor.DecisionCard, card.CardID, err)
			}
			if err := upgraded.rpc.call(ctx, "run.continue", map[string]any{"run_id": run, "idempotency_key": "continue-gate"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			waitForFullLifecycleRunStatus(t, upgraded.rpc, run, "live")
			decideFullLifecycleCard(t, upgraded.rpc, card, "accept-note")
			assertFullLifecycleCardDecided(t, upgraded.rpc, card.CardID)
			stageAndNote(upgraded, "accepted", "after")
			observed, err := listFullLifecycleEvents(ctx, upgraded.rpc, run)
			decisions := 0
			for _, event := range observed {
				if event.EventName == "mailbox.card_decided" && event.Payload["card_id"] == card.CardID {
					decisions++
				}
			}
			if err != nil || decisions != 1 {
				t.Fatalf("upgraded gate did not settle once: decisions=%d err=%v", decisions, err)
			}
		})
	}
}
