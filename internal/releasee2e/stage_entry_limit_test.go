package releasee2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStageEntryLimitsBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range []string{"run", "all", "down", "fork"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
				defer cancel()
				dir := filepath.Join(root, backend, mode)
				store := goldenSQLiteStore(dir)
				if backend == "postgres" {
					store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
				}
				spec := handedOffRestartSpec(t, binary, dir, backend, store, "http://127.0.0.1:1", "stage-ingress", handedOffRestartCut{})
				copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/releasee2e/testdata/full_lifecycle/standing_telegram/telegram"), filepath.Join(spec.Source, "telegram"))
				for path, body := range map[string]string{
					"schema.yaml": `stages: []
inputs: [task.requested, task.first, task.join, task.arrived, inbound.simple.raw]
outputs: [inbound.simple.raw, proof.answered]
connect:
  - {event: task.requested, from: ., to: task, resolution: select-or-create}
  - {event: task.first, from: ., to: first, resolution: select-or-create}
  - {event: task.join, from: ., to: task, resolution: select-or-create}
  - {event: task.arrived, from: ., to: task, resolution: select}
`,
					"events.yaml": `task.requested: {_key: note, note: text}
task.first: {_key: note, note: text}
task.join: {_key: note, note: text, members: [text]}
task.arrived: {_key: note, note: text, member: text, value: text}
proof.answered:
`,
					"task/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
					"task/schema.yaml": `instance: note
stages:
  waiting: {}
  review:
    timers: [{after: 10s, advances_to: expired}]
    gate:
      decision: review
      outcomes:
        approve: {advances_to: done}
        reject: {advances_to: done}
  joining: {}
  missing: {final: true}
  expired: {final: true}
  done: {final: true}
inputs: [task.requested, task.join, task.arrived]
`,
					"task/state.yaml": "note: text\nmembers: [text]\n",
					"task/nodes.yaml": `owner:
  task.requested:
    data_accumulation:
      writes: [{source_field: note, target_field: note}]
    advances_to: review
  task.join:
    data_accumulation:
      writes:
        - {source_field: note, target_field: note}
        - {source_field: members, target_field: members}
    advances_to: joining
  task.arrived:
    join:
      stage: joining
      members: {from: state.members, by: payload.member}
      output: payload.value
      deadline: {after: 10s, from: stage_entry}
      on_complete: {advances_to: done}
      on_deadline: {advances_to: missing}
`,
					"first/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
					"first/state.yaml":    "note: text\n",
					"first/schema.yaml": `instance: note
stages:
  initial:
    timers: [{after: 10s, advances_to: second}]
  second:
    timers: [{after: 10s, advances_to: finished}]
  finished: {final: true}
inputs: [task.first]
`,
					"first/nodes.yaml": `owner:
  task.first:
    data_accumulation:
      writes: [{source_field: note, target_field: note}]
`,
				} {
					writeReleaseFile(t, filepath.Join(spec.Source, path), body)
				}
				start := func() *releaseServeProcess {
					p := startReleaseServe(t, spec)
					if err := p.waitReady(ctx); err != nil {
						t.Fatalf("start: %v\n%s", err, p.output.String())
					}
					return p
				}
				p := start()
				bundle := goldenServedBundleHash(t, p.rpc, "live")
				run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
				limits := func(stage string, count int) map[string]time.Time {
					t.Helper()
					var due map[string]time.Time
					if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
						var diagnosis struct {
							Instances []joinedMemoryTimer `json:"instances"`
						}
						if err := p.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": run}, &diagnosis); err != nil {
							return false, err
						}
						due = make(map[string]time.Time)
						for _, instance := range diagnosis.Instances {
							if instance.Stage == stage && (instance.NextWakeAt != nil || count < 0) {
								if instance.NextWakeAt != nil {
									due[instance.FlowInstance] = *instance.NextWakeAt
								} else {
									due[instance.FlowInstance] = time.Time{}
								}
							}
						}
						return len(due) == count || count < 0 && len(due) == -count, nil
					}); err != nil {
						t.Fatalf("stage %s: %v, got %v\n%s", stage, err, due, p.output.String())
					}
					return due
				}
				if mode == "down" {
					proveStageEntryAfterCrash(t, ctx, p, bundle, run, start)
					return
				}
				target := run
				if mode == "all" {
					target = "--all"
				}
				if mode != "fork" {
					pausedControl(t, spec, p, "control", "pause", target)
				}
				before := time.Now()
				first := publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.first", "first")
				if mode == "fork" {
					due := limits("initial", 1)
					client := *p.rpc
					client.client = &http.Client{Timeout: 30 * time.Second}
					var child struct {
						ID string `json:"fork_run_id"`
					}
					if err := client.call(ctx, "run.fork", map[string]any{"source_run_id": run, "bundle_hash": bundle, "idempotency_key": "fork"}, &child); err != nil || child.ID == "" {
						t.Fatalf("fork: %+v %v", child, err)
					}
					run = child.ID
					waitForFullLifecycleRunStatus(t, p.rpc, run, "live")
					for _, got := range limits("initial", 1) {
						for _, want := range due {
							if !got.Equal(want) {
								t.Fatalf("fork reset timer: %s to %s", want, got)
							}
						}
					}
					return
				}
				requireRestartMessageParked(t, ctx, p, run, first)
				for _, due := range limits("initial", 1) {
					if due.Before(before.Add(10 * time.Second)) {
						t.Fatalf("first stage lost time: %s", due)
					}
				}
				timer := publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.requested", "timer")
				requireRestartMessageParked(t, ctx, p, run, timer)
				var request fullLifecycleEvent
				if err := p.rpc.call(ctx, "event.publish", map[string]any{
					"bundle_hash": bundle, "run_id": run, "event_name": "task.join", "idempotency_key": "join",
					"payload": map[string]any{"note": "join", "members": []string{"one"}},
				}, &request); err != nil || request.EventID == "" {
					t.Fatalf("publish: %+v %v", request, err)
				}
				requireRestartMessageParked(t, ctx, p, run, request.EventID)
				time.Sleep(11 * time.Second)
				resumed := time.Now()
				pausedControl(t, spec, p, "control", "continue", target)
				for _, stage := range []string{"review", "second"} {
					for _, due := range limits(stage, 1) {
						t.Logf("%s resume=%s due=%s", stage, resumed, due)
						if due.Before(resumed.Add(10 * time.Second)) {
							t.Fatalf("%s lost time while queued", stage)
						}
					}
				}
				due := limits("review", 1)
				var entity string
				if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
					entities, err := readGoldenEntities(ctx, p.rpc, run)
					for _, item := range entities {
						if item.CurrentState == "joining" || item.CurrentState == "missing" {
							entity = item.EntityID
						}
					}
					return entity != "", err
				}); err != nil {
					t.Fatal(err)
				}
				s := joinedRetainedScenario{t: t, ctx: ctx, process: p, runID: run}
				stage, arm := s.readRetainedJoin(entity)
				if stage != "joining" || arm.EntryEvent != request.EventID || arm.ArmedAt.Before(resumed) || arm.DeadlineAt.Sub(arm.ArmedAt) != 10*time.Second {
					t.Fatalf("join did not start at entry: %s %+v", stage, arm)
				}
				if err := p.killAndWait(goldenShutdownGrace); err != nil {
					t.Fatal(err)
				}
				p = start()
				s.process = p
				if _, restored := s.readRetainedJoin(entity); !restored.ArmedAt.Equal(arm.ArmedAt) || !restored.DeadlineAt.Equal(arm.DeadlineAt) {
					t.Fatalf("restart reset join: %+v", restored)
				}
				for path, got := range limits("review", 1) {
					if !got.Equal(due[path]) {
						t.Fatalf("restart reset timer: %s to %s", due[path], got)
					}
				}
				limits("expired", -1)
				limits("finished", -1)
				limits("missing", -1)
				assertFullLifecycleTimerCardinality(t, p.rpc, run, 3)
			})
		}
	}
}

func proveStageEntryAfterCrash(t *testing.T, ctx context.Context, p *releaseServeProcess, bundle, run string, start func() *releaseServeProcess) {
	t.Helper()
	const count = 25
	client := *p.rpc
	client.client = &http.Client{Timeout: 30 * time.Second}
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("queued-%d", i)
			var request fullLifecycleEvent
			if err := client.call(ctx, "event.publish", map[string]any{
				"bundle_hash": bundle, "run_id": run, "event_name": "task.requested",
				"payload": map[string]any{"note": key}, "idempotency_key": key,
			}, &request); err != nil || request.EventID == "" {
				t.Errorf("publish %s: %+v %v", key, request, err)
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	if err := p.killAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
	time.Sleep(11 * time.Second)
	resumed := time.Now()
	p = start()
	if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
		var diagnosis struct {
			Instances []joinedMemoryTimer `json:"instances"`
		}
		if err := p.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": run}, &diagnosis); err != nil {
			return false, err
		}
		var waiting, entered int
		for _, instance := range diagnosis.Instances {
			if instance.Stage == "review" || instance.Stage == "expired" {
				entered++
			}
			if instance.Stage == "review" && instance.NextWakeAt != nil && !instance.NextWakeAt.Before(resumed.Add(10*time.Second)) {
				waiting++
			}
		}
		if entered != count {
			return false, nil
		}
		t.Logf("after crash: %d of %d entered after restart with full limit", waiting, count)
		if waiting == 0 {
			t.Fatal("no request proved a new entry after the crash")
		}
		return true, nil
	}); err != nil {
		t.Fatalf("recover queued requests: %v\n%s", err, p.output.String())
	}
}
