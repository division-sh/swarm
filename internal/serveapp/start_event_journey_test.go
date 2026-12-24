package serveapp

import (
	"regexp"
	"strings"
	"testing"
)

func startEventFlow(dir string) map[string]string {
	return map[string]string{
		dir + "manifest.yaml": firstStartManifest,
		dir + "schema.yaml":   "stages:\n  idle: {}\n  done: {}\nauto_emit_on_create:\n  event: begin\n",
		dir + "events.yaml":   "begin:\n",
		dir + "nodes.yaml":    "starter:\n  begin:\n    advances_to: done\n",
	}
}

const startEventRefusal = "schema.yaml:5: auto_emit_on_create needs a flow with a key (`instance:`), here or in a flow above."

var startEventReplacement = regexp.MustCompile("give the first stage `(timers: [^`]+)`")

func TestAutoEmitWithoutAKeyIsRefusedByVerifyAndServe(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	plain := func(dir string) map[string]string {
		return map[string]string{dir + "manifest.yaml": firstStartManifest, dir + "schema.yaml": "stages:\n  idle: {}\n"}
	}
	for _, tc := range []struct {
		name, want string
		files      []map[string]string
		timer      bool
	}{
		{"the only flow", startEventRefusal, []map[string]string{startEventFlow("")}, true},
		{"main flow beside a sub-flow", startEventRefusal, []map[string]string{startEventFlow(""), plain("child/")}, false},
		{"sub-flow", "child/" + startEventRefusal, []map[string]string{plain(""), startEventFlow("child/")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := writeFirstStartProject(t, tc.files...)
			for _, out := range []string{
				requireFirstStartCommand(t, root, 2, []string{"verify", "--portable"}, tc.want),
				requireFirstStartCommand(t, root, 1, firstStartServeArgs(t), tc.want),
			} {
				if startEventReplacement.MatchString(out) != tc.timer {
					t.Fatalf("timer advice given = %v, want %v:\n%s", !tc.timer, tc.timer, out)
				}
			}
		})
	}
}

// The timer is copied out of the refusal as it stands. The first stop lands
// before it is due, the second after it fired.
func TestAutoEmitReplacementSendsOnceAcrossRestartsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			refused := requireFirstStartCommand(t, writeFirstStartProject(t, startEventFlow("")), 2, []string{"verify", "--portable"})
			advice := startEventReplacement.FindStringSubmatch(refused)
			if advice == nil {
				t.Fatalf("the refusal gives no timer:\n%s", refused)
			}
			root := writeFirstStartProject(t, startEventFlow(""), map[string]string{"schema.yaml": "stages:\n  idle:\n    " + advice[1] + "\n  done: {}\n"})
			opts, start := clockDeploymentHarness(t, backend, root)
			setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
			for _, want := range []int{0, 1, 1} {
				process, served := start()
				waitFirstStartEvents(t, served.Endpoint, "begin", want)
				if code := process.stop(); code != 0 {
					t.Fatalf("serve stopped with %d\n%s", code, process.outputString())
				}
			}
		})
	}
}

func TestAutoEmitWithAKeyHereOrAboveSendsOnceBothStores(t *testing.T) {
	child := startEventFlow("thing/child/")
	files := map[string]string{
		"manifest.yaml":       firstStartManifest,
		"schema.yaml":         "stages:\n  idle: {}\ninputs: [thing.made]\noutputs: [thing.wanted]\nconnect:\n  - {event: thing.wanted, from: ., to: thing, resolution: create}\n",
		"events.yaml":         "thing.made:\n  thing_id: text\nthing.wanted:\n  thing_id: text\n",
		"nodes.yaml":          "maker:\n  thing.made:\n    emit:\n      event: thing.wanted\n      fields:\n        thing_id: payload.thing_id\n",
		"thing/manifest.yaml": firstStartManifest,
		"thing/schema.yaml":   "instance: thing_id\nstages:\n  idle: {}\n  open: {}\ninputs: [thing.wanted]\nauto_emit_on_create:\n  event: opened\n",
		"thing/state.yaml":    "thing_id: text\n",
		"thing/events.yaml":   "opened:\n  thing_id: text\n",
		"thing/nodes.yaml":    "opener:\n  thing.wanted: {}\n  opened:\n    advances_to: open\n",
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			root := writeFirstStartProject(t, files, child)
			opts, start := clockDeploymentHarness(t, backend, root)
			setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
			for _, publish := range []bool{true, false} {
				process, served := start()
				if publish {
					waitFirstStartEvents(t, served.Endpoint, "begin", 0)
					requireFirstStartCommand(t, root, 0, []string{"event", "publish", "thing.made", "--payload-json", `{"thing_id": "t1"}`, "--api-server", strings.TrimSuffix(served.Endpoint, "/v1/rpc")})
				}
				waitFirstStartEvents(t, served.Endpoint, "opened", 1)
				waitFirstStartEvents(t, served.Endpoint, "begin", 1)
				if code := process.stop(); code != 0 {
					t.Fatalf("serve stopped with %d\n%s", code, process.outputString())
				}
			}
		})
	}
}
