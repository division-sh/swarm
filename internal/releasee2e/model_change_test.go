package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// One project goes through every change of its model in swarm.yaml. Its own files never change.
func TestModelChangeKeepsCustomersBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveModelChange(t, binary, filepath.Join(root, backend), backend)
		})
	}
}

func proveModelChange(t *testing.T, binary, dir, backend string) {
	// Seven starts of the server share this limit.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	began := time.Now()
	type modelCall struct{ provider, model, body string }
	var mu sync.Mutex
	var calls []modelCall
	seen := func() []modelCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]modelCall(nil), calls...)
	}
	// The first call that carries one of these notes waits for its release.
	type hold struct {
		entered, release chan struct{}
		used             bool
	}
	holds := map[string]*hold{}
	for _, note := range []string{"note-a4", "note-cut"} {
		holds[note] = &hold{entered: make(chan struct{}), release: make(chan struct{})}
	}
	respond := func(provider string) func(releaseModelRequest) (releaseModelReply, error) {
		return func(req releaseModelRequest) (releaseModelReply, error) {
			var input struct{ Model string }
			if err := json.Unmarshal(req.Body, &input); err != nil {
				return releaseModelReply{}, err
			}
			mu.Lock()
			calls = append(calls, modelCall{provider, input.Model, string(req.Body)})
			var held *hold
			for note, h := range holds {
				if !h.used && strings.Contains(string(req.Body), note) {
					held, h.used = h, true
				}
			}
			mu.Unlock()
			if held != nil {
				close(held.entered)
				<-held.release
			}
			id := fmt.Sprintf("%s-%d", provider, req.Number)
			return releaseModelReply{ID: id, TextID: id, Model: input.Model, Text: "answered", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
		}
	}
	compatible := startReleaseModel(t, "restart-model-key", respond("openai_compatible"))
	responses := startReleaseResponsesModel(t, "restart-model-key", respond("openai_responses"))
	release := map[string]func(){}
	for note, held := range holds {
		release[note] = sync.OnceFunc(func() { close(held.release) })
		defer release[note]()
	}
	waitHeld := func(note string) {
		t.Helper()
		select {
		case <-holds[note].entered:
		case <-ctx.Done():
			t.Fatalf("no call for %s", note)
		}
	}

	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, compatible.URL, "model-change", handedOffRestartCut{kill: true})
	writeModelChangeFlow(t, spec.Source)
	if set := runReleaseCommand(t, 30*time.Second, dir, spec.Env, "restart-model-key\n", binary, "--config", spec.ConfigPath, "secrets", "set", "OPENAI_API_KEY", "--stdin"); set.err != nil {
		t.Fatalf("set the second provider's key: %v\n%s", set.err, set.output)
	}

	var p *releaseServeProcess
	builtIn := map[string]string{"openai_compatible": "gpt-compatible", "openai_responses": "gpt-5.4"} // what "regular" stands for
	// An empty model leaves "regular" to Swarm's built-in table. "house" is the project's own name, used by the agent at the top.
	configure := func(provider, model, house string) {
		t.Helper()
		raw, err := os.ReadFile(spec.ConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		var config map[string]any
		if err := yaml.Unmarshal(raw, &config); err != nil {
			t.Fatal(err)
		}
		url := compatible.URL
		if provider == "openai_responses" {
			url = responses.URL
		}
		llm := map[string]any{"backend": provider, provider: map[string]any{"base_url": url + "/v1"}}
		models := map[string]any{"house": map[string]any{house: "house-model"}}
		if model != "" {
			models["regular"] = map[string]any{provider: model}
			models["house"] = map[string]any{house: model}
		}
		llm["models"] = models
		config["llm"] = llm
		config["serve"] = map[string]any{"api_listen_addr": "127.0.0.1:0", "mcp_listen_addr": "127.0.0.1:0"}
		if raw, err = yaml.Marshal(config); err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, spec.ConfigPath, string(raw))
	}
	verify := func() releaseCommandResult {
		t.Helper()
		return runReleaseCommand(t, goldenStartupTimeout, dir, spec.Env, "", binary, "verify", spec.Source, "--config", spec.ConfigPath)
	}
	start := func(provider, model string) {
		t.Helper()
		configure(provider, model, provider)
		if check := verify(); check.err != nil {
			t.Fatalf("verify with %s %q: %v\n%s", provider, model, check.err, check.output)
		}
		p = startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve with %s %q: %v\n%s", provider, model, err, p.output.String())
		}
		t.Logf("%s %q is ready after %s", provider, model, time.Since(began).Round(time.Second))
	}
	change := func(provider, model string) {
		t.Helper()
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
		start(provider, model)
	}

	start("openai_compatible", "first-model")
	run := waitForFullLifecycleStandingRun(t, p.rpc, goldenServedBundleHash(t, p.rpc, "live"), "").RunID
	send := func(event, customer, note string) string {
		t.Helper()
		payload := map[string]any{"note": note}
		if customer != "" {
			payload["account_id"] = customer
		}
		var receipt struct {
			ID string `json:"event_id"`
		}
		if err := p.rpc.call(ctx, "event.publish", map[string]any{"run_id": run, "event_name": event, "idempotency_key": event + note, "payload": payload}, &receipt); err != nil || receipt.ID == "" {
			t.Fatalf("publish %s: %+v %v\n%s", note, receipt, err, p.output.String())
		}
		return receipt.ID
	}
	settled := func(note, status string) goldenEvent {
		t.Helper()
		return settledAgentEvent(t, ctx, p, run, note, status)
	}
	notes := func(call modelCall) []string { return regexp.MustCompile(`note-\w+`).FindAllString(call.body, -1) }
	// answer sends one message and requires one call, with the earlier notes each once and in order.
	answer := func(customer, note, provider, model string, earlier ...string) {
		t.Helper()
		before := len(seen())
		if customer == "" {
			send("task.requested", "", note)
		} else {
			send("account.asked", customer, note)
		}
		settled(note, "delivered")
		all := seen()
		if len(all) != before+1 {
			t.Fatalf("%s: %d model calls, want one", note, len(all)-before)
		}
		call := all[before]
		if call.provider != provider || call.model != model {
			t.Fatalf("%s went to %s %s, want %s %s", note, call.provider, call.model, provider, model)
		}
		if got, want := notes(call), append(earlier, note); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: the model was given %v, want %v", note, got, want)
		}
	}

	// A fork takes over from the live run, which is parked. live puts another run in its place.
	source := run
	command := func(args ...string) string {
		t.Helper()
		args = append(args, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
		result := runReleaseCommand(t, 2*time.Minute, dir, spec.Env, "", binary, args...)
		if result.err != nil {
			t.Fatalf("command %v: %v %s", args, result.err, result.output)
		}
		return result.output
	}
	fork := func(args ...string) string {
		t.Helper()
		out := command(append([]string{"run", "fork", run}, args...)...)
		id := regexp.MustCompile(`fork_run_id=(\S+)`).FindStringSubmatch(out)
		if id == nil {
			t.Fatalf("fork: %s", out)
		}
		run = id[1]
		return run
	}
	live := func(id string) {
		t.Helper()
		command("control", "pause", run)
		command("control", "continue", id)
		run = id
	}

	answer("anna", "note-a1", "openai_compatible", "first-model")
	answer("bob", "note-b1", "openai_compatible", "first-model")
	answer("carl", "note-c1", "openai_compatible", "first-model")
	answer("", "note-top1", "openai_compatible", "first-model")
	closed := send("account.closed", "carl", "closed")
	carl := ""
	carlDone := func() {
		t.Helper()
		if err := pollReleaseCondition(ctx, 30*time.Millisecond, func() (bool, error) {
			if carl == "" {
				events, err := listGoldenEvents(ctx, p.rpc, run)
				if err != nil {
					return false, err
				}
				for _, event := range events {
					for _, d := range event.Deliveries {
						if strings.HasSuffix(event.EventName, "account.ended") && d.Status == "delivered" {
							carl = d.Target.EntityID
						}
					}
				}
				return false, nil
			}
			var got struct {
				Entity struct {
					Stage string `json:"current_state"`
				} `json:"entity"`
			}
			err := p.rpc.call(ctx, "entity.get", map[string]any{"run_id": source, "entity_id": carl}, &got)
			return got.Entity.Stage == "done", err
		}); err != nil {
			t.Fatalf("carl isn't in the last stage: %v\n%s", err, p.output.String())
		}
	}
	carlDone()

	// A fork from before the first change takes the customers along.
	early := fork("--at-event", closed)
	answer("dora", "note-d1", "openai_compatible", "first-model")
	send("account.asked", "anna", "note-e1")
	settled("note-e1", "delivered")
	taken := notes(seen()[len(seen())-1]) // whatever a fork brings along, the change keeps it

	// The model alone, there and back: the fork, its parked source, customers in the middle, a finished one, an agent at the top.
	change("openai_compatible", "second-model")
	answer("dora", "note-d2", "openai_compatible", "second-model", "note-d1")
	answer("anna", "note-e2", "openai_compatible", "second-model", taken...)
	live(source)
	carlDone()
	answer("anna", "note-a2", "openai_compatible", "second-model", "note-a1")
	answer("", "note-top2", "openai_compatible", "second-model")
	change("openai_compatible", "first-model")
	answer("anna", "note-a3", "openai_compatible", "first-model", "note-a1", "note-a2")

	// The provider alone. A message waits while Swarm is stopped in good order. Bob has slept through two changes.
	before := len(seen())
	send("account.asked", "anna", "note-a4")
	waitHeld("note-a4")
	send("account.asked", "anna", "note-a5")
	stopped := make(chan error, 1)
	go func() { stopped <- p.stopAndWait(goldenShutdownGrace) }()
	if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		var health any
		return p.rpc.call(ctx, "health.check", map[string]any{}, &health) != nil, nil
	}); err != nil {
		t.Fatalf("the stop didn't begin: %v", err)
	}
	release["note-a4"]()
	if err := <-stopped; err != nil {
		t.Fatalf("stop: %v\n%s", err, p.output.String())
	}
	if made := len(seen()) - before; made != 1 {
		t.Fatalf("%d calls before the stop, want one", made)
	}
	// The provider changes, but "house" has no model for the new one: verify says so, the start says the same, nothing is lost.
	configure("openai_responses", "first-model", "openai_compatible")
	refused := startReleaseServe(t, spec)
	ready := refused.waitReady(ctx)
	check := verify()
	if ready == nil || check.err == nil {
		t.Fatalf("a model without an entry for the provider was admitted: serve %v, verify %v", ready, check.err)
	}
	for by, text := range map[string]string{"serve": refused.output.String(), "verify": check.output} {
		for _, word := range []string{"worker", `llm.models alias "house"`, "openai_responses"} {
			if !strings.Contains(text, word) {
				t.Fatalf("%s doesn't name %s: %s", by, word, text)
			}
		}
	}
	start("openai_responses", "first-model")
	settled("note-a4", "delivered")
	settled("note-a5", "delivered")
	if all := seen(); len(all) != before+2 || all[before+1].provider != "openai_responses" || !strings.Contains(all[before+1].body, "note-a5") {
		t.Fatalf("the waiting message made %d calls, want one to the new provider", len(all)-before-1)
	}
	answer("anna", "note-a6", "openai_responses", "first-model", "note-a1", "note-a2", "note-a3", "note-a4", "note-a5")
	answer("bob", "note-b2", "openai_responses", "first-model", "note-b1")

	// No model in swarm.yaml: what is stored differs from Swarm's built-in name, as after an update of Swarm.
	change("openai_responses", "")
	answer("bob", "note-b3", "openai_responses", builtIn["openai_responses"], "note-b1", "note-b2")

	// The provider back, and a fork from after the changes.
	change("openai_compatible", "")
	answer("anna", "note-a7", "openai_compatible", builtIn["openai_compatible"], "note-a1", "note-a2", "note-a3", "note-a4", "note-a5", "note-a6")
	fork("--at-start")
	answer("dora", "note-f1", "openai_compatible", builtIn["openai_compatible"])

	// In that fork, one call is cut off and one message waits behind it while only the model changes.
	before = len(seen())
	send("account.asked", "dora", "note-cut")
	waitHeld("note-cut")
	send("account.asked", "dora", "note-behind")
	if err := p.killAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
	release["note-cut"]()
	start("openai_compatible", "after-model")
	cut := settled("note-cut", "dead_letter")
	for _, d := range cut.Deliveries {
		if d.SubscriberType == "agent" && d.ReasonCode != "effect_recovery_outcome_unconfirmed" {
			t.Fatalf("the cut-off call was given up for another reason: %+v", d)
		}
	}
	settled("note-behind", "delivered")
	all := seen()
	if len(all) != before+2 || all[before+1].model != "after-model" || !strings.Contains(all[before+1].body, "note-behind") || !strings.Contains(all[before+1].body, "note-f1") {
		t.Fatalf("after the cut: %d calls, want only the waiting message's", len(all)-before-1)
	}
	notice := "The model call was cut off, and the request would be a different one. To answer the message: swarm event replay " + cut.EventID + "."
	if err := pollReleaseCondition(ctx, 30*time.Millisecond, func() (bool, error) {
		return strings.Contains(p.output.String(), notice), nil
	}); err != nil {
		t.Fatalf("no notice about the cut-off call: %v\n%s", err, p.output.String())
	}
	command("event", "replay", cut.EventID)
	if err := pollReleaseCondition(ctx, 30*time.Millisecond, func() (bool, error) { return len(seen()) == before+3, nil }); err != nil {
		t.Fatalf("the replay made %d calls: %v", len(seen())-before-2, err)
	}
	if last := seen()[before+2]; last.model != "after-model" || !strings.Contains(last.body, "note-cut") {
		t.Fatalf("the replay went to %s", last.model)
	}

	// The first fork was parked through all the later changes.
	live(early)
	answer("dora", "note-d3", "openai_compatible", "after-model", "note-d1", "note-d2")
	carlDone()
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}

// settledAgentEvent returns the event which carried the note to its agent, with the given outcome.
func settledAgentEvent(t *testing.T, ctx context.Context, p *releaseServeProcess, run, note, status string) goldenEvent {
	t.Helper()
	var found goldenEvent
	if err := pollReleaseCondition(ctx, 30*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, p.rpc, run)
		if err != nil {
			return false, err
		}
		for _, event := range events {
			for _, d := range event.Deliveries {
				if event.Payload["note"] != note || d.SubscriberType != "agent" || !d.Terminal {
					continue
				}
				if d.Status != status {
					return false, fmt.Errorf("%s: %+v", note, d)
				}
				found = event
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatalf("%s wasn't %s: %v\n%s", note, status, err, p.output.String())
	}
	return found
}

func writeModelChangeFlow(t *testing.T, root string) {
	t.Helper()
	for file, body := range map[string]string{
		"schema.yaml": `stages: []
inputs: [account.asked, account.closed, task.requested, inbound.simple.raw]
outputs: [account.ready, account.ended, inbound.simple.raw]
connect:
  - {event: account.ready, from: ., to: account, resolution: select-or-create}
  - {event: account.ended, from: ., to: account, resolution: select}
`,
		"events.yaml": `account.asked:
  account_id: text
  note: text
account.closed:
  account_id: text
  note: text
account.ready:
  _key: account_id
  account_id: text
  note: text
account.ended:
  _key: account_id
  account_id: text
task.requested:
  note: text
`,
		"nodes.yaml": `route:
  account.asked:
    emit: {event: account.ready, fields: {account_id: payload.account_id, note: payload.note}}
  account.closed:
    emit: {event: account.ended, fields: {account_id: payload.account_id}}
`,
		"agents.yaml":           "worker:\n  role: worker\n  intent: prompts/worker.md\n  model: house\n  subscriptions: [task.requested]\n",
		"account/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"account/schema.yaml":   "instance: account_id\nstages: {open: {}, done: {final: true}}\ninputs: [account.ready, account.ended]\n",
		"account/state.yaml":    "account_id: text\n",
		"account/nodes.yaml":    "closer:\n  account.ended:\n    advances_to: done\n",
		"account/agents.yaml": `clerk:
  role: clerk
  intent: {inline: 'Answer the customer.'}
  model: regular
  memory: true
  subscriptions: [account.ready]
`,
	} {
		writeReleaseFile(t, filepath.Join(root, file), body)
	}
}
