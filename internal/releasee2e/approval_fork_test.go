package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

const approvalForkNotice = "Tasks for a person and approvals came along only if Swarm could tell that they were open at that point. To see all cards of the original: swarm mailbox list --all --run-id "

// Each customer has its own desk instance. The provider counts by customer.
type approvalForkRun struct {
	*testing.T
	ctx                         context.Context
	p                           *releaseServeProcess
	spec                        releaseProcessSpec
	base, parent, same, changed string
	mu                          sync.Mutex
	calls                       map[string]int
}

func newApprovalForkRun(t *testing.T, binary, backend, base string) *approvalForkRun {
	t.Helper()
	r := &approvalForkRun{T: t, base: base, same: filepath.Join(base, "source"), changed: filepath.Join(base, "changed"), calls: map[string]int{}}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body struct{ To string }
		_ = json.NewDecoder(req.Body).Decode(&body)
		if req.Method == http.MethodGet {
			body.To = "read"
		}
		r.mu.Lock()
		r.calls[body.To]++
		first := r.calls[body.To] == 1
		r.mu.Unlock()
		switch {
		case strings.HasPrefix(body.To, "refused") && first:
			http.Error(w, "private provider text", http.StatusInternalServerError)
			return
		case strings.HasPrefix(body.To, "garbled"):
			_, _ = w.Write([]byte(`"private provider text"`))
			return
		case strings.HasPrefix(body.To, "doubled"), strings.HasPrefix(body.To, "bad"):
			if strings.HasPrefix(body.To, "bad") {
				w.WriteHeader(http.StatusBadRequest)
			}
			_, _ = w.Write([]byte(`{"ok":true,"ok":true}`))
			return
		case strings.HasPrefix(body.To, "plain"), body.To == "read":
			_, _ = w.Write([]byte(`private provider text`))
			return
		case strings.HasPrefix(body.To, "silent"):
			_, _ = w.Write([]byte(`{"note":"private provider text"}`))
			return
		case strings.HasPrefix(body.To, "null"):
			_, _ = w.Write([]byte(`{"ok":null}`))
			return
		case strings.HasPrefix(body.To, "declined"):
			_, _ = w.Write([]byte(`{"ok":false}`))
			return
		case strings.HasPrefix(body.To, "broken"):
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{"ok":`))
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		case strings.HasPrefix(body.To, "cut"):
			if connection, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = connection.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(provider.Close)
	for _, root := range []string{r.same, r.changed} {
		for name, body := range map[string]string{
			"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			"schema.yaml": `stages: []
inputs: [order.placed, order.note, visit.booked]
outputs: [order.placed, visit.booked]
connect:
  - {event: order.placed, from: ., to: desk, resolution: select-or-create}
  - {event: visit.booked, from: ., to: review, resolution: select-or-create}
`,
			"events.yaml":          "order.placed:\n  customer: text\norder.note:\nvisit.booked:\n  customer: text\n",
			"nodes.yaml":           "recorder:\n  order.note: {guard: true}\n",
			"review/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			"review/schema.yaml": `instance: customer
stages:
  waiting:
    gate:
      decision: admit_customer
      context: {customer: state.customer}
      outcomes:
        accept: {advances_to: accepted, emit: visit.accepted}
        reject: {advances_to: rejected, emit: visit.rejected}
  accepted: {}
  rejected: {}
inputs: [visit.booked]
`,
			"review/events.yaml": "visit.accepted:\nvisit.rejected:\n",
			"review/state.yaml":  "customer: {type: text, indexed: true}\n",
			"review/nodes.yaml":  "door:\n  visit.booked: {guard: true}\n  visit.accepted: {guard: true}\n  visit.rejected: {guard: true}\n",
			"desk/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			"desk/schema.yaml":   "instance: customer\nstages: []\ninputs: [order.placed]\n",
			"desk/state.yaml":    "customer: {type: text, indexed: true}\n",
			"desk/nodes.yaml": `sender:
  order.placed:
    activity:
      id: send_reply
      tool: send_out
      input: {to: payload.customer}
      approval: {decision: send_customer_reply}
  send_reply.revision_requested: {guard: true}
`,
			"desk/tools.yaml": fmt.Sprintf(`send_out:
  description: Sends the reply.
  handler_type: http
  input_schema:
    type: object
    properties:
      to: {type: string}
    required: [to]
  output_schema:
    type: object
    properties:
      ok: {type: boolean}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %s/send
    body: {to: "{{input.to}}"}
`, provider.URL),
		} {
			if root == r.changed && name == "desk/nodes.yaml" {
				body = "# This comment leaves the approved call as it was.\n" + body
			}
			writeReleaseFile(t, filepath.Join(root, name), body)
		}
		copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/releasee2e/testdata/full_lifecycle/standing_telegram/telegram"), filepath.Join(root, "telegram"))
	}
	config, env := clockReleaseConfig(t, base, backend)
	token := filepath.Join(base, "api-token")
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
	r.spec = releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: r.same, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env, DefaultExecutionSelection: true, ShutdownGrace: goldenShutdownGrace}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	r.ctx = ctx
	return r
}

func (r *approvalForkRun) start(source string) {
	r.Helper()
	r.spec.Source = source
	r.p = startReleaseServe(r.T, r.spec)
	if err := r.p.waitReady(r.ctx); err != nil {
		r.Fatalf("serve: %v\n%s", err, r.p.output.String())
	}
}

func (r *approvalForkRun) stop() {
	r.Helper()
	if err := r.p.stopAndWait(goldenShutdownGrace); err != nil {
		r.Fatalf("stop: %v\n%s", err, r.p.output.String())
	}
}

func (r *approvalForkRun) cli(args ...string) string {
	r.Helper()
	result := runReleaseCommand(r.T, 45*time.Second, r.base, r.spec.Env, "", r.spec.BinaryPath, append(args, "--config", r.spec.ConfigPath, "--api-server", r.p.apiBase, "--api-token-file", r.spec.TokenFile)...)
	if result.err != nil {
		r.Fatalf("%v: %v\n%s\n%s", args, result.err, result.output, r.p.output.String())
	}
	return result.output
}

func (r *approvalForkRun) wait(what string, check func() (bool, error)) {
	r.Helper()
	if err := pollReleaseCondition(r.ctx, 75*time.Millisecond, check); err != nil {
		r.Fatalf("%s: %v\n%s", what, err, r.p.output.String())
	}
}

// publish returns once the event's handler has finished with it.
func (r *approvalForkRun) publish(name string, payload map[string]any) string {
	r.Helper()
	var event struct {
		ID string `json:"event_id"`
	}
	// After a fork onto changed files, the continued original takes events again
	// only when its own files are loaded.
	r.wait(name+" wasn't accepted", func() (bool, error) {
		return r.p.rpc.call(r.ctx, "event.publish", map[string]any{"event_name": name, "run_id": r.parent, "payload": payload}, &event) == nil, nil
	})
	r.wait(name+" wasn't handled", func() (bool, error) {
		var details handedOffRestartEvent
		err := r.p.rpc.call(r.ctx, "event.get", map[string]any{"event_id": event.ID}, &details)
		return len(details.Deliveries) == 1 && details.Deliveries[0].Status == "delivered", err
	})
	return event.ID
}

func (r *approvalForkRun) place(customer string) string {
	r.Helper()
	return r.publish("order.placed", map[string]any{"customer": customer})
}

// cards maps each customer to the one card of that status.
func (r *approvalForkRun) cards(run, status string) map[string]string {
	r.Helper()
	var list struct {
		Items []struct {
			Card *struct {
				ID string `json:"card_id"`
			} `json:"decision_card"`
		}
	}
	if err := r.p.rpc.call(r.ctx, "mailbox.list", map[string]any{"run_id": run, "status": status}, &list); err != nil {
		r.Fatal(err)
	}
	cards := map[string]string{}
	for _, item := range list.Items {
		var detail struct {
			Card struct {
				Snapshot struct {
					Context struct {
						Customer string
						Input    struct{ To string }
					}
				}
			} `json:"decision_card"`
		}
		if err := r.p.rpc.call(r.ctx, "mailbox.get", map[string]any{"mailbox_id": item.Card.ID}, &detail); err != nil {
			r.Fatal(err)
		}
		customer := detail.Card.Snapshot.Context.Input.To + detail.Card.Snapshot.Context.Customer
		if customer == "" || cards[customer] != "" {
			r.Fatalf("run %s has a second or unnamed %s card for %q", run, status, customer)
		}
		cards[customer] = item.Card.ID
	}
	return cards
}

func (r *approvalForkRun) requireOpen(run string, customers ...string) map[string]string {
	r.Helper()
	cards := r.cards(run, "pending")
	for _, customer := range customers {
		if cards[customer] == "" {
			r.Fatalf("run %s has no open approval for %s: %v", run, customer, cards)
		}
	}
	if len(cards) != len(customers) {
		r.Fatalf("run %s has open approvals %v, want %v", run, cards, customers)
	}
	return cards
}

func (r *approvalForkRun) requireCalls(want map[string]int) {
	r.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !maps.Equal(r.calls, want) {
		r.Fatalf("provider calls %v, want %v", r.calls, want)
	}
}

func (r *approvalForkRun) approve(card, customer string) {
	r.Helper()
	r.cli("mailbox", "decide", card, "approve")
	r.wait("no call for "+customer, func() (bool, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.calls[customer] > 0, nil
	})
}

func (r *approvalForkRun) reject(card string) {
	r.Helper()
	r.cli("mailbox", "decide", card, "reject", "--input", "reason=not now")
}

func (r *approvalForkRun) fork(args ...string) (string, string) {
	r.Helper()
	out := r.cli(append([]string{"run", "fork", r.parent}, args...)...)
	match := regexp.MustCompile(`fork_run_id=([0-9a-f-]{36})`).FindStringSubmatch(out)
	if len(match) != 2 || !strings.Contains(out, "Fork created") {
		r.Fatalf("no completed fork: %s", out)
	}
	return match[1], out
}

func (r *approvalForkRun) backToOriginal(child string) {
	r.Helper()
	r.cli("control", "pause", child)
	r.cli("control", "continue", r.parent)
	waitForFullLifecycleRunStatus(r.T, r.p.rpc, r.parent, "live")
	// The original has worked through what it had once this is handled.
	r.publish("order.note", map[string]any{})
}

func proveApprovalFork(t *testing.T, prove func(*approvalForkRun)) {
	t.Helper()
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			prove(newApprovalForkRun(t, binary, backend, filepath.Join(base, backend)))
		})
	}
}

func (r *approvalForkRun) useOriginal() {
	r.Helper()
	r.start(r.same)
	r.parent = waitForFullLifecycleStandingRun(r.T, r.p.rpc, goldenServedBundleHash(r.T, r.p.rpc, "live"), "").RunID
}

func TestForkCarriesOpenApprovalsBothStores(t *testing.T) {
	proveApprovalFork(t, func(r *approvalForkRun) {
		// A fork accepts only files that this store has run.
		r.start(r.changed)
		r.stop()
		r.useOriginal()
		for _, customer := range []string{"open", "deferred", "answered", "approved", "rejected"} {
			r.place(customer)
		}
		cards := r.requireOpen(r.parent, "open", "deferred", "answered", "approved", "rejected")
		r.approve(cards["answered"], "answered")
		r.cli("mailbox", "defer", cards["deferred"], "--until", time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano))

		// Answers that the paused original hasn't carried out are asked again.
		r.cli("control", "pause", r.parent)
		r.cli("mailbox", "decide", cards["approved"], "approve")
		r.reject(cards["rejected"])

		child, out := r.fork()
		if strings.Contains(out, "came along only if") {
			r.Fatalf("a fork from now can always tell: %s", out)
		}
		all := []string{"open", "deferred", "approved", "rejected"}
		forked := r.requireOpen(child, all...)
		if forked["open"] == cards["open"] || forked["deferred"] == cards["deferred"] {
			r.Fatal("the fork shares a card with the original")
		}
		r.stop()
		r.start(r.same)
		if again := r.requireOpen(child, all...); !maps.Equal(again, forked) {
			r.Fatalf("restart replaced the fork's cards %v with %v", forked, again)
		}
		r.requireCalls(map[string]int{"answered": 1})
		r.approve(forked["open"], "open")
		r.approve(forked["approved"], "approved")
		r.approve(forked["rejected"], "rejected")
		r.reject(forked["deferred"])
		r.requireCalls(map[string]int{"answered": 1, "open": 1, "approved": 1, "rejected": 1})
		r.backToOriginal(child)
		r.wait("the original never carried out its own approval", func() (bool, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.calls["approved"] > 1, nil
		})
		if original := r.requireOpen(r.parent, "open"); original["open"] != cards["open"] || r.cards(r.parent, "deferred")["deferred"] != cards["deferred"] {
			r.Fatal("answers in the fork changed the original's cards")
		}
		r.reject(cards["open"])

		r.place("later")
		child, out = r.fork("--source", r.changed)
		if strings.Contains(out, "approvals") {
			r.Fatalf("unexpected sentence about approvals: %s", out)
		}
		forked = r.requireOpen(child, "deferred", "later")
		r.approve(forked["later"], "later")
		r.backToOriginal(child)
		original := r.requireOpen(r.parent, "later")["later"]
		if original == forked["later"] {
			r.Fatal("the fork answered the original's card")
		}
		r.reject(original)
		r.publish("order.note", map[string]any{})
		r.requireCalls(map[string]int{"answered": 1, "open": 1, "approved": 2, "rejected": 1, "later": 1})
		r.stop()
	})
}

func TestForkFromEarlierPointReadsApprovalsFromCutBothStores(t *testing.T) {
	proveApprovalFork(t, func(r *approvalForkRun) {
		r.useOriginal()
		before := r.publish("order.note", map[string]any{})
		asking := r.place("open")
		r.place("answered")
		cards := r.requireOpen(r.parent, "open", "answered")
		after := r.publish("order.note", map[string]any{})
		// The cut knows the card as open, although it's answered later.
		r.approve(cards["answered"], "answered")
		for _, tc := range []struct {
			point []string
			open  []string
		}{
			{[]string{"--at-event", before}, nil},
			{[]string{"--at-event", asking}, []string{"open"}},
			{[]string{"--at-event", after}, []string{"open", "answered"}},
			{[]string{"--at-start"}, nil},
		} {
			child, out := r.fork(tc.point...)
			if want := tc.point[0] == "--at-event"; strings.HasSuffix(out, approvalForkNotice+r.parent+"\n") != want {
				r.Fatalf("fork %v, sentence=%t: %s", tc.point, want, out)
			}
			r.wait(fmt.Sprintf("fork %v never settled", tc.point), func() (bool, error) {
				return len(r.cards(child, "pending")) >= len(tc.open), nil
			})
			// An event whose handling asks for the approval asks again, once.
			r.requireOpen(child, tc.open...)
			r.backToOriginal(child)
			r.requireOpen(child, tc.open...)
			if original := r.requireOpen(r.parent, "open"); original["open"] != cards["open"] {
				r.Fatal("the fork changed the original's card")
			}
		}
		// The end of the original withdraws its approval, later than the cut.
		r.cli("control", "pause", r.parent)
		r.cli("control", "stop", r.parent)
		if len(r.cards(r.parent, "pending")) != 0 {
			r.Fatal("the ended original still has an open approval")
		}
		child, _ := r.fork("--at-event", after)
		r.requireOpen(child, "open", "answered")
		r.requireCalls(map[string]int{"answered": 1})
		r.stop()
	})
}

// requireVisits waits until each customer's visit is in its stage. Every way
// taken was taken once.
func (r *approvalForkRun) requireVisits(run string, want map[string]string) {
	r.Helper()
	var got map[string]string
	r.wait(fmt.Sprintf("visits of %s never became %v", run, want), func() (bool, error) {
		var page struct {
			Entities []goldenEntitySummary `json:"entities"`
		}
		if err := r.p.rpc.call(r.ctx, "entity.list", map[string]any{"run_id": run, "limit": 50}, &page); err != nil {
			return false, err
		}
		got = map[string]string{}
		for _, entity := range page.Entities {
			if !strings.HasPrefix(entity.FlowInstance, "review/") {
				continue
			}
			var visit struct{ Fields struct{ Customer string } }
			if err := r.p.rpc.call(r.ctx, "entity.get", map[string]any{"run_id": run, "entity_id": entity.EntityID}, &visit); err != nil {
				return false, err
			}
			got[visit.Fields.Customer] = entity.CurrentState
		}
		return maps.Equal(got, want), nil
	})
}

func (r *approvalForkRun) requireEvents(run, name string, want int) {
	r.Helper()
	var list struct {
		Events []struct {
			Name string `json:"event_name"`
		}
	}
	if err := r.p.rpc.call(r.ctx, "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 200}, &list); err != nil {
		r.Fatal(err)
	}
	var names []string
	got := 0
	for _, event := range list.Events {
		names = append(names, event.Name)
		if strings.HasSuffix(event.Name, "/"+name) {
			got++
		}
	}
	if got != want {
		r.Fatalf("run %s has %d %s, want %d: %v", run, got, name, want, names)
	}
}

func TestForkAsksAgainForStageDecisionWithoutEffectBothStores(t *testing.T) {
	proveApprovalFork(t, func(r *approvalForkRun) {
		r.useOriginal()
		for _, customer := range []string{"open", "done", "accepted", "rejected"} {
			r.publish("visit.booked", map[string]any{"customer": customer})
		}
		cards := r.requireOpen(r.parent, "open", "done", "accepted", "rejected")
		r.cli("mailbox", "decide", cards["done"], "accept")
		r.requireVisits(r.parent, map[string]string{"open": "waiting", "done": "accepted", "accepted": "waiting", "rejected": "waiting"})

		r.cli("control", "pause", r.parent)
		r.cli("mailbox", "decide", cards["accepted"], "accept")
		r.cli("mailbox", "decide", cards["rejected"], "reject")
		for _, killed := range []bool{false, true} {
			if killed {
				if err := r.p.killAndWait(goldenShutdownGrace); err != nil {
					r.Fatal(err)
				}
				r.start(r.same)
				waitForFullLifecycleRunStatus(r.T, r.p.rpc, r.parent, "paused")
			}
			child, _ := r.fork()
			forked := r.requireOpen(child, "open", "accepted", "rejected")
			r.requireVisits(child, map[string]string{"open": "waiting", "done": "accepted", "accepted": "waiting", "rejected": "waiting"})
			r.cli("mailbox", "decide", forked["accepted"], "reject")
			r.cli("mailbox", "decide", forked["rejected"], "accept")
			r.requireVisits(child, map[string]string{"open": "waiting", "done": "accepted", "accepted": "rejected", "rejected": "accepted"})
			r.requireOpen(child, "open")
			r.cli("control", "pause", child)
			r.requireVisits(r.parent, map[string]string{"open": "waiting", "done": "accepted", "accepted": "waiting", "rejected": "waiting"})
		}
		r.cli("control", "continue", r.parent)
		r.requireVisits(r.parent, map[string]string{"open": "waiting", "done": "accepted", "accepted": "accepted", "rejected": "rejected"})
		r.publish("order.note", map[string]any{})
		r.requireEvents(r.parent, "visit.accepted", 2)
		r.requireEvents(r.parent, "visit.rejected", 1)
		if original := r.requireOpen(r.parent, "open"); original["open"] != cards["open"] {
			r.Fatal("the fork changed the original's open card")
		}
		r.stop()
	})
}
