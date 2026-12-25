package releasee2e

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The provider answers "refused" with an error once. It drops the connection of
// "cut" after it has the message and that of "broken" in the middle of its
// answer. The other names say what is odd about its answer.
func TestApprovedCallThatFailsSaysWhyBothStores(t *testing.T) {
	const refused = "Failed: the provider answered with an error (HTTP 500)."
	const unknown = "Not known whether it was sent: the connection broke off after the message had gone out. Check with the recipient before sending it again."
	const unread = "Not known whether it was sent: the provider answered, but its answer couldn't be read. Check with the recipient before sending it again."
	proveApprovalFork(t, func(r *approvalForkRun) {
		view := func(card, state, reason string) {
			r.Helper()
			var out string
			if err := pollReleaseCondition(r.ctx, 75*time.Millisecond, func() (bool, error) {
				out = r.cli("mailbox", "view", card)
				return strings.Contains(out, "dispatch="+state), nil
			}); err != nil {
				r.Fatalf("the call never became %s: %v\n%s\n%s", state, err, out, r.p.output.String())
			}
			if !strings.Contains(out, "\n"+reason+"\n") || strings.Contains(out, "private provider text") {
				r.Fatalf("the card doesn't say %q: %s", reason, out)
			}
		}
		// incident returns the message about this card, or nothing.
		incident := func(card string) string {
			r.Helper()
			var list struct {
				Incidents []struct {
					Message string `json:"sample_message"`
				}
			}
			if err := r.p.rpc.call(r.ctx, "runtime.incidents", map[string]any{}, &list); err != nil {
				r.Fatal(err)
			}
			for _, item := range list.Incidents {
				if strings.HasSuffix(item.Message, "swarm mailbox view "+card) {
					return item.Message
				}
			}
			return ""
		}
		say := func(card string, parts ...string) {
			r.Helper()
			for _, part := range parts {
				r.wait("no incident of "+card+" says "+part, func() (bool, error) { return strings.Contains(incident(card), part), nil })
			}
		}

		// In these files the same step calls another tool.
		switched := filepath.Join(r.base, "switched")
		if err := os.CopyFS(switched, os.DirFS(r.same)); err != nil {
			r.Fatal(err)
		}
		for _, name := range []string{"nodes.yaml", "tools.yaml"} {
			path := filepath.Join(switched, "desk", name)
			body, err := os.ReadFile(path)
			if err != nil {
				r.Fatal(err)
			}
			writeReleaseFile(r.T, path, strings.ReplaceAll(string(body), "send_out", "send_new"))
		}
		r.start(switched)
		r.stop()
		r.useOriginal()
		for _, customer := range []string{"refused", "garbled", "cut", "fine", "waiting"} {
			r.place(customer)
		}
		cards := r.requireOpen(r.parent, "refused", "garbled", "cut", "fine", "waiting")
		r.cli("control", "pause", r.parent)
		child, _ := r.fork("--source", switched)
		gone := r.requireOpen(child, "refused", "garbled", "cut", "fine", "waiting")["waiting"]
		r.cli("mailbox", "decide", gone, "approve")
		view(gone, "failed", "Failed: the flow's files no longer have this tool. Nothing was sent.")
		say(gone, "no longer have this tool", "No step of the flow received send_reply.failed")
		r.requireCalls(map[string]int{})
		r.backToOriginal(child)

		for _, customer := range []string{"refused", "garbled", "cut", "fine"} {
			r.approve(cards[customer], customer)
		}
		view(cards["refused"], "failed", refused)
		view(cards["garbled"], "uncertain", unread)
		view(cards["cut"], "uncertain", unknown)
		say(cards["refused"], "send_reply", refused, "No step of the flow received send_reply.failed")
		say(cards["cut"], "send_reply", "outcome unknown", unknown, "No step of the flow received send_reply.failed")
		if out := r.cli("mailbox", "view", cards["fine"]); !strings.Contains(out, "dispatch=succeeded") || incident(cards["fine"]) != "" {
			r.Fatalf("a call that went out is reported as failed: %s", out)
		}
		if out := r.cli("incidents"); !strings.Contains(out, "send_reply") {
			r.Fatalf("the incident list doesn't show the call: %s", out)
		}

		r.reject(cards["waiting"])
		r.stop()

		// This flow asks again after an error, never after an unknown outcome.
		path := filepath.Join(r.changed, "desk/nodes.yaml")
		nodes, err := os.ReadFile(path)
		if err != nil {
			r.Fatal(err)
		}
		writeReleaseFile(r.T, path, string(nodes)+`  send_reply.failed:
    guard: payload.failure.retryable
    activity:
      id: send_again
      tool: send_out
      input: {to: state.customer}
      approval: {decision: send_customer_reply}
  send_again.revision_requested: {guard: true}
`)
		// Here the answer itself has to say yes. For the other call the status is enough.
		path = filepath.Join(r.changed, "desk/tools.yaml")
		tools, err := os.ReadFile(path)
		if err != nil {
			r.Fatal(err)
		}
		writeReleaseFile(r.T, path, strings.Replace(string(tools), "{kind: http_status_2xx}", "{kind: json_field_equals, path: response.body.ok, equals: true}", 1))
		_, address, _ := strings.Cut(string(tools), "    url: ")
		address, _, _ = strings.Cut(address, "\n")
		writeReleaseFile(r.T, filepath.Join(r.changed, "tools.yaml"), `look:
  description: Reads something.
  handler_type: http
  input_schema: {type: object, properties: {to: {type: string}}}
  output_schema: {type: string}
  response_success: {kind: http_status_2xx}
  http: {method: GET, url: '`+address+`'}
`)
		writeReleaseFile(r.T, filepath.Join(r.changed, "nodes.yaml"), `recorder:
  order.note:
    activity: {id: look_up, tool: look, input: {}}
  look_up.succeeded:
    activity: {id: look_again, tool: look, input: {}}
`)
		r.start(r.changed)
		r.parent = waitForFullLifecycleStandingRun(r.T, r.p.rpc, goldenServedBundleHash(r.T, r.p.rpc, "live"), "").RunID
		again := []struct{ customer, state, reason string }{
			{"doubled again", "uncertain", unread},
			{"plain again", "uncertain", unread},
			{"silent again", "uncertain", unread},
			{"null again", "uncertain", unread},
			{"broken again", "uncertain", unread},
			{"cut again", "uncertain", unknown},
			{"bad again", "failed", "Failed: the provider answered with an error (HTTP 400)."},
			{"declined again", "failed", "Failed: the provider did not accept it (HTTP 200)."},
		}
		calls := map[string]int{"refused": 1, "garbled": 1, "cut": 1, "fine": 1, "read": 2, "refused again": 2}
		customers := []string{"refused again"}
		for _, tc := range again {
			customers = append(customers, tc.customer)
			calls[tc.customer] = 1
		}
		for _, customer := range customers {
			r.place(customer)
		}
		cards = r.requireOpen(r.parent, customers...)
		for _, tc := range again {
			r.approve(cards[tc.customer], tc.customer)
			view(cards[tc.customer], tc.state, tc.reason)
			say(cards[tc.customer], tc.reason)
		}
		r.approve(cards["refused again"], "refused again")
		view(cards["refused again"], "failed", refused)
		r.wait("the flow never asked again", func() (bool, error) { return len(r.cards(r.parent, "pending")) > 0, nil })
		second := r.requireOpen(r.parent, "refused again")["refused again"]
		r.cli("mailbox", "decide", second, "approve")
		view(second, "succeeded", "Option: approve - Approve")
		say(cards["refused again"], refused)
		if got := incident(cards["refused again"]); strings.Contains(got, "received") {
			r.Fatalf("the step has asked again, and the incident says: %q", got)
		}
		r.requireOpen(r.parent)
		r.publish("order.note", map[string]any{})
		r.wait("the plain text wasn't taken as an answer", func() (bool, error) {
			var list struct{ Events []json.RawMessage }
			err := r.p.rpc.call(r.ctx, "event.list", map[string]any{"filter": map[string]any{"run_id": r.parent, "event_name": "look_again.succeeded"}, "limit": 2}, &list)
			return len(list.Events) == 1, err
		})
		r.requireCalls(calls)
		r.stop()
	})
}
