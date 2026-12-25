package serveapp

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// An office: its main flow does tasks, a reception has an instance for each
// customer, and nobody has used the desk. An agent answers in the first two.
type office struct {
	*subFlowForkProject
	model   *llmapi.Server
	slow    atomic.Bool   // the agent needs long for the task "slow"
	entered chan struct{} // it works on it
	release func()
}

const officeAgent = "worker:\n  role: worker\n  intent: {inline: Answer the request.}\n  model: regular\n  subscriptions: [%s]\n"

func newOffice(t *testing.T, backend string) *office {
	t.Helper()
	files := subFlowForkFiles("desk")
	files["schema.yaml"] = "stages: []\ninputs: [task.given]\n"
	files["events.yaml"] = "task.given: {note: text}\nmessage.answered:\n"
	files["state.yaml"] = "seen: 0\n"
	files["nodes.yaml"] = strings.ReplaceAll(files["desk/nodes.yaml"], "inbound.simple.message", "task.given")
	files["agents.yaml"] = fmt.Sprintf(officeAgent, "task.given")
	addReception(files, "reception/")
	return newOfficeWith(t, backend, files)
}

// addReception takes customers by webhook, each with an instance and an agent.
func addReception(files map[string]string, dir string) {
	addSubFlowForkWebhook(files, dir)
	files[dir+"manifest.yaml"] = subFlowForkManifest
	files[dir+"schema.yaml"] = "stages: []\ninputs: [inbound.simple.message]\noutputs: [inbound.simple.message]\nconnect:\n  - {event: inbound.simple.message, from: ., to: visitor, resolution: select-or-create}\n"
	addSubFlowForkAnswer(files, dir+"visitor/", "instance: customer\nstages: []\ninputs: [inbound.simple.message]\n")
	files[dir+"visitor/state.yaml"] = "customer: text\nseen: 0\n"
	files[dir+"visitor/agents.yaml"] = fmt.Sprintf(officeAgent, "inbound.simple.message")
}

func newOfficeWith(t *testing.T, backend string, files map[string]string) *office {
	t.Helper()
	held := make(chan struct{})
	p := &office{entered: make(chan struct{}), release: sync.OnceFunc(func() { close(held) })}
	entered := sync.OnceFunc(func() { close(p.entered) })
	p.model = llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", subFlowForkSecret, func(request llmapi.Request) (llmapi.Reply, error) {
		if p.slow.Load() && strings.Contains(string(request.Body), "slow") {
			entered()
			<-held
		}
		return llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "fixture", Text: "Done.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
	})
	p.subFlowForkProject = newSubFlowForkProjectWithModel(t, backend, files, p.model)
	return p
}

// give publishes a task for the main flow and returns its message.
func (p *office) give(run, note string) subFlowForkMessage {
	p.t.Helper()
	params := map[string]any{"event_name": "task.given", "payload": map[string]any{"note": note}, "idempotency_key": p.t.Name() + note}
	if run != "" {
		params["run_id"] = run
	}
	result := requireServedEventPublishRPCResult(p.t, p.endpoint, params)
	return subFlowForkMessage{result.RunID, result.EventID}
}

// done gives a task and waits for its answer.
func (p *office) done(run, note string) string {
	p.t.Helper()
	message := p.give(run, note)
	p.answered(message)
	p.messages = append(p.messages, message)
	return message.run
}

// asked counts the model calls about a customer who wrote once.
func (p *office) asked(customer string) (count int) {
	for _, request := range p.model.Requests() {
		if strings.Contains(string(request.Body), customer) {
			count++
		}
	}
	return count
}

type forkEnd struct {
	run, diagnostics string
	code             int
}

func (p *office) forking(run string, options ...string) <-chan forkEnd {
	ended := make(chan forkEnd, 1)
	go func() {
		out, diagnostics, code := runServedCLICommand(p.t, p.endpoint, append([]string{"run", "fork", run}, options...))
		ended <- forkEnd{out, diagnostics, code}
	}()
	return ended
}

type postEnd struct {
	message subFlowForkMessage
	err     error
}

func (p *office) posting(flow, customer string) <-chan postEnd {
	ended := make(chan postEnd, 1)
	go func() {
		message, err := p.post(flow, customer)
		ended <- postEnd{message, err}
	}()
	return ended
}

func (p *office) taken(ended <-chan postEnd) postEnd {
	p.t.Helper()
	select {
	case end := <-ended:
		if end.err != nil {
			p.t.Fatal(end.err)
		}
		return end
	case <-time.After(20 * time.Second):
		p.t.Fatal("a webhook got no answer")
	}
	return postEnd{}
}

func (p *office) ended(fork <-chan forkEnd) forkEnd {
	p.t.Helper()
	select {
	case end := <-fork:
		return end
	case <-time.After(40 * time.Second):
		p.t.Fatal("the fork didn't end")
	}
	return forkEnd{}
}

// forkInAgentCall forks the main flow's live run at an answered task, and
// returns while the agent works on it again in the fork.
func (p *office) forkInAgentCall(main string) <-chan forkEnd {
	p.t.Helper()
	p.done(main, "slow")
	task := p.messages[len(p.messages)-1]
	p.handled(task)
	p.slow.Store(true)
	forked := p.forking(main, "--at-event", task.event)
	select {
	case <-p.entered:
	case end := <-forked:
		p.t.Fatalf("the fork ended before the agent began: %+v", end)
	case <-time.After(30 * time.Second):
		p.t.Fatal("the agent didn't begin in the fork")
	}
	return forked
}

// handled waits until the step and the agent are done with a message.
func (p *office) handled(message subFlowForkMessage) {
	p.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		done := 0
		for _, event := range servedClockEvents(p.t, p.endpoint, message.run, "task.given") {
			for _, delivery := range event.Deliveries {
				if event.EventID == message.event && delivery.Terminal {
					done++
				}
			}
		}
		if done == 2 {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("%d of the step and the agent are done with the message, want both", done)
		}
	}
}

// stored waits until the run has that many messages of customers.
func (p *office) stored(run string, want int) {
	p.t.Helper()
	var page operatorread.OperatorEventListResult
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		requireServedJSONRPCResult(p.t, p.endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": "inbound.simple.message"}, "limit": 100}, &page)
		if len(page.Events) >= want {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("run %s has %d messages, want %d", run, len(page.Events), want)
		}
	}
}

func (p *office) allAnsweredOnce() {
	p.t.Helper()
	for _, message := range p.messages {
		p.answered(message)
	}
	p.eachAnsweredOnce()
}

// A fork and new customers of another flow no longer wait for each other. New
// customers don't have their answer while the agent works yet: that's the next
// change of #3399.
func TestForkAndNewCustomerOfAnotherFlowBothStores(t *testing.T) {
	forBothStores(t, func(t *testing.T, backend string) {
		p := newOffice(t, backend)
		defer p.release()
		main, reception := p.done("", "first"), p.send("shop.reception", "ann", "").run
		if main == reception {
			t.Fatal("the main flow and the reception share a run")
		}
		forked := p.forkInAgentCall(main)
		newcomers := []<-chan postEnd{p.posting("shop.reception", "nora"), p.posting("shop.reception", "paul"), p.posting("shop.reception", "paul")}
		p.stored(reception, 4)
		p.taken(p.posting("shop.reception", "ann")) // a customer who is known already
		p.release()
		for _, ended := range newcomers {
			if end := p.taken(ended); end.message.run != reception {
				t.Fatalf("a new customer's message landed in run %s, want %s", end.message.run, reception)
			}
		}
		if end := p.ended(forked); end.code != 0 {
			t.Fatalf("fork: %+v", end)
		}
		p.allAnsweredOnce()
		p.instances(reception, "reception/visitor", 3)
		for deadline := time.Now().Add(20 * time.Second); p.asked("nora") == 0 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		}
		p.done("", "next")
		p.send("shop.reception", "nils", reception)
		p.stop()
		if asked := p.asked("nora"); asked != 1 {
			t.Fatalf("the agent was asked %d times for the new customer", asked)
		}
		p.start()
		p.send("shop.reception", "paul", reception)
		p.instances(reception, "reception/visitor", 4)
		p.eachAnsweredOnce()
		p.stop()
	})
}
