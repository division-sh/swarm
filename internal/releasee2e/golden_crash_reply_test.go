package releasee2e

import (
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"
)

const goldenCrashStopBudget = 5 * time.Second

type goldenCrashReplyGate struct {
	listener net.Listener
	ready    chan struct{}
	done     chan struct{}
	workers  []net.Conn
	accept   error
}

func startGoldenCrashReplyGate(t *testing.T) *goldenCrashReplyGate {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gate := &goldenCrashReplyGate{listener: listener, ready: make(chan struct{}), done: make(chan struct{})}
	go gate.acceptWorkers(listener)
	return gate
}

func (g *goldenCrashReplyGate) acceptWorkers(listener net.Listener) {
	defer close(g.done)
	for {
		worker, err := listener.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				g.accept = err
			}
			return
		}
		g.workers = append(g.workers, worker)
		if len(g.workers) == 1 {
			close(g.ready)
		}
	}
}

func (g *goldenCrashReplyGate) childEnv(env []string) []string {
	return append(slices.Clone(env), "SWARM_TEST_GOLDEN_CRASH_REPLY_GATE="+g.listener.Addr().String())
}

func (g *goldenCrashReplyGate) killAndJoin(process *releaseServeProcess) error {
	deadline := time.Now().Add(goldenCrashStopBudget)
	return errors.Join(process.killAndWait(time.Until(deadline)), g.releaseAndJoin(deadline))
}

func (g *goldenCrashReplyGate) cleanup(t *testing.T) {
	t.Helper()
	if err := g.releaseAndJoin(time.Now().Add(goldenCrashStopBudget)); err != nil {
		t.Error(err)
	}
}

func (g *goldenCrashReplyGate) releaseAndJoin(deadline time.Time) error {
	if g.listener == nil {
		return nil
	}
	result := g.listener.Close()
	g.listener = nil
	<-g.done
	result = errors.Join(result, g.accept)
	for i, worker := range g.workers {
		if err := worker.SetDeadline(deadline); err != nil {
			result = errors.Join(result, err, worker.Close())
			g.workers[i] = nil
			continue
		}
		_, err := worker.Write([]byte{1})
		result = errors.Join(result, err)
	}
	for _, worker := range g.workers {
		if worker == nil {
			continue
		}
		var pending [1]byte
		if n, err := worker.Read(pending[:]); n != 0 || !errors.Is(err, io.EOF) {
			result = errors.Join(result, fmt.Errorf("golden crash worker exit not observed: read=%d error=%v", n, err))
		}
		result = errors.Join(result, worker.Close())
	}
	return result
}
