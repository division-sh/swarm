package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/workspace/worker"
)

func TestMain(m *testing.M) {
	if len(os.Args) == 2 {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if gate := os.Getenv("SWARM_TEST_GOLDEN_CRASH_REPLY_GATE"); gate != "" && os.Args[1] == worker.Argument {
			code, lifetime := runGoldenCrashWorker(ctx, gate, os.Stdin, os.Stdout)
			// The parent joins this worker by observing the socket close at exit.
			defer runtime.KeepAlive(lifetime)
			os.Exit(code)
		}
		if code, handled := worker.RunArgument(ctx, os.Args[1], os.Stdin, os.Stdout); handled {
			os.Exit(code)
		}
	}
	os.Exit(m.Run())
}

func runGoldenCrashWorker(ctx context.Context, gate string, input io.Reader, output io.Writer) (int, net.Conn) {
	raw, err := io.ReadAll(io.LimitReader(input, worker.MaxBytes+1))
	if err != nil || len(raw) > worker.MaxBytes {
		return 2, nil
	}
	var request worker.Request
	var round struct {
		Round       int               `json:"round"`
		ToolResults []json.RawMessage `json:"tool_results"`
	}
	if json.Unmarshal(raw, &request) != nil || request.Mode != "model" || request.Module == nil ||
		request.Module.ModuleID != "agent.mock.candidate-worker" || json.Unmarshal(request.Module.Input, &round) != nil ||
		round.Round != 1 || len(round.ToolResults) != 0 {
		return worker.Run(ctx, bytes.NewReader(raw), output), nil
	}
	var reply bytes.Buffer
	code := worker.Run(ctx, bytes.NewReader(raw), &reply)
	if code != 0 {
		return code, nil
	}
	var lifetime net.Conn
	result, err := worker.DecodeResult(reply.Bytes())
	if err == nil && result.Err() == nil && result.ModelStarted {
		if !request.Deadline.IsZero() {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, request.Deadline)
			defer cancel()
		}
		lifetime, err = waitGoldenCrashReplyGate(ctx, gate)
		if err != nil {
			return 2, lifetime
		}
	}
	if _, err := output.Write(reply.Bytes()); err != nil {
		return 2, lifetime
	}
	return code, lifetime
}

func waitGoldenCrashReplyGate(ctx context.Context, gate string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", gate)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetReadDeadline(time.Now()) })
	defer stop()
	var release [1]byte
	_, err = io.ReadFull(conn, release[:])
	return conn, errors.Join(err, ctx.Err())
}
