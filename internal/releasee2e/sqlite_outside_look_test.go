package releasee2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

// lookIntoServedSQLite looks with SQLite's own program, as a person or a backup
// does. A look by a program that takes itself for the last one deletes the
// served WAL, so afterwards the kernel has to name a holder of SQLite's shared
// lock. A look with -readonly deletes nothing and would prove nothing.
func lookIntoServedSQLite(ctx context.Context, path string, looks int) error {
	for range looks {
		output, err := exec.CommandContext(ctx, "sqlite3", "-batch", "-cmd", ".timeout 5000", path, "SELECT count(*) FROM events").CombinedOutput()
		if err != nil {
			return fmt.Errorf("look into the served database: %w\n%s", err, output)
		}
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	// SQLite's shared range: PENDING_BYTE + 2, 510 bytes.
	lock := syscall.Flock_t{Type: syscall.F_WRLCK, Start: 0x40000002, Len: 510}
	if err := syscall.FcntlFlock(file.Fd(), syscall.F_GETLK, &lock); err != nil {
		return err
	}
	if lock.Type == syscall.F_UNLCK {
		return errors.New("the server no longer holds SQLite's shared lock on its database")
	}
	return nil
}

// askHealthDuringStart is a monitor that asks from the first moment on. Until
// the server is ready, each answer looks into the store from inside the server.
func askHealthDuringStart(ctx context.Context, port int) {
	client := &http.Client{Timeout: time.Second}
	for ctx.Err() == nil {
		if response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/readyz", port)); err == nil {
			_ = response.Body.Close()
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// proveOutsideLooksKeepSQLiteWork looks into the database of a running server,
// lets a second server wait for the store and kills the first. The second one,
// returned to the caller, must have every message the first had confirmed.
func proveOutsideLooksKeepSQLiteWork(t *testing.T, first *releaseServeProcess, spec releaseProcessSpec, hash, database string) *releaseServeProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
	defer cancel()
	requireLook := func(when string) {
		t.Helper()
		if err := lookIntoServedSQLite(ctx, database, 1); err != nil {
			t.Fatalf("look %s: %v", when, err)
		}
	}
	runID, confirmed := "", []string{}
	publish := func() {
		t.Helper()
		params := map[string]any{"event_name": "item.received", "bundle_hash": hash,
			"payload":         map[string]any{"item_id": fmt.Sprintf("look-%d", len(confirmed))},
			"idempotency_key": fmt.Sprintf("look-%d", len(confirmed))}
		if runID != "" {
			params["run_id"] = runID
		}
		var accepted struct {
			RunID   string `json:"run_id"`
			EventID string `json:"event_id"`
		}
		if err := first.rpc.call(ctx, "event.publish", params, &accepted); err != nil || accepted.EventID == "" {
			t.Fatalf("publish beside another program: %+v %v\n%s", accepted, err, first.output.String())
		}
		runID, confirmed = accepted.RunID, append(confirmed, accepted.EventID)
	}
	requireLook("after the start")
	publish()
	requireLook("before a hundred others")
	looked := make(chan error, 1)
	go func() { looked <- lookIntoServedSQLite(ctx, database, 100) }()
	for looking := true; looking; {
		publish()
		select {
		case err := <-looked:
			if err != nil {
				t.Fatalf("a hundred looks during work: %v", err)
			}
			looking = false
		default:
		}
	}

	spec.APIPort = 0
	second := startReleaseServe(t, spec)
	if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
		select {
		case <-second.exited:
			return false, fmt.Errorf("second server ended: %w", second.waitError())
		default:
		}
		return strings.Contains(second.output.String(), "waiting: store held"), nil
	}); err != nil {
		t.Fatalf("second server on the store: %v\n%s", err, second.output.String())
	}
	requireLook("beside a waiting server")
	for range 5 {
		publish()
	}
	if err := first.killAndWait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := second.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	for i, id := range confirmed {
		var event goldenEvent
		if err := second.rpc.call(ctx, "event.get", map[string]any{"event_id": id}, &event); err != nil || event.EventID != id {
			t.Fatalf("confirmed message %d of %d is gone after the kill: %v", i+1, len(confirmed), err)
		}
	}
	requireLook("after the takeover")
	t.Logf("%d confirmed messages kept over 104 looks and a kill", len(confirmed))
	return second
}
