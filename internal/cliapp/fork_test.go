package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
)

func validBundleHash(hexDigit string) string {
	return "bundle-v2:sha256:" + strings.Repeat(hexDigit, 64)
}

func TestForkCommandRefusalRendersOneStateAfterReasons(t *testing.T) {
	const state = "No run was paused by this command."
	const point = "This run can't be forked at that point: the timers at that point cannot be restored exactly. Choose another point."
	const records = "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below.\nBUNDLE_DATA_INTEGRITY_ERROR\nhttps://github.com/division-sh/swarm/issues"
	for _, tc := range []struct {
		message, data, want string
		code                int
	}{
		{"internal error", `{"correlation_id":"fork1","details":{"remediation":` + quotedForkRefusal(t, point+"\ninternal error\n"+state) + `}}`,
			point + "\nJSON-RPC -32603: internal error (correlation_id=fork1)\n" + state, -32603},
		{"Application error: RUN_NOT_FOUND", `{"code":"RUN_NOT_FOUND","details":{"run_id":"requested","reasons":["unlisted"],"remediation":` + quotedForkRefusal(t, "Application error: RUN_NOT_FOUND\n"+state) + `}}`,
			"RUN_NOT_FOUND: Application error: RUN_NOT_FOUND (details: run_id=requested)\n" + state, -32001},
		{"Application error: BUNDLE_DATA_INTEGRITY_ERROR", `{"code":"BUNDLE_DATA_INTEGRITY_ERROR","details":{"reason":"recreate the store and retry","remediation":` + quotedForkRefusal(t, records+"\n"+state) + `}}`,
			records + "\n" + state, -32001},
	} {
		var got bytes.Buffer
		if !writeForkRefusal(&got, &jsonRPCError{Code: tc.code, Message: tc.message, Data: json.RawMessage(tc.data)}) || got.String() != tc.want+"\n" {
			t.Errorf("%s: refusal=%q, want %q", tc.message, got.String(), tc.want+"\n")
		}
	}
}

func quotedForkRefusal(t *testing.T, value string) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestForkCommandReportsNoAnswerOnlyAfterSending(t *testing.T) {
	const want = "The command ended before Swarm answered. It isn't known whether the fork was made, and the run that receives your messages may be paused. `swarm run list` shows your runs and which of them are paused. A fork can still appear for a moment after this, so look again before you try once more.\n"
	for _, mode := range []string{"interrupted", "timeout", "before_send"} {
		t.Run(mode, func(t *testing.T) {
			setCLIAPITestToken(t, "test-token")
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var req jsonRPCRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Method != "run.fork" {
					t.Errorf("unexpected request: %s (%v)", req.Method, err)
				}
				if mode == "interrupted" {
					cancel()
				}
				<-r.Context().Done()
			}))
			defer server.Close()
			if mode == "before_send" {
				cancel()
			}
			var stdout, stderr bytes.Buffer
			code := executeRootCommandWithOptions(ctx, t.TempDir(), []string{"run", "fork", "11111111-1111-1111-1111-111111111111"}, &stdout, &stderr, testRootCommandOptions(server))
			if code == 0 || stdout.Len() != 0 {
				t.Fatalf("no answer claimed success: code=%d stdout=%q", code, stdout.String())
			}
			if mode == "before_send" {
				if calls.Load() != 0 || strings.Contains(stderr.String(), want) {
					t.Fatalf("pre-send cancellation reported an in-flight fork: %q, calls=%d", stderr.String(), calls.Load())
				}
			} else if calls.Load() != 1 || stderr.String() != want {
				t.Fatalf("no-answer output=%q calls=%d", stderr.String(), calls.Load())
			}
		})
	}
}

func TestForkCommandUsesRunForkRPCAndRenders(t *testing.T) {
	setCLIAPITestToken(t, "test-token")
	sourceRunID := "11111111-1111-1111-1111-111111111111"
	forkEventID := "22222222-2222-2222-2222-222222222222"
	sourceDir, artifact := identitySource2376(t)
	bundleHash := artifact.BundleHash()
	var captured jsonRPCRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/rpc" {
			t.Errorf("path = %q, want /v1/rpc", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization = %q, want bearer token", got)
		}
		if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeJSONRPCResult(t, w, captured.ID, validRunForkResult(sourceRunID, bundleHash))
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), t.TempDir(), []string{
		"run", "fork", sourceRunID,
		"--source", sourceDir,
		"--publication", forkEventID,
		"--idempotency-key", "idem-fork-1",
	}, &stdout, &stderr, testRootCommandOptions(server))
	if code != 0 {
		t.Fatalf("code = %d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	assertForkRequest(t, captured, map[string]any{
		"source_run_id":   sourceRunID,
		"bundle_hash":     bundleHash,
		"publication_id":  forkEventID,
		"idempotency_key": "idem-fork-1",
	})
	for _, want := range []string{"Fork created", "source_run_id=" + sourceRunID, "source_status=paused source_frozen=false", "fork_run_id=33333333-3333-3333-3333-333333333333", "source=" + artifact.BundleHash()[len("bundle-v2:sha256:"):len("bundle-v2:sha256:")+7], "owner=run.fork.selected_contracts.v1"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	if strings.Contains(stdout.String(), "executed_event_count") {
		t.Fatalf("human fork output retained removed count: %s", stdout.String())
	}
	if strings.TrimSpace(stderr.String()) != "" {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
}

func TestForkCommandJSONPreservesAPIShape(t *testing.T) {
	setCLIAPITestToken(t, "test-token")
	sourceRunID := "55555555-5555-5555-5555-555555555555"
	bundleHash := validBundleHash("e")
	var captured jsonRPCRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&captured); err != nil {
			t.Errorf("decode request: %v", err)
		}
		result := validRunForkResult(sourceRunID, bundleHash)
		result["source_run_status"] = "running"
		result["source_frozen"] = false
		writeJSONRPCResult(t, w, captured.ID, result)
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := executeRootCommandWithOptions(context.Background(), t.TempDir(), []string{"run", "fork", sourceRunID, "--json"}, &stdout, &stderr, testRootCommandOptions(server))
	if code != 0 {
		t.Fatalf("code = %d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	assertForkRequest(t, captured, map[string]any{"source_run_id": sourceRunID})
	var decoded map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &decoded); err != nil {
		t.Fatalf("decode stdout json: %v\n%s", err, stdout.String())
	}
	if decoded["source_run_id"] != sourceRunID || decoded["fork_run_id"] != "33333333-3333-3333-3333-333333333333" || decoded["source_run_status"] != "running" || decoded["source_frozen"] != false || decoded["fork_point_kind"] != "event" || decoded["fork_revision"] != float64(1) {
		t.Fatalf("json run fork result = %#v", decoded)
	}
	if _, present := decoded["executed_event_count"]; present {
		t.Fatalf("JSON fork output retained removed count: %#v", decoded)
	}
	for _, wrapper := range []string{"run", "fork", "run"} {
		if _, ok := decoded[wrapper]; ok {
			t.Fatalf("json output contains CLI wrapper %q: %#v", wrapper, decoded)
		}
	}
}

func TestForkCommandRejectsInvalidInputBeforeRequest(t *testing.T) {
	setCLIAPITestToken(t, "test-token")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		writeJSONRPCResult(t, w, "unexpected", map[string]any{})
	}))
	defer server.Close()

	for _, tc := range []struct {
		name       string
		args       []string
		wantStderr string
	}{
		{name: "missing source", args: []string{"run", "fork"}, wantStderr: "requires <source-run-id>"},
		{name: "blank source", args: []string{"run", "fork", " "}, wantStderr: "source run id is required"},
		{name: "invalid source", args: []string{"run", "fork", "bad id!"}, wantStderr: "source run id must be a UUID"},
		{name: "opaque non uuid source", args: []string{"run", "fork", "run_opaque-1"}, wantStderr: "source run id must be a UUID"},
		{name: "retired bundle hash", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--bundle-hash", "sha256:abc"}, wantStderr: "unknown flag"},
		{name: "blank source directory", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--source", ""}, wantStderr: "--source must be a nonempty directory"},
		{name: "invalid at event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-event", "bad id!"}, wantStderr: "--at-event must be a UUID"},
		{name: "opaque non uuid at event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-event", "event_opaque-1"}, wantStderr: "--at-event must be a UUID"},
		{name: "blank at event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-event", ""}, wantStderr: "--at-event must be non-empty"},
		{name: "mixed start and event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-start", "--at-event", "22222222-2222-2222-2222-222222222222"}, wantStderr: "--at-start and --at-event are mutually exclusive"},
		{name: "mixed start and empty event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-start", "--at-event", ""}, wantStderr: "--at-start and --at-event are mutually exclusive"},
		{name: "mixed explicit false start and event", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--at-start=false", "--at-event", "22222222-2222-2222-2222-222222222222"}, wantStderr: "--at-start and --at-event are mutually exclusive"},
		{name: "blank idempotency", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--idempotency-key", ""}, wantStderr: "--idempotency-key must be non-empty"},
		{name: "legacy dry run flag", args: []string{"run", "fork", "run-1", "--dry-run"}, wantStderr: "unknown flag"},
		{name: "retired source freeze flag", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--confirm-source-freeze"}, wantStderr: "unknown flag"},
		{name: "removed source freeze flag", args: []string{"run", "fork", "11111111-1111-1111-1111-111111111111", "--allow-source-freeze"}, wantStderr: "unknown flag"},
		{name: "legacy materialize flag", args: []string{"run", "fork", "run-1", "--materialize-only"}, wantStderr: "unknown flag"},
		{name: "legacy activate flag", args: []string{"run", "fork", "run-1", "--activate"}, wantStderr: "unknown flag"},
		{name: "legacy contracts flag", args: []string{"run", "fork", "run-1", "--contracts", "."}, wantStderr: "unknown flag"},
		{name: "draft bundle flag", args: []string{"run", "fork", "run-1", "--bundle", validBundleHash("a")}, wantStderr: "unknown flag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls.Store(0)
			var stdout, stderr bytes.Buffer
			code := executeRootCommandWithOptions(context.Background(), t.TempDir(), tc.args, &stdout, &stderr, testRootCommandOptions(server))
			if code != CLIExitValidation {
				t.Fatalf("code = %d, want %d stdout=%s stderr=%s", code, CLIExitValidation, stdout.String(), stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("stderr = %q, want substring %q", stderr.String(), tc.wantStderr)
			}
			if calls.Load() != 0 {
				t.Fatalf("RPC calls = %d, want 0", calls.Load())
			}
		})
	}
}

func TestForkCommandFailClosedOnRPCAndMalformedResponses(t *testing.T) {
	sourceRunID := "11111111-1111-1111-1111-111111111111"
	bundleHash := validBundleHash("f")
	for _, tc := range []struct {
		name       string
		handler    http.HandlerFunc
		wantCode   int
		wantStderr string
	}{
		{
			name: "run not found",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				writeRunForkJSONRPCError(t, w, req.ID, "RUN_NOT_FOUND")
			},
			wantCode:   cliExitNotFound,
			wantStderr: "RUN_NOT_FOUND: Application error: RUN_NOT_FOUND",
		},
		{
			name: "event not found",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				writeRunForkJSONRPCError(t, w, req.ID, "EVENT_NOT_FOUND")
			},
			wantCode:   cliExitNotFound,
			wantStderr: "EVENT_NOT_FOUND: Application error: EVENT_NOT_FOUND",
		},
		{
			name: "idempotency conflict",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				writeRunForkJSONRPCError(t, w, req.ID, "IDEMPOTENCY_CONFLICT")
			},
			wantCode:   cliExitConflict,
			wantStderr: "IDEMPOTENCY_CONFLICT: Application error: IDEMPOTENCY_CONFLICT",
		},
		{
			name: "target bundle unavailable",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				writeRunForkJSONRPCError(t, w, req.ID, "BUNDLE_UNAVAILABLE")
			},
			wantCode:   CLIExitRuntime,
			wantStderr: "BUNDLE_UNAVAILABLE: Application error: BUNDLE_UNAVAILABLE",
		},
		{
			name: "malformed missing owner",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				result := validRunForkResult(sourceRunID, bundleHash)
				delete(result, "owner")
				writeJSONRPCResult(t, w, req.ID, result)
			},
			wantCode:   CLIExitRuntime,
			wantStderr: "malformed run.fork result: owner is required",
		},
		{
			name: "malformed missing source status",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				result := validRunForkResult(sourceRunID, bundleHash)
				delete(result, "source_run_status")
				writeJSONRPCResult(t, w, req.ID, result)
			},
			wantCode:   CLIExitRuntime,
			wantStderr: "malformed run.fork result: source_run_status is required",
		},
		{
			name: "malformed missing source frozen",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				result := validRunForkResult(sourceRunID, bundleHash)
				delete(result, "source_frozen")
				writeJSONRPCResult(t, w, req.ID, result)
			},
			wantCode:   CLIExitRuntime,
			wantStderr: "malformed run.fork result: source_frozen is required",
		},
		{
			name: "malformed contradictory source outcome",
			handler: func(w http.ResponseWriter, r *http.Request) {
				var req jsonRPCRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				result := validRunForkResult(sourceRunID, bundleHash)
				result["source_run_status"] = "running"
				result["source_frozen"] = true
				writeJSONRPCResult(t, w, req.ID, result)
			},
			wantCode:   CLIExitRuntime,
			wantStderr: "source_frozen=true contradicts source_run_status \"running\"",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setCLIAPITestToken(t, "test-token")
			server := httptest.NewServer(tc.handler)
			defer server.Close()

			var stdout, stderr bytes.Buffer
			code := executeRootCommandWithOptions(context.Background(), t.TempDir(), []string{"run", "fork", sourceRunID}, &stdout, &stderr, testRootCommandOptions(server))
			if code != tc.wantCode {
				t.Fatalf("code = %d, want %d stdout=%s stderr=%s", code, tc.wantCode, stdout.String(), stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("stderr = %q, want substring %q", stderr.String(), tc.wantStderr)
			}
		})
	}
}

func assertForkRequest(t *testing.T, req jsonRPCRequest, wantParams map[string]any) {
	t.Helper()
	if req.JSONRPC != "2.0" || req.Method != runForkMethod {
		t.Fatalf("request jsonrpc/method = %s/%s, want 2.0/%s", req.JSONRPC, req.Method, runForkMethod)
	}
	if !reflect.DeepEqual(req.Params, wantParams) {
		t.Fatalf("%s params = %#v, want %#v", runForkMethod, req.Params, wantParams)
	}
}

func validRunForkResult(sourceRunID, bundleHash string) map[string]any {
	return map[string]any{
		"owner":             "run.fork.selected_contracts.v1",
		"source_run_id":     sourceRunID,
		"source_run_status": "paused",
		"source_frozen":     false,
		"fork_run_id":       "33333333-3333-3333-3333-333333333333",
		"fork_point_kind":   "event",
		"fork_revision":     1,
		"fork_event_id":     "44444444-4444-4444-4444-444444444444",
		"fork_run_status":   "running",
		"bundle_hash":       bundleHash,
		"data_pins":         []any{},
	}
}

func TestRunForkResultRequiresExactPointArm(t *testing.T) {
	frozen := false
	base := runForkResult{
		Owner: "run.fork.selected_contracts.v1", SourceRunID: "55555555-5555-5555-5555-555555555555",
		SourceRunStatus: "running", SourceFrozen: &frozen,
		ForkRunID: "33333333-3333-3333-3333-333333333333", ForkPointKind: "event", ForkRevision: 1,
		ForkEventID: "44444444-4444-4444-4444-444444444444", ForkRunStatus: "running",
		BundleHash: validBundleHash("e"), DataPins: []durabledata.Pin{},
	}
	for _, tc := range []struct {
		name   string
		mutate func(*runForkResult)
		valid  bool
	}{
		{"event", func(*runForkResult) {}, true},
		{"missing_kind", func(r *runForkResult) { r.ForkPointKind = "" }, false},
		{"zero_revision", func(r *runForkResult) { r.ForkRevision = 0 }, false},
		{"deployment_with_event", func(r *runForkResult) { r.ForkPointKind = "deployment_revision" }, false},
		{"deployment", func(r *runForkResult) { r.ForkPointKind = "deployment_revision"; r.ForkEventID = "" }, true},
		{"start_with_event", func(r *runForkResult) { r.ForkPointKind = "run_start" }, false},
		{"start", func(r *runForkResult) { r.ForkPointKind = "run_start"; r.ForkEventID = "" }, true},
		{"now", func(r *runForkResult) { r.ForkPointKind = "state_revision"; r.ForkEventID = "" }, true},
		{"rows", func(r *runForkResult) { r.ForkPointKind = "state_revision"; r.ForkEventID = "" }, true},
		{"start_without_revision", func(r *runForkResult) { r.ForkPointKind = "run_start"; r.ForkEventID = ""; r.ForkRevision = 0 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := base
			tc.mutate(&result)
			err := validateRunForkResult(result)
			if (err == nil) != tc.valid {
				t.Fatalf("point validity=%t want=%t err=%v", err == nil, tc.valid, err)
			}
			if tc.valid {
				for _, withSource := range []bool{false, true} {
					var output bytes.Buffer
					writeRunForkHuman(&output, result, forkCommandOptions{sourceSet: withSource, publicationSet: tc.name == "rows"})
					const requester = "only if the agent that asked is still in the fork's files"
					want := ""
					switch {
					case tc.name == "start", tc.name == "now" && !withSource:
					case tc.name == "now":
						want = "Tasks for a person came along " + requester
					default:
						want = "Tasks for a person and approvals came along only if Swarm could tell that they were open at that point"
						if withSource {
							want += "; tasks also " + requester
						}
					}
					if want != "" {
						want += ". To see all cards of the original: swarm mailbox list --all --run-id " + result.SourceRunID + "\n"
					}
					if want == "" && strings.Contains(output.String(), "Tasks for a person") || want != "" && (strings.Count(output.String(), "Tasks for a person") != 1 || !strings.HasSuffix(output.String(), want)) {
						t.Fatalf("unexpected notice with source=%t: %s", withSource, output.String())
					}
				}
			}
			if tc.name == "deployment" || tc.name == "start" {
				encoded, err := json.Marshal(result)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]any
				if err := json.Unmarshal(encoded, &fields); err != nil {
					t.Fatal(err)
				}
				if _, exists := fields["fork_event_id"]; exists {
					t.Fatal("eventless fork emitted absent event identity")
				}
				var output bytes.Buffer
				writeRunForkHuman(&output, result, forkCommandOptions{})
				if strings.Contains(output.String(), "fork_event_id=") || !strings.Contains(output.String(), "fork_point="+result.ForkPointKind+"@1") {
					t.Fatalf("eventless fork output = %q", output.String())
				}
			}
		})
	}
}

func writeRunForkJSONRPCError(t *testing.T, w http.ResponseWriter, id string, code string) {
	t.Helper()
	w.Header().Set("content-type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error": map[string]any{
			"code":    -32010,
			"message": "Application error: " + code,
			"data": map[string]any{
				"code":           code,
				"details":        map[string]any{"source_run_id": "missing"},
				"retryable":      false,
				"correlation_id": "corr-run-fork",
			},
		},
	}); err != nil {
		t.Fatalf("encode response: %v", err)
	}
}
