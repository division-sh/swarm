package releasee2e

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestRootInputFeedLocalAndConnectedCLIExecuteBothStores(t *testing.T) {
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, selector := range []string{"--data", "--pin", "--fork-pin-rpc", "--fork-pin-cli"} {
			t.Run(backend+"/"+strings.TrimPrefix(selector, "--"), func(t *testing.T) {
				root := filepath.Join(base, backend, strings.TrimPrefix(selector, "--"))
				config, env := clockReleaseConfig(t, root, backend)
				source := filepath.Join(root, "contracts")
				copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/serveapp/testdata/verify-run-jobflow-registry"), source)
				writeReleaseFile(t, filepath.Join(root, "api-token"), goldenAPIToken+"\n")
				rawConfig, err := os.ReadFile(config)
				if err != nil {
					t.Fatal(err)
				}
				writeReleaseFile(t, config, string(rawConfig)+fmt.Sprintf("serve:\n  api_token_file: %q\nconnection:\n  api_token_file: %q\n", filepath.Join(root, "api-token"), filepath.Join(root, "api-token")))
				writeReleaseFile(t, filepath.Join(root, "rows.jsonl"), "{\"slug\":\"one\",\"name\":\"One\",\"eng_roles\":8}\n{\"slug\":\"two\",\"name\":\"Two\",\"eng_roles\":2}\n")
				assertGoldenProcessHasNoExternalExecutables(t, env)
				verify := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "verify", source, "--config", config, "--portable", "--json")
				assertFullLifecycleVerifySuccess(t, verify)
				localID := uuid.NewString()
				local := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary,
					"run", "start", source, "--config", config, "--data", "company.registered=rows.jsonl", "--run-id", localID)
				if local.err == nil || !strings.Contains(local.output, "No serve running") {
					t.Fatalf("input-only feed without serve must refuse: %v\n%s", local.err, local.output)
				}
				process := startReleaseServe(t, releaseProcessSpec{BinaryPath: binary, WorkingDir: root, Source: source,
					ConfigPath: config, Store: backend, TokenFile: "api-token", Token: goldenAPIToken, Env: env})
				ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
				defer cancel()
				if err := process.waitReady(ctx); err != nil {
					t.Fatalf("input-only feed serve: %v\n%s", err, process.output.String())
				}
				servedHash := goldenServedBundleHash(t, process.rpc, "live")
				var health struct {
					Bundle struct {
						BundleHash  string `json:"bundle_hash"`
						SourceLabel string `json:"source_label"`
					} `json:"bundle"`
				}
				if err := process.rpc.call(ctx, "health.check", map[string]any{}, &health); err != nil || health.Bundle.BundleHash != servedHash || health.Bundle.SourceLabel == "" {
					t.Fatalf("connected source identity: %+v error=%v", health, err)
				}
				id := waitForFullLifecycleStandingRun(t, process.rpc, servedHash, "").RunID
				if strings.HasPrefix(selector, "--fork-pin-") {
					assertForkPinRefusesBeforePause(t, ctx, process, binary, root, config, backend, env, servedHash, id, selector == "--fork-pin-cli")
					return
				}
				if selector == "--pin" {
					rows, err := os.ReadFile(filepath.Join(root, "rows.jsonl"))
					if err != nil {
						t.Fatal(err)
					}
					var imported struct {
						Outcome string `json:"outcome"`
					}
					if err := process.rpc.call(ctx, "data.import", map[string]any{
						"source_invocation_id": uuid.NewString(), "bundle_hash": goldenServedBundleHash(t, process.rpc, "live"),
						"declaration":   map[string]any{"flow_path": ".", "event": "company.registered"},
						"expected_head": map[string]any{"state": "absent"}, "input": map[string]any{"format": "jsonl", "content_base64": base64.StdEncoding.EncodeToString(rows)},
					}, &imported); err != nil || imported.Outcome != "accepted" {
						t.Fatalf("pin source import: %+v error=%v", imported, err)
					}
				}
				value := "company.registered=rows.jsonl"
				if selector == "--pin" {
					value = "company.registered@head"
				}
				mismatchHash := "bundle-v2:sha256:" + strings.Repeat("f", 64)
				if mismatchHash == servedHash {
					t.Fatal("mismatch fixture accidentally selected the served identity")
				}
				refusedKey := uuid.NewString()
				refused := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary,
					"run", "start", "--connect", process.apiBase, "--expect-bundle", mismatchHash,
					selector, value, "--run-id", id, "--idempotency-key", refusedKey, "--no-follow")
				if refused.err == nil || !strings.Contains(refused.output, "nothing was sent: the serve at "+process.apiBase+" holds bundle "+servedHash) || !strings.Contains(refused.output, mismatchHash) || strings.Contains(refused.output, "run started:") {
					t.Fatalf("connected identity mismatch did not refuse before publication: %v\n%s", refused.err, refused.output)
				}
				var absent map[string]any
				if err := process.rpc.call(ctx, "data.show", map[string]any{
					"view": "operation", "detail": "request_binding",
					"operation_ref": map[string]any{"kind": "rows_publication", "idempotency_key": refusedKey},
				}, &absent); err == nil || !strings.Contains(err.Error(), "DATA_OPERATION_NOT_FOUND") {
					t.Fatalf("identity refusal created a publication operation: result=%+v error=%v", absent, err)
				}
				expected := source
				if selector == "--pin" {
					expected = servedHash
				}
				connected := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary,
					"run", "start", "--connect", process.apiBase, "--expect-bundle", expected, selector, value, "--run-id", id, "--idempotency-key", uuid.NewString(), "--no-follow")
				if connected.err != nil {
					t.Fatalf("connected input-only feed %s: %v\n%s", selector, connected.err, connected.output)
				}
				if !strings.Contains(connected.output, "bundle_hash="+servedHash+" source="+health.Bundle.SourceLabel+"\n") {
					t.Fatalf("connected receipt omitted the selected bundle: %s", connected.output)
				}
				waitForGoldenTerminalRun(t, process, goldenStoreSelection{name: backend}, id, goldenStartupTimeout)
				assertRootInputFeedBinaryRows(t, process, id, binary, root, config, env)
				if err := process.stopAndWait(goldenShutdownGrace); err != nil {
					t.Fatalf("input-only feed shutdown: %v\n%s", err, process.output.String())
				}
			})
		}
	}
}

func assertForkPinRefusesBeforePause(t *testing.T, ctx context.Context, process *releaseServeProcess, binary, root, config, backend string, env []string, hash, runID string, cli bool) {
	t.Helper()
	declaration := map[string]any{"flow_path": ".", "event": "company.registered"}
	importVersion := func(slug string, head receiptRestartHead) receiptRestartSourceResult {
		t.Helper()
		params := receiptRestartSourceParams(hash, uuid.NewString(), head, fmt.Sprintf("{\"slug\":%q,\"name\":\"Fixture\",\"eng_roles\":8}\n", slug))
		params["declaration"] = declaration
		var result receiptRestartSourceResult
		if err := process.rpc.call(ctx, "data.import", params, &result); err != nil || result.Outcome != "accepted" || result.Candidate.VersionID == "" {
			t.Fatalf("import fork pin fixture: %+v, %v", result, err)
		}
		return result
	}
	before, err := listFullLifecycleRuns(ctx, process.rpc, hash)
	if err != nil {
		t.Fatal(err)
	}
	beforeEvents, err := listGoldenEvents(ctx, process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	wantStatus := "Run " + runID + " was not paused by this command."
	if cli {
		first := importVersion("retired", receiptRestartHead{State: "absent"})
		last := importVersion("current", first.Head.After)
		var prune receiptRestartPruneResult
		if err := process.rpc.call(ctx, "data.prune", map[string]any{"prune_invocation_id": uuid.NewString(),
			"declaration": declaration, "version_id": first.Candidate.VersionID, "expected_head": last.Head.After}, &prune); err != nil || prune.Outcome != "pruned" {
			t.Fatalf("prune fixture version: %+v, %v", prune, err)
		}
		result := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "run", "fork", runID, "--api-server", process.apiBase,
			"--api-token-file", "api-token", "--pin", "company.registered@"+first.Candidate.VersionID)
		if result.err == nil || !strings.Contains(result.output, "DATA_PAYLOAD_PRUNED") || !strings.HasSuffix(result.output, wantStatus+"\n") {
			t.Fatalf("expected the server's pruned pin refusal: %v\n%s", result.err, result.output)
		}
	} else {
		unknownVersion := "resource-version-v1:sha256:" + strings.Repeat("1", 64)
		for _, tc := range []struct {
			ref     map[string]any
			code    string
			rpcCode float64
		}{
			{map[string]any{"flow_path": ".", "event": "probe.unbound"}, "DATA_PIN_CONFLICT", -32028},
			{declaration, "DATA_VERSION_NOT_FOUND", -32030},
		} {
			var result map[string]any
			err := process.rpc.call(ctx, "run.fork", map[string]any{"source_run_id": runID,
				"data_pin_overrides": []any{map[string]any{"declaration": tc.ref, "version_id": unknownVersion}}}, &result)
			var refusal *releaseRPCRejection
			wantRemediation := "Application error: " + tc.code + "\n" + wantStatus
			if !errors.As(err, &refusal) || refusal.code != tc.rpcCode || refusal.appCode != tc.code ||
				refusal.retryable || refusal.remediation != wantRemediation {
				t.Fatalf("expected %s: %v", tc.code, err)
			}
		}
	}
	after, err := listFullLifecycleRuns(ctx, process.rpc, hash)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("pin refusal changed run lifecycle or created a child: before=%+v after=%+v err=%v", before, after, err)
	}
	afterEvents, err := listGoldenEvents(ctx, process.rpc, runID)
	if err != nil || !reflect.DeepEqual(beforeEvents, afterEvents) {
		t.Fatalf("pin refusal changed the source event history: %v", err)
	}
	input := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "run", "start", "--connect", process.apiBase,
		"--expect-bundle", hash, "--data", "company.registered=rows.jsonl", "--run-id", runID, "--idempotency-key", uuid.NewString(), "--no-follow")
	if input.err != nil {
		t.Fatalf("publish rows after fork refusal: %v\n%s", input.err, input.output)
	}
	waitForGoldenTerminalRun(t, process, goldenStoreSelection{name: backend}, runID, goldenStartupTimeout)
	assertRootInputFeedBinaryRows(t, process, runID, binary, root, config, env)
}

func assertRootInputFeedBinaryRows(t *testing.T, process *releaseServeProcess, runID, binary, root, config string, env []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
	defer cancel()
	rows, err := listGoldenEvents(ctx, process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, row := range rows {
		if row.EventName != "company.registered" {
			continue
		}
		slug, ok := row.Payload["slug"].(string)
		if !ok || (slug != "one" && slug != "two") || seen[slug] || row.Source != "deployment-feed" || row.ProducerType != "external" || len(row.DeadLetters) != 0 || len(row.Deliveries) != 1 {
			t.Fatalf("binary input-only feed changed business rows or declaration producer: %+v", row)
		}
		seen[slug] = true
		delivery := row.Deliveries[0]
		if delivery.Target.FlowID != "registry" || delivery.Target.FlowInstance == "" || delivery.Target.EntityID == "" || delivery.Status != "delivered" || !delivery.Terminal {
			t.Fatalf("binary input-only feed lost execution/settlement: %+v", delivery)
		}
		assertFullEventPayloadReadback(t, process, row, binary, root, config, "api-token", env)
	}
	if len(seen) != 2 {
		t.Fatalf("binary feed published %d exact rows, want 2", len(seen))
	}
}
