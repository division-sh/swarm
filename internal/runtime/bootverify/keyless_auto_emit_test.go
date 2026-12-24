package bootverify

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func TestAutoEmitOnCreateNeedsAKeyHereOrAbove(t *testing.T) {
	const (
		manifest = "version: 1.0.0\nplatform_version: \">=0.7.0 <0.8.0\"\n"
		auto     = "stages:\n  idle: {}\n  done: {}\nauto_emit_on_create:\n  event: begin\n"
		handler  = "starter:\n  begin:\n    advances_to: done\n"
		refusal  = "auto_emit_on_create needs a flow with a key (`instance:`), here or in a flow above."
		timer    = " To send `begin` when the server starts, give the first stage `timers: [{after: 5s, emit: begin}]`."
	)
	keyedParent := map[string]string{
		"schema.yaml":       "stages:\n  idle: {}\ninputs:\n  - thing.made\noutputs:\n  - thing.wanted\nconnect:\n  - event: thing.wanted\n    from: .\n    to: thing\n    resolution: create\n",
		"events.yaml":       "thing.made:\n  thing_id: text\nthing.wanted:\n  thing_id: text\n",
		"nodes.yaml":        "maker:\n  thing.made:\n    emit:\n      event: thing.wanted\n      fields:\n        thing_id: payload.thing_id\n",
		"thing/schema.yaml": "instance: thing_id\nstages:\n  idle: {}\n  open: {}\ninputs:\n  - thing.wanted\n",
		"thing/state.yaml":  "thing_id: text\n",
		"thing/nodes.yaml":  "opener:\n  thing.wanted:\n    advances_to: open\n",
	}
	for _, tc := range []struct {
		name, flow, want string
		files            map[string]string
	}{
		{name: "main flow", flow: ".", want: "schema.yaml:5: " + refusal + timer},
		{name: "main flow beside a sub-flow", flow: ".", want: "schema.yaml:5: " + refusal, files: map[string]string{"child/schema.yaml": "stages:\n  idle: {}\n"}},
		{name: "main flow beside a sub-flow without a schema", flow: ".", want: "schema.yaml:5: " + refusal, files: map[string]string{"child/state.yaml": "note: text\n"}},
		{name: "sub-flow", flow: "child", want: "child/schema.yaml:5: " + refusal, files: map[string]string{"schema.yaml": "stages:\n  idle: {}\n"}},
		{name: "sub-flow under a key", flow: "thing/child", files: keyedParent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{"manifest.yaml": manifest}
			for name, body := range tc.files {
				files[name] = body
				files[filepath.Join(filepath.Dir(name), "manifest.yaml")] = manifest
			}
			files[filepath.Join(tc.flow, "manifest.yaml")] = manifest
			files[filepath.Join(tc.flow, "schema.yaml")] = auto
			files[filepath.Join(tc.flow, "events.yaml")] = "begin:\n"
			files[filepath.Join(tc.flow, "nodes.yaml")] = handler
			root := t.TempDir()
			for name, body := range files {
				path := filepath.Join(root, name)
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			repo := repoRootForBootverifyTest(t)
			bundle := loadFixtureBundleAt(t, repo, root, runtimecontracts.DefaultPlatformSpecFile(repo))
			var got []string
			for _, finding := range Run(context.Background(), semanticview.Wrap(bundle), Options{}).Findings {
				if strings.Contains(finding.Message, "auto_emit_on_create") {
					got = append(got, finding.Message)
				}
			}
			if strings.Join(got, "|") != tc.want {
				t.Fatalf("findings = %q, want %q", got, tc.want)
			}
		})
	}
}
