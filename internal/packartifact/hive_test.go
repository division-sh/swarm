package packartifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

type hiveTestTransport func(*http.Request) (*http.Response, error)

func (transport hiveTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func gitAdvertisement(commit string) string {
	packet := func(payload string) string { return fmt.Sprintf("%04x%s", len(payload)+4, payload) }
	return "001e# service=git-upload-pack\n0000" +
		packet(commit+" HEAD\x00symref=HEAD:refs/heads/main\n") +
		packet(commit+" refs/heads/main\n") + "0000"
}

const (
	testHiveCommit = "0123456789abcdef0123456789abcdef01234567"
	testHiveIndex  = `future_index_key: {may: change}
entries:
- {name: future, type: future-kind, future_entry_key: true}
- name: demo
  type: flow
  path: flows/demo
  version: 1.0.0
  description: Test flow
  future_row_key: {may: change}
  files: [manifest.yaml, schema.yaml, child/manifest.yaml, child/schema.yaml]
`
)

func TestHiveIndexRequiresUniqueNamesAndCategoryFolders(t *testing.T) {
	selectDemo := func(raw string) (HiveEntry, error) {
		entries, err := readHiveIndex([]byte(raw))
		if err != nil {
			return HiveEntry{}, err
		}
		return (HiveCatalog{entries: entries}).entry("demo")
	}
	entry, err := selectDemo(testHiveIndex)
	if err != nil || entry.Description != "Test flow" {
		t.Fatalf("normal entry lost its description: %+v, %v", entry, err)
	}
	for _, folder := range []string{"demo", "stores/east/demo", "built-in/demo"} {
		altered := strings.Replace(testHiveIndex, "path: flows/demo", "path: "+folder, 1)
		if _, err := selectDemo(altered); err == nil {
			t.Fatalf("invalid entry folder %q was accepted", folder)
		}
	}
	duplicate := testHiveIndex + "- {name: demo, type: provider, path: messaging/demo}\n"
	if _, err := selectDemo(duplicate); err == nil || !strings.Contains(err.Error(), "listed more than once") {
		t.Fatalf("duplicate name in a different category: %v", err)
	}
}

func TestHiveBrowseRequiresCompleteFactsButImportIgnoresThem(t *testing.T) {
	index := strings.Replace(testHiveIndex, "- {name: future, type: future-kind, future_entry_key: true}\n", "", 1)
	const complete = `  platform_versions: ['*']
  events: []
  tools: []
  secrets: []
  providers: []
`
	for _, test := range []struct {
		name, raw string
		complete  bool
	}{
		{"legacy", index, false},
		{"complete", index + complete, true},
		{"malformed", index + strings.Replace(complete, "tools: []", "tools: wrong", 1), false},
		{"null", index + strings.Replace(complete, "events: []", "events: null", 1), false},
		{"broken later row", index + complete + "- {name: other}\n", false},
		{"unknown type after valid row", index + complete + "- {name: other, type: flwo}\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			entries, err := readHiveIndex([]byte(test.raw))
			if err != nil {
				t.Fatal(err)
			}
			catalog := HiveCatalog{entries: entries}
			if _, err := catalog.entry("demo"); err != nil {
				t.Fatalf("generated fields changed import: %v", err)
			}
			browse, err := catalog.BrowseEntries()
			if test.complete {
				if err != nil || len(browse) != 1 || browse[0].Name != "demo" || browse[0].Category() != "flows" {
					t.Fatalf("complete browse = %+v, %v", browse, err)
				}
			} else if err == nil || browse != nil {
				t.Fatalf("incomplete browse exposed entries: %+v, %v", browse, err)
			}
		})
	}
}

func TestHivePackageReadsOnlyListedMembersAtPublishedCommit(t *testing.T) {
	prefix := hiveRaw + testHiveCommit + "/"
	manifest := "version: 1.0.0\nplatform_version: '*'\n"
	for _, row := range []struct {
		name        string
		change      func(map[string]string)
		wantFailure string
		wantReads   []string
	}{
		{name: "all_members", wantReads: []string{hiveRefs, prefix + "index.yaml", prefix + "flows/demo/manifest.yaml", prefix + "flows/demo/schema.yaml", prefix + "flows/demo/child/manifest.yaml", prefix + "flows/demo/child/schema.yaml"}},
		{name: "unsafe_file", change: func(files map[string]string) {
			files[prefix+"index.yaml"] = strings.Replace(testHiveIndex, "child/schema.yaml", "../schema.yaml", 1)
		}, wantFailure: "invalid or repeated file path", wantReads: []string{hiveRefs, prefix + "index.yaml"}},
		{name: "missing_file", change: func(files map[string]string) {
			delete(files, prefix+"flows/demo/child/schema.yaml")
		}, wantFailure: "published file or branch not found", wantReads: []string{hiveRefs, prefix + "index.yaml", prefix + "flows/demo/manifest.yaml", prefix + "flows/demo/schema.yaml", prefix + "flows/demo/child/manifest.yaml", prefix + "flows/demo/child/schema.yaml"}},
		{name: "nested_incompatible", change: func(files map[string]string) {
			files[prefix+"flows/demo/child/manifest.yaml"] = "version: 1.0.0\nplatform_version: '>=99.0.0'\n"
		}, wantFailure: "child/manifest.yaml is incompatible", wantReads: []string{hiveRefs, prefix + "index.yaml", prefix + "flows/demo/manifest.yaml", prefix + "flows/demo/schema.yaml", prefix + "flows/demo/child/manifest.yaml", prefix + "flows/demo/child/schema.yaml"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			files := map[string]string{
				hiveRefs: gitAdvertisement(testHiveCommit), prefix + "index.yaml": testHiveIndex,
				prefix + "flows/demo/manifest.yaml":       manifest,
				prefix + "flows/demo/schema.yaml":         "stages: []\n",
				prefix + "flows/demo/child/manifest.yaml": manifest,
				prefix + "flows/demo/child/schema.yaml":   "stages: []\n",
			}
			if row.change != nil {
				row.change(files)
			}
			var reads []string
			original := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = original })
			http.DefaultTransport = hiveTestTransport(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet || req.Header.Get("Authorization") != "" {
					t.Fatalf("unexpected request %s %s", req.Method, req.URL)
				}
				address := req.URL.String()
				reads = append(reads, address)
				raw, found := files[address]
				code := http.StatusOK
				if !found {
					code = http.StatusNotFound
				}
				return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(raw))}, nil
			})
			var pkg Package
			var err error
			if row.name == "all_members" {
				catalog, acquireErr := ReadHiveCatalog(t.Context())
				if acquireErr != nil {
					t.Fatal(acquireErr)
				}
				entries, listErr := catalog.Entries()
				if listErr != nil || len(entries) != 1 || entries[0].Name != "demo" || entries[0].Description != "Test flow" || len(reads) != 2 {
					t.Fatalf("catalog view = %+v, %v; reads=%v", entries, listErr, reads)
				}
				entries[0].Path, entries[0].Files[0] = "elsewhere/demo", "changed.yaml"
				pkg, err = catalog.FetchPackage(t.Context(), "demo", testPlatformVersion)
			} else {
				pkg, err = FetchHivePackage(t.Context(), "demo", testPlatformVersion)
			}
			if row.wantFailure != "" {
				if err == nil || !strings.Contains(err.Error(), row.wantFailure) || pkg.source != nil {
					t.Fatalf("returned package %v with error %v, want %q", pkg.Name(), err, row.wantFailure)
				}
			} else if err != nil || len(pkg.members()) != 4 || string(pkg.members()["child/schema.yaml"]) != "stages: []\n" {
				t.Fatalf("unexpected package capture: %q, %v", pkg.Name(), err)
			}
			if !reflect.DeepEqual(reads, row.wantReads) {
				t.Fatalf("reads = %v, want %v", reads, row.wantReads)
			}
		})
	}
}

func TestHiveHeadAndFetchRefuseInexactEvidence(t *testing.T) {
	for _, raw := range []string{
		"not Git", strings.TrimSuffix(gitAdvertisement(testHiveCommit), "0000"),
		strings.ReplaceAll(gitAdvertisement(testHiveCommit), "refs/heads/main", "refs/heads/test"),
	} {
		if got, err := hivePublishedCommit([]byte(raw)); err == nil || got != "" {
			t.Fatalf("invalid advertisement selected %q: %v", got, err)
		}
	}
	entries, err := readHiveIndex([]byte(testHiveIndex))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (HiveCatalog{entries: entries}).entry("future"); err == nil || !strings.Contains(err.Error(), "unsupported type") {
		t.Fatalf("unknown type selected: %v", err)
	}
	client := &http.Client{Transport: hiveTestTransport(func(req *http.Request) (*http.Response, error) {
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader("untrusted response"))}, nil
	})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, row := range []struct {
		ctx   context.Context
		cause string
	}{{t.Context(), "rate limit"}, {ctx, "request canceled or timed out"}} {
		_, err := readHiveObject(row.ctx, client, hiveRefs, HiveAddress, 1024)
		var failure *HiveFetchError
		if !errors.As(err, &failure) || failure.cause != row.cause || strings.Contains(err.Error(), "untrusted response") {
			t.Fatalf("failure = %v, want safe %s", err, row.cause)
		}
	}
}
