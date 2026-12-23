package packmodel

import (
	"fmt"
	"strings"
	"testing"
)

const s1ManifestHeader = "version: 1.2.3\nplatform_version: '*'\n"

func TestS1SharedManifestRefusesAuthoredProviderIdentity(t *testing.T) {
	for _, name := range []string{"team-bot", "team_bot", "github", "microsoft_graph", "1-provider", strings.Repeat("a", 100), "provider.telegram", "Team", "Telegram Bot", " team-bot", "team-bot ", ".", "../team", "aux", "con", strings.Repeat("a", 101)} {
		t.Run(name, func(t *testing.T) {
			body := fmt.Sprintf("name: %q\n", name) + s1ManifestHeader
			_, err := ParseManifestAt([]byte(body), "provider/manifest.yaml", DirectoryProvider)
			if err == nil || !strings.Contains(err.Error(), "the directory is the name") || !strings.Contains(err.Error(), "provider/manifest.yaml:1:") {
				t.Fatalf("authored name %q admitted or lost location: %v", name, err)
			}
		})
	}
}

func TestS1SharedManifestClosedFieldsAndTypedPresence(t *testing.T) {
	for _, name := range []string{"receive_https_route", "receive_session_events"} {
		for _, value := range []string{"null", "''", "false", "{}", "[]", "retired"} {
			body := s1ManifestHeader + name + ": " + value + "\n"
			_, err := ParseManifestAt([]byte(body), "provider/manifest.yaml", DirectoryProvider)
			if err == nil || !strings.Contains(err.Error(), name+" is not a manifest capability") || !strings.Contains(err.Error(), "transport:") || !strings.Contains(err.Error(), "trigger.yaml") {
				t.Fatalf("retired transport capability lost BODY teaching: %v", err)
			}
		}
	}
	for _, kind := range []DirectoryKind{DirectoryFlow, DirectoryProvider} {
		base := s1ManifestHeader
		for _, field := range []string{"name", "type", "id", "implements", "manifest_hash", "provenance", "tests", "requires", "requires.secrets", "requires.managed_credentials", "unknown"} {
			for _, value := range []string{"null", "[]", "{}", "false", "retired"} {
				t.Run(fmt.Sprintf("%s/%s/%s", kind, field, value), func(t *testing.T) {
					_, err := ParseManifestAt([]byte(base+field+": "+value+"\n"), "manifest.yaml", kind)
					if err == nil || !strings.Contains(err.Error(), field) || !strings.Contains(err.Error(), "manifest.yaml:") {
						t.Fatalf("retired field gained authority: %v", err)
					}
				})
			}
		}
		for _, field := range []string{"version", "platform_version"} {
			for _, value := range []string{"null", "[]", "{}", "false", "''"} {
				t.Run(fmt.Sprintf("%s/%s/%s", kind, field, value), func(t *testing.T) {
					lines := strings.Split(base, "\n")
					for i, line := range lines {
						if strings.HasPrefix(line, field+":") {
							lines[i] = field + ": " + value
						}
					}
					_, err := ParseManifestAt([]byte(strings.Join(lines, "\n")), "manifest.yaml", kind)
					if err == nil || !strings.Contains(err.Error(), field) {
						t.Fatalf("wrong-kind manifest field admitted: %v", err)
					}
				})
			}
		}
	}
	if _, err := ParseManifestAt([]byte(s1ManifestHeader), "manifest.yaml", DirectoryKind(0)); err == nil {
		t.Fatal("caller omitted the admitted directory kind")
	}
}

func TestS1SharedManifestRequirementAliasEvidence(t *testing.T) {
	for _, field := range []string{"secrets", "managed_credentials"} {
		for _, declaration := range []string{
			"requires:\n  " + field + ": [token]\n",
			"<<: {requires: {" + field + ": [token]}}\n",
		} {
			t.Run(field+declaration, func(t *testing.T) {
				_, err := ParseManifestAt([]byte(s1ManifestHeader+declaration), "provider/manifest.yaml", DirectoryProvider)
				if err == nil || !strings.Contains(err.Error(), "requires."+field+" is not a manifest key") || !strings.Contains(err.Error(), "provider/manifest.yaml:") || !strings.Contains(err.Error(), "credentials are declared on the action, trigger or channel that uses them") {
					t.Fatalf("retired summary lost exact teaching: %v", err)
				}
			})
		}
	}
	body := "platform_version: &field {wrong: kind}\n# version uses the same wrongly typed value\nversion: *field\n"
	_, err := ParseManifestAt([]byte(body), "provider/manifest.yaml", DirectoryProvider)
	if err == nil || !strings.Contains(err.Error(), "provider/manifest.yaml:3:") || !strings.Contains(err.Error(), "resolved at provider/manifest.yaml:1:") {
		t.Fatalf("alias introduction/resolution lost: %v", err)
	}
}

func TestS1SharedManifestRefusesRetiredCapabilitiesAtIntroduction(t *testing.T) {
	for _, kind := range []DirectoryKind{DirectoryProvider, DirectoryFlow} {
		for _, cell := range []struct{ name, declaration, location string }{
			{"former valid", "capabilities:\n  can: {emit_events: [raw]}\n  cannot: [execute code]\n", ":3:1"},
			{"empty", "capabilities: {}\n", ":3:1"},
			{"null", "capabilities: null\n", ":3:1"},
			{"merged", "<<: {capabilities: {}}\n", ":3:5"},
		} {
			t.Run(kind.String()+"/"+cell.name, func(t *testing.T) {
				_, err := ParseManifestAt([]byte(s1ManifestHeader+cell.declaration), "provider/manifest.yaml", kind)
				want := "provider/manifest.yaml" + cell.location + ": capabilities is not a provider manifest key; remove it"
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("retired manifest key: want %q, got %v", want, err)
				}
			})
		}
	}
}
