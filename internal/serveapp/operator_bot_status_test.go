//go:build linux || darwin

package serveapp

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/runtime/publicingress"
	"github.com/division-sh/swarm/internal/servedparity"
)

func TestOperatorBotStatusBothStores(t *testing.T) {
	const account = "420079"
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			denyProviderJourneyExternalNetwork(t)
			h := newChannelOnboardingE2EHarness(t, backend, true)
			var readbacks atomic.Int64
			var withdrawn atomic.Bool
			telegram := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/getWebhookInfo") {
					defer readbacks.Add(1)
					if withdrawn.Load() {
						_, _ = w.Write([]byte(`{"ok":true,"result":{"url":""}}`))
						return
					}
				}
				h.provider.ServeHTTP(w, r)
			}))
			t.Cleanup(telegram.Close)
			h.opts.SourceRoot = writeStandingTelegramServeFixture(t, telegram.URL)
			writeChannelOnboardingLiveToolCredentials(t, h.credentialPath)
			op := registerChannelFixtureAccount(t, h.opts.ConfigPath, "bot-token", account, h.provider)
			read := func() channelonboarding.AccountStatus {
				var status channelonboarding.AccountStatus
				requireServedJSONRPCResult(t, h.rpcEndpoint(), "channel.list", map[string]any{
					"scope": "deployment", "provider": op.Provider, "account": op.DeploymentAccount(),
				}, &status)
				return status
			}
			check := func(phase, state, health, reason string, startup bool) {
				t.Helper()
				want := "telegram " + account + " \u00b7 " + state + " \u00b7 held by . \u00b7 " + health
				if reason != "" {
					want += ": " + reason
				}
				for _, args := range [][]string{{"channel", "list"}, {"channel", "status", "telegram", account}} {
					var out, stderr bytes.Buffer
					command := append([]string{"--config", h.opts.ConfigPath}, args...)
					command = append(command, "--api-server", h.endpoint)
					code := cliapp.Execute(t.Context(), command, &out, &stderr, nil, nil, OpenChannelRegistration)
					if code != 0 || !strings.Contains(out.String(), want+"\n") {
						t.Errorf("%s %v exit=%d, want %q; stdout=%s stderr=%s", phase, args, code, want, out.String(), stderr.String())
					}
				}
				if got := read(); got.Provider != op.Provider || got.Account != account || got.State != state ||
					got.Health != health || got.Reason != reason || len(got.Holders) != 1 || got.Holders[0].Flow != "." {
					t.Errorf("%s channel.list state=%s health=%s reason=%s holders=%d", phase, got.State, got.Health, got.Reason, len(got.Holders))
				}
				if startup {
					want := "Telegram " + account + " (.): connected"
					if !strings.Contains(h.process.outputString(), want+"\n") {
						t.Errorf("%s missing startup line %q", phase, want)
					}
				}
			}
			awaitReadback := func(after int64) {
				t.Helper()
				for deadline := time.Now().Add(publicingress.RenewalInterval + servedProofPollDeadline); readbacks.Load() <= after; time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("provider registration was not read back")
					}
				}
			}

			h.start(t)
			defer h.stop(t)
			check("start", "live", "connected", "", true)
			sendStandingTelegramUpdatePublication(t, h.provider, 331401, 2001)
			waitUncertainCopyDelivery(t, h, 0, "Swarm heard: hello 331401")
			check("after customer reply", "live", "connected", "", false)
			h.stop(t)
			listener := reserveChannelOnboardingListener(t)
			h.opts.PublicWebhookListen, h.opts.PublicWebhookListener = listener.Addr().String(), listener
			redirectExternalHosts(t, map[string]string{
				"hooks.channel-onboarding.test": "http://" + h.opts.PublicWebhookListen, "api.telegram.org": telegram.URL,
			})
			h.start(t)
			check("restart", "live", "connected", "", true)
			awaitReadback(readbacks.Load())
			check("renewal", "live", "connected", "", false)

			before := readbacks.Load()
			withdrawn.Store(true)
			awaitReadback(before)
			for deadline := time.Now().Add(servedProofPollDeadline); read().Health != "disconnected"; time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("missing webhook still appears connected after provider readback")
				}
			}
			check("withdrawn", "refused", "disconnected", "registration_not_current", false)
		})
	}
}
