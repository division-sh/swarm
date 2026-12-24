package managedcredentials

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	managedcredentialmodel "github.com/division-sh/swarm/internal/runtime/managedcredentials/model"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

func renewalLogins(t *testing.T, tokenURL string) map[string]Record {
	privateKey, _ := testGitHubAppPrivateKey(t)
	expired := time.Now().Add(-time.Minute)
	return map[string]Record{
		"microsoft_graph": {Key: "login", GrantType: GrantClientCredentials, TokenURL: tokenURL, ClientID: "client", ClientSecret: "client-secret",
			AccessToken: "old-token", ExpiresAt: expired, Status: StatusConnected},
		"notion": {Key: "login", GrantType: GrantAuthorizationCode, TokenURL: tokenURL, ClientID: "client", ClientSecret: "client-secret",
			TokenRequest: managedcredentialmodel.TokenRequestProfile{ClientAuth: managedcredentialmodel.TokenClientAuthBasic, Body: managedcredentialmodel.TokenBodyJSON},
			AccessToken:  "old-token", RefreshToken: "refresh-1", ExpiresAt: expired, Status: StatusConnected},
		"github": {Key: "login", GrantType: GrantGitHubAppInstallation, APIBaseURL: tokenURL, ClientID: "client", InstallationID: "1001", PrivateKey: privateKey,
			AccessToken: "old-token", ExpiresAt: expired, Status: StatusConnected},
	}
}

func renewalRequest(login Record) AccessTokenRequest {
	return AccessTokenRequest{Key: login.Key, TokenRequest: login.TokenRequest, InstallationID: login.InstallationID}
}

func answerRenewal(w http.ResponseWriter) { answerToken(w, "new-token", time.Hour) }

func answerToken(w io.Writer, token string, valid time.Duration) {
	_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "token": token, "refresh_token": "refresh-2",
		"expires_in": int(valid.Seconds()), "expires_at": time.Now().Add(valid).UTC().Format(time.RFC3339)})
}

func TestInterruptedRenewalIsTriedAgain(t *testing.T) {
	answer := func(status int, header, value, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			if header != "" {
				w.Header().Set(header, value)
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	reasons := map[string]http.HandlerFunc{
		"dropped connection": func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"time limit":         func(_ http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() },
		"server stops":       nil,
		"500 without JSON":   answer(500, "", "", "<html>broken</html>"),
		"400 other error":    answer(400, "", "", `{"error":"invalid_request"}`),
		"403 limit in text":  answer(403, "", "", `{"message":"You have exceeded a secondary rate limit"}`),
		"503":                answer(503, "", "", `{"error":"unavailable"}`),
		"429":                answer(429, "", "", `{"error":"slow_down"}`),
		"403 rate limit":     answer(403, "X-RateLimit-Remaining", "0", `{"message":"API rate limit exceeded"}`),
		"200 without JSON":   answer(200, "", "", "<html>log in to the network</html>"),
	}
	for reason, fail := range reasons {
		for name := range renewalLogins(t, "") {
			t.Run(reason+"/"+name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(managedCredentialTestContext())
				defer cancel()
				var calls atomic.Int64
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case calls.Add(1) > 1:
						answerRenewal(w)
					case fail == nil:
						_, _ = io.Copy(io.Discard, r.Body)
						cancel()
						<-r.Context().Done()
					default:
						fail(w, r)
					}
				}))
				defer server.Close()
				login := renewalLogins(t, server.URL)[name]
				store, err := NewFileStore(filepath.Join(t.TempDir(), "logins.json"))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.Put(t.Context(), login); err != nil {
					t.Fatal(err)
				}
				client := &http.Client{}
				if reason == "time limit" {
					client.Timeout = 100 * time.Millisecond
				}
				source := TokenSource{Store: store, HTTPClient: client}
				request := renewalRequest(login)

				firstToken, _, err := source.AccessToken(ctx, request)
				if firstToken != "" || !errors.Is(err, ErrRenewalInterrupted) {
					t.Fatalf("first call = %q, %v", firstToken, err)
				}
				wantClass := runtimefailures.ClassDependencyUnavailable
				if reason == "400 other error" {
					wantClass = runtimefailures.ClassConnectorFailure
				}
				if failure, ok := runtimefailures.As(InterruptedRenewalFailure(err, "test", "test", "tool")); !ok || failure.Failure.Class != wantClass {
					t.Fatalf("failure of the first call = %v, want %s", failure, wantClass)
				}
				if stored, _, err := store.Get(t.Context(), "login"); err != nil || stored.Status != StatusConnected || stored.Failure == "" {
					t.Fatalf("login after the failure: status=%s reason=%q err=%v", stored.Status, stored.Failure, err)
				}
				token, stored, err := source.AccessToken(managedCredentialTestContext(), request)
				if err != nil || token != "new-token" || stored.Failure != "" || calls.Load() != 2 {
					t.Fatalf("next call = %q, %v, reason=%q, renewals=%d", token, err, stored.Failure, calls.Load())
				}
				if name == "notion" && stored.RefreshToken != "refresh-2" {
					t.Fatalf("refresh token = %q", stored.RefreshToken)
				}
			})
		}
	}
}

func TestInterruptedRenewalUsesTokenThatIsStillValid(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	defer server.Close()
	login := renewalLogins(t, server.URL)["notion"]
	login.ExpiresAt = time.Now().Add(30 * time.Second)
	source := TokenSource{Store: NewMemoryStore(login)}
	if token, _, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login)); err != nil || token != "old-token" {
		t.Fatalf("AccessToken = %q, %v", token, err)
	}
}

func TestRefusedRenewalIsNotTriedAgain(t *testing.T) {
	for name, refusal := range map[string]struct {
		status int
		body   string
	}{
		"microsoft_graph": {http.StatusUnauthorized, `{"error":"invalid_client"}`},
		"notion":          {http.StatusBadRequest, `{"error":"invalid_grant"}`},
		"github":          {http.StatusNotFound, `{"message":"Not Found"}`},
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(refusal.status)
				_, _ = io.WriteString(w, refusal.body)
			}))
			defer server.Close()
			login := renewalLogins(t, server.URL)[name]
			store := NewMemoryStore(login)
			source := TokenSource{Store: store}
			for range 2 {
				_, _, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login))
				if err == nil || errors.Is(err, ErrRenewalInterrupted) {
					t.Fatalf("AccessToken error = %v, want a refusal", err)
				}
			}
			if stored, _, _ := store.Get(t.Context(), "login"); stored.Status != StatusRefreshFailed || calls.Load() != 1 {
				t.Fatalf("status=%s renewals=%d, want refresh_failed after one", stored.Status, calls.Load())
			}
		})
	}
}

// Two calls in one process, before use and after a 401, each through its own store.
func TestCallsAtTheSameMomentRenewOnce(t *testing.T) {
	for _, after401 := range []bool{false, true} {
		t.Run(fmt.Sprintf("after401=%t", after401), func(t *testing.T) {
			var calls atomic.Int64
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				<-release
				// So short that the login is due again at once.
				answerToken(w, "new-token", 30*time.Second)
			}))
			defer server.Close()
			path := filepath.Join(t.TempDir(), "logins.json")
			login := renewalLogins(t, server.URL)["notion"]
			results := make(chan string, 2)
			for index := range 2 {
				store, err := NewFileStore(path)
				if err != nil {
					t.Fatal(err)
				}
				if index == 0 {
					if err := store.Put(t.Context(), login); err != nil {
						t.Fatal(err)
					}
				}
				source := TokenSource{Store: store}
				go func() {
					var token string
					var err error
					if after401 {
						token, _, err = source.Refresh(managedCredentialTestContext(), renewalRequest(login), "old-token")
					} else {
						token, _, err = source.AccessToken(managedCredentialTestContext(), renewalRequest(login))
					}
					results <- fmt.Sprintf("%s %v", token, err)
				}()
			}
			time.Sleep(200 * time.Millisecond)
			close(release)
			for range 2 {
				if got := <-results; got != "new-token <nil>" {
					t.Fatalf("call = %s", got)
				}
			}
			if calls.Load() != 1 {
				t.Fatalf("renewals = %d, want one", calls.Load())
			}
		})
	}
}

// The operator's command waits for the renewal, and its result stays.
func TestOperatorCommandDuringARenewalWins(t *testing.T) {
	for name, command := range map[string]func(*TokenSource, string) error{
		"disconnect": func(source *TokenSource, _ string) error { return source.Store.Delete(context.Background(), "login") },
		"connect": func(source *TokenSource, tokenURL string) error {
			_, err := source.ConnectClientCredentials(managedCredentialTestContext(), ClientCredentialsRequest{Key: "login", TokenURL: tokenURL, ClientID: "other", ClientSecret: "other-secret"})
			return err
		},
		"connect and callback": func(source *TokenSource, tokenURL string) error {
			begun, err := source.BeginAuthCode(managedCredentialTestContext(), BeginAuthCodeRequest{Key: "login", AuthURL: tokenURL, TokenURL: tokenURL, ClientID: "other", RedirectURL: "http://127.0.0.1/callback"})
			if err != nil {
				return err
			}
			_, err = source.CompleteAuthCode(managedCredentialTestContext(), CompleteAuthCodeRequest{Key: "login", State: begun.State, Code: "code"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			arrived, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) > 1 {
					answerToken(w, "operator-token", time.Hour)
					return
				}
				close(arrived)
				<-release
				answerRenewal(w)
			}))
			defer server.Close()
			store, err := NewFileStore(filepath.Join(t.TempDir(), "logins.json"))
			if err != nil {
				t.Fatal(err)
			}
			login := renewalLogins(t, server.URL)["notion"]
			if err := store.Put(t.Context(), login); err != nil {
				t.Fatal(err)
			}
			source := &TokenSource{Store: store}
			renewed, commanded := make(chan error, 1), make(chan error, 1)
			go func() {
				_, _, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login))
				renewed <- err
			}()
			<-arrived
			go func() { commanded <- command(source, server.URL) }()
			time.Sleep(200 * time.Millisecond)
			close(release)
			if err := errors.Join(<-renewed, <-commanded); err != nil {
				t.Fatal(err)
			}
			stored, found, err := store.Get(t.Context(), "login")
			if err != nil || found != (name != "disconnect") || found && (stored.Status != StatusConnected || stored.AccessToken != "operator-token") {
				t.Fatalf("login after %s: found=%t status=%s token=%s err=%v", name, found, stored.Status, stored.AccessToken, err)
			}
		})
	}
}

// While a call waits, before use or after a 401, the operator connects another
// login, which has expired. If it fits the call it is renewed, never used as it
// is; if not, the provider gets no call and the login stays as it is.
func TestWaitingCallUsesOnlyTheCurrentLogin(t *testing.T) {
	for name, replace := range map[string]func(*Record){
		"fits":               func(*Record) {},
		"other scopes":       func(record *Record) { record.Scopes = []string{"other"} },
		"other installation": func(record *Record) { record.InstallationID = "2002" },
		"other grant":        func(record *Record) { record.GrantType = GrantClientCredentials },
	} {
		for _, after401 := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/after401=%t", name, after401), func(t *testing.T) {
				var calls atomic.Int64
				server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					calls.Add(1)
					panic(http.ErrAbortHandler)
				}))
				defer server.Close()
				store, err := NewFileStore(filepath.Join(t.TempDir(), "logins.json"))
				if err != nil {
					t.Fatal(err)
				}
				login := renewalLogins(t, server.URL)["github"]
				login.Scopes, login.TokenURL, login.ExpiresAt = []string{"read"}, server.URL, time.Now().Add(30*time.Second)
				if err := store.Put(t.Context(), login); err != nil {
					t.Fatal(err)
				}
				unlock, err := store.LockRenewal(t.Context(), "login")
				if err != nil {
					t.Fatal(err)
				}
				request := renewalRequest(login)
				request.GrantType, request.Scopes = login.GrantType, login.Scopes
				result := make(chan error, 1)
				go func() {
					source := TokenSource{Store: store}
					var token string
					var err error
					if after401 {
						token, _, err = source.Refresh(managedCredentialTestContext(), request, "old-token")
					} else {
						token, _, err = source.AccessToken(managedCredentialTestContext(), request)
					}
					if token != "" {
						err = fmt.Errorf("token %s was used", token)
					}
					result <- err
				}()
				time.Sleep(200 * time.Millisecond)
				replacement := login
				replacement.AccessToken, replacement.ExpiresAt, replacement.UpdatedAt = "replacement", time.Now().Add(-time.Minute), time.Now()
				replace(&replacement)
				if err := store.Put(t.Context(), replacement); err != nil {
					t.Fatal(err)
				}
				before, _, _ := store.Get(t.Context(), "login")
				unlock()
				err = <-result
				if name == "fits" {
					if !errors.Is(err, ErrRenewalInterrupted) || calls.Load() != 1 {
						t.Fatalf("waiting call = %v after %d renewals, want one that failed", err, calls.Load())
					}
					return
				}
				after, _, _ := store.Get(t.Context(), "login")
				if err == nil || errors.Is(err, ErrRenewalInterrupted) || calls.Load() != 0 || !reflect.DeepEqual(before, after) {
					t.Fatalf("waiting call = %v after %d renewals, login changed=%t", err, calls.Load(), !reflect.DeepEqual(before, after))
				}
			})
		}
	}
}

type failingSettlement struct{ runtimeeffects.Store }

func (failingSettlement) SettleExternalAttempt(context.Context, runtimeeffects.Settlement) error {
	return errors.New("settlement failed")
}

// The server stops when the provider has answered but nothing is stored yet,
// and the settlement of the attempt fails.
func TestStopAfterTheAnswerKeepsIt(t *testing.T) {
	for name := range renewalLogins(t, "") {
		for _, refused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/refused=%t", name, refused), func(t *testing.T) {
				ctx, stop := context.WithCancel(effecttest.New().Context("stop-after-answer"))
				defer stop()
				ctx = runtimeeffects.WithController(ctx, runtimeeffects.NewController(failingSettlement{effecttest.New()}).WithExecutionPosture(executionposture.Live))
				calls := 0
				client := &http.Client{Transport: credentialExchangeRoundTripFunc(func(*http.Request) (*http.Response, error) {
					calls++
					stop()
					status, body := http.StatusOK, &strings.Builder{}
					if refused {
						status = http.StatusUnauthorized
						body.WriteString(`{"error":"invalid_client"}`)
					} else {
						answerToken(body, "new-token", time.Hour)
					}
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body.String())), Header: make(http.Header)}, nil
				})}
				login := renewalLogins(t, "http://provider.test")[name]
				store, err := NewFileStore(filepath.Join(t.TempDir(), "logins.json"))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.Put(t.Context(), login); err != nil {
					t.Fatal(err)
				}
				source := TokenSource{Store: store, HTTPClient: client}
				if _, _, err := source.AccessToken(ctx, renewalRequest(login)); err == nil || errors.Is(err, ErrRenewalInterrupted) == refused {
					t.Fatalf("stopped call = %v", err)
				}
				token, stored, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login))
				if refused {
					stored, _, _ = store.Get(t.Context(), "login")
					if err == nil || stored.Status != StatusRefreshFailed || !strings.Contains(stored.Failure, "invalid_client") || calls != 1 {
						t.Fatalf("after the refusal: status=%s reason=%q renewals=%d err=%v", stored.Status, stored.Failure, calls, err)
					}
					return
				}
				if err != nil || token != "new-token" || calls != 1 || name == "notion" && !slices.Contains(stored.SecretValues(), "refresh-2") {
					t.Fatalf("after the answer: token=%q renewals=%d err=%v", token, calls, err)
				}
			})
		}
	}
}

func TestWaitingForARenewalHasATimeLimit(t *testing.T) {
	previous := lockWait
	lockWait = 100 * time.Millisecond
	t.Cleanup(func() { lockWait = previous })
	store, err := NewFileStore(filepath.Join(t.TempDir(), "logins.json"))
	if err != nil {
		t.Fatal(err)
	}
	login := renewalLogins(t, "http://127.0.0.1:1")["notion"]
	if err := store.Put(t.Context(), login); err != nil {
		t.Fatal(err)
	}
	unlock, err := store.LockRenewal(t.Context(), "login")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	source := TokenSource{Store: store}
	if _, _, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login)); !errors.Is(err, ErrRenewalInterrupted) || !errors.Is(err, ErrStoreLocked) {
		t.Fatalf("AccessToken error = %v, want an interrupted renewal", err)
	}
}

const renewalProcessFile = "SWARM_TEST_RENEWAL_FILE"

// The first process is killed during its renewal. It must not keep the lock,
// and the two processes after it make one renewal together.
func TestRenewalBetweenProcesses(t *testing.T) {
	if path := os.Getenv(renewalProcessFile); path != "" {
		store, err := NewFileStore(path)
		if err != nil {
			t.Fatal(err)
		}
		login, _, err := store.Get(t.Context(), "login")
		if err != nil {
			t.Fatal(err)
		}
		source := TokenSource{Store: store}
		fmt.Println("started")
		token, _, err := source.AccessToken(managedCredentialTestContext(), renewalRequest(login))
		fmt.Printf("token=%s err=%v\n", token, err)
		return
	}
	arrived := make(chan struct{}, 4)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		arrived <- struct{}{}
		select {
		case <-release:
			answerRenewal(w)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "logins.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), renewalLogins(t, server.URL)["notion"]); err != nil {
		t.Fatal(err)
	}
	start := func() (*exec.Cmd, *bufio.Scanner) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRenewalBetweenProcesses$")
		cmd.Env = append(os.Environ(), renewalProcessFile+"="+path)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewScanner(out)
		for lines.Scan() {
			if lines.Text() == "started" {
				return cmd, lines
			}
		}
		t.Fatal("process did not start")
		return nil, nil
	}
	renewing := func() {
		t.Helper()
		select {
		case <-arrived:
		case <-time.After(20 * time.Second):
			t.Fatal("no renewal arrived")
		}
	}

	killed, _ := start()
	renewing()
	if err := killed.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = killed.Wait()

	first, firstLines := start()
	renewing()
	second, secondLines := start()
	time.Sleep(300 * time.Millisecond)
	close(release)
	for _, lines := range []*bufio.Scanner{firstLines, secondLines} {
		if !lines.Scan() || !strings.HasPrefix(lines.Text(), "token=new-token err=<nil>") {
			t.Fatalf("process result = %q", lines.Text())
		}
		for lines.Scan() {
		}
	}
	if err := errors.Join(first.Wait(), second.Wait()); err != nil {
		t.Fatal(err)
	}
	if len(arrived) != 0 {
		t.Fatalf("%d more renewals than one", len(arrived))
	}
}
