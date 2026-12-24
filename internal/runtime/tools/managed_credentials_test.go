package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	models "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimemanagedcredentials "github.com/division-sh/swarm/internal/runtime/managedcredentials"
	managedcredentialmodel "github.com/division-sh/swarm/internal/runtime/managedcredentials/model"
	runtimemcp "github.com/division-sh/swarm/internal/runtime/mcp"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

type httpCredentialReadProbe struct {
	runtimecredentials.Store
	reads int
}

func (s *httpCredentialReadProbe) Get(context.Context, string) (string, bool, error) {
	s.reads++
	return "", false, errors.New("credential read before HTTP posture admission")
}

func TestExecutorHTTPToolNeverRefreshesAndRedispatchesAfterUnauthorized(t *testing.T) {
	ctx := unmanagedToolTestContext()
	var apiCalls atomic.Int32
	var tokenCalls atomic.Int32
	var sawAuth []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token":
			tokenCalls.Add(1)
			if err := r.ParseForm(); err != nil {
				t.Fatalf("ParseForm: %v", err)
			}
			if got := r.Form.Get("grant_type"); got != "refresh_token" {
				t.Fatalf("refresh grant_type = %q, want refresh_token", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "refreshed-token",
				"refresh_token": "refresh-secret",
				"expires_in":    3600,
				"scope":         "repo.read",
			})
		case "/api":
			sawAuth = append(sawAuth, r.Header.Get("Authorization"))
			if apiCalls.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "expired old-token"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	store := runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
		Key:          "github",
		Provider:     "github",
		GrantType:    runtimemanagedcredentials.GrantAuthorizationCodePKCE,
		TokenURL:     server.URL + "/token",
		ClientID:     "client-id",
		AccessToken:  "old-token",
		RefreshToken: "refresh-secret",
		Scopes:       []string{"repo.read"},
		Status:       runtimemanagedcredentials.StatusConnected,
		ExpiresAt:    time.Now().Add(time.Hour),
	})
	exec := NewExecutorWithOptions(nil, ExecutorOptions{
		WorkflowSource:     managedCredentialSource(server.URL+"/api", "github", []string{"repo.read"}),
		ManagedCredentials: store,
	})
	if _, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{}); err == nil {
		t.Fatal("Execute(send_provider) succeeded after unauthorized target response")
	}
	if apiCalls.Load() != 1 || tokenCalls.Load() != 0 {
		t.Fatalf("api/token calls = (%d, %d), want (1, 0)", apiCalls.Load(), tokenCalls.Load())
	}
	if strings.Join(sawAuth, ",") != "Bearer old-token" {
		t.Fatalf("Authorization sequence = %v, want old token exactly once", sawAuth)
	}
	t.Run("mock_only_registration_refuses_before_credentials", func(t *testing.T) {
		object := runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)
		entry := runtimecontracts.MustToolSchemaEntry(
			runtimecontracts.WithToolCategory("provider_registration"), runtimecontracts.WithToolHandler(runtimecontracts.ToolHandlerHTTP),
			runtimecontracts.WithToolSchemas(object, object), runtimecontracts.WithToolCredentials("registration_secret"),
			runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "POST", URL: server.URL + "/api"}),
		)
		credentials := &httpCredentialReadProbe{}
		executor := NewExecutorWithOptions(nil, ExecutorOptions{Credentials: credentials,
			WorkflowSource: semanticview.Wrap(&runtimecontracts.WorkflowContractBundle{Tools: map[string]runtimecontracts.ToolSchemaEntry{"provider.register": entry}})})
		actor := models.AgentConfig{ID: "mock-agent", Tools: []string{"provider.register"}, ExecutionMode: runtimeeffects.ExecutionModeMock}
		mockCtx := runtimeeffects.WithExecutionMode(unmanagedToolTestContext(), runtimeeffects.ExecutionModeMock)
		mockCtx = runtimeeffects.WithController(mockCtx, runtimeeffects.NewController(effecttest.New()).WithExecutionPosture(executionposture.MockOnly))
		before := apiCalls.Load()
		out, err := executor.Execute(models.WithActor(mockCtx, actor), "provider.register", map[string]any{})
		failure, classified := runtimefailures.As(err)
		if out != nil || !classified || failure.Failure.Class != runtimefailures.ClassAuthorizationDenied ||
			failure.Failure.Detail.Code != "mock_external_effect_forbidden" || credentials.reads != 0 || apiCalls.Load() != before {
			t.Fatalf("mock-only registration reached credentials/transport: reads=%d calls=%d out=%v err=%v", credentials.reads, apiCalls.Load()-before, out, err)
		}
	})
}

func TestToolAdmissionRejectsMalformedManagedCredentialReferences(t *testing.T) {
	if _, err := runtimecontracts.NewToolSchemaEntry(
		runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("http")),
		runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject), runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)),
		runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "GET", URL: "https://provider.example.test"}),
		runtimecontracts.WithToolManagedCredential(runtimecontracts.ManagedCredentialRef{}),
	); err == nil || !strings.Contains(err.Error(), "managed_credential.key is required") {
		t.Fatalf("NewToolSchemaEntry err = %v, want managed_credential.key failure", err)
	}

	if _, err := runtimecontracts.NewToolSchemaEntry(
		runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("mcp")),
		runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject), runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)),
		runtimecontracts.WithToolManagedCredential(runtimecontracts.ManagedCredentialRef{Key: "github"}),
	); err == nil || !strings.Contains(err.Error(), "managed_credential is only supported") {
		t.Fatalf("NewToolSchemaEntry err = %v, want HTTP-only managed credential failure", err)
	}
}

func TestExecutorHTTPToolRejectsInstallationIDInputOutsideActivityPath(t *testing.T) {
	ctx := unmanagedToolTestContext()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("HTTP server should not be called when installation_id_input is used outside activity execution")
	}))
	defer server.Close()

	source := semanticview.Wrap(&runtimecontracts.WorkflowContractBundle{
		Tools: map[string]runtimecontracts.ToolSchemaEntry{
			"send_provider": runtimecontracts.MustToolSchemaEntry(runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("http")), runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object")), runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)), runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{
				Method: "POST",
				URL:    server.URL,
			}), runtimecontracts.WithToolManagedCredential(runtimecontracts.ManagedCredentialRef{
				Key:                 "github_app",
				GrantType:           runtimemanagedcredentials.GrantGitHubAppInstallation,
				GrantModel:          managedcredentialmodel.GrantModelInstallation,
				InstallationIDInput: "installation_id",
			})),
		},
	})
	if _, err := ValidateToolImplementations(source); err != nil {
		t.Fatalf("ValidateToolImplementations: %v", err)
	}
	exec := NewExecutorWithOptions(nil, ExecutorOptions{
		WorkflowSource: source,
		ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
			Key:            "github_app",
			Provider:       "github",
			GrantType:      runtimemanagedcredentials.GrantGitHubAppInstallation,
			GrantModel:     managedcredentialmodel.GrantModelInstallation,
			InstallationID: "1001",
			AccessToken:    "github-install-token",
			Status:         runtimemanagedcredentials.StatusConnected,
			ExpiresAt:      time.Now().Add(time.Hour),
		}),
	})
	_, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{"installation_id": "1001"})
	failure := requireToolFailure(t, err, runtimefailures.ClassAuthenticationNeeded, "managed_credential_required")
	if failure.Operation != "resolve_managed_credential" {
		t.Fatalf("failure operation = %q, want resolve_managed_credential", failure.Operation)
	}
}

func TestExecutorHTTPToolReportsInterruptedRenewalAsUnreachable(t *testing.T) {
	var tokenCalls, apiCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api" {
			apiCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			return
		}
		if tokenCalls.Add(1) == 1 {
			panic(http.ErrAbortHandler)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "new-token", "expires_in": 3600})
	}))
	defer server.Close()
	exec := NewExecutorWithOptions(nil, ExecutorOptions{
		WorkflowSource: managedCredentialSource(server.URL+"/api", "github", nil),
		ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
			Key: "github", GrantType: runtimemanagedcredentials.GrantClientCredentials, TokenURL: server.URL + "/token", ClientID: "client-id",
			AccessToken: "expired-token", Status: runtimemanagedcredentials.StatusConnected, ExpiresAt: time.Now().Add(-time.Minute),
		}),
	})
	ctx := models.WithActor(unmanagedToolTestContext(), managedCredentialActor())
	_, err := exec.Execute(ctx, "send_provider", map[string]any{})
	requireToolFailure(t, err, runtimefailures.ClassDependencyUnavailable, "dependency_unavailable")
	if apiCalls.Load() != 0 {
		t.Fatal("the call was sent without a valid token")
	}
	if _, err := exec.Execute(ctx, "send_provider", map[string]any{}); err != nil || apiCalls.Load() != 1 || tokenCalls.Load() != 2 {
		t.Fatalf("next call = %v, api=%d renewals=%d", err, apiCalls.Load(), tokenCalls.Load())
	}
}

func TestExecutorHTTPToolRefreshesManagedCredentialBeforeUse(t *testing.T) {
	ctx := unmanagedToolTestContext()
	var sawAuth string
	var tokenCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token":
			tokenCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "preflight-refresh-token",
				"expires_in":   3600,
				"scope":        "repo.read",
			})
		case "/api":
			sawAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	store := runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
		Key:          "github",
		GrantType:    runtimemanagedcredentials.GrantAuthorizationCodePKCE,
		TokenURL:     server.URL + "/token",
		ClientID:     "client-id",
		AccessToken:  "expired-token",
		RefreshToken: "refresh-secret",
		Scopes:       []string{"repo.read"},
		Status:       runtimemanagedcredentials.StatusConnected,
		ExpiresAt:    time.Now().Add(-time.Minute),
	})
	exec := NewExecutorWithOptions(nil, ExecutorOptions{
		WorkflowSource:     managedCredentialSource(server.URL+"/api", "github", []string{"repo.read"}),
		ManagedCredentials: store,
	})
	if _, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{}); err != nil {
		t.Fatalf("Execute(send_provider): %v", err)
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("token calls = %d, want 1", tokenCalls.Load())
	}
	if sawAuth != "Bearer preflight-refresh-token" {
		t.Fatalf("Authorization = %q, want refreshed token", sawAuth)
	}
}

func TestExecutorHTTPToolManagedCredentialFailuresAreFailClosedAndRedacted(t *testing.T) {
	ctx := unmanagedToolTestContext()
	serverCalled := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverCalled = true
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": "provider echoed access-secret refresh-secret client-secret",
		})
	}))
	defer server.Close()

	t.Run("missing", func(t *testing.T) {
		serverCalled = false
		exec := NewExecutorWithOptions(nil, ExecutorOptions{
			WorkflowSource:     managedCredentialSource(server.URL, "missing", nil),
			ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(),
		})
		_, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{})
		requireToolFailure(t, err, runtimefailures.ClassAuthenticationNeeded, "managed_credential_required")
		if serverCalled {
			t.Fatal("HTTP server should not be called for missing managed credential")
		}
	})

	t.Run("scope insufficient", func(t *testing.T) {
		serverCalled = false
		store := runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
			Key:         "github",
			GrantType:   runtimemanagedcredentials.GrantClientCredentials,
			AccessToken: "access-secret",
			Scopes:      []string{"repo.read"},
			Status:      runtimemanagedcredentials.StatusConnected,
		})
		exec := NewExecutorWithOptions(nil, ExecutorOptions{
			WorkflowSource:     managedCredentialSource(server.URL, "github", []string{"repo.write"}),
			ManagedCredentials: store,
		})
		_, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{})
		requireToolFailure(t, err, runtimefailures.ClassAuthenticationNeeded, "managed_credential_required")
		if serverCalled {
			t.Fatal("HTTP server should not be called for scope-insufficient managed credential")
		}
	})

	t.Run("provider error redacted", func(t *testing.T) {
		store := runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
			Key:          "github",
			GrantType:    runtimemanagedcredentials.GrantAuthorizationCodePKCE,
			AccessToken:  "access-secret",
			RefreshToken: "refresh-secret",
			ClientSecret: "client-secret",
			Status:       runtimemanagedcredentials.StatusConnected,
		})
		exec := NewExecutorWithOptions(nil, ExecutorOptions{
			WorkflowSource:     managedCredentialSource(server.URL, "github", nil),
			ManagedCredentials: store,
		})
		_, err := exec.Execute(models.WithActor(ctx, managedCredentialActor()), "send_provider", map[string]any{})
		if err == nil {
			t.Fatal("Execute err = nil, want provider error")
		}
		for _, secret := range []string{"access-secret", "refresh-secret", "client-secret"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("error leaked %s: %v", secret, err)
			}
		}
	})
}

func requireToolFailure(t *testing.T, err error, class runtimefailures.Class, detailCode string) runtimefailures.Envelope {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want canonical runtime failure")
	}
	failure, ok := runtimefailures.As(err)
	if !ok {
		t.Fatalf("error = %T %v, want canonical runtime failure", err, err)
	}
	if failure.Failure.Class != class || failure.Failure.Detail.Code != detailCode {
		t.Fatalf("failure = %s/%s, want %s/%s", failure.Failure.Class, failure.Failure.Detail.Code, class, detailCode)
	}
	return failure.Failure
}

func TestExecutorHTTPToolManagedCredentialServedAndMCPTransportsUseSameOwner(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer served-token" {
			t.Fatalf("Authorization = %q, want served-token", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer server.Close()

	exec := NewExecutorWithOptions(nil, ExecutorOptions{
		WorkflowSource: managedCredentialSource(server.URL, "github", nil),
		ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
			Key:         "github",
			GrantType:   runtimemanagedcredentials.GrantClientCredentials,
			AccessToken: "served-token",
			Status:      runtimemanagedcredentials.StatusConnected,
		}),
	})
	actor := managedCredentialActor()
	actor.Identity = agentidentitytest.RuntimeForRun(t, "33333333-3333-4333-8333-333333333333", actor.ID, "managed-credential-gateway", "worker", "instance-1", actor.FlowPath)
	gateway := runtimemcp.NewGateway(exec, "gateway-token", runtimemcp.GatewayHooks{
		WithActor:          models.WithActor,
		ActorFromContext:   models.ActorFromContext,
		ResolveTurnContext: fixedTurnContextResolver(t, actor),
	})

	toolBody, _ := json.Marshal(map[string]any{"input": map[string]any{}})
	toolReq := httptest.NewRequest(http.MethodPost, "/tools/send_provider", bytes.NewReader(toolBody))
	toolReq.Header.Set("Authorization", "Bearer gateway-token")
	toolReq.Header.Set("X-SWARM-Context-Token", "ctx-rate-limit")
	toolRec := httptest.NewRecorder()
	gateway.Handler().ServeHTTP(toolRec, toolReq)
	if toolRec.Code != http.StatusOK {
		t.Fatalf("/tools status = %d body=%s", toolRec.Code, toolRec.Body.String())
	}

	mcpBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "send_provider",
			"arguments": map[string]any{},
		},
	})
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(mcpBody))
	mcpReq.Header.Set("Authorization", "Bearer gateway-token")
	mcpReq.Header.Set("X-SWARM-Context-Token", "ctx-rate-limit")
	mcpRec := httptest.NewRecorder()
	gateway.Handler().ServeHTTP(mcpRec, mcpReq)
	if mcpRec.Code != http.StatusOK {
		t.Fatalf("/mcp status = %d body=%s", mcpRec.Code, mcpRec.Body.String())
	}
	if calls.Load() != 2 {
		t.Fatalf("HTTP provider calls = %d, want 2", calls.Load())
	}
}

func managedCredentialActor() models.AgentConfig {
	return models.AgentConfig{
		ExecutionMode: "live",
		ID:            "worker-agent",
		FlowPath:      "worker/instance-1",
		Tools:         []string{"send_provider"},
	}
}

func managedCredentialSource(serverURL, key string, scopes []string) semanticview.Source {
	return semanticview.Wrap(&runtimecontracts.WorkflowContractBundle{
		Tools: map[string]runtimecontracts.ToolSchemaEntry{
			"send_provider": runtimecontracts.MustToolSchemaEntry(runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("http")), runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object")), runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)), runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{
				Method: "GET",
				URL:    serverURL,
			}), runtimecontracts.WithToolResponseMapping(map[string]any{"ok": "{{response.body.ok}}"}), runtimecontracts.WithToolManagedCredential(runtimecontracts.ManagedCredentialRef{
				Key:    key,
				Scopes: scopes,
			})),
		},
	})
}
