package accountauth_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/astrlink/core/contract"
	"github.com/QuantumNous/astrlink/core/internal/accountauth"
)

// The local service ID and the account selected at the issuer are different identities.
type principalTestStore struct {
	*accountauth.MemoryCredentialStore
	puts      int
	afterRead func()
}

func (s *principalTestStore) Put(ctx context.Context, id contract.SubscriptionAccountID, tokens accountauth.AccountTokens) error {
	s.puts++
	return s.MemoryCredentialStore.Put(ctx, id, tokens)
}

func (s *principalTestStore) Get(ctx context.Context, id contract.SubscriptionAccountID) (accountauth.AccountTokens, error) {
	tokens, err := s.MemoryCredentialStore.Get(ctx, id)
	if after := s.afterRead; after != nil {
		s.afterRead = nil
		after()
	}
	return tokens, err
}

const principalService contract.SubscriptionAccountID = "service_w3_a"

func principalFixture(t *testing.T, principal string) (*accountauth.TokenSource, *principalTestStore, *int, *int) {
	t.Helper()
	now := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := &principalTestStore{MemoryCredentialStore: accountauth.NewMemoryCredentialStore()}
	err := store.MemoryCredentialStore.Put(t.Context(), principalService, accountauth.AccountTokens{
		AccountID: "subject-a", AccessToken: "old-access", RefreshToken: "old-refresh", ExpiresAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	var refreshes, rotations int
	client := accountauth.NewTokenClient(accountauth.OAuthConfig{
		Provider: contract.SubscriptionProviderOpenAICodex,
		Issuer:   "https://issuer.invalid", ClientID: "test-client", Now: clock,
		HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			refreshes++
			if refreshes > 1 {
				return &http.Response{StatusCode: http.StatusBadRequest, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":"invalid_grant"}`))}, nil
			}
			if req.URL.Host != "issuer.invalid" || req.URL.Path != "/oauth/token" || req.Method != http.MethodPost ||
				req.FormValue("grant_type") != "refresh_token" || req.FormValue("refresh_token") != "old-refresh" {
				t.Error("unexpected refresh request")
			}
			reply := map[string]any{"access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600}
			if principal != "" {
				reply["id_token"] = tinyIDToken(principal)
			}
			raw, err := json.Marshal(reply)
			if err != nil {
				return nil, err
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(string(raw)))}, nil
		})},
	})
	source := accountauth.NewTokenSource(store, client, time.Minute, clock)
	source.SetHooks(func(_ context.Context, id contract.SubscriptionAccountID, tokens accountauth.AccountTokens) error {
		rotations++
		if id != principalService || tokens.AccountID != "subject-a" {
			t.Error("rotation hook received a different principal")
		}
		return nil
	}, nil)
	return source, store, &refreshes, &rotations
}

func TestRefreshPreservesProviderPrincipal(t *testing.T) {
	for _, tc := range []struct {
		name, principal string
		reject          bool
	}{
		{"same", "subject-a", false},
		{"omitted", "", false},
		{"changed", "subject-b", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, store, refreshes, rotations := principalFixture(t, tc.principal)
			tokens, err := source.AccessToken(t.Context(), principalService)
			if *refreshes != 1 {
				t.Fatalf("refresh calls = %d, want 1", *refreshes)
			}
			saved, readErr := store.Get(t.Context(), principalService)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if tc.reject {
				if err == nil || tokens != (accountauth.AccountTokens{}) || store.puts != 0 || *rotations != 0 ||
					saved.AccountID != "subject-a" || saved.AccessToken != "old-access" || saved.RefreshToken != "old-refresh" {
					t.Fatalf("principal drift: rejected=%t usable=%t puts=%d rotations=%d stored_changed=%t",
						err != nil, tokens.AccessToken != "", store.puts, *rotations, saved.AccountID != "subject-a")
				}
				for _, sentinel := range []string{"subject-a", "subject-b", "old-access", "old-refresh", "new-access", "new-refresh"} {
					if strings.Contains(err.Error(), sentinel) {
						t.Fatal("error leaked credential material or principal identity")
					}
				}
				return
			}
			if err != nil || tokens.AccountID != "subject-a" || saved != tokens || tokens.AccessToken != "new-access" ||
				tokens.RefreshToken != "new-refresh" || store.puts != 1 || *rotations != 1 {
				t.Fatal("expected exactly one rotation for the original provider principal")
			}
		})
	}
}

func TestRejectedRefreshCannotReplaceProviderPrincipal(t *testing.T) {
	source, store, refreshes, rotations := principalFixture(t, "subject-b")
	ctx := t.Context()
	before, err := store.Get(ctx, principalService)
	if err != nil {
		t.Fatal(err)
	}
	before.ExpiresAt = before.ExpiresAt.Add(time.Hour)
	if err := store.MemoryCredentialStore.Put(ctx, principalService, before); err != nil {
		t.Fatal(err)
	}
	rotated, err := source.RefreshRejected(ctx, principalService, before.AccessToken)
	if err == nil || rotated || *refreshes != 1 || *rotations != 0 || store.puts != 0 {
		t.Fatal("forced refresh did not reject a different principal before storage")
	}
	saved, err := store.Get(ctx, principalService)
	if err != nil || saved != before {
		t.Fatal("forced refresh replaced the original credential")
	}
}

func TestRefreshCanLearnAnUnboundPrincipal(t *testing.T) {
	source, store, refreshes, rotations := principalFixture(t, "subject-a")
	ctx := t.Context()
	unknown, err := store.Get(ctx, principalService)
	if err != nil {
		t.Fatal(err)
	}
	unknown.AccountID = ""
	if err := store.MemoryCredentialStore.Put(ctx, principalService, unknown); err != nil {
		t.Fatal(err)
	}
	got, err := source.AccessToken(ctx, principalService)
	saved, readErr := store.Get(ctx, principalService)
	if err != nil || readErr != nil || got.AccountID != "subject-a" || saved != got ||
		*refreshes != 1 || *rotations != 1 || store.puts != 1 {
		t.Fatal("an unbound credential should accept its first provider principal")
	}
}

func TestRefreshCannotUsePreReauthorizationSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name              string
		expired, rejected bool
	}{
		{"expired", true, false},
		{"still_valid", false, false},
		{"rejected", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, store, refreshes, rotations := principalFixture(t, "subject-a")
			ctx := t.Context()
			original, err := store.Get(ctx, principalService)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.expired {
				original.ExpiresAt = original.ExpiresAt.Add(time.Hour)
				if err := store.MemoryCredentialStore.Put(ctx, principalService, original); err != nil {
					t.Fatal(err)
				}
			}
			replacement := accountauth.AccountTokens{
				AccountID: "subject-b", AccessToken: "replacement-access", RefreshToken: "replacement-refresh", ExpiresAt: original.ExpiresAt.Add(2 * time.Hour),
			}
			// Reauthorize after Get took its snapshot but before the caller can use it.
			store.afterRead = func() {
				source.Invalidate(principalService)
				if err := store.MemoryCredentialStore.Put(ctx, principalService, replacement); err != nil {
					t.Fatal(err)
				}
				source.Activate(principalService)
			}
			if tc.rejected {
				rotated, err := source.RefreshRejected(ctx, principalService, original.AccessToken)
				if rotated || err == nil {
					t.Error("stale rejection was not refused")
				}
			} else {
				got, err := source.AccessToken(ctx, principalService)
				if err == nil || got != (accountauth.AccountTokens{}) {
					t.Error("stale credential read was not refused")
				}
			}
			saved, err := store.Get(ctx, principalService)
			if err != nil || saved != replacement || *refreshes != 0 || *rotations != 0 || store.puts != 0 {
				t.Fatalf("stale refresh: calls=%d puts=%d rotations=%d replacement_kept=%t", *refreshes, store.puts, *rotations, saved == replacement)
			}
			active, err := source.AccessToken(ctx, principalService)
			if err != nil || active != replacement {
				t.Fatal("new generation is not available")
			}
		})
	}
}

// The second reader is allowed to finish a rotation while the first one
// still has the old snapshot, before it joins an in-flight refresh.
func TestRefreshDiscardsStaleReadAfterCompletedRotation(t *testing.T) {
	for _, forced := range []bool{false, true} {
		name := "expiry"
		if forced {
			name = "rejection"
		}
		t.Run(name, func(t *testing.T) {
			source, store, calls, rotations := principalFixture(t, "subject-a")
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if forced {
				current, err := store.Get(ctx, principalService)
				if err != nil {
					t.Fatal(err)
				}
				current.ExpiresAt = current.ExpiresAt.Add(time.Hour)
				if err := store.MemoryCredentialStore.Put(ctx, principalService, current); err != nil {
					t.Fatal(err)
				}
			}
			entered, release := make(chan struct{}), make(chan struct{})
			store.afterRead = func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			type outcome struct {
				ok  bool
				err error
			}
			read := func() outcome {
				if forced {
					changed, err := source.RefreshRejected(ctx, principalService, "old-access")
					return outcome{changed, err}
				}
				token, err := source.AccessToken(ctx, principalService)
				return outcome{token.AccessToken == "new-access", err}
			}
			done := make(chan outcome, 1)
			go func() { done <- read() }()
			select {
			case <-entered:
			case <-done:
				t.Fatal("first reader did not pause")
			case <-ctx.Done():
				t.Fatal("snapshot deadline")
			}
			second := read()
			close(release)
			var first outcome
			select {
			case first = <-done:
			case <-ctx.Done():
				t.Fatal("old snapshot remained blocked")
			}
			active, err := source.AccessToken(ctx, principalService)
			if !second.ok || second.err != nil || first.err != nil || first.ok == forced || err != nil || active.AccessToken != "new-access" || active.AccountID != "subject-a" || *calls != 1 || *rotations != 1 || store.puts != 1 {
				t.Fatalf("stale read crossed rotation: calls=%d puts=%d hooks=%d active=%t firstError=%t", *calls, store.puts, *rotations, err == nil, first.err != nil)
			}
		})
	}
}

func TestGenerationChangesDuringProxyResolution(t *testing.T) {
	for _, forced := range []bool{false, true} {
		name := "access"
		if forced {
			name = "rejected"
		}
		t.Run(name, func(t *testing.T) {
			store := accountauth.NewMemoryCredentialStore()
			ctx := t.Context()
			now := time.Now().UTC()
			replacement := accountauth.AccountTokens{AccessToken: "replacement-access", RefreshToken: "replacement-refresh", AccountID: "subject-b", ExpiresAt: now.Add(time.Hour)}
			var source *accountauth.TokenSource
			changed := false
			calls := 0
			client := accountauth.NewTokenClient(accountauth.OAuthConfig{
				ResolveProxy: func(ctx context.Context, id contract.ServiceID) (context.Context, error) {
					if !changed {
						changed = true
						source.Invalidate(id)
						if err := store.Put(ctx, id, replacement); err != nil {
							t.Fatal(err)
						}
						source.Activate(id)
					}
					return ctx, nil
				},
				HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) { calls++; return nil, context.Canceled })},
			})
			old := accountauth.AccountTokens{AccessToken: "old-access", RefreshToken: "old-refresh", AccountID: "subject-a", ExpiresAt: now}
			if err := store.Put(ctx, principalService, old); err != nil {
				t.Fatal(err)
			}
			source = accountauth.NewTokenSource(store, client, time.Minute, func() time.Time { return now })
			if forced {
				rotated, err := source.RefreshRejected(ctx, principalService, old.AccessToken)
				if rotated || err != accountauth.ErrTokenSourceInvalidated {
					t.Error("stale rejection crossed proxy generation")
				}
			} else {
				token, err := source.AccessToken(ctx, principalService)
				if err != accountauth.ErrTokenSourceInvalidated || token != (accountauth.AccountTokens{}) {
					t.Error("read crossed proxy generation")
				}
			}
			got, err := source.AccessToken(ctx, principalService)
			if err != nil || got != replacement || calls != 0 {
				t.Fatal("new generation did not remain usable")
			}
		})
	}
}
