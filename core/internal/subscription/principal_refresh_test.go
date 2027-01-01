package subscription_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/astrlink/core/contract"
	"github.com/QuantumNous/astrlink/core/internal/accountauth"
	"github.com/QuantumNous/astrlink/core/internal/subscription"
)

type trackedPrincipalStore struct {
	*accountauth.MemoryCredentialStore
	puts atomic.Int32
}

func (s *trackedPrincipalStore) Put(ctx context.Context, id contract.SubscriptionAccountID, token accountauth.AccountTokens) error {
	s.puts.Add(1)
	return s.MemoryCredentialStore.Put(ctx, id, token)
}

func TestSubscriptionPrincipal(t *testing.T) {
	for _, tc := range []struct {
		name, stored  string
		forced, valid bool
	}{
		{"missing_on_expiry", "", false, false},
		{"missing_still_valid", "", false, true},
		{"missing_on_rejection", "", true, true},
		{"different_on_expiry", "principal-b", false, false},
		{"different_on_rejection", "principal-b", true, true},
		{"different_still_valid", "principal-b", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC()
			expiry := now
			if tc.valid {
				expiry = now.Add(time.Hour)
			}
			accounts := subscription.NewMemoryAccountStore()
			credentials := &trackedPrincipalStore{MemoryCredentialStore: accountauth.NewMemoryCredentialStore()}
			acc := connectedAccount("service_anchor", now, expiry, "principal-a")
			if err := accounts.PutAccount(ctx, acc); err != nil {
				t.Fatal(err)
			}
			original := accountauth.AccountTokens{AccessToken: "test-access-old", RefreshToken: "test-refresh-old", AccountID: tc.stored, ExpiresAt: expiry}
			if err := credentials.MemoryCredentialStore.Put(ctx, acc.ID, original); err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				claims := base64.RawURLEncoding.EncodeToString([]byte(`{"account_id":"principal-b"}`))
				_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "test-access-new", "refresh_token": "test-refresh-new", "expires_in": 3600, "id_token": "test." + claims + ".test"})
			}))
			t.Cleanup(server.Close)
			m, err := subscription.NewManager(accounts, credentials, accountauth.OAuthConfig{Issuer: server.URL, HTTPClient: server.Client(), Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			var got accountauth.AccountTokens
			if tc.forced {
				err = m.HandleUnauthorized(ctx, acc.ID, original.AccessToken)
			} else {
				got, err = m.AccessToken(ctx, acc.ID)
			}
			saved, readErr := credentials.Get(ctx, acc.ID)
			if calls.Load() != 0 {
				t.Fatal("a mismatched stored identity reached the issuer")
			}
			meta, metaErr := accounts.GetAccount(ctx, acc.ID)
			if err == nil || got != (accountauth.AccountTokens{}) || readErr != nil || saved != original || credentials.puts.Load() != 0 || metaErr != nil || meta.ProviderAccountID != acc.ProviderAccountID || meta.LastRefreshAt != nil {
				t.Fatalf("principal boundary rejected=%t usable=%t calls=%d puts=%d unchanged=%t", err != nil, got.AccessToken != "", calls.Load(), credentials.puts.Load(), saved == original)
			}
			for _, v := range []string{"principal-a", "principal-b", "test-access", "test-refresh"} {
				if strings.Contains(err.Error(), v) {
					t.Fatal("principal or credential leaked")
				}
			}
		})
	}
}

// An administrator may relink a service while the issuer is answering.
// Keep the original credential unchanged even though the issuer returns A.
func TestSubscriptionPrincipalRecheckedBeforePut(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	accounts := subscription.NewMemoryAccountStore()
	credentials := &trackedPrincipalStore{MemoryCredentialStore: accountauth.NewMemoryCredentialStore()}
	original := connectedAccount("service_relink", now, now, "principal-a")
	if err := accounts.PutAccount(ctx, original); err != nil {
		t.Fatal(err)
	}
	before := accountauth.AccountTokens{AccessToken: "old-access", RefreshToken: "old-refresh", AccountID: original.ProviderAccountID, ExpiresAt: now}
	if err := credentials.MemoryCredentialStore.Put(ctx, original.ID, before); err != nil {
		t.Fatal(err)
	}
	var calls int
	transport := principalTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		next := original
		next.ProviderAccountID = "principal-b"
		if err := accounts.PutAccount(r.Context(), next); err != nil {
			return nil, err
		}
		body := io.NopCloser(strings.NewReader(`{"access_token":"new-access","expires_in":3600}`))
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: body}, nil
	})
	manager, err := subscription.NewManager(accounts, credentials, accountauth.OAuthConfig{Issuer: "https://issuer.invalid", HTTPClient: &http.Client{Transport: transport}, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	got, err := manager.AccessToken(ctx, original.ID)
	saved, readErr := credentials.Get(ctx, original.ID)
	current, metaErr := accounts.GetAccount(ctx, original.ID)
	if err == nil || got != (accountauth.AccountTokens{}) || calls != 1 || credentials.puts.Load() != 0 || readErr != nil || saved != before || metaErr != nil || current.ProviderAccountID != "principal-b" || current.LastRefreshAt != nil {
		t.Fatal("renamed principal was not checked before committing a refresh")
	}
}

type principalTransport func(*http.Request) (*http.Response, error)

func (fn principalTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	return fn(r)
}
