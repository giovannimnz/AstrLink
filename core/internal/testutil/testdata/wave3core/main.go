// This executable is built only by the Paseo tests. The gateway, its access
// tokens, subscription lifecycle, control plane and privacy filter are real.
// The parent supplies two loopback provider endpoints and synthetic credentials
// through a private pipe. The fixture never opens an installed user's database.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/QuantumNous/astrlink/core/contract"
	"github.com/QuantumNous/astrlink/core/internal/accesstoken"
	"github.com/QuantumNous/astrlink/core/internal/accountauth"
	"github.com/QuantumNous/astrlink/core/internal/controlapi"
	"github.com/QuantumNous/astrlink/core/internal/endpoint"
	"github.com/QuantumNous/astrlink/core/internal/ingress"
	"github.com/QuantumNous/astrlink/core/internal/privacy"
	"github.com/QuantumNous/astrlink/core/internal/storage"
	"github.com/QuantumNous/astrlink/core/internal/storage/sqlite"
	"github.com/QuantumNous/astrlink/core/internal/subscription"
)

type account struct {
	ID                       contract.ServiceID
	Subject, Access, Refresh string
	Port                     uint16
}

type setup struct {
	Accounts                 [2]account
	IssuerPort               uint16
	Operator, Observer, Hint string
}

func origin(port uint16) string {
	return "http://127.0.0.1:" + strconv.Itoa(int(port))
}

// Core shares a Codex base URL across its subscriptions. Use different test
// listeners *after* Core has selected, ranked and scoped its real candidates.
// Never choose a listener from the caller's pin, model or bearer.
type splitOrigins struct {
	*endpoint.StoreResolver
	urls map[contract.ServiceID]string
}

func (r splitOrigins) ResolveRankedCandidates(ctx context.Context, req endpoint.ResolveRequest) ([]endpoint.Resolved, []endpoint.RankedService, error) {
	candidates, ranks, err := r.StoreResolver.ResolveRankedCandidates(ctx, req)
	for i := range candidates {
		dest, ok := r.urls[candidates[i].CanonicalService().ID]
		if !ok {
			return nil, nil, endpoint.ErrNoEndpoint
		}
		candidates[i].BaseURL = dest
	}
	return candidates, ranks, err
}

// Deliberately reintroduce a reserved header in the target overlay. The real
// transport must strip it on HTTP requests and on WebSocket upgrades alike.
type overlay struct{ endpoint.Authorizer }

func (o overlay) Headers(ctx context.Context, ep contract.Endpoint, client http.Header) (http.Header, error) {
	h, err := o.Authorizer.Headers(ctx, ep, client)
	if err == nil {
		h.Set("X-AstrLink-Overlay", "local-only")
		h.Set("X-Probe-Overlay", "control")
	}
	return h, err
}

func provision(ctx context.Context, db *sqlite.Store, credentials accountauth.AccountCredentialStore, a account, hint string) error {
	now := time.Now().UTC()
	expiry := now.Add(time.Hour)
	service := contract.ServiceFromSubscriptionAccount(contract.SubscriptionAccount{
		ID: a.ID, DisplayName: "Shared test label", Provider: contract.SubscriptionProviderOpenAICodex,
		Status: contract.SubscriptionStatusConnected, AccountHint: hint, ProviderAccountID: a.Subject,
		CredentialRef: accountauth.CredentialRefFor(a.ID), Capabilities: contract.DefaultOpenAICodexCapabilities(),
		TokenExpiresAt: &expiry, CreatedAt: now, UpdatedAt: now,
	})
	service.Models = []string{"gpt-5.4"}
	// Do not repeat an attempted effect. Failover remains enabled, so the
	// negative controls can distinguish actual pinning from an inert backup.
	policy := contract.DefaultFailurePolicy()
	policy.MaxRetries = 0
	service.FailurePolicy = &policy
	if _, err := db.CreateService(ctx, service, storage.CredentialMutation{}); err != nil {
		return err
	}
	return credentials.Put(ctx, a.ID, accountauth.AccountTokens{AccessToken: a.Access, RefreshToken: a.Refresh, AccountID: a.Subject, ExpiresAt: expiry, TokenType: "Bearer"})
}

// Forward the same three callbacks as cmd/astrlink-core. The buffered receipt
// synchronizes the test with the asynchronous 401 refresh, without polling.
type riskReporter struct {
	manager *subscription.Manager
	done    chan contract.ServiceID
}

func (r riskReporter) ReportSubscriptionRisk(ctx context.Context, id contract.ServiceID, observation contract.SubscriptionRiskObservation) error {
	return r.manager.ReportRisk(ctx, id, observation)
}

func (r riskReporter) ClearExpiredSubscriptionRisk(ctx context.Context, id contract.ServiceID) error {
	return r.manager.ClearExpiredRisk(ctx, id)
}

func (r riskReporter) RefreshRejectedSubscriptionToken(ctx context.Context, id contract.ServiceID, rejected string) error {
	err := r.manager.HandleUnauthorized(ctx, id, rejected)
	if err == nil {
		select {
		case r.done <- id:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func main() {
	log.SetOutput(io.Discard)
	if err := run(); err != nil {
		// Errors from the provider, storage or HTTP stack may contain a secret.
		// run returns a fixed stage label at the process boundary.
		_ = json.NewEncoder(os.Stdout).Encode(map[string]string{"failed": err.Error()})
		os.Exit(1)
	}
}

func run() error {
	input, output := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var cfg setup
	if input.Decode(&cfg) != nil || cfg.IssuerPort == 0 {
		return errors.New("setup")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir, err := os.MkdirTemp("", "paseo-core-")
	if err != nil {
		return errors.New("temporary directory")
	}
	defer os.RemoveAll(dir)
	key := make([]byte, 32)
	rand.Read(key)
	db, err := sqlite.Open(ctx, filepath.Join(dir, "core.db"), sqlite.WithLocalKey(key))
	clear(key)
	if err != nil {
		return errors.New("database")
	}
	defer db.Close()
	credentials := subscription.NewStorageAccountCredentialStore(db)
	urls := make(map[contract.ServiceID]string)
	for _, a := range cfg.Accounts {
		if a.Port == 0 || provision(ctx, db, credentials, a, cfg.Hint) != nil {
			return errors.New("account")
		}
		urls[a.ID] = origin(a.Port)
	}
	manager, err := accesstoken.NewManager(db)
	if err != nil {
		return errors.New("access manager")
	}
	policies, err := privacy.NewStorePolicyProvider(db)
	if err != nil {
		return errors.New("policies")
	}
	filter, err := privacy.New(policies, nil)
	if err != nil {
		return errors.New("privacy")
	}
	subs, err := subscription.NewManager(subscription.StorageAccountStore{Store: db}, credentials, accountauth.OAuthConfig{
		Issuer: origin(cfg.IssuerPort), TokenURL: origin(cfg.IssuerPort) + "/oauth/token", ClientID: "test-client",
		APIBaseURL: origin(cfg.Accounts[0].Port),
		HTTPClient: &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	})
	if err != nil {
		return errors.New("subscriptions")
	}
	ctl, err := controlapi.NewWithDependencies(contract.VersionResponse{}, controlapi.Dependencies{
		RequestRecords: db,
		ServiceStore:   db, AccessTokenManager: manager, Subscriptions: subs, ControlToken: cfg.Operator, ObserverToken: cfg.Observer, PolicyStore: db, PrivacyFilter: filter,
	})
	if err != nil {
		return errors.New("control")
	}
	control := httptest.NewServer(ctl)
	defer control.Close()
	resolver, err := endpoint.NewStoreResolver(db)
	if err != nil {
		return errors.New("resolver")
	}
	resolver.WithSubscriptionBaseURL(origin(cfg.Accounts[0].Port))
	gateway := httptest.NewUnstartedServer(nil)
	defer gateway.Close()
	if ip := gateway.Listener.Addr().(*net.TCPAddr).IP; !ip.Equal(net.IPv4(127, 0, 0, 1)) {
		return errors.New("loopback")
	}
	risk := riskReporter{subs, make(chan contract.ServiceID, 2)}
	gateway.Config.Handler, err = ingress.NewProduction(ingress.Dependencies{
		SubscriptionRisk: risk, AuditSettings: db,
		AllowedHost:   gateway.Listener.Addr().String(),
		Resolver:      splitOrigins{resolver, urls},
		Authorizer:    overlay{endpoint.NewServiceAuthorizer(db, subs).WithRoutingSettings(db)},
		PrivacyFilter: filter, RequestRecords: db, AuditBlobs: db,
		AccessTokenAuthenticator: ingress.ScopedAccessTokenAuthenticatorFunc(func(ctx context.Context, raw string) (contract.AccessTokenID, contract.AccessTokenServices, error) {
			token, err := manager.AuthenticateToken(ctx, raw)
			return token.ID, token.Services, err
		}),
	})
	if err != nil {
		return errors.New("ingress")
	}
	gateway.Start()
	if output.Encode(map[string]string{"control": control.URL, "gateway": gateway.URL}) != nil {
		return errors.New("ready")
	}
	// Only the parent can expire a synthetic subscription. There is no extra
	// endpoint, real account login or device clock adjustment.
	for {
		var cmd struct{ Expire, Wait contract.ServiceID }
		if err := input.Decode(&cmd); err == io.EOF {
			return nil
		} else if err != nil {
			return errors.New("command")
		}
		if cmd.Wait != "" {
			select {
			case id := <-risk.done:
				if id != cmd.Wait || output.Encode(map[string]bool{"rotated": true}) != nil {
					return errors.New("rotation receipt")
				}
			case <-time.After(8 * time.Second):
				return errors.New("missing rotation receipt")
			}
			continue
		}
		if _, ok := urls[cmd.Expire]; !ok {
			return errors.New("unrecognized account")
		}
		token, err := credentials.Get(ctx, cmd.Expire)
		if err != nil {
			return errors.New("credential")
		}
		token.ExpiresAt = time.Now().UTC().Add(-time.Hour)
		if credentials.Put(ctx, cmd.Expire, token) != nil {
			return errors.New("expire")
		}
		if output.Encode(map[string]bool{"expired": true}) != nil {
			return errors.New("ack")
		}
	}
}
