package accountauth

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/QuantumNous/astrlink/core/contract"
)

// ErrTokenSourceInvalidated reports that the account generation was retired.
var ErrTokenSourceInvalidated = errors.New("subscription account credentials are inactive")

// TokenSource returns a valid access token, refreshing with singleflight when
// the stored token is inside the refresh skew window or already expired.
type TokenSource struct {
	mu         sync.Mutex
	inflight   map[contract.SubscriptionAccountID]*refreshCall
	lifecycles map[contract.SubscriptionAccountID]tokenLifecycle
	store      AccountCredentialStore
	client     *TokenClient
	skew       time.Duration
	now        func() time.Time
	onRotated  func(context.Context, contract.SubscriptionAccountID, AccountTokens) error
	onInvalid  func(context.Context, contract.SubscriptionAccountID, error) error
}

type tokenLifecycle struct {
	rotation    uint64
	generation  uint64
	invalidated bool
}

type refreshCall struct {
	persisted  bool
	done       chan struct{}
	generation uint64
	tokens     AccountTokens
	err        error
}

func NewTokenSource(store AccountCredentialStore, client *TokenClient, skew time.Duration, now func() time.Time) *TokenSource {
	if now == nil {
		now = time.Now
	}
	if skew <= 0 {
		skew = DefaultRefreshSkew
	}
	return &TokenSource{
		inflight:   make(map[contract.SubscriptionAccountID]*refreshCall),
		lifecycles: make(map[contract.SubscriptionAccountID]tokenLifecycle),
		store:      store,
		client:     client,
		skew:       skew,
		now:        now,
	}
}

func (source *TokenSource) SetHooks(
	onRotated func(context.Context, contract.SubscriptionAccountID, AccountTokens) error,
	onInvalid func(context.Context, contract.SubscriptionAccountID, error) error,
) {
	source.onRotated = onRotated
	source.onInvalid = onInvalid
}

// Invalidate prevents new token reads or refreshes for accountID. If a refresh
// has already registered, it waits for that refresh to finish without holding
// source.mu. Callers can therefore safely delete the credential after this
// method returns, including when invalidation races with the credential Put.
func (source *TokenSource) Invalidate(accountID contract.SubscriptionAccountID) {
	source.mu.Lock()
	lifecycle := source.lifecycles[accountID]
	lifecycle.generation++
	lifecycle.invalidated = true
	source.lifecycles[accountID] = lifecycle
	call := source.inflight[accountID]
	source.mu.Unlock()

	if call != nil {
		<-call.done
	}
}

// Activate clears the invalidation tombstone after credentials from a
// successful explicit authorization have been persisted. Callers replacing
// credentials must first use Invalidate to quiesce an older refresh.
func (source *TokenSource) Activate(accountID contract.SubscriptionAccountID) {
	source.mu.Lock()
	defer source.mu.Unlock()
	lifecycle := source.lifecycles[accountID]
	lifecycle.generation++
	lifecycle.invalidated = false
	source.lifecycles[accountID] = lifecycle
}

func (source *TokenSource) AccessToken(ctx context.Context, accountID contract.SubscriptionAccountID) (AccountTokens, error) {
	tokens, _, err := source.token(ctx, accountID, nil)
	return tokens, err
}

// RefreshRejected refreshes accountID after the provider rejected
// rejectedAccessToken. Callers holding the same rejected token share one
// refresh, and nothing is refreshed once the stored token has already rotated.
func (source *TokenSource) RefreshRejected(ctx context.Context, accountID contract.SubscriptionAccountID, rejectedAccessToken string) (bool, error) {
	_, rotated, err := source.token(ctx, accountID, &rejectedAccessToken)
	return rotated, err
}

// Pin the authorization before resolving the proxy. A rotation may be reread
// within this generation, but a replacement authorization cannot be adopted.
func (source *TokenSource) token(ctx context.Context, id contract.SubscriptionAccountID, rejected *string) (AccountTokens, bool, error) {
	before := source.lifecycle(id)
	if before.invalidated {
		return AccountTokens{}, false, ErrTokenSourceInvalidated
	}
	if source.client.config.ResolveProxy != nil {
		var err error
		ctx, err = source.client.config.ResolveProxy(ctx, id)
		if err != nil {
			return AccountTokens{}, false, err
		}
		if source.lifecycle(id).generation != before.generation {
			return AccountTokens{}, false, ErrTokenSourceInvalidated
		}
	}
	for {
		current, err := source.store.Get(ctx, id)
		if err != nil {
			return AccountTokens{}, false, err
		}
		var needsRefresh bool
		if rejected != nil {
			needsRefresh = *rejected != "" && current.AccessToken == *rejected
		} else {
			needsRefresh = !source.now().Add(source.skew).Before(current.ExpiresAt)
		}

		// Check the snapshot and join or register a flight under the same
		// lock. An entire rotation can finish during Get, leaving no flight.
		source.mu.Lock()
		lifecycle := source.lifecycles[id]
		if lifecycle.invalidated || lifecycle.generation != before.generation {
			source.mu.Unlock()
			return AccountTokens{}, false, ErrTokenSourceInvalidated
		}
		if lifecycle.rotation != before.rotation {
			source.mu.Unlock()
			before = lifecycle
			continue
		}
		if !needsRefresh {
			source.mu.Unlock()
			return current, false, nil
		}
		if call := source.inflight[id]; call != nil {
			source.mu.Unlock()
			tokens, err := waitForRefresh(ctx, call)
			return tokens, err == nil, err
		}
		call := &refreshCall{done: make(chan struct{}), generation: lifecycle.generation}
		source.inflight[id] = call
		source.mu.Unlock()
		tokens, err := source.refresh(ctx, id, current, call)
		return tokens, err == nil, err
	}
}

func (source *TokenSource) refresh(ctx context.Context, accountID contract.SubscriptionAccountID, current AccountTokens, call *refreshCall) (AccountTokens, error) {
	refreshed, err := source.client.RefreshAccount(ctx, current)
	if err != nil {
		if errors.Is(err, ErrInvalidGrant) {
			source.markInvalidated(accountID)
			if source.onInvalid != nil {
				_ = source.onInvalid(ctx, accountID, err)
			}
		}
		return source.finishRefresh(accountID, call, AccountTokens{}, err)
	}
	if !source.refreshCanPersist(accountID, call) {
		return source.finishRefresh(
			accountID,
			call,
			AccountTokens{},
			ErrTokenSourceInvalidated,
		)
	}
	if refreshed.RefreshToken == "" {
		refreshed.RefreshToken = current.RefreshToken
	}
	// A refresh can supply a previously unknown subject, but changing a
	// known provider identity requires a separate authorization.
	if refreshed.AccountID == "" {
		refreshed.AccountID = current.AccountID
	} else if current.AccountID != "" && current.AccountID != refreshed.AccountID {
		return source.finishRefresh(accountID, call, AccountTokens{}, errors.New("subscription identity changed during refresh"))
	}
	refreshed.ProjectID, refreshed.PlanType = current.ProjectID, current.PlanType
	if refreshed.Region == "" {
		refreshed.Region = current.Region
	}
	if err := source.store.Put(ctx, accountID, refreshed); err != nil {
		return source.finishRefresh(accountID, call, AccountTokens{}, err)
	}
	// Even a failing metadata hook cannot undo the credential rotation.
	call.persisted = true
	if source.onRotated != nil {
		if err := source.onRotated(ctx, accountID, refreshed); err != nil {
			return source.finishRefresh(
				accountID,
				call,
				AccountTokens{},
				fmt.Errorf("persist rotated token metadata: %w", err),
			)
		}
	}
	return source.finishRefresh(accountID, call, refreshed, nil)
}

func (source *TokenSource) lifecycle(accountID contract.SubscriptionAccountID) tokenLifecycle {
	source.mu.Lock()
	defer source.mu.Unlock()
	return source.lifecycles[accountID]
}

func (source *TokenSource) markInvalidated(accountID contract.SubscriptionAccountID) {
	source.mu.Lock()
	defer source.mu.Unlock()
	lifecycle := source.lifecycles[accountID]
	lifecycle.generation++
	lifecycle.invalidated = true
	source.lifecycles[accountID] = lifecycle
}

func (source *TokenSource) refreshCanPersist(
	accountID contract.SubscriptionAccountID,
	call *refreshCall,
) bool {
	source.mu.Lock()
	defer source.mu.Unlock()
	lifecycle := source.lifecycles[accountID]
	return !lifecycle.invalidated &&
		lifecycle.generation == call.generation &&
		source.inflight[accountID] == call
}

func (source *TokenSource) finishRefresh(
	accountID contract.SubscriptionAccountID,
	call *refreshCall,
	tokens AccountTokens,
	err error,
) (AccountTokens, error) {
	source.mu.Lock()
	lifecycle := source.lifecycles[accountID]
	if lifecycle.invalidated || lifecycle.generation != call.generation {
		tokens = AccountTokens{}
		if err == nil {
			err = ErrTokenSourceInvalidated
		}
	}
	if err != nil {
		tokens = AccountTokens{}
	}
	if call.persisted {
		lifecycle.rotation++
		source.lifecycles[accountID] = lifecycle
	}
	call.tokens = tokens
	call.err = err
	if source.inflight[accountID] == call {
		delete(source.inflight, accountID)
	}
	close(call.done)
	source.mu.Unlock()

	if err != nil {
		return AccountTokens{}, err
	}
	return tokens, nil
}

func waitForRefresh(ctx context.Context, call *refreshCall) (AccountTokens, error) {
	select {
	case <-ctx.Done():
		return AccountTokens{}, ctx.Err()
	case <-call.done:
		return call.tokens, call.err
	}
}
