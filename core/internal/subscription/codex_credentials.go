package subscription

import (
	"context"

	"github.com/QuantumNous/astrlink/core/contract"
	"github.com/QuantumNous/astrlink/core/internal/accountauth"
)

// Only the Codex token source uses this view. Explicit sign-in can replace
// the account, so it must keep using the underlying credential store.
type codexCredentials struct {
	accountauth.AccountCredentialStore
	manager *Manager
}

// The public account and the sealed credential are separate records. Recheck
// the association after a read and again before persisting a rotation. Neither
// the token source nor the manager holds its lock across credential I/O.
func (s codexCredentials) check(ctx context.Context, id contract.ServiceID, subject string) error {
	account, err := s.manager.Get(ctx, id)
	if err != nil || account.ID != id || account.Provider != contract.SubscriptionProviderOpenAICodex || account.Status != contract.SubscriptionStatusConnected {
		return accountauth.ErrTokenSourceInvalidated
	}
	// Legacy registrations with no recorded subject cannot attest identity.
	// A recorded subject, however, must match even if the credential omits it.
	if account.ProviderAccountID != "" && account.ProviderAccountID != subject {
		return accountauth.ErrTokenSourceInvalidated
	}
	return nil
}

func (s codexCredentials) Get(ctx context.Context, id contract.ServiceID) (accountauth.AccountTokens, error) {
	tokens, err := s.AccountCredentialStore.Get(ctx, id)
	if err != nil {
		return accountauth.AccountTokens{}, err
	}
	if err := s.check(ctx, id, tokens.AccountID); err != nil {
		return accountauth.AccountTokens{}, err
	}
	return tokens, nil
}

func (s codexCredentials) Put(ctx context.Context, id contract.ServiceID, tokens accountauth.AccountTokens) error {
	if err := s.check(ctx, id, tokens.AccountID); err != nil {
		return err
	}
	return s.AccountCredentialStore.Put(ctx, id, tokens)
}
