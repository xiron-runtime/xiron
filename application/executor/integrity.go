package executor

import "context"

// IntegrityVerifier is an optional store capability for verifying that an
// installed object's bytes still match its content-addressed identity. Stores
// that do not persist artifacts (for example, in-memory test stores) need not
// implement it.
type IntegrityVerifier interface {
	VerifyInstalled(ctx context.Context, installed *Installed) error
}

// VerifyInstalled asks the backing store to verify an installed object when it
// supports integrity verification. A nil store/object is always an error.
func VerifyInstalled(ctx context.Context, store Store, installed *Installed) error {
	if store == nil || installed == nil {
		return ErrNotFound
	}
	if verifier, ok := store.(IntegrityVerifier); ok {
		return verifier.VerifyInstalled(ctx, installed)
	}
	return nil
}
