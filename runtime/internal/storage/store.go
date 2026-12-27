package storage

import (
	"context"
	"errors"
	"time"
)

// Config is the storage driver configuration. It is intentionally minimal and
// dependency-free: the storage package must not import application/config,
// which would invert the dependency direction (application depends on storage,
// not the other way around). Drivers read only the fields they need.
type Config struct {
	// Driver selects the registered storage driver ("sqlite", "postgres").
	Driver string

	// DataDir is the driver's data directory (SQLite).
	DataDir string

	// Path is an alternate data directory path (SQLite fallback).
	Path string

	// DSN is the PostgreSQL connection string.
	DSN string
}

var (
	// ErrNotFound is returned when a key or timer does not exist.
	ErrNotFound = errors.New("storage: not found")

	// ErrAlreadyExists is returned when an insert-only operation would overwrite
	// an existing record.
	ErrAlreadyExists = errors.New("storage: already exists")

	// ErrClosed is returned when an operation is attempted on a closed store.
	ErrClosed = errors.New("storage: closed")

	// ErrConflict is returned when a compare-and-swap observes a stale value.
	ErrConflict = errors.New("storage: conflict")

	// ErrTimerNotFound is returned when a timer key does not exist.
	ErrTimerNotFound = errors.New("storage: timer not found")

	// ErrTimerLeased is returned when a timer is covered by a live lease.
	ErrTimerLeased = errors.New("storage: timer leased")

	// ErrTimerOwnerEmpty is returned when a timer operation uses an empty owner.
	ErrTimerOwnerEmpty = errors.New("storage: timer owner empty")

	// ErrNestedTransaction is returned when a transaction is started re-entrantly.
	ErrNestedTransaction = errors.New("storage: nested transaction")

	// ErrTransactionActive is returned when a plain operation is attempted inside a transaction.
	ErrTransactionActive = errors.New("storage: transaction active")

	// ErrInvalidKey is returned when a key segment contains '/' or NUL.
	ErrInvalidKey = errors.New("storage: invalid key")

	// ErrUnknownDriver is returned when no driver is registered for the requested name.
	ErrUnknownDriver = errors.New("storage: unknown driver")
)

// Store is the neutral storage contract. Every backend (memory, sqlite,
// postgres, fake) implements it. The contract separates KV operations from
// timer operations and provides transactional scoping for both.
type Store interface {
	// KV operations.
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, data []byte) error
	Delete(ctx context.Context, key string) error
	CompareAndSwap(ctx context.Context, key string, old, new []byte) error
	List(ctx context.Context, prefix string) ([]string, error)

	// Transactional scoping.
	WithTx(ctx context.Context, fn func(Tx) error) error
	WithTimer(ctx context.Context, fn func(TimerTx) error) error

	// Timer operations (store-level, outside a timer transaction).
	PutTimer(ctx context.Context, timerKey string, dueAt time.Time, data []byte) error
	GetTimer(ctx context.Context, timerKey string) ([]byte, error)
	DeleteTimer(ctx context.Context, timerKey string) error
	DeleteTimerOwned(ctx context.Context, timerKey string, owner string) (bool, error)
	ListTimers(ctx context.Context, prefix string) ([]string, error)
	ClaimTimer(ctx context.Context, timerKey string, owner string, lease time.Duration) (bool, error)
	RenewTimer(ctx context.Context, timerKey string, owner string, lease time.Duration) (bool, error)
	DueTimers(ctx context.Context, now time.Time, limit int) ([]Timer, error)

	// Lifecycle.
	Ping(ctx context.Context) error
	Close() error

	// Execution owner lease and fencing. These are part of the Store contract
	// so that callers (manager, engine, reconciler) can invoke them through the
	// neutral storage interface without depending on a concrete backend.
	AcquireOwnerLease(ctx context.Context, ownerID string, role OwnerRole) (*OwnerLeaseModel, error)
	RenewOwnerLease(ctx context.Context, ownerID string, role OwnerRole) (*OwnerLeaseModel, error)
	ReleaseOwnerLease(ctx context.Context, ownerID string, expectedRevision uint64) error
	ClaimFencing(ctx context.Context, ownerID string, expectedRevision uint64) error
	ClaimFencingByOwner(ctx context.Context, ownerID string) error
}

// Tx is the transactional KV contract. It is used inside WithTx callbacks.
type Tx interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, data []byte) error
	Delete(ctx context.Context, key string) error
	CompareAndSwap(ctx context.Context, key string, old, new []byte) error
	List(ctx context.Context, prefix string) ([]string, error)
}

// KV is an alias for Tx used by execution-layer helpers that operate inside a
// transaction. It is the same contract; the distinct name documents that only
// KV operations (not timer operations) are needed.
type KV = Tx

// TimerTx is the transactional contract for timer operations. It embeds Tx so
// timer transactions can also perform KV operations atomically.
type TimerTx interface {
	Tx
	GetTimer(ctx context.Context, timerKey string) ([]byte, error)
	ClaimTimerExpected(ctx context.Context, timerKey, owner string, lease time.Duration, dueAt time.Time, data []byte) (bool, error)
	PutTimer(ctx context.Context, timerKey string, dueAt time.Time, data []byte) error
	DeleteTimer(ctx context.Context, timerKey string) error
	DeleteTimerOwned(ctx context.Context, timerKey string, owner string) (bool, error)
	// DeleteTimerOwnedBefore rejects a claimant whose lease has expired, even
	// when no other worker has reclaimed the timer yet.
	DeleteTimerOwnedBefore(ctx context.Context, timerKey, owner string, now time.Time) (bool, error)
	ListTimers(ctx context.Context, prefix string) ([]string, error)
	ClaimTimer(ctx context.Context, timerKey string, owner string, lease time.Duration) (bool, error)
	RenewTimer(ctx context.Context, timerKey string, owner string, lease time.Duration) (bool, error)
	DueTimers(ctx context.Context, now time.Time, limit int) ([]Timer, error)
}

// PrefixLister is an optional ordered, bounded key scan. After is exclusive; an empty
// cursor starts at the first key. Backends should apply the limit in the storage
// query rather than materializing the full prefix, allowing callers to page large
// ordered namespaces without unbounded result sets.
type PrefixLister interface {
	ListAfter(ctx context.Context, prefix, after string, limit int) ([]string, error)
}

// TxPrefixLister provides bounded ordered scans inside a KV transaction. After is
// exclusive; an empty cursor starts at the first key. Backends apply the limit in
// the storage query so transactional cleanup can page large namespaces safely.
type TxPrefixLister interface {
	ListAfter(ctx context.Context, prefix, after string, limit int) ([]string, error)
}

// TimerPrefixLister provides bounded ordered scans inside a timer transaction.
// It lets terminal cleanup delete large timer sets without materializing every key.
type TimerPrefixLister interface {
	ListTimersAfter(ctx context.Context, prefix, after string, limit int) ([]string, error)
}

// TimerClaimReleaser is an optional transactional capability implemented by
// timer backends that can relinquish a still-live claim without deleting the
// timer. It is intentionally separate from TimerTx so third-party timer
// implementations are not forced to implement recovery-only behavior.
type TimerClaimReleaser interface {
	ReleaseTimerClaimBefore(ctx context.Context, timerKey, owner string, now time.Time) (bool, error)
}

// Timer is a durable timer record. It is returned by DueTimers and used by
// the timer lease/fencing protocol.
type Timer struct {
	Key            string
	DueAt          time.Time
	Owner          string
	LeaseExpiresAt time.Time
	Data           []byte
}
