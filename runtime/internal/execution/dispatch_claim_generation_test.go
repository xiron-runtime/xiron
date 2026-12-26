package execution

import (
	"context"
	"testing"
	"time"
)

// TestExpiredClaimCannotCompleteReplacementBySameEngine protects the claim
// generation boundary: engine identity is shared by workers, but claim ownership
// must not be. A delayed completion from an expired worker must leave the newer
// worker's claim intact.
func TestExpiredClaimCannotCompleteReplacementBySameEngine(t *testing.T) {
	ctx := context.Background()
	raw := openSQLiteAt(t, t.TempDir())
	store := NewExecutionStore(raw)
	intent := NewDispatchIntent("execution", "capability", "attempt")
	if err := store.EnqueueDispatchIntent(ctx, intent); err != nil {
		t.Fatalf("enqueue dispatch intent: %v", err)
	}

	engineOwner := "engine-shared"
	oldClaim := engineOwner + "/claim-old"
	newClaim := engineOwner + "/claim-new"
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, oldClaim, 10*time.Millisecond); err != nil || !won {
		t.Fatalf("claim old generation = won %v, err %v; want success", won, err)
	}
	expiryDeadline := time.Now().Add(time.Second)
	for {
		current, err := readDispatchIntent(t, raw, intent)
		if err != nil {
			t.Fatalf("read expiring claim: %v", err)
		}
		if current.LeaseExpiresAt != nil && !current.LeaseExpiresAt.After(time.Now().UTC()) {
			break
		}
		if time.Now().After(expiryDeadline) {
			t.Fatalf("old claim did not expire before deadline: %v", current.LeaseExpiresAt)
		}
		time.Sleep(time.Millisecond)
	}
	if _, won, err := store.ClaimDispatchIntent(ctx, intent, newClaim, time.Minute); err != nil || !won {
		t.Fatalf("claim replacement generation = won %v, err %v; want success", won, err)
	}

	if err := store.CompleteDispatchIntent(ctx, intent.ExecutionID, intent.CapabilityID, intent.AttemptID, oldClaim); err != nil {
		t.Fatalf("complete stale claim: %v", err)
	}
	current, err := readDispatchIntent(t, raw, intent)
	if err != nil {
		t.Fatalf("read replacement claim: %v", err)
	}
	if current.Owner != newClaim {
		t.Fatalf("replacement owner = %q, want %q", current.Owner, newClaim)
	}
	if current.LeaseExpiresAt == nil || !current.LeaseExpiresAt.After(time.Now().UTC()) {
		t.Fatalf("replacement lease is missing or expired: %v", current.LeaseExpiresAt)
	}
}
