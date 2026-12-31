package modulelock

import (
	"strings"
	"testing"
)

func TestValidateRequirementsChecksLockCoverageAndConstraint(t *testing.T) {
	lock := New()
	lock.Modules["@acme/app"] = testLockedModule("1.4.0", nil)
	if err := ValidateRequirements(lock, map[string]string{"@acme/app": "^1.0.0"}); err != nil {
		t.Fatalf("valid locked requirement rejected: %v", err)
	}
	if err := ValidateRequirements(lock, map[string]string{"@acme/missing": "^1.0.0"}); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("missing dependency error = %v", err)
	}
	if err := ValidateRequirements(lock, map[string]string{"@acme/app": "^2.0.0"}); err == nil || !strings.Contains(err.Error(), "does not satisfy") {
		t.Fatalf("constraint mismatch error = %v", err)
	}
}
