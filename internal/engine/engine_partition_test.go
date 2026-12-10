package engine

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSubtractKeys_ExcludesTransientAndPermanent(t *testing.T) {
	all := []string{"a", "b", "c", "d", "e"}
	permanent := []string{"b"}
	transient := map[string]bool{"d": true}

	got := subtractKeys(all, permanent, transient)
	assert.ElementsMatch(t, []string{"a", "c", "e"}, got)
}

func TestSubtractKeys_CappedKeysRemainInTransient(t *testing.T) {
	// Issue #2: capped keys must stay in transientKeys so subtractKeys
	// excludes them from successKeys. Previously, enforceRetryCap removed
	// them from transientKeys, causing them to land in successKeys and
	// overwrite the DLQ TTL.
	all := []string{"ok1", "ok2", "transient1", "capped1", "perm1"}
	permanent := []string{"perm1"}
	transient := map[string]bool{
		"transient1": true,
		"capped1":    true, // capped key stays in transient after enforceRetryCap
	}

	success := subtractKeys(all, permanent, transient)
	assert.ElementsMatch(t, []string{"ok1", "ok2"}, success)
	assert.NotContains(t, success, "capped1",
		"capped keys must not appear in successKeys — they would overwrite DLQ TTL")
}

func TestSubtractKeys_Empty(t *testing.T) {
	got := subtractKeys(nil, nil, nil)
	assert.Empty(t, got)
}

func TestSubtractKeys_AllFailed(t *testing.T) {
	all := []string{"a", "b"}
	permanent := []string{"a"}
	transient := map[string]bool{"b": true}

	got := subtractKeys(all, permanent, transient)
	assert.Empty(t, got)
}
