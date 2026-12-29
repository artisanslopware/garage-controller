package garage

import (
	"errors"
	"slices"
)

// HasStaging includes parameter changes, which a role-only writer must leave untouched.
func (layout ClusterLayout) HasStaging() bool {
	return len(layout.StagedRoleChanges) != 0 || layout.StagedParameters != nil
}

// StagedExactly checks that staging contains only the expected node change.
func (layout ClusterLayout) StagedExactly(change LayoutRoleChange) bool {
	if layout.StagedParameters != nil || len(layout.StagedRoleChanges) != 1 {
		return false
	}
	actual := layout.StagedRoleChanges[0]
	return actual.ID == change.ID && actual.Remove == change.Remove && actual.Zone == change.Zone && slices.Equal(actual.Tags, change.Tags) && uint64PtrEqual(actual.Capacity, change.Capacity)
}

// Applied checks the active role affected by a change without claiming unrelated roles.
func (layout ClusterLayout) Applied(change LayoutRoleChange) bool {
	role, present := layout.Role(change.ID)
	if change.Remove {
		return !present
	}
	return present && role.Zone == change.Zone && slices.Equal(role.Tags, change.Tags) && uint64PtrEqual(role.Capacity, change.Capacity)
}

// Role returns the active layout role for a node ID, if present.
func (layout ClusterLayout) Role(id string) (LayoutRole, bool) {
	for _, role := range layout.Roles {
		if role.ID == id {
			return role, true
		}
	}
	return LayoutRole{}, false
}

// RestoreStaging derives the inverse change from the active role at the original version.
func (layout ClusterLayout) RestoreStaging(baseVersion int64, change LayoutRoleChange) (LayoutRoleChange, error) {
	if layout.Version != uint64(baseVersion) || !layout.StagedExactly(change) {
		return LayoutRoleChange{}, errors.New("garage layout changed before staging could be neutralized")
	}
	if role, ok := layout.Role(change.ID); ok {
		return LayoutRoleChange{ID: role.ID, Zone: role.Zone, Tags: slices.Clone(role.Tags), Capacity: cloneUint64(role.Capacity)}, nil
	}
	return RemovalChange(change.ID), nil
}

func uint64PtrEqual(a, b *uint64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
