// Package layout implements single-node Garage layout normalization, validation, and transition decisions.
package layout

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

// NormalizeSpec converts a single-node GarageLayout spec to a deterministic Garage role.
func NormalizeSpec(id string, spec v1alpha1.GarageLayoutSpec) (garage.LayoutRole, error) {
	if spec.Zone == "" {
		return garage.LayoutRole{}, fmt.Errorf("layout zone for node %q is required", id)
	}
	if spec.Capacity == nil {
		return garage.LayoutRole{}, fmt.Errorf("layout capacity for node %q is required", id)
	}
	capacity, err := QuantityBytes(spec.Capacity)
	if err != nil {
		return garage.LayoutRole{}, fmt.Errorf("normalize Garage role %q: %w", id, err)
	}
	bytes := uint64(capacity)
	return garage.LayoutRole{
		ID:       id,
		Zone:     spec.Zone,
		Tags:     NormalizeTags(spec.Tags),
		Capacity: &bytes,
	}, nil
}

// NormalizeTags sorts and de-duplicates tags for an assignment.
func NormalizeTags(tags []string) []string {
	normalized := slices.Clone(tags)
	if normalized == nil {
		normalized = []string{}
	}
	slices.Sort(normalized)
	return slices.Compact(normalized)
}

// QuantityBytes converts an exact Kubernetes storage quantity to signed bytes.
func QuantityBytes(quantity *resource.Quantity) (int64, error) {
	if quantity == nil {
		return 0, errors.New("capacity is required")
	}
	decimal := quantity.AsDec()
	value := new(big.Int).Set(decimal.UnscaledBig())
	scale := int64(decimal.Scale())
	if scale > 0 {
		divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)
		remainder := new(big.Int)
		value.QuoRem(value, divisor, remainder)
		if remainder.Sign() != 0 {
			return 0, fmt.Errorf("capacity %q is not an exact whole number of bytes", quantity.String())
		}
	} else if scale < 0 {
		value.Mul(value, new(big.Int).Exp(big.NewInt(10), big.NewInt(-scale), nil))
	}
	if !value.IsInt64() {
		return 0, fmt.Errorf("capacity %q is outside the signed 64-bit byte range", quantity.String())
	}
	intValue := value.Int64()
	if intValue < 0 {
		return 0, fmt.Errorf("capacity %q is negative", quantity.String())
	}
	return intValue, nil
}

// Assignment preserves tag order and rejects capacities outside the CRD range.
func Assignment(role garage.LayoutRole) (v1alpha1.GarageLayoutAssignment, error) {
	if role.Capacity == nil {
		return v1alpha1.GarageLayoutAssignment{}, fmt.Errorf("garage role %q requires capacity", role.ID)
	}
	if *role.Capacity > math.MaxInt64 {
		return v1alpha1.GarageLayoutAssignment{}, fmt.Errorf("garage role capacity %d exceeds MaxInt64", *role.Capacity)
	}
	return v1alpha1.GarageLayoutAssignment{
		ID:       role.ID,
		Zone:     role.Zone,
		Tags:     append([]string{}, role.Tags...),
		Capacity: int64(*role.Capacity),
	}, nil
}

// AssignmentMatchesSpec verifies that an assignment matches the normalized GarageLayout spec for nodeID.
func AssignmentMatchesSpec(nodeID string, spec v1alpha1.GarageLayoutSpec, assignment v1alpha1.GarageLayoutAssignment) error {
	role, err := NormalizeSpec(nodeID, spec)
	if err != nil {
		return err
	}
	expected, err := Assignment(role)
	if err != nil {
		return err
	}
	if assignment.ID != expected.ID ||
		assignment.Zone != expected.Zone ||
		assignment.Capacity != expected.Capacity ||
		!slices.Equal(assignment.Tags, expected.Tags) {
		return errors.New("pending layout assignment does not match the current declaration")
	}
	return nil
}

// RoleChange translates an authorized single-node assignment into a Garage role change.
func RoleChange(assignment v1alpha1.GarageLayoutAssignment) (garage.LayoutRoleChange, error) {
	if assignment.ID == "" {
		return garage.LayoutRoleChange{}, errors.New("layout assignment requires a node ID")
	}
	if assignment.Zone == "" {
		return garage.LayoutRoleChange{}, errors.New("layout assignment requires a zone")
	}
	if assignment.Capacity < 0 {
		return garage.LayoutRoleChange{}, fmt.Errorf("layout assignment capacity %d must not be negative", assignment.Capacity)
	}
	tags := slices.Clone(assignment.Tags)
	if tags == nil {
		tags = []string{}
	}
	return garage.LayoutRoleChange{
		ID:       assignment.ID,
		Zone:     assignment.Zone,
		Tags:     tags,
		Capacity: ptr.To(uint64(assignment.Capacity)),
	}, nil
}

// SingleNodeViolation records why a Garage cluster status violates single-node invariants.
type SingleNodeViolation struct {
	Reason  string
	Message string
}

func (e *SingleNodeViolation) Error() string {
	return e.Message
}

// ValidateSingleNode verifies that Garage exposes one online node matching pinned and pending identities.
func ValidateSingleNode(status garage.ClusterStatus, pinnedNodeID, intentNodeID string) (garage.Node, error) {
	if len(status.Nodes) != 1 {
		return garage.Node{}, &SingleNodeViolation{
			Reason:  "UnsupportedTopology",
			Message: fmt.Sprintf("garage-controller supports a single-node Garage installation, found %d nodes.", len(status.Nodes)),
		}
	}
	node := status.Nodes[0]
	if pinnedNodeID != "" && pinnedNodeID != node.ID {
		return garage.Node{}, &SingleNodeViolation{
			Reason:  "NodeIdentityChanged",
			Message: fmt.Sprintf("Garage node identity changed from %q to %q.", pinnedNodeID, node.ID),
		}
	}
	if intentNodeID != "" && intentNodeID != node.ID {
		return garage.Node{}, &SingleNodeViolation{
			Reason:  "NodeIdentityChanged",
			Message: fmt.Sprintf("Pending layout intent targets node %q, but Garage reported %q.", intentNodeID, node.ID),
		}
	}
	if !node.IsUp {
		return garage.Node{}, &SingleNodeViolation{
			Reason:  "NodeUnavailable",
			Message: fmt.Sprintf("Garage node %q is offline.", node.ID),
		}
	}
	return node, nil
}

// ValidateObservation checks that status and layout snapshots agree on version and assigned role presence.
func ValidateObservation(status garage.ClusterStatus, node garage.Node, observed garage.ClusterLayout) error {
	if observed.Version != status.LayoutVersion {
		return fmt.Errorf("garage status reported layout version %d but layout read returned %d", status.LayoutVersion, observed.Version)
	}
	if _, present := observed.Role(node.ID); node.Role != nil && !present {
		return fmt.Errorf("garage status reported an assigned role for node %q but layout version %d reported it absent", node.ID, observed.Version)
	}
	return nil
}

// ShouldInvalidateOwnership reports whether a consistent observation confirms that an owned role disappeared.
func ShouldInvalidateOwnership(owned bool, pinnedNodeID string, status garage.ClusterStatus, observed garage.ClusterLayout) bool {
	if !owned || observed.Version != status.LayoutVersion {
		return false
	}
	node, err := ValidateSingleNode(status, pinnedNodeID, "")
	if err != nil || node.Role != nil {
		return false
	}
	_, present := observed.Role(node.ID)
	return !present
}

// ValidateStatus checks cross-field invariants on persisted GarageLayout status before any writer mutates Garage.
func ValidateStatus(generation int64, status *v1alpha1.GarageLayoutStatus) error {
	if status.Owned && status.NodeID == "" {
		return errors.New("status.owned cannot be true without status.nodeID")
	}
	if status.Version != nil && *status.Version < 0 {
		return errors.New("status.version cannot be negative")
	}
	if status.PendingIntent != nil {
		if status.Rejection != nil {
			return errors.New("status cannot set both pendingIntent and rejection")
		}
		intent := status.PendingIntent
		if intent.Generation < 0 || intent.Generation > generation {
			return fmt.Errorf("status.pendingIntent.generation %d cannot exceed metadata.generation %d", intent.Generation, generation)
		}
		switch intent.Writer {
		case v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentWriterBootstrap:
		default:
			return fmt.Errorf("status.pendingIntent.writer %q is invalid", intent.Writer)
		}
		switch intent.Phase {
		case v1alpha1.GarageLayoutIntentPhasePrepared, v1alpha1.GarageLayoutIntentPhaseDispatched:
		default:
			return fmt.Errorf("status.pendingIntent.phase %q is invalid", intent.Phase)
		}
		switch intent.Action {
		case v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentActionCompensate:
		default:
			return fmt.Errorf("status.pendingIntent.action %q is invalid", intent.Action)
		}
		if intent.BaseVersion < 0 {
			return errors.New("status.pendingIntent.baseVersion cannot be negative")
		}
		if intent.Assignment.ID == "" || intent.Assignment.Zone == "" || intent.Assignment.Capacity < 0 {
			return errors.New("status.pendingIntent.assignment requires non-empty id, zone, and non-negative capacity")
		}
	}
	return nil
}
