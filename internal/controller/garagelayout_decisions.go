package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	layoutRetryPlacementAnnotation = "garage.artisanslopware.github.io/retry-placement"
	layoutRejectionInputKind       = "input"
	layoutRejectionPlacementKind   = "placement"
)

type layoutSpecState struct {
	Generation     int64
	Spec           v1alpha1.GarageLayoutSpec
	RetryPlacement string
	HasFinalizer   bool
	NodeID         string
	Owned          bool
	Rejection      *v1alpha1.GarageLayoutRejection
	ReadyCondition *metav1.Condition
}

type layoutSpecActionKind int

const (
	layoutSpecActionReportCondition layoutSpecActionKind = iota
	layoutSpecActionAdopt
	layoutSpecActionClearRejectionAndReady
	layoutSpecActionReleaseFinalizer
	layoutSpecActionSuppressRejection
	layoutSpecActionPrepareStage
)

type layoutSpecDecision struct {
	kind             layoutSpecActionKind
	conditionStatus  metav1.ConditionStatus
	reason           string
	message          string
	updateCondition  bool
	releaseFinalizer bool
	assignment       v1alpha1.GarageLayoutAssignment
}

func stateFromLayoutSpec(layout *v1alpha1.GarageLayout) layoutSpecState {
	return layoutSpecState{
		Generation:     layout.Generation,
		Spec:           layout.Spec,
		RetryPlacement: layout.Annotations[layoutRetryPlacementAnnotation],
		HasFinalizer:   controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer),
		NodeID:         layout.Status.NodeID,
		Owned:          layout.Status.Owned,
		Rejection:      layout.Status.Rejection,
		ReadyCondition: meta.FindStatusCondition(layout.Status.Conditions, readyConditionType),
	}
}

func isLayoutRejectionActive(
	rejection *v1alpha1.GarageLayoutRejection,
	generation int64,
	assignment v1alpha1.GarageLayoutAssignment,
	retryPlacement string,
	node garage.Node,
	observed garage.ClusterLayout,
) (bool, error) {
	if rejection == nil || rejection.Generation != generation || rejection.BaseVersion != int64(observed.Version) {
		return false, nil
	}
	digest, err := layoutRejectionDigest(assignment, layoutRejectionKind(rejection), retryPlacement, node, observed)
	if err != nil {
		return false, err
	}
	return rejection.Digest == digest, nil
}

func decideLayoutSpec(state layoutSpecState, node garage.Node, observed garage.ClusterLayout) (layoutSpecDecision, error) {
	if observed.HasStaging() {
		return layoutSpecDecision{
			kind:            layoutSpecActionReportCondition,
			conditionStatus: metav1.ConditionFalse,
			reason:          "LayoutConflict",
			message:         "Garage contains staged layout changes without an attributable pending intent.",
		}, nil
	}
	desired, err := layoutdomain.NormalizeSpec(node.ID, state.Spec)
	if err != nil {
		return layoutSpecDecision{
			kind:            layoutSpecActionReportCondition,
			conditionStatus: metav1.ConditionFalse,
			reason:          "InvalidLayoutSpec",
			message:         err.Error(),
		}, nil
	}

	currentRole, present := observed.Role(node.ID)
	owned := state.Owned && state.NodeID == node.ID
	if present && !owned {
		if state.Spec.Adopt && state.NodeID == "" {
			return layoutSpecDecision{kind: layoutSpecActionAdopt}, nil
		}
		return layoutSpecDecision{
			kind:            layoutSpecActionReportCondition,
			conditionStatus: metav1.ConditionFalse,
			reason:          "OwnershipConflict",
			message:         fmt.Sprintf("node %q is already assigned in Garage but is not owned by this resource", node.ID),
		}, nil
	}

	if present && layoutRolesEqual(currentRole, desired) {
		if state.Rejection != nil {
			return layoutSpecDecision{kind: layoutSpecActionClearRejectionAndReady}, nil
		}
		if state.HasFinalizer {
			return layoutSpecDecision{kind: layoutSpecActionReleaseFinalizer}, nil
		}
		return layoutSpecDecision{
			kind:            layoutSpecActionReportCondition,
			conditionStatus: metav1.ConditionTrue,
			reason:          "LayoutReady",
			message:         "Garage layout matches the declaration.",
		}, nil
	}

	assignment, err := layoutdomain.Assignment(desired)
	if err != nil {
		return layoutSpecDecision{
			kind:            layoutSpecActionReportCondition,
			conditionStatus: metav1.ConditionFalse,
			reason:          "InvalidLayoutSpec",
			message:         err.Error(),
		}, nil
	}

	suppressed, err := isLayoutRejectionActive(state.Rejection, state.Generation, assignment, state.RetryPlacement, node, observed)
	if err != nil {
		return layoutSpecDecision{}, err
	}
	if suppressed {
		condition := state.ReadyCondition
		needsCondition := condition == nil ||
			condition.Status != metav1.ConditionFalse ||
			condition.Reason != state.Rejection.Reason ||
			condition.ObservedGeneration != state.Generation
		return layoutSpecDecision{
			kind:             layoutSpecActionSuppressRejection,
			updateCondition:  needsCondition,
			reason:           state.Rejection.Reason,
			message:          layoutRejectionMessage(state.Rejection.Reason),
			releaseFinalizer: state.HasFinalizer,
		}, nil
	}

	return layoutSpecDecision{
		kind:       layoutSpecActionPrepareStage,
		assignment: assignment,
	}, nil
}

func isBootstrapConditionReason(reason string) bool {
	switch reason {
	case "BootstrapLayoutPending", "BootstrapLayoutCompensating", "BootstrapLayoutDispatched", "LayoutRejected", "PlacementRejected", "LayoutWriteUncertain", "LayoutConflict":
		return true
	default:
		return false
	}
}

func layoutRolesEqual(current, desired garage.LayoutRole) bool {
	return current.Zone == desired.Zone && slices.Equal(sortedTags(current.Tags), sortedTags(desired.Tags)) && ptr.Equal(current.Capacity, desired.Capacity)
}

func sortedTags(tags []string) []string {
	sorted := slices.Clone(tags)
	slices.Sort(sorted)
	return sorted
}

func layoutVersion(version uint64) (int64, error) {
	if version > math.MaxInt64 {
		return 0, fmt.Errorf("garage layout version %d exceeds MaxInt64", version)
	}
	return int64(version), nil
}

func int64PointerFromVersion(version uint64) *int64 {
	value, err := layoutVersion(version)
	if err != nil {
		return nil
	}
	return &value
}

func layoutRejectionDigest(assignment v1alpha1.GarageLayoutAssignment, kind string, retryPlacement string, node garage.Node, observed garage.ClusterLayout) (string, error) {
	data, err := json.Marshal(struct {
		Assignment v1alpha1.GarageLayoutAssignment `json:"assignment"`
		Kind       string                          `json:"kind"`
		Retry      string                          `json:"retryPlacement"`
		Node       garage.Node                     `json:"node"`
		Parameters json.RawMessage                 `json:"parameters"`
	}{Assignment: assignment, Kind: kind, Retry: retryPlacement, Node: node, Parameters: observed.Parameters.ZoneRedundancy})
	if err != nil {
		return "", fmt.Errorf("digest layout rejection inputs: %w", err)
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func layoutRejectionKind(rejection *v1alpha1.GarageLayoutRejection) string {
	if rejection == nil {
		return ""
	}
	switch rejection.Reason {
	case "LayoutRejected":
		return layoutRejectionInputKind
	case "PlacementRejected":
		return layoutRejectionPlacementKind
	default:
		return ""
	}
}

func layoutRejectionMessage(reason string) string {
	switch reason {
	case "PlacementRejected":
		return "Garage rejected the placement computation; staging was neutralized."
	default:
		return "Garage rejected the layout assignment; update the declaration or cluster state before retrying."
	}
}
