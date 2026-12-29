package layout

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

var testNodeID = strings.Repeat("a", 64)

func TestNormalizeRoleCapacityBoundaries(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name      string
		quantity  string
		want      int64
		wantError bool
	}{
		{name: "missing", wantError: true},
		{name: "binary quantity", quantity: "100Gi", want: 107374182400},
		{name: "decimal backed integer", quantity: "9007199254740993", want: 9007199254740993},
		{name: "trailing decimal zeros", quantity: "1.000", want: 1},
		{name: "maximum", quantity: "9223372036854775807", want: 9223372036854775807},
		{name: "fractional byte", quantity: "1.5", wantError: true},
		{name: "negative", quantity: "-1", wantError: true},
		{name: "out of range", quantity: "9223372036854775808", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var quantity *resource.Quantity
			if test.quantity != "" {
				parsed := resource.MustParse(test.quantity)
				quantity = &parsed
			}
			got, err := QuantityBytes(quantity)
			if (err != nil) != test.wantError {
				t.Fatalf("QuantityBytes() error = %v", err)
			}
			if !test.wantError && got != test.want {
				t.Fatalf("QuantityBytes() = %d, want %d", got, test.want)
			}
		})
	}
}

func TestAssignmentPreservesObservedTags(t *testing.T) {
	t.Parallel()

	role := garage.LayoutRole{ID: testNodeID, Zone: "dc1", Tags: []string{"slow", "slow", "fast"}, Capacity: ptr.To(uint64(1024))}
	assignment, err := Assignment(role)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(assignment.Tags, role.Tags) || assignment.Capacity != 1024 {
		t.Fatalf("assignment = %#v, want tags %#v", assignment, role.Tags)
	}

	assignment, err = Assignment(garage.LayoutRole{ID: role.ID, Zone: role.Zone, Capacity: ptr.To(uint64(0))})
	if err != nil {
		t.Fatal(err)
	}
	if assignment.Tags == nil {
		t.Fatal("tags = nil, want an empty array")
	}
}

func TestNormalizeTagsReturnsAnExplicitEmptyArray(t *testing.T) {
	got := NormalizeTags(nil)
	if got == nil || len(got) != 0 {
		t.Fatalf("NormalizeTags(nil) = %#v, want a non-nil empty slice", got)
	}
}

func TestNormalizeSpecRequiresZoneAndCapacity(t *testing.T) {
	t.Parallel()

	capacity := resource.MustParse("100Gi")
	got, err := NormalizeSpec(testNodeID, v1alpha1.GarageLayoutSpec{
		Zone:     "dc1",
		Capacity: &capacity,
		Tags:     []string{"b", "a", "b"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != testNodeID || got.Zone != "dc1" || !reflect.DeepEqual(got.Tags, []string{"a", "b"}) || got.Capacity == nil || *got.Capacity != 107374182400 {
		t.Fatalf("NormalizeSpec() = %#v", got)
	}
	if _, err := NormalizeSpec(testNodeID, v1alpha1.GarageLayoutSpec{Zone: "dc1"}); err == nil {
		t.Fatal("expected error for missing capacity")
	}
	if _, err := NormalizeSpec(testNodeID, v1alpha1.GarageLayoutSpec{Capacity: &capacity}); err == nil {
		t.Fatal("expected error for missing zone")
	}
}

func TestValidateSingleNode(t *testing.T) {
	t.Parallel()

	peerID := strings.Repeat("b", 64)
	validNode := garage.Node{ID: testNodeID, IsUp: true}
	got, err := ValidateSingleNode(garage.ClusterStatus{Nodes: []garage.Node{validNode}}, testNodeID, testNodeID)
	if err != nil || got.ID != testNodeID {
		t.Fatalf("ValidateSingleNode(valid) = %#v, %v", got, err)
	}
	for _, tc := range []struct {
		name         string
		nodes        []garage.Node
		pinnedNodeID string
		intentNodeID string
		wantReason   string
	}{
		{name: "no nodes", nodes: nil, wantReason: "UnsupportedTopology"},
		{name: "multi-node", nodes: []garage.Node{validNode, {ID: peerID, IsUp: true}}, wantReason: "UnsupportedTopology"},
		{name: "pinned mismatch", nodes: []garage.Node{{ID: peerID, IsUp: true}}, pinnedNodeID: testNodeID, wantReason: "NodeIdentityChanged"},
		{name: "intent mismatch", nodes: []garage.Node{{ID: peerID, IsUp: true}}, intentNodeID: testNodeID, wantReason: "NodeIdentityChanged"},
		{name: "offline node", nodes: []garage.Node{{ID: testNodeID, IsUp: false}}, pinnedNodeID: testNodeID, wantReason: "NodeUnavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateSingleNode(garage.ClusterStatus{Nodes: tc.nodes}, tc.pinnedNodeID, tc.intentNodeID)
			var violation *SingleNodeViolation
			if !errors.As(err, &violation) || violation.Reason != tc.wantReason {
				t.Fatalf("err = %#v, want SingleNodeViolation(%q)", err, tc.wantReason)
			}
		})
	}
}

func TestShouldInvalidateOwnership(t *testing.T) {
	t.Parallel()

	peerID := strings.Repeat("b", 64)
	onlineNode := garage.Node{ID: testNodeID, IsUp: true}
	activeRole := garage.LayoutRole{ID: testNodeID, Zone: "dc1", Tags: []string{}, Capacity: ptr.To(uint64(1024))}

	for _, tc := range []struct {
		name         string
		owned        bool
		pinnedNodeID string
		status       garage.ClusterStatus
		observed     garage.ClusterLayout
		want         bool
	}{
		{
			name:         "not owned",
			owned:        false,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{onlineNode}},
			observed:     garage.ClusterLayout{Version: 1},
			want:         false,
		},
		{
			name:         "inconsistent versions",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{onlineNode}},
			observed:     garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{activeRole}},
			want:         false,
		},
		{
			name:         "wrong node identity",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: peerID, IsUp: true}}},
			observed:     garage.ClusterLayout{Version: 0},
			want:         false,
		},
		{
			name:         "no nodes",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 0},
			observed:     garage.ClusterLayout{Version: 0},
			want:         false,
		},
		{
			name:         "multi-node",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{onlineNode, {ID: peerID, IsUp: true}}},
			observed:     garage.ClusterLayout{Version: 1},
			want:         false,
		},
		{
			name:         "offline node",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: testNodeID, IsUp: false}}},
			observed:     garage.ClusterLayout{Version: 0},
			want:         false,
		},
		{
			name:         "role still present",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{onlineNode}},
			observed:     garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{activeRole}},
			want:         false,
		},
		{
			name:         "contradictory same-version node role in status",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: testNodeID, IsUp: true, Role: &activeRole}}},
			observed:     garage.ClusterLayout{Version: 1},
			want:         false,
		},
		{
			name:         "confirmed absence on pinned node at version 0",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{onlineNode}},
			observed:     garage.ClusterLayout{Version: 0},
			want:         true,
		},
		{
			name:         "confirmed absence on pinned node at version 2",
			owned:        true,
			pinnedNodeID: testNodeID,
			status:       garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{onlineNode}},
			observed:     garage.ClusterLayout{Version: 2},
			want:         true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShouldInvalidateOwnership(tc.owned, tc.pinnedNodeID, tc.status, tc.observed); got != tc.want {
				t.Fatalf("ShouldInvalidateOwnership() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestValidateStatus(t *testing.T) {
	validIntent := &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: "uid-1",
		Generation:  1,
		BaseVersion: 0,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: testNodeID, Zone: "dc1", Capacity: 100},
	}
	if err := ValidateStatus(1, &v1alpha1.GarageLayoutStatus{NodeID: testNodeID, Owned: true}); err != nil {
		t.Fatalf("valid owned = %v", err)
	}
	if err := ValidateStatus(1, &v1alpha1.GarageLayoutStatus{PendingIntent: validIntent}); err != nil {
		t.Fatalf("valid intent = %v", err)
	}
	if err := ValidateStatus(1, &v1alpha1.GarageLayoutStatus{
		PendingIntent: validIntent,
		Rejection:     &v1alpha1.GarageLayoutRejection{Reason: "PlacementRejected"},
	}); err == nil {
		t.Fatal("expected error for simultaneous pendingIntent and rejection")
	}
	if err := ValidateStatus(1, &v1alpha1.GarageLayoutStatus{Owned: true}); err == nil {
		t.Fatal("expected error for owned without nodeID")
	}
	futureIntent := *validIntent
	futureIntent.Generation = 2
	if err := ValidateStatus(1, &v1alpha1.GarageLayoutStatus{PendingIntent: &futureIntent}); err == nil {
		t.Fatal("expected error for future-generation pendingIntent")
	}
}
