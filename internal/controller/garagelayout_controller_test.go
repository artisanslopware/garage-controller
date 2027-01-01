package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type fakeLayoutClient struct {
	status      garage.ClusterStatus
	layout      garage.ClusterLayout
	statusErr   error
	layoutErr   error
	updateErr   error
	applyErr    error
	preview     garage.LayoutPreview
	statusCalls int
	layoutCalls int
	updateCalls int
	applyCalls  int
	lastUpdate  garage.LayoutUpdateRequest
}

func (f *fakeLayoutClient) GetClusterStatus(context.Context) (garage.ClusterStatus, error) {
	f.statusCalls++
	return f.status, f.statusErr
}

func (f *fakeLayoutClient) PreviewClusterLayoutChanges(context.Context) (garage.LayoutPreview, error) {
	return f.preview, nil
}

func (f *fakeLayoutClient) GetClusterLayout(context.Context) (garage.ClusterLayout, error) {
	f.layoutCalls++
	return f.layout, f.layoutErr
}

func (f *fakeLayoutClient) UpdateClusterLayout(_ context.Context, request garage.LayoutUpdateRequest) (garage.ClusterLayout, error) {
	f.updateCalls++
	f.lastUpdate = request
	if f.updateErr != nil {
		return garage.ClusterLayout{}, f.updateErr
	}
	if len(request.Roles) == 1 && (request.Roles[0].Remove || f.layout.Applied(request.Roles[0])) {
		f.layout.StagedRoleChanges = []garage.LayoutRoleChange{}
	} else {
		f.layout.StagedRoleChanges = request.Roles
	}
	f.layout.StagedParameters = nil
	return f.layout, nil
}

func (f *fakeLayoutClient) ApplyClusterLayout(_ context.Context, version int64) (garage.ApplyLayoutResult, error) {
	f.applyCalls++
	if f.applyErr != nil {
		return garage.ApplyLayoutResult{}, f.applyErr
	}
	f.layout.Version = uint64(version)
	f.status.LayoutVersion = uint64(version)
	for _, change := range f.layout.StagedRoleChanges {
		if change.Remove {
			for index := range f.layout.Roles {
				if f.layout.Roles[index].ID == change.ID {
					f.layout.Roles = append(f.layout.Roles[:index], f.layout.Roles[index+1:]...)
					break
				}
			}
			continue
		}
		role := garage.LayoutRole{ID: change.ID, Zone: change.Zone, Tags: change.Tags, Capacity: change.Capacity}
		updated := false
		for index := range f.layout.Roles {
			if f.layout.Roles[index].ID == change.ID {
				f.layout.Roles[index] = role
				updated = true
				break
			}
		}
		if !updated {
			f.layout.Roles = append(f.layout.Roles, role)
		}
	}
	f.layout.StagedRoleChanges = nil
	return garage.ApplyLayoutResult{Layout: f.layout}, nil
}

func newLayoutTestClient(t *testing.T, layout *v1alpha1.GarageLayout) client.Client {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.GarageLayout{}).WithObjects(layout).Build()
}

func newGarageLayout() *v1alpha1.GarageLayout {
	capacity := mustQuantity("100Gi")
	return &v1alpha1.GarageLayout{
		TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "GarageLayout"},
		ObjectMeta: metav1.ObjectMeta{
			Name:            "cluster",
			UID:             types.UID("layout-uid"),
			Generation:      1,
			ResourceVersion: "1",
		},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc1",
			Capacity: &capacity,
			Tags:     []string{"storage"},
		},
	}
}

func mustQuantity(value string) resource.Quantity {
	return resource.MustParse(value)
}

const layoutNodeIDForControllerTests = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestGarageLayoutReconcileReturnsWithoutGarageOnNotFound(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).Build()
	garageClient := &fakeLayoutClient{}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
		t.Fatal(err)
	}
	if garageClient.statusCalls != 0 {
		t.Fatalf("Garage status calls = %d, want 0", garageClient.statusCalls)
	}
}

func TestLayoutRejectionDigestIncludesEffectiveInputs(t *testing.T) {
	assignment := v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{}, Capacity: 100}
	node := garage.Node{ID: layoutNodeIDForControllerTests, IsUp: true}
	observed := garage.ClusterLayout{Parameters: garage.LayoutParameters{ZoneRedundancy: []byte(`"maximum"`)}}
	base, err := layoutRejectionDigest(assignment, layoutRejectionInputKind, "", node, observed)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		kind  string
		retry string
	}{
		{name: "rejection kind", kind: layoutRejectionPlacementKind},
		{name: "retry annotation", kind: layoutRejectionInputKind, retry: "1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := layoutRejectionDigest(assignment, test.kind, test.retry, node, observed)
			if err != nil {
				t.Fatal(err)
			}
			if got == base {
				t.Fatalf("digest = %q, want effective input change", got)
			}
		})
	}
}

func TestGarageLayoutClearsStaleRejectionOnConvergence(t *testing.T) {
	layout := newGarageLayout()
	layout.Status.Version = int64PtrForControllerTests(1)
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.Owned = true
	layout.Status.Rejection = &v1alpha1.GarageLayoutRejection{Generation: layout.Generation, BaseVersion: 1, Digest: "stale", Reason: "LayoutRejected"}
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}, StagedRoleChanges: []garage.LayoutRoleChange{}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
		t.Fatal(err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Rejection != nil || meta.FindStatusCondition(current.Status.Conditions, readyConditionType).Reason != "LayoutReady" {
		t.Fatalf("status after convergence = %#v", current.Status)
	}
}

func TestGarageLayoutReconcileBootstrapWaitingStates(t *testing.T) {
	singleNode := []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}
	peerID := strings.Repeat("b", 64)
	for _, tc := range []struct {
		name           string
		status         garage.ClusterStatus
		statusErr      error
		initialVersion *int64
		pinnedNodeID   string
		pending        bool
		initialCond    *metav1.Condition
		wantErr        bool
		wantStatus     metav1.ConditionStatus
		wantReason     string
		wantVersion    *int64
	}{
		{
			name:        "version zero",
			status:      garage.ClusterStatus{Nodes: singleNode},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  "WaitingForBootstrap",
			wantVersion: int64PtrForControllerTests(0),
		},
		{
			name:        "recovery",
			status:      garage.ClusterStatus{LayoutVersion: 1, Nodes: singleNode},
			pending:     true,
			wantStatus:  metav1.ConditionFalse,
			wantReason:  "WaitingForBootstrapRecovery",
			wantVersion: int64PtrForControllerTests(1),
		},
		{
			name:           "unreadable preserves version",
			statusErr:      errors.New("connection refused"),
			initialVersion: int64PtrForControllerTests(7),
			wantErr:        true,
			wantStatus:     metav1.ConditionUnknown,
			wantReason:     "GarageUnavailable",
			wantVersion:    int64PtrForControllerTests(7),
		},
		{
			name:        "preserves diagnostic while waiting for bootstrap",
			status:      garage.ClusterStatus{Nodes: singleNode},
			initialCond: &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionFalse, ObservedGeneration: 1, Reason: "LayoutWriteUncertain", Message: "bootstrap diagnostic"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  "LayoutWriteUncertain",
			wantVersion: int64PtrForControllerTests(0),
		},
		{
			name:        "preserves diagnostic while waiting for recovery",
			status:      garage.ClusterStatus{LayoutVersion: 1, Nodes: singleNode},
			pending:     true,
			initialCond: &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionFalse, ObservedGeneration: 1, Reason: "PlacementRejected", Message: "bootstrap diagnostic"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  "PlacementRejected",
			wantVersion: int64PtrForControllerTests(1),
		},
		{
			name:        "replaces stale generation diagnostic",
			status:      garage.ClusterStatus{LayoutVersion: 1, Nodes: singleNode},
			pending:     true,
			initialCond: &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionFalse, ObservedGeneration: 0, Reason: "LayoutRejected", Message: "bootstrap diagnostic"},
			wantStatus:  metav1.ConditionFalse,
			wantReason:  "WaitingForBootstrapRecovery",
			wantVersion: int64PtrForControllerTests(1),
		},
		{
			name:         "uninitialized multi-node",
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}, {ID: peerID, IsUp: true}}},
			pinnedNodeID: layoutNodeIDForControllerTests,
			initialCond:  &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, ObservedGeneration: 1, Reason: "BootstrapLayoutReady", Message: "Garage committed the first layout assignment."},
			wantStatus:   metav1.ConditionFalse,
			wantReason:   "UnsupportedTopology",
		},
		{
			name:         "uninitialized swapped node",
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: peerID, IsUp: true}}},
			pinnedNodeID: layoutNodeIDForControllerTests,
			initialCond:  &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, ObservedGeneration: 1, Reason: "BootstrapLayoutReady", Message: "Garage committed the first layout assignment."},
			wantStatus:   metav1.ConditionFalse,
			wantReason:   "NodeIdentityChanged",
		},
		{
			name:         "uninitialized same node does not preserve Ready=True",
			status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: singleNode},
			pinnedNodeID: layoutNodeIDForControllerTests,
			initialCond:  &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, ObservedGeneration: 1, Reason: "BootstrapLayoutReady", Message: "Garage committed the first layout assignment."},
			wantStatus:   metav1.ConditionFalse,
			wantReason:   "WaitingForBootstrap",
			wantVersion:  int64PtrForControllerTests(0),
		},
		{
			name:         "bootstrap recovery multi-node",
			status:       garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}, {ID: peerID, IsUp: true}}},
			pinnedNodeID: layoutNodeIDForControllerTests,
			pending:      true,
			initialCond:  &metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, ObservedGeneration: 1, Reason: "BootstrapLayoutReady", Message: "Garage committed the first layout assignment."},
			wantStatus:   metav1.ConditionFalse,
			wantReason:   "UnsupportedTopology",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newGarageLayout()
			layout.Status.Version = tc.initialVersion
			layout.Status.NodeID = tc.pinnedNodeID
			if tc.initialCond != nil {
				layout.Status.Conditions = []metav1.Condition{*tc.initialCond}
			}
			if tc.pending {
				layout.Status.NodeID = layoutNodeIDForControllerTests
				layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
					Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
					ResourceUID: string(layout.UID),
					Generation:  layout.Generation,
					Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
					Action:      v1alpha1.GarageLayoutIntentActionStage,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{}, Capacity: 100},
				}
			}
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{status: tc.status, statusErr: tc.statusErr}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			_, reconcileErr := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}})
			if (reconcileErr != nil) != tc.wantErr {
				t.Fatalf("Reconcile() error = %v, wantErr = %v", reconcileErr, tc.wantErr)
			}
			got := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
			if condition == nil || condition.Status != tc.wantStatus || condition.Reason != tc.wantReason || condition.ObservedGeneration != layout.Generation {
				t.Fatalf("condition = %#v, want %s/%s at generation %d", condition, tc.wantStatus, tc.wantReason, layout.Generation)
			}
			if tc.wantVersion != nil && (got.Status.Version == nil || *got.Status.Version != *tc.wantVersion) {
				t.Fatalf("version = %v, want %d", got.Status.Version, *tc.wantVersion)
			}
		})
	}
}

func TestGarageLayoutReturnsLayoutObservationError(t *testing.T) {
	layout := newGarageLayout()
	layout.Status.Version = int64PtrForControllerTests(1)
	kube := newLayoutTestClient(t, layout)
	observationErr := errors.New("layout read failed")
	garageClient := &fakeLayoutClient{
		status:    garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layoutErr: observationErr,
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}})
	if !errors.Is(err, observationErr) {
		t.Fatalf("Reconcile() error = %v, want %v", err, observationErr)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if condition == nil || condition.Reason != "GarageUnavailable" || condition.Status != metav1.ConditionUnknown {
		t.Fatalf("condition = %#v", condition)
	}
	if current.Status.Version == nil || *current.Status.Version != 1 {
		t.Fatalf("version = %v, want 1", current.Status.Version)
	}
}

func TestGarageLayoutClearsOwnershipWhenRoleDisappears(t *testing.T) {
	for _, tc := range []struct {
		name               string
		version            uint64
		staged             []garage.LayoutRoleChange
		pendingIntent      *v1alpha1.GarageLayoutPendingIntent
		wantImmediate      string
		preservePending    bool
		extraReconcilePass bool
	}{
		{
			name:          "normal initialized layout",
			version:       2,
			wantImmediate: "LayoutOwnershipLost",
		},
		{
			name:          "uninitialized layout with same node",
			version:       0,
			wantImmediate: "LayoutOwnershipLost",
		},
		{
			name:          "foreign staging",
			version:       2,
			staged:        []garage.LayoutRoleChange{{ID: layoutNodeIDForControllerTests, Zone: "external", Tags: []string{}, Capacity: uint64PtrForControllerTests(512)}},
			wantImmediate: "LayoutOwnershipLost",
		},
		{
			name:    "pending intent with changed version",
			version: 2,
			pendingIntent: &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterController,
				ResourceUID: "layout-uid",
				Generation:  1,
				BaseVersion: 1,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 107374182400},
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
				Action:      v1alpha1.GarageLayoutIntentActionStage,
			},
			wantImmediate:      "LayoutOwnershipLost",
			preservePending:    true,
			extraReconcilePass: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newGarageLayout()
			layout.Status.Version = int64PtrForControllerTests(1)
			layout.Status.NodeID = layoutNodeIDForControllerTests
			layout.Status.Owned = true
			layout.Status.PendingIntent = tc.pendingIntent
			if tc.pendingIntent != nil {
				layout.Finalizers = []string{garageLayoutFinalizer}
			}
			layout.Status.Conditions = []metav1.Condition{{
				Type:               readyConditionType,
				Status:             metav1.ConditionTrue,
				ObservedGeneration: layout.Generation,
				Reason:             "LayoutReady",
				Message:            "Garage layout matches the declaration.",
			}}
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{
				status: garage.ClusterStatus{LayoutVersion: tc.version, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
				layout: garage.ClusterLayout{Version: tc.version, Roles: []garage.LayoutRole{}, StagedRoleChanges: tc.staged},
			}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
				t.Fatalf("writes after disappearance = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
			}
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
			if current.Status.Owned || current.Status.NodeID != layoutNodeIDForControllerTests {
				t.Fatalf("status after disappearance = %#v, want owned=false with pinned nodeID", current.Status)
			}
			if (current.Status.PendingIntent != nil) != tc.preservePending {
				t.Fatalf("pendingIntent = %#v, want preserved=%v", current.Status.PendingIntent, tc.preservePending)
			}
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != tc.wantImmediate {
				t.Fatalf("immediate condition = %#v, want False/%s", condition, tc.wantImmediate)
			}

			if tc.extraReconcilePass {
				if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
					t.Fatal(err)
				}
			}

			// An external writer recreates the role; the controller must never adopt or overwrite it.
			nextVersion := tc.version + 1
			garageClient.status.LayoutVersion = nextVersion
			garageClient.layout.Version = nextVersion
			garageClient.layout.StagedRoleChanges = nil
			garageClient.layout.Roles = []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "external", Tags: []string{}, Capacity: uint64PtrForControllerTests(512)}}
			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
				t.Fatalf("writes against externally recreated role = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
			}
			if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
				t.Fatal(err)
			}
			condition = meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "OwnershipConflict" || current.Status.Owned {
				t.Fatalf("condition = %#v, owned = %v", condition, current.Status.Owned)
			}
		})
	}
}

func TestGarageLayoutPreservesOwnershipOnUncertainVersionZeroObservation(t *testing.T) {
	role := garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}
	for _, tc := range []struct {
		name       string
		layoutErr  error
		observed   garage.ClusterLayout
		wantReason string
	}{
		{
			name:       "stale version 0 status with intact version 1 layout",
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role}},
			wantReason: "GarageObservationConflict",
		},
		{
			name:       "layout read error at version 0",
			layoutErr:  errors.New("layout read timed out"),
			wantReason: "GarageUnavailable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newGarageLayout()
			layout.Status.Version = int64PtrForControllerTests(1)
			layout.Status.NodeID = layoutNodeIDForControllerTests
			layout.Status.Owned = true
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{
				status:    garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
				layout:    tc.observed,
				layoutErr: tc.layoutErr,
			}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
			if _, err := reconciler.Reconcile(context.Background(), request); err == nil {
				t.Fatal("expected observation error")
			}
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
			if !current.Status.Owned || current.Status.NodeID != layoutNodeIDForControllerTests || current.Status.Version == nil || *current.Status.Version != 1 || condition == nil || condition.Reason != tc.wantReason {
				t.Fatalf("status = %#v, want owned=true, version=1, and reason %q", current.Status, tc.wantReason)
			}

			// Once consistent status returns, the controller converges without OwnershipConflict.
			garageClient.status.LayoutVersion = 1
			garageClient.layout = garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role}}
			garageClient.layoutErr = nil
			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
				t.Fatal(err)
			}
			condition = meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
			if !current.Status.Owned || condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != "LayoutReady" {
				t.Fatalf("status after recovery = %#v", current.Status)
			}
		})
	}
}

func TestGarageLayoutRestoresRejectionConditionAfterTransientFailure(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status:    garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout:    garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{}},
		updateErr: fmt.Errorf("%w: %w", garage.ErrInvalidLayout, &garage.APIError{StatusCode: http.StatusBadRequest, Status: "400 Bad Request", Code: "InvalidRequest"}),
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for range 3 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Rejection == nil || meta.FindStatusCondition(current.Status.Conditions, readyConditionType).Reason != "LayoutRejected" {
		t.Fatalf("status after rejection = %#v", current.Status)
	}

	// Transient outage overwrites Ready with Unknown/GarageUnavailable.
	garageClient.statusErr = errors.New("connection refused")
	if _, err := reconciler.Reconcile(context.Background(), request); err == nil {
		t.Fatal("expected GarageUnavailable error")
	}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	if condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType); condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != "GarageUnavailable" {
		t.Fatalf("status during outage = %#v", condition)
	}

	// Garage recovers: rejection suppression must restore Ready=False/LayoutRejected without resubmitting.
	garageClient.statusErr = nil
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if garageClient.updateCalls != 1 || garageClient.applyCalls != 0 {
		t.Fatalf("writes after recovery = update %d/apply %d, want 1/0", garageClient.updateCalls, garageClient.applyCalls)
	}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "LayoutRejected" {
		t.Fatalf("condition after recovery = %#v, want False/LayoutRejected", condition)
	}
}

func TestGarageLayoutRejectsContradictoryRoleObservation(t *testing.T) {
	role := garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "external", Tags: []string{}, Capacity: uint64PtrForControllerTests(512)}
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "unowned", true: "owned"}[owned], func(t *testing.T) {
			layout := newGarageLayout()
			layout.Status.Version = int64PtrForControllerTests(1)
			if owned {
				layout.Status.NodeID = layoutNodeIDForControllerTests
				layout.Status.Owned = true
			}
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{
				status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true, Role: &role}}},
				layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{}, StagedRoleChanges: []garage.LayoutRoleChange{}},
			}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
			if _, err := reconciler.Reconcile(context.Background(), request); err == nil {
				t.Fatal("expected observation conflict error")
			}
			if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
				t.Fatalf("writes = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
			}
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
				t.Fatal(err)
			}
			condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
			if current.Status.Owned != owned || current.Status.PendingIntent != nil || current.Status.Version == nil || *current.Status.Version != 1 || condition == nil || condition.Status != metav1.ConditionUnknown || condition.Reason != "GarageObservationConflict" {
				t.Fatalf("status = %#v, want owned=%v, no pending intent, version=1, Unknown/GarageObservationConflict", current.Status, owned)
			}
		})
	}
}

func TestGarageLayoutBlocksPendingDispatchWhenUnownedRoleExists(t *testing.T) {
	layout := newGarageLayout()
	layout.Finalizers = []string{garageLayoutFinalizer}
	layout.Status.Version = int64PtrForControllerTests(1)
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		BaseVersion: 1,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 107374182400},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
	}
	kube := newLayoutTestClient(t, layout)
	externalRole := garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "external", Tags: []string{}, Capacity: uint64PtrForControllerTests(512)}
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true, Role: &externalRole}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{externalRole}, StagedRoleChanges: []garage.LayoutRoleChange{}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("writes = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if current.Status.PendingIntent != nil || current.Status.Owned || len(current.Finalizers) != 0 || condition == nil || condition.Reason != "LayoutConflict" {
		t.Fatalf("status = %#v, finalizers = %v", current.Status, current.Finalizers)
	}
}

func TestGarageLayoutPreservesVerifiedVersionOnTopologyViolation(t *testing.T) {
	layout := newGarageLayout()
	layout.Status.Version = int64PtrForControllerTests(1)
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.Owned = true
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 99, Nodes: []garage.Node{{ID: strings.Repeat("b", 64), IsUp: true}}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if current.Status.Version == nil || *current.Status.Version != 1 || condition == nil || condition.Reason != "NodeIdentityChanged" {
		t.Fatalf("status = %#v, want version=1 and NodeIdentityChanged", current.Status)
	}
}

func TestGarageLayoutReconcileAppliesFirstAssignmentAndOwnsIt(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{}, StagedRoleChanges: []garage.LayoutRoleChange{}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	for range 3 {
		if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
			t.Fatal(err)
		}
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
		t.Fatal(err)
	}
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests {
		t.Fatalf("ownership = nodeID %q owned %v", got.Status.NodeID, got.Status.Owned)
	}
	if got.Status.Version == nil || *got.Status.Version != 2 || got.Status.PendingIntent != nil || len(got.Finalizers) != 0 {
		t.Fatalf("status = %#v, finalizers = %v", got.Status, got.Finalizers)
	}
	if condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Fatalf("Ready condition = %#v", condition)
	}
	if garageClient.updateCalls != 1 || garageClient.applyCalls != 1 {
		t.Fatalf("Garage writes = update %d/apply %d", garageClient.updateCalls, garageClient.applyCalls)
	}
}

func TestGarageLayoutPinsNodeIdentityBeforeCommitWithoutOwnership(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for range 2 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	if current.Status.PendingIntent == nil || current.Status.NodeID != layoutNodeIDForControllerTests || current.Status.Owned {
		t.Fatalf("first intent = %#v, nodeID = %q, owned = %v", current.Status.PendingIntent, current.Status.NodeID, current.Status.Owned)
	}
}

func TestGarageLayoutValidatesSingleNodeAndIdentityDuringRecovery(t *testing.T) {
	peerID := strings.Repeat("b", 64)
	for _, tc := range []struct {
		name       string
		nodes      []garage.Node
		wantReason string
	}{
		{name: "multi-node during recovery", nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}, {ID: peerID, IsUp: true}}, wantReason: "UnsupportedTopology"},
		{name: "node identity swap during recovery", nodes: []garage.Node{{ID: peerID, IsUp: true}}, wantReason: "NodeIdentityChanged"},
		{name: "offline node during recovery", nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: false}}, wantReason: "NodeUnavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newGarageLayout()
			layout.Finalizers = []string{garageLayoutFinalizer}
			layout.Status.NodeID = layoutNodeIDForControllerTests
			layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterController,
				ResourceUID: string(layout.UID),
				Generation:  layout.Generation,
				BaseVersion: 1,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 107374182400},
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
				Action:      v1alpha1.GarageLayoutIntentActionApply,
			}
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{
				status: garage.ClusterStatus{LayoutVersion: 1, Nodes: tc.nodes},
				layout: garage.ClusterLayout{
					Version:           1,
					StagedRoleChanges: []garage.LayoutRoleChange{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}},
				},
			}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
				t.Fatal(err)
			}
			if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
				t.Fatalf("writes = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
			}
			got := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
				t.Fatal(err)
			}
			if got.Status.PendingIntent == nil {
				t.Fatal("pending intent was unexpectedly cleared")
			}
			condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
			if condition == nil || condition.Reason != tc.wantReason {
				t.Fatalf("condition = %#v, want %q", condition, tc.wantReason)
			}
		})
	}
}

func TestGarageLayoutBlocksNodeSwapAfterRejection(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status:    garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout:    garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{}},
		updateErr: fmt.Errorf("%w: %w", garage.ErrInvalidLayout, &garage.APIError{StatusCode: http.StatusBadRequest, Status: "400 Bad Request", Code: "InvalidRequest"}),
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for range 3 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	if current.Status.NodeID != layoutNodeIDForControllerTests || current.Status.Owned || current.Status.Rejection == nil {
		t.Fatalf("status after rejection = %#v", current.Status)
	}

	garageClient.updateErr = nil
	garageClient.status.Nodes = []garage.Node{{ID: strings.Repeat("b", 64), IsUp: true}}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(context.Background(), request.NamespacedName, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if condition == nil || condition.Reason != "NodeIdentityChanged" || garageClient.updateCalls != 1 || garageClient.applyCalls != 0 {
		t.Fatalf("condition = %#v, writes = update %d/apply %d", condition, garageClient.updateCalls, garageClient.applyCalls)
	}
}

func TestGarageLayoutDoesNotApplyPreparedStageOverForeignMatchingStaging(t *testing.T) {
	layout := newGarageLayout()
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		BaseVersion: 1,
		Assignment: v1alpha1.GarageLayoutAssignment{
			ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 107374182400,
		},
		Phase:  v1alpha1.GarageLayoutIntentPhasePrepared,
		Action: v1alpha1.GarageLayoutIntentActionStage,
	}
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{
			Version:           1,
			StagedRoleChanges: []garage.LayoutRoleChange{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}},
		},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
		t.Fatal(err)
	}
	if garageClient.applyCalls != 0 {
		t.Fatalf("apply calls = %d, want 0", garageClient.applyCalls)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.PendingIntent != nil {
		t.Fatalf("pending intent = %#v, want nil", got.Status.PendingIntent)
	}
	condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if condition == nil || condition.Reason != "LayoutConflict" {
		t.Fatalf("condition = %#v", condition)
	}
}

func TestGarageLayoutDoesNotBindAmbiguousCommittedStage(t *testing.T) {
	for _, state := range []string{"live", "deleting"} {
		t.Run(state, func(t *testing.T) {
			layout := newGarageLayout()
			if state == "deleting" {
				now := metav1.Now()
				layout.DeletionTimestamp = &now
				layout.Finalizers = []string{garageLayoutFinalizer}
			}
			layout.Status.NodeID = layoutNodeIDForControllerTests
			layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
				Writer: v1alpha1.GarageLayoutIntentWriterController, ResourceUID: string(layout.UID), Generation: layout.Generation,
				BaseVersion: 1,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 107374182400},
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage,
			}
			kube := newLayoutTestClient(t, layout)
			garageClient := &fakeLayoutClient{
				status: garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
				layout: garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}},
			}
			reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
			if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
				t.Fatal(err)
			}
			got := &v1alpha1.GarageLayout{}
			err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got)
			if state == "deleting" {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("Get() error = %v, want deleted after finalizer release", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Status.Owned || got.Status.PendingIntent != nil {
				t.Fatalf("status = %#v, want no ownership or pending intent", got.Status)
			}
		})
	}
}

func TestGarageLayoutRetriesTimedOutApplyWithExactStaging(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout:   garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{}},
		applyErr: &garage.APIError{StatusCode: http.StatusGatewayTimeout, Status: "504 Gateway Timeout"},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for range 2 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := reconciler.Reconcile(context.Background(), request); !errors.Is(err, garageClient.applyErr) {
		t.Fatalf("apply error = %v", err)
	}
	if garageClient.applyCalls != 1 || garageClient.updateCalls != 1 {
		t.Fatalf("writes after timeout = update %d/apply %d", garageClient.updateCalls, garageClient.applyCalls)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	if current.Status.PendingIntent == nil || current.Status.PendingIntent.Action != v1alpha1.GarageLayoutIntentActionApply || current.Status.PendingIntent.Phase != v1alpha1.GarageLayoutIntentPhaseDispatched {
		t.Fatalf("pending intent after timeout = %#v", current.Status.PendingIntent)
	}
	if condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType); condition == nil || condition.Reason != "LayoutWriteUncertain" {
		t.Fatalf("condition after timeout = %#v", condition)
	}

	if _, err := reconciler.Reconcile(context.Background(), request); !errors.Is(err, garageClient.applyErr) {
		t.Fatalf("retried apply error = %v", err)
	}
	garageClient.applyErr = nil
	garageClient.status.LayoutVersion = 2
	garageClient.layout.Version = 2
	garageClient.layout.Roles = []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}
	garageClient.layout.StagedRoleChanges = nil
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if garageClient.applyCalls != 2 || garageClient.updateCalls != 1 {
		t.Fatalf("apply calls after retry = %d, want 2", garageClient.applyCalls)
	}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	if !current.Status.Owned || current.Status.NodeID != layoutNodeIDForControllerTests || current.Status.PendingIntent != nil {
		t.Fatalf("status after observed commit = %#v", current.Status)
	}
}

func TestGarageLayoutReconcileRejectsUnboundExistingRole(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}, StagedRoleChanges: []garage.LayoutRoleChange{}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
		t.Fatal(err)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("Garage writes = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if condition == nil || condition.Reason != "OwnershipConflict" {
		t.Fatalf("condition = %#v", condition)
	}
}

func TestGarageLayoutDeletionCompensatesPendingAssignmentAndRetainsCommittedRole(t *testing.T) {
	for _, tc := range []struct {
		name    string
		action  v1alpha1.GarageLayoutIntentAction
		phase   v1alpha1.GarageLayoutIntentPhase
		staged  bool
		updates int
	}{
		{"unsent stage", v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, false, 0},
		{"prepared apply", v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentPhasePrepared, true, 1},
		{"dispatched apply", v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentPhaseDispatched, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := newGarageLayout()
			cap2048 := resource.MustParse("2048")
			layout.Spec.Capacity = &cap2048
			now := metav1.Now()
			layout.DeletionTimestamp = &now
			layout.Finalizers = []string{garageLayoutFinalizer}
			layout.Status.NodeID = layoutNodeIDForControllerTests
			layout.Status.Owned = true
			layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
				ResourceUID: string(layout.UID), Writer: v1alpha1.GarageLayoutIntentWriterController, Generation: layout.Generation, BaseVersion: 1,
				Action: tc.action, Phase: tc.phase,
				Assignment: v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 2048},
			}
			kube := newLayoutTestClient(t, layout)
			role := garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(1024)}
			g := &fakeLayoutClient{
				status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
				layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role}},
			}
			if tc.staged {
				g.layout.StagedRoleChanges = []garage.LayoutRoleChange{{ID: role.ID, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(2048)}}
			}
			r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: g}
			request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
			for range 3 {
				if _, err := r.Reconcile(context.Background(), request); err != nil {
					t.Fatal(err)
				}
			}
			if g.applyCalls != 0 || g.updateCalls != tc.updates || len(g.layout.Roles) != 1 || g.layout.Roles[0].ID != role.ID || *g.layout.Roles[0].Capacity != 1024 {
				t.Fatalf("writes = %d updates/%d applies, roles = %#v", g.updateCalls, g.applyCalls, g.layout.Roles)
			}
			got := &v1alpha1.GarageLayout{}
			err := kube.Get(context.Background(), request.NamespacedName, got)
			if !apierrors.IsNotFound(err) || g.layout.HasStaging() {
				t.Fatalf("release: err = %v, staging = %#v", err, g.layout.StagedRoleChanges)
			}
		})
	}
}

func TestGarageLayoutReconcileCompensatesConfirmedPlacementRejection(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{}, StagedRoleChanges: []garage.LayoutRoleChange{}},
		preview:  garage.LayoutPreview{Error: "not enough zones"},
		applyErr: fmt.Errorf("%w: %w", garage.ErrLayoutApplyRejected, &garage.APIError{StatusCode: 500, Status: "500 Internal Server Error", Code: "InternalError", Definitive: true}),
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for range 6 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.PendingIntent != nil || got.Status.Rejection == nil || got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests || garageClient.applyCalls != 1 || garageClient.updateCalls != 2 {
		t.Fatalf("recovery = %#v, update calls = %d, apply calls = %d", got.Status, garageClient.updateCalls, garageClient.applyCalls)
	}
	if len(garageClient.lastUpdate.Roles) != 1 || !garageClient.lastUpdate.Roles[0].Remove {
		t.Fatalf("compensation request = %#v, want RemovalChange for uncommitted assignment", garageClient.lastUpdate)
	}
}

func TestGarageLayoutDeletionWithoutPendingIntentDoesNotContactGarage(t *testing.T) {
	layout := newGarageLayout()
	now := metav1.Now()
	layout.DeletionTimestamp = &now
	layout.Finalizers = []string{garageLayoutFinalizer}
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.Owned = true
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{statusErr: errors.New("Garage unavailable")}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}); err != nil {
		t.Fatal(err)
	}
	if garageClient.statusCalls != 0 {
		t.Fatalf("Garage status calls = %d, want 0", garageClient.statusCalls)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, got); !apierrors.IsNotFound(err) {
		t.Fatalf("Get() error = %v, want resource removed by fake finalizer update", err)
	}
}

func TestGarageLayoutReturnsDeletionObservationErrorWithPendingIntent(t *testing.T) {
	layout := newGarageLayout()
	now := metav1.Now()
	layout.DeletionTimestamp = &now
	layout.Finalizers = []string{garageLayoutFinalizer}
	layout.Status.Version = int64PtrForControllerTests(1)
	layout.Status.NodeID = layoutNodeIDForControllerTests
	layout.Status.Owned = true
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		BaseVersion: 1,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: 2048},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionApply,
	}
	kube := newLayoutTestClient(t, layout)
	observationErr := errors.New("Garage unavailable")
	garageClient := &fakeLayoutClient{statusErr: observationErr}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}})
	if !errors.Is(err, observationErr) {
		t.Fatalf("Reconcile() error = %v, want %v", err, observationErr)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), client.ObjectKey{Name: "cluster"}, current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, readyConditionType)
	if condition == nil || condition.Reason != "GarageUnavailable" || condition.Status != metav1.ConditionUnknown {
		t.Fatalf("condition = %#v", condition)
	}
	if current.Status.Version == nil || *current.Status.Version != 1 {
		t.Fatalf("version = %v, want 1", current.Status.Version)
	}
}

func int64PtrForControllerTests(value int64) *int64 {
	return &value
}

func uint64PtrForControllerTests(value uint64) *uint64 {
	return &value
}

func TestDecideLayoutSpec(t *testing.T) {
	t.Parallel()

	node := garage.Node{ID: layoutNodeIDForControllerTests, IsUp: true}
	cap100 := mustQuantity("100Gi")
	cap200 := mustQuantity("200Gi")
	spec100 := v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100, Tags: []string{"storage"}}
	spec100Adopt := v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100, Tags: []string{"storage"}, Adopt: true}
	spec200 := v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap200, Tags: []string{"storage"}}
	role100 := garage.LayoutRole{ID: node.ID, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}
	assignment200 := v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "dc1", Tags: []string{"storage"}, Capacity: 214748364800}
	observedV1 := garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role100}, Parameters: garage.LayoutParameters{ZoneRedundancy: []byte(`"maximum"`)}}
	rejectionDigest, err := layoutRejectionDigest(assignment200, layoutRejectionPlacementKind, "", node, observedV1)
	if err != nil {
		t.Fatal(err)
	}
	activeRejection := &v1alpha1.GarageLayoutRejection{
		Generation:  2,
		BaseVersion: 1,
		Digest:      rejectionDigest,
		Reason:      "PlacementRejected",
	}

	for _, tc := range []struct {
		name           string
		state          layoutSpecState
		observed       garage.ClusterLayout
		wantKind       layoutSpecActionKind
		wantReason     string
		wantUpdateCond bool
		wantReleaseFin bool
	}{
		{
			name:       "foreign staging reports LayoutConflict",
			state:      layoutSpecState{Generation: 1, Spec: spec100, NodeID: node.ID, Owned: true},
			observed:   garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Remove: true}}},
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "LayoutConflict",
		},
		{
			name:       "invalid spec reports InvalidLayoutSpec",
			state:      layoutSpecState{Generation: 1, Spec: v1alpha1.GarageLayoutSpec{Zone: ""}, NodeID: node.ID, Owned: true},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "InvalidLayoutSpec",
		},
		{
			name:       "unowned existing role reports OwnershipConflict",
			state:      layoutSpecState{Generation: 1, Spec: spec100, NodeID: node.ID, Owned: false},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "OwnershipConflict",
		},
		{
			name:       "unbound existing role without adopt reports OwnershipConflict",
			state:      layoutSpecState{Generation: 1, Spec: spec100, Owned: false},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "OwnershipConflict",
		},
		{
			name:     "unbound existing role with adopt adopts",
			state:    layoutSpecState{Generation: 1, Spec: spec100Adopt, Owned: false},
			observed: observedV1,
			wantKind: layoutSpecActionAdopt,
		},
		{
			name:       "pinned unowned existing role with adopt reports OwnershipConflict",
			state:      layoutSpecState{Generation: 1, Spec: spec100Adopt, NodeID: node.ID, Owned: false},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "OwnershipConflict",
		},
		{
			name:       "unbound adopt with foreign staging reports LayoutConflict",
			state:      layoutSpecState{Generation: 1, Spec: spec100Adopt, Owned: false},
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role100}, StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Remove: true}}},
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "LayoutConflict",
		},
		{
			name:       "unbound adopt with invalid spec reports InvalidLayoutSpec",
			state:      layoutSpecState{Generation: 1, Spec: v1alpha1.GarageLayoutSpec{Zone: "", Adopt: true}, Owned: false},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "InvalidLayoutSpec",
		},
		{
			name:     "unbound adopt without existing role prepares stage",
			state:    layoutSpecState{Generation: 1, Spec: spec100Adopt, Owned: false},
			observed: garage.ClusterLayout{Version: 1},
			wantKind: layoutSpecActionPrepareStage,
		},
		{
			name:     "converged with stale rejection clears rejection",
			state:    layoutSpecState{Generation: 2, Spec: spec100, NodeID: node.ID, Owned: true, Rejection: activeRejection},
			observed: observedV1,
			wantKind: layoutSpecActionClearRejectionAndReady,
		},
		{
			name:     "converged with finalizer releases finalizer",
			state:    layoutSpecState{Generation: 1, Spec: spec100, NodeID: node.ID, Owned: true, HasFinalizer: true},
			observed: observedV1,
			wantKind: layoutSpecActionReleaseFinalizer,
		},
		{
			name:       "converged clean reports LayoutReady",
			state:      layoutSpecState{Generation: 1, Spec: spec100, NodeID: node.ID, Owned: true},
			observed:   observedV1,
			wantKind:   layoutSpecActionReportCondition,
			wantReason: "LayoutReady",
		},
		{
			name: "active placement rejection suppresses retry and refreshes stale condition",
			state: layoutSpecState{
				Generation:   2,
				Spec:         spec200,
				NodeID:       node.ID,
				Owned:        true,
				HasFinalizer: true,
				Rejection:    activeRejection,
			},
			observed:       observedV1,
			wantKind:       layoutSpecActionSuppressRejection,
			wantReason:     "PlacementRejected",
			wantUpdateCond: true,
			wantReleaseFin: true,
		},
		{
			name: "active placement rejection with matching condition does not rewrite status",
			state: layoutSpecState{
				Generation: 2,
				Spec:       spec200,
				NodeID:     node.ID,
				Owned:      true,
				Rejection:  activeRejection,
				ReadyCondition: &metav1.Condition{
					Type:               readyConditionType,
					Status:             metav1.ConditionFalse,
					Reason:             "PlacementRejected",
					ObservedGeneration: 2,
				},
			},
			observed:       observedV1,
			wantKind:       layoutSpecActionSuppressRejection,
			wantReason:     "PlacementRejected",
			wantUpdateCond: false,
			wantReleaseFin: false,
		},
		{
			name: "retry-placement annotation makes rejected placement eligible again",
			state: layoutSpecState{
				Generation:     2,
				Spec:           spec200,
				RetryPlacement: "attempt-2",
				NodeID:         node.ID,
				Owned:          true,
				Rejection:      activeRejection,
			},
			observed: observedV1,
			wantKind: layoutSpecActionPrepareStage,
		},
		{
			name: "new generation makes rejected placement eligible again",
			state: layoutSpecState{
				Generation: 3,
				Spec:       spec200,
				NodeID:     node.ID,
				Owned:      true,
				Rejection:  activeRejection,
			},
			observed: observedV1,
			wantKind: layoutSpecActionPrepareStage,
		},
		{
			name: "spec change without rejection prepares stage",
			state: layoutSpecState{
				Generation: 2,
				Spec:       spec200,
				NodeID:     node.ID,
				Owned:      true,
			},
			observed: observedV1,
			wantKind: layoutSpecActionPrepareStage,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decideLayoutSpec(tc.state, node, tc.observed)
			if err != nil {
				t.Fatalf("decideLayoutSpec() error = %v", err)
			}
			if got.kind != tc.wantKind {
				t.Fatalf("kind = %v, want %v", got.kind, tc.wantKind)
			}
			if tc.wantReason != "" && got.reason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", got.reason, tc.wantReason)
			}
			if tc.wantKind == layoutSpecActionSuppressRejection && (got.updateCondition != tc.wantUpdateCond || got.releaseFinalizer != tc.wantReleaseFin) {
				t.Fatalf("suppress = (update=%v, release=%v), want (%v, %v)", got.updateCondition, got.releaseFinalizer, tc.wantUpdateCond, tc.wantReleaseFin)
			}
		})
	}
}

var _ runtime.Object = (*v1alpha1.GarageLayout)(nil)

func TestGarageLayoutAdoptExistingMatchingRole(t *testing.T) {
	layout := newGarageLayout()
	layout.Spec.Adopt = true
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

	res, err := reconciler.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if res != immediateRequeue {
		t.Fatalf("first pass result = %+v, want %+v", res, immediateRequeue)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("writes during adoption = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests || got.Status.Version == nil || *got.Status.Version != 1 {
		t.Fatalf("status after adoption pass = %#v", got.Status)
	}
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "LayoutAdopting" {
		t.Fatalf("condition after adoption pass = %#v, want False/LayoutAdopting", cond)
	}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("writes after matching adoption = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
	}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond = meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "LayoutReady" || !got.Status.Owned {
		t.Fatalf("status after ready pass = %#v", got.Status)
	}

	// Clearing adopt must never relinquish ownership.
	got.Spec.Adopt = false
	got.Generation++
	if err := kube.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond = meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests || cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "LayoutReady" {
		t.Fatalf("status after clearing adopt = %#v", got.Status)
	}
}

func TestGarageLayoutAdoptExistingDivergentRoleReconcilesAfterPersistingOwnership(t *testing.T) {
	layout := newGarageLayout()
	layout.Spec.Adopt = true
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "legacy", Tags: []string{"old"}, Capacity: uint64PtrForControllerTests(512)}}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

	// Pass 1 must persist ownership before any Garage mutation.
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("writes before ownership persisted = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests {
		t.Fatalf("status after adopt pass = %#v", got.Status)
	}

	// Subsequent passes converge Garage to the declared spec.
	for range 6 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "LayoutReady" || got.Status.Version == nil || *got.Status.Version != 2 {
		t.Fatalf("status after convergence = %#v", got.Status)
	}
	role, present := garageClient.layout.Role(layoutNodeIDForControllerTests)
	if !present || role.Zone != "dc1" || role.Capacity == nil || *role.Capacity != 107374182400 {
		t.Fatalf("Garage role after convergence = %#v", role)
	}
}

func TestGarageLayoutAdoptDisabledThenEnabled(t *testing.T) {
	layout := newGarageLayout()
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if cond == nil || cond.Reason != "OwnershipConflict" || got.Status.Owned || got.Status.NodeID != "" {
		t.Fatalf("status before adopt = %#v", got.Status)
	}

	got.Spec.Adopt = true
	got.Generation++
	if err := kube.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond = meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests || cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "LayoutReady" {
		t.Fatalf("status after enabling adopt = %#v", got.Status)
	}
}

func TestGarageLayoutAdoptDoesNotReclaimAfterOwnershipLossOrNodeReplacement(t *testing.T) {
	t.Run("ownership loss with adopt enabled", func(t *testing.T) {
		layout := newGarageLayout()
		layout.Spec.Adopt = true
		layout.Status.Version = int64PtrForControllerTests(1)
		layout.Status.NodeID = layoutNodeIDForControllerTests
		layout.Status.Owned = true
		kube := newLayoutTestClient(t, layout)
		garageClient := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
			layout: garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{}},
		}
		reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
		request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}

		// External writer recreates the role; leaving adopt enabled must not re-adopt it.
		garageClient.status.LayoutVersion = 3
		garageClient.layout.Version = 3
		garageClient.layout.Roles = []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "external", Tags: []string{}, Capacity: uint64PtrForControllerTests(512)}}
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
		if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("writes after ownership loss = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
		}
		got := &v1alpha1.GarageLayout{}
		if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if got.Status.Owned || cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "OwnershipConflict" {
			t.Fatalf("status after external recreation = %#v", got.Status)
		}
	})

	t.Run("node replacement with adopt enabled", func(t *testing.T) {
		replacementNodeID := strings.Repeat("b", 64)
		layout := newGarageLayout()
		layout.Spec.Adopt = true
		layout.Status.Version = int64PtrForControllerTests(1)
		layout.Status.NodeID = layoutNodeIDForControllerTests
		layout.Status.Owned = true
		kube := newLayoutTestClient(t, layout)
		garageClient := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{{ID: replacementNodeID, IsUp: true}}},
			layout: garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{{ID: replacementNodeID, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}},
		}
		reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
		request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
		if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("writes on replacement node = update %d/apply %d, want none", garageClient.updateCalls, garageClient.applyCalls)
		}
		got := &v1alpha1.GarageLayout{}
		if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if got.Status.NodeID != layoutNodeIDForControllerTests || cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "NodeIdentityChanged" {
			t.Fatalf("status on replacement node = %#v", got.Status)
		}
	})
}

func TestGarageLayoutAdoptAbsentRoleCreatesNormally(t *testing.T) {
	layout := newGarageLayout()
	layout.Spec.Adopt = true
	kube := newLayoutTestClient(t, layout)
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
		layout: garage.ClusterLayout{Version: 1},
	}
	reconciler := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}

	for range 5 {
		if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	got := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), request.NamespacedName, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if !got.Status.Owned || got.Status.NodeID != layoutNodeIDForControllerTests || got.Status.Version == nil || *got.Status.Version != 2 || cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "LayoutReady" {
		t.Fatalf("status after normal creation with adopt = %#v", got.Status)
	}
}
