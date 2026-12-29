package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/controller"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type bootstrapLayoutFake struct {
	status       garage.ClusterStatus
	observed     garage.ClusterLayout
	preview      garage.LayoutPreview
	stageCalls   int
	previewCalls int
	applyCalls   int
	statusCalls  int
	statusErrors []error
	layoutErrors []error
	stageErr     error
	stageState   *garage.ClusterLayout
	onStage      func()
}

type failOnceMetadataUpdateClient struct {
	client.Client
	updateCalls int
	failOn      int
	err         error
}

func (c *failOnceMetadataUpdateClient) Update(ctx context.Context, object client.Object, options ...client.UpdateOption) error {
	c.updateCalls++
	if c.updateCalls == c.failOn {
		return c.err
	}
	return c.Client.Update(ctx, object, options...)
}

func (f *bootstrapLayoutFake) GetClusterStatus(context.Context) (garage.ClusterStatus, error) {
	f.statusCalls++
	if len(f.statusErrors) > 0 {
		err := f.statusErrors[0]
		f.statusErrors = f.statusErrors[1:]
		return garage.ClusterStatus{}, err
	}
	return f.status, nil
}

func TestRunBootstrapLayoutRetriesStatusOnNextRun(t *testing.T) {
	fakeGarage := &bootstrapLayoutFake{
		status:       garage.ClusterStatus{LayoutVersion: 0},
		statusErrors: []error{errors.New("listener not ready")},
	}
	kube := bootstrapRuntimeClient(t)
	if _, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true}); err == nil {
		t.Fatal("expected listener error")
	}
	provision, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if provision || fakeGarage.statusCalls != 2 {
		t.Fatalf("result = %v, status calls = %d", provision, fakeGarage.statusCalls)
	}
}

func (f *bootstrapLayoutFake) PreviewClusterLayoutChanges(context.Context) (garage.LayoutPreview, error) {
	f.previewCalls++
	return f.preview, nil
}

func (f *bootstrapLayoutFake) GetClusterLayout(context.Context) (garage.ClusterLayout, error) {
	if len(f.layoutErrors) > 0 {
		err := f.layoutErrors[0]
		f.layoutErrors = f.layoutErrors[1:]
		if err != nil {
			return garage.ClusterLayout{}, err
		}
	}
	return f.observed, nil
}

func (f *bootstrapLayoutFake) UpdateClusterLayout(_ context.Context, request garage.LayoutUpdateRequest) (garage.ClusterLayout, error) {
	f.stageCalls++
	if f.onStage != nil {
		f.onStage()
	}
	if f.stageErr != nil {
		if f.stageState != nil {
			f.observed = *f.stageState
		}
		err := f.stageErr
		f.stageErr = nil
		return garage.ClusterLayout{}, err
	}
	if len(request.Roles) != 0 && (request.Roles[0].Remove || f.observed.Applied(request.Roles[0])) {
		f.observed.StagedRoleChanges = nil
	} else {
		f.observed.StagedRoleChanges = append([]garage.LayoutRoleChange(nil), request.Roles...)
	}
	return f.observed, nil
}

func (f *bootstrapLayoutFake) ApplyClusterLayout(_ context.Context, version int64) (garage.ApplyLayoutResult, error) {
	f.applyCalls++
	for _, change := range f.observed.StagedRoleChanges {
		f.observed.Roles = append(f.observed.Roles, garage.LayoutRole{ID: change.ID, Zone: change.Zone, Tags: append([]string(nil), change.Tags...), Capacity: cloneBootstrapCapacity(change.Capacity)})
	}
	f.observed.StagedRoleChanges = nil
	f.observed.Version = uint64(version)
	f.status.LayoutVersion = uint64(version)
	return garage.ApplyLayoutResult{Layout: f.observed}, nil
}

func cloneBootstrapCapacity(value *uint64) *uint64 {
	if value == nil {
		return nil
	}
	clone := *value
	return &clone
}

func bootstrapRuntimeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.GarageLayout{}).WithObjects(objects...).Build()
}

func bootstrapNode() garage.Node {
	return garage.Node{ID: strings.Repeat("a", 64), IsUp: true}
}

func bootstrapLayoutCR() *v1alpha1.GarageLayout {
	capacity := resource.MustParse("100Gi")
	return &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec:       v1alpha1.GarageLayoutSpec{Zone: "zone-a", Capacity: &capacity},
	}
}

func TestRunBootstrapLayoutAssignsEligibleNode(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		preview:  garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 0}},
	}
	provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !provision || fakeGarage.stageCalls != 1 || fakeGarage.previewCalls != 1 || fakeGarage.applyCalls != 1 {
		t.Fatalf("result = %v, calls = stage %d preview %d apply %d", provision, fakeGarage.stageCalls, fakeGarage.previewCalls, fakeGarage.applyCalls)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Version == nil || *current.Status.Version != 1 || current.Status.PendingIntent != nil || !current.Status.Owned || current.Status.NodeID != bootstrapNode().ID || len(current.Finalizers) != 0 {
		t.Fatalf("layout after bootstrap = %#v, finalizers = %v", current.Status, current.Finalizers)
	}
}

func TestRunBootstrapLayoutAcceptsInitializedSingleNodeWithoutMutation(t *testing.T) {
	kube := bootstrapRuntimeClient(t)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: bootstrapNode().ID, Zone: "zone-a", Capacity: uint64Pointer(1024)}}},
	}
	provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !provision || fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
		t.Fatalf("provision = %v, calls = stage %d/apply %d", provision, fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutRejectsUnsupportedTopologyOrIdentity(t *testing.T) {
	node := bootstrapNode()
	peer := garage.Node{ID: strings.Repeat("b", 64), IsUp: true}
	for _, tc := range []struct {
		name     string
		layout   func() *v1alpha1.GarageLayout
		status   garage.ClusterStatus
		observed garage.ClusterLayout
		wantErr  string
	}{
		{
			name:     "initialized multi-node",
			status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node, peer}},
			observed: garage.ClusterLayout{Version: 1},
			wantErr:  "single-node",
		},
		{
			name: "initialized node identity mismatch",
			layout: func() *v1alpha1.GarageLayout {
				layout := bootstrapLayoutCR()
				layout.Status.NodeID = node.ID
				return layout
			},
			status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{peer}},
			observed: garage.ClusterLayout{Version: 1},
			wantErr:  "node identity changed",
		},
		{
			name: "multi-node during recovery",
			layout: func() *v1alpha1.GarageLayout {
				layout := bootstrapLayoutCR()
				layout.UID = "layout-uid"
				layout.Status.NodeID = node.ID
				layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
					Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: layout.Generation,
					BaseVersion: 0,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 107374182400},
					Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage,
				}
				return layout
			},
			status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node, peer}},
			observed: garage.ClusterLayout{Version: 0},
			wantErr:  "single-node",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objects []client.Object
			if tc.layout != nil {
				objects = append(objects, tc.layout())
			}
			kube := bootstrapRuntimeClient(t, objects...)
			fakeGarage := &bootstrapLayoutFake{status: tc.status, observed: tc.observed}
			provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("runBootstrapLayout() = %v, %v, want %q", provision, err, tc.wantErr)
			}
			if provision || fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
				t.Fatalf("provision = %v, writes = stage %d/apply %d", provision, fakeGarage.stageCalls, fakeGarage.applyCalls)
			}
		})
	}
}

func TestRunBootstrapLayoutBlocksNodeSwapAfterRejection(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		stageErr: fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil {
		t.Fatal("expected initial rejection")
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.NodeID != bootstrapNode().ID || current.Status.Owned {
		t.Fatalf("status after rejection = %#v, want pinned nodeID without ownership", current.Status)
	}

	swapped := garage.Node{ID: strings.Repeat("b", 64), IsUp: true}
	fakeGarage.status = garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{swapped}}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil || !strings.Contains(err.Error(), "node identity changed") {
		t.Fatalf("runBootstrapLayout() after swap error = %v", err)
	}
	if fakeGarage.stageCalls != 1 || fakeGarage.applyCalls != 0 {
		t.Fatalf("writes after swap = stage %d/apply %d, want 1/0", fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutReobservesAfterRecoveredApply(t *testing.T) {
	for _, recoveryOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "provisions", true: "recovery-only"}[recoveryOnly], func(t *testing.T) {
			layout := bootstrapLayoutCR()
			layout.UID = "layout-uid"
			node := bootstrapNode()
			layout.Status.NodeID = node.ID
			layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
				Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: layout.Generation,
				BaseVersion: 0,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 107374182400},
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage,
			}
			kube := bootstrapRuntimeClient(t, layout)
			fakeGarage := &bootstrapLayoutFake{
				status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
				observed: garage.ClusterLayout{Version: 0},
				preview:  garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 0}},
			}
			provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: recoveryOnly})
			if err != nil {
				t.Fatal(err)
			}
			if provision == recoveryOnly {
				t.Fatalf("provision = %v, recoveryOnly = %v", provision, recoveryOnly)
			}
			if fakeGarage.stageCalls != 1 || fakeGarage.applyCalls != 1 {
				t.Fatalf("recovery writes = stage %d/apply %d", fakeGarage.stageCalls, fakeGarage.applyCalls)
			}
		})
	}
}

func TestRunBootstrapLayoutFinalizesStaleGenerationAsPending(t *testing.T) {
	layout := bootstrapLayoutCR()
	layout.UID = "layout-uid"
	layout.Generation = 2
	layout.Spec.Zone = "zone-b"
	layout.Finalizers = []string{bootstrapLayoutFinalizer}
	node := bootstrapNode()
	layout.Status.NodeID = node.ID
	layout.Status.ObservedGeneration = 1
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: string(layout.UID),
		Generation:  1,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 107374182400},
		Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
		Action:      v1alpha1.GarageLayoutIntentActionApply,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: uint64Pointer(107374182400)}}},
	}
	provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err != nil || !provision {
		t.Fatalf("runBootstrapLayout() = %v, %v", provision, err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, "Ready")
	if !current.Status.Owned || current.Status.NodeID != node.ID || current.Status.PendingIntent != nil || len(current.Finalizers) != 0 {
		t.Fatalf("status = %#v, finalizers = %v", current.Status, current.Finalizers)
	}
	if current.Status.ObservedGeneration != 1 || condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "LayoutWritePending" {
		t.Fatalf("observedGeneration = %d, condition = %#v, want gen 1 and False/LayoutWritePending", current.Status.ObservedGeneration, condition)
	}
}

func TestRunBootstrapLayoutClearsStaleOwnershipOnVersionZero(t *testing.T) {
	layout := bootstrapLayoutCR()
	layout.Status.NodeID = bootstrapNode().ID
	layout.Status.Owned = true
	layout.Status.Conditions = []metav1.Condition{{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		ObservedGeneration: layout.Generation,
		Reason:             "LayoutReady",
		Message:            "Garage layout matches the declaration.",
	}}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		stageErr: fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil {
		t.Fatal("expected rejection")
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, "Ready")
	if current.Status.Owned || current.Status.NodeID != bootstrapNode().ID || condition == nil || condition.Status != metav1.ConditionFalse {
		t.Fatalf("status = %#v", current.Status)
	}
}

func TestRunBootstrapLayoutPreservesOwnershipOnUnconfirmedAbsence(t *testing.T) {
	nodeA := bootstrapNode()
	nodeB := garage.Node{ID: strings.Repeat("b", 64), IsUp: true}
	for _, tc := range []struct {
		name      string
		status    garage.ClusterStatus
		observed  garage.ClusterLayout
		layoutErr error
	}{
		{
			name:     "different node ID",
			status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{nodeB}},
			observed: garage.ClusterLayout{Version: 0},
		},
		{
			name:     "no known nodes",
			status:   garage.ClusterStatus{LayoutVersion: 0},
			observed: garage.ClusterLayout{Version: 0},
		},
		{
			name:     "offline node",
			status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: nodeA.ID, IsUp: false}}},
			observed: garage.ClusterLayout{Version: 0},
		},
		{
			name:      "layout observation timeout",
			status:    garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{nodeA}},
			layoutErr: errors.New("layout read timed out"),
		},
		{
			name:     "inconsistent status version 0 and layout version 1",
			status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{nodeA}},
			observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: nodeA.ID, Zone: "zone-a", Capacity: uint64Pointer(107374182400)}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := bootstrapLayoutCR()
			layout.Status.NodeID = nodeA.ID
			layout.Status.Owned = true
			version := int64(1)
			layout.Status.Version = &version
			kube := bootstrapRuntimeClient(t, layout)
			fakeGarage := &bootstrapLayoutFake{
				status:   tc.status,
				observed: tc.observed,
			}
			if tc.layoutErr != nil {
				fakeGarage.layoutErrors = []error{tc.layoutErr}
			}
			provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
			if err == nil || provision {
				t.Fatalf("runBootstrapLayout() = %v, %v, want error", provision, err)
			}
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), clientKey(), current); err != nil {
				t.Fatal(err)
			}
			if !current.Status.Owned || current.Status.NodeID != nodeA.ID {
				t.Fatalf("ownership lost on uncertain observation: %#v", current.Status)
			}

			// When node A becomes reachable again with its intact initialized layout, bootstrap succeeds with ownership intact.
			fakeGarage.status = garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{nodeA}}
			fakeGarage.observed = garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: nodeA.ID, Zone: "zone-a", Capacity: uint64Pointer(107374182400)}}}
			fakeGarage.layoutErrors = nil
			provision, err = runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
			if err != nil || !provision {
				t.Fatalf("recovery runBootstrapLayout() = %v, %v", provision, err)
			}
			if err := kube.Get(context.Background(), clientKey(), current); err != nil {
				t.Fatal(err)
			}
			if !current.Status.Owned || current.Status.NodeID != nodeA.ID {
				t.Fatalf("ownership after recovery = %#v", current.Status)
			}
		})
	}
}

func TestRunBootstrapLayoutSeedsOnlyWhenDeclarationIsMissing(t *testing.T) {
	kube := bootstrapRuntimeClient(t)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		preview:  garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 0}},
	}
	options := bootstrapOptions{LayoutZone: "zone-a", LayoutCapacity: "100Gi"}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, options); err != nil {
		t.Fatal(err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Spec.Zone != "zone-a" || current.Spec.Capacity == nil || fakeGarage.stageCalls != 1 {
		t.Fatalf("seeded layout = %#v, stage calls = %d", current, fakeGarage.stageCalls)
	}
}

func TestRunBootstrapLayoutDoesNotSeedAnIneligibleCluster(t *testing.T) {
	peer := garage.Node{ID: strings.Repeat("b", 64), IsUp: true}
	tests := []struct {
		name     string
		status   garage.ClusterStatus
		observed garage.ClusterLayout
	}{
		{name: "no nodes", status: garage.ClusterStatus{LayoutVersion: 0}},
		{name: "multi-node", status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode(), peer}}},
		{name: "offline node", status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{{ID: bootstrapNode().ID}}}},
		{name: "active role", status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 0, Roles: []garage.LayoutRole{{ID: bootstrapNode().ID}}}},
		{name: "foreign staging", status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 0, StagedRoleChanges: []garage.LayoutRoleChange{{ID: bootstrapNode().ID, Remove: true}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			kube := bootstrapRuntimeClient(t)
			fakeGarage := &bootstrapLayoutFake{status: test.status, observed: test.observed}
			_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{LayoutZone: "zone-a", LayoutCapacity: "100Gi"})
			if err == nil {
				t.Fatal("runBootstrapLayout() unexpectedly succeeded")
			}
			current := &v1alpha1.GarageLayout{}
			if getErr := kube.Get(context.Background(), clientKey(), current); !apierrors.IsNotFound(getErr) {
				t.Fatalf("seeded layout = %#v, Get() error = %v", current, getErr)
			}
		})
	}
}

func TestRunBootstrapLayoutRequiresAuthoritativeDeclaration(t *testing.T) {
	kube := bootstrapRuntimeClient(t)
	fakeGarage := &bootstrapLayoutFake{status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 0}}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "no authoritative declaration") {
		t.Fatalf("error = %v", err)
	}
	if fakeGarage.stageCalls != 0 {
		t.Fatal("bootstrap staged a layout without a declaration")
	}
}

func TestRunBootstrapLayoutCompensatesPlacementRejection(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		preview:  garage.LayoutPreview{Error: "not enough zones"},
	}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if getErr := kube.Get(context.Background(), clientKey(), current); getErr != nil {
		t.Fatal(getErr)
	}
	if fakeGarage.stageCalls != 2 || fakeGarage.applyCalls != 0 || current.Status.PendingIntent != nil || current.Status.Rejection == nil || current.Status.Owned || current.Status.NodeID != bootstrapNode().ID || len(current.Finalizers) != 0 {
		t.Fatalf("rejection recovery = %#v, calls = stage %d apply %d", current, fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutVerifiesStageRejectionBeforeRelease(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		stageErr: fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
	}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.PendingIntent != nil || current.Status.Rejection == nil || len(current.Finalizers) != 0 {
		t.Fatalf("verified rejection = %#v, finalizers = %v", current.Status, current.Finalizers)
	}
}

func TestRunBootstrapLayoutReleasesResolvedRejectionAfterRestart(t *testing.T) {
	layout := bootstrapLayoutCR()
	baseClient := bootstrapRuntimeClient(t, layout)
	kube := &failOnceMetadataUpdateClient{Client: baseClient, failOn: 2, err: errors.New("simulated crash before finalizer release")}
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		stageErr: fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil {
		t.Fatal("first bootstrap run unexpectedly succeeded")
	}
	current := &v1alpha1.GarageLayout{}
	if err := baseClient.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.PendingIntent != nil || current.Status.Rejection == nil || !controllerutil.ContainsFinalizer(current, bootstrapLayoutFinalizer) {
		t.Fatalf("state after simulated crash = %#v, finalizers = %v", current.Status, current.Finalizers)
	}
	fakeGarage.statusErrors = []error{errors.New("Garage unavailable")}
	provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
	if err != nil || provision {
		t.Fatalf("recovery run = %v, %v", provision, err)
	}
	if err := baseClient.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if controllerutil.ContainsFinalizer(current, bootstrapLayoutFinalizer) || current.Status.PendingIntent != nil || fakeGarage.stageCalls != 1 {
		t.Fatalf("state after recovery = %#v, finalizers = %v, stage calls = %d", current.Status, current.Finalizers, fakeGarage.stageCalls)
	}
}

func TestRunBootstrapLayoutPreservesStageRejectionIntentWhenReobserveFails(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	observationErr := errors.New("layout observation failed")
	fakeGarage := &bootstrapLayoutFake{
		status:       garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed:     garage.ClusterLayout{Version: 0},
		layoutErrors: []error{nil, observationErr},
		stageErr:     fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
	}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "uncertain") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, "Ready")
	if current.Status.PendingIntent == nil || current.Status.Rejection != nil || len(current.Finalizers) == 0 || condition == nil || condition.Reason != "LayoutWriteUncertain" {
		t.Fatalf("unresolved rejection = %#v, finalizers = %v, condition = %#v", current.Status, current.Finalizers, condition)
	}
}

func TestRunBootstrapLayoutPreservesUnexpectedStageAfterRejection(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:     garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed:   garage.ClusterLayout{Version: 0},
		stageErr:   fmt.Errorf("%w: invalid role", garage.ErrInvalidLayout),
		stageState: &garage.ClusterLayout{Version: 0, StagedRoleChanges: []garage.LayoutRoleChange{{ID: bootstrapNode().ID, Remove: true}}},
	}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "unexpected layout state") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Conditions, "Ready")
	if current.Status.PendingIntent == nil || current.Status.Rejection != nil || len(current.Finalizers) == 0 || condition == nil || condition.Reason != "LayoutConflict" {
		t.Fatalf("unexpected-stage recovery = %#v, finalizers = %v, condition = %#v", current.Status, current.Finalizers, condition)
	}
}

func TestRunBootstrapLayoutRetriesResolvedPlacementRejectionOnFreshRun(t *testing.T) {
	layout := bootstrapLayoutCR()
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}},
		observed: garage.ClusterLayout{Version: 0},
		preview:  garage.LayoutPreview{Error: "not enough zones"},
	}
	for range 2 {
		if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil {
			t.Fatal("bootstrap unexpectedly succeeded with an infeasible placement")
		}
	}
	if fakeGarage.stageCalls != 4 || fakeGarage.applyCalls != 0 {
		t.Fatalf("fresh runs = stage %d/apply %d, want two stage and two compensation requests", fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutCompensatesDeletingStagedAssignment(t *testing.T) {
	layout := bootstrapLayoutCR()
	cap100 := resource.MustParse("100")
	layout.Spec.Capacity = &cap100
	layout.UID = "layout-uid"
	layout.Generation = 1
	node := bootstrapNode()
	stagedCapacity := uint64(100)
	layout.DeletionTimestamp = func() *metav1.Time { value := metav1.Now(); return &value }()
	layout.Finalizers = []string{bootstrapLayoutFinalizer}
	layout.Status.NodeID = node.ID
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: 1,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionApply,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{Version: 0, StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: &stagedCapacity}}},
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil || !strings.Contains(err.Error(), "cannot hand off a token") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	if fakeGarage.stageCalls != 1 || fakeGarage.applyCalls != 0 {
		t.Fatalf("deletion writes = stage %d/apply %d", fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	if current.Name != "" && (len(current.Finalizers) != 0 || current.Status.PendingIntent != nil) {
		t.Fatalf("deletion recovery = %#v", current)
	}
}

func TestRunBootstrapLayoutRetriesUncommittedStage(t *testing.T) {
	layout := bootstrapLayoutCR()
	layout.UID = "layout-uid"
	layout.Generation = 1
	layout.Status.NodeID = bootstrapNode().ID
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: "layout-uid", Generation: 1,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: bootstrapNode().ID, Zone: "zone-a", Tags: []string{}, Capacity: 107374182400},
		Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched, Action: v1alpha1.GarageLayoutIntentActionStage,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 0}, preview: garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 1}}}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if fakeGarage.stageCalls != 1 || fakeGarage.applyCalls != 1 {
		t.Fatal("bootstrap did not recover")
	}
}

func TestRunBootstrapLayoutDoesNotDispatchPreparedCompensationWithoutStaging(t *testing.T) {
	layout := bootstrapLayoutCR()
	cap100 := resource.MustParse("100")
	layout.Spec.Capacity = &cap100
	layout.UID = "layout-uid"
	node := bootstrapNode()
	layout.Status.NodeID = node.ID
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: layout.Generation,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionCompensate,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}}, observed: garage.ClusterLayout{Version: 0}}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	if fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
		t.Fatalf("compensation writes = stage %d/apply %d", fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutDoesNotApplyPreparedStageOverForeignStaging(t *testing.T) {
	layout := bootstrapLayoutCR()
	cap100 := resource.MustParse("100")
	layout.Spec.Capacity = &cap100
	layout.UID = "layout-uid"
	node := bootstrapNode()
	layout.Status.NodeID = node.ID
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: layout.Generation,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{Version: 0, StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: uint64Pointer(100)}}},
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil || !strings.Contains(err.Error(), "before its stage dispatch") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	if fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
		t.Fatalf("foreign staging writes = stage %d/apply %d", fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutDoesNotBindAmbiguousCommittedStage(t *testing.T) {
	layout := bootstrapLayoutCR()
	cap100 := resource.MustParse("100")
	layout.Spec.Capacity = &cap100
	layout.UID = "layout-uid"
	node := bootstrapNode()
	layout.Status.NodeID = node.ID
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer: v1alpha1.GarageLayoutIntentWriterBootstrap, ResourceUID: string(layout.UID), Generation: layout.Generation,
		BaseVersion: 0,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage,
	}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: uint64Pointer(100)}}},
	}
	if _, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{}); err == nil || !strings.Contains(err.Error(), "attribution is ambiguous") {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if err := kube.Get(context.Background(), clientKey(), current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Owned || current.Status.PendingIntent != nil || fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
		t.Fatalf("ambiguous recovery = %#v, writes stage %d/apply %d", current.Status, fakeGarage.stageCalls, fakeGarage.applyCalls)
	}
}

func TestRunBootstrapLayoutDoesNotProvisionTokenForDeletingCR(t *testing.T) {
	layout := bootstrapLayoutCR()
	now := metav1.NewTime(time.Now())
	layout.DeletionTimestamp = &now
	layout.Finalizers = []string{bootstrapLayoutFinalizer}
	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 0}}
	_, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{})
	if err == nil || !strings.Contains(err.Error(), "cannot hand off a token") {
		t.Fatalf("error = %v", err)
	}
	current := &v1alpha1.GarageLayout{}
	if getErr := kube.Get(context.Background(), clientKey(), current); getErr != nil && !apierrors.IsNotFound(getErr) {
		t.Fatal(getErr)
	}
	if current.Name != "" && len(current.Finalizers) != 0 {
		t.Fatalf("finalizer remained after deletion handoff: %#v", current.Finalizers)
	}
}

func TestRunBootstrapLayoutLeavesInitializedDeletionToController(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		withControllerIntent bool
		recoveryOnly         bool
		wantProvision        bool
	}{
		{name: "without intent", wantProvision: true},
		{name: "with controller intent", withControllerIntent: true, wantProvision: true},
		{name: "recovery only without intent", recoveryOnly: true, wantProvision: false},
		{name: "recovery only with controller intent", withControllerIntent: true, recoveryOnly: true, wantProvision: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := bootstrapLayoutCR()
			layout.UID = "layout-uid"
			now := metav1.Now()
			layout.DeletionTimestamp = &now
			layout.Finalizers = []string{bootstrapLayoutFinalizer}
			if tc.withControllerIntent {
				layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
					Writer:      v1alpha1.GarageLayoutIntentWriterController,
					ResourceUID: string(layout.UID),
					Generation:  layout.Generation,
					BaseVersion: 1,
					Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
					Action:      v1alpha1.GarageLayoutIntentActionStage,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: bootstrapNode().ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
				}
			}
			kube := bootstrapRuntimeClient(t, layout)
			fakeGarage := &bootstrapLayoutFake{status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{bootstrapNode()}}, observed: garage.ClusterLayout{Version: 1}}
			provision, err := runBootstrapLayout(context.Background(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: tc.recoveryOnly})
			if err != nil || provision != tc.wantProvision {
				t.Fatalf("runBootstrapLayout() = %v, %v, want provision=%v", provision, err, tc.wantProvision)
			}
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), clientKey(), current); err != nil {
				t.Fatal(err)
			}
			if !controllerutil.ContainsFinalizer(current, bootstrapLayoutFinalizer) {
				t.Fatalf("finalizers = %v, want bootstrap finalizer preserved", current.Finalizers)
			}
		})
	}
}

func TestBootstrapAndControllerRecoverTerminatingLayoutAfterReinstall(t *testing.T) {
	node := bootstrapNode()
	stagedCapacity := uint64(200)
	layout := bootstrapLayoutCR()
	cap200 := resource.MustParse("200")
	layout.Spec.Capacity = &cap200
	layout.UID = "layout-uid"
	layout.Generation = 2
	now := metav1.Now()
	layout.DeletionTimestamp = &now
	layout.Finalizers = []string{bootstrapLayoutFinalizer}
	layout.Status.Owned = true
	layout.Status.NodeID = node.ID
	layout.Status.Version = bootstrapVersion(1)
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: string(layout.UID),
		Generation:  2,
		BaseVersion: 1,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: int64(stagedCapacity)},
		Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
	}

	kube := bootstrapRuntimeClient(t, layout)
	fakeGarage := &bootstrapLayoutFake{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{
			Version:           1,
			Roles:             []garage.LayoutRole{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: uint64Pointer(100)}},
			StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: &stagedCapacity}},
		},
	}

	// Reinstall bootstrap observes initialized Garage with a terminating GarageLayout and still provisions credentials.
	provision, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{})
	if err != nil || !provision {
		t.Fatalf("runBootstrapLayout() = %v, %v, want true, nil", provision, err)
	}

	secretClient := k8sfake.NewSimpleClientset()
	secretClient.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
		action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "reinstall-secret-uid"
		return false, nil, nil
	})
	tokenOp := &fakeAdminTokenOperator{}
	if err := ensureAdminToken(t.Context(), secretClient.CoreV1().Secrets("operator"), bootstrapTestOptions(), tokenOp); err != nil {
		t.Fatalf("ensureAdminToken() error = %v", err)
	}
	provisionedSecret, err := secretClient.CoreV1().Secrets("operator").Get(t.Context(), bootstrapTestOptions().SecretName, metav1.GetOptions{})
	if err != nil || len(provisionedSecret.Data[bootstrapTestOptions().SecretKey]) == 0 {
		t.Fatalf("expected provisioned admin token Secret, got secret=%v err=%v", provisionedSecret, err)
	}

	// With credentials provisioned, the controller finalizes the pending layout intent and releases the finalizer.
	reconciler := &controller.GarageLayoutReconciler{
		Client:    kube,
		APIReader: kube,
		Layout:    fakeGarage,
	}
	req := ctrl.Request{NamespacedName: clientKey()}
	for range 10 {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		current := &v1alpha1.GarageLayout{}
		if err := kube.Get(t.Context(), clientKey(), current); apierrors.IsNotFound(err) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if err := kube.Get(t.Context(), clientKey(), &v1alpha1.GarageLayout{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected terminating GarageLayout deleted after controller finalization, got err=%v", err)
	}
	if fakeGarage.observed.HasStaging() {
		t.Fatalf("expected staged layout neutralized during finalization, got %#v", fakeGarage.observed.StagedRoleChanges)
	}
}

func TestRunBootstrapLayoutRejectsInconsistentStatus(t *testing.T) {
	node := bootstrapNode()
	validIntent := &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: "layout-uid",
		Generation:  1,
		BaseVersion: 0,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100},
	}

	for _, tc := range []struct {
		name   string
		status v1alpha1.GarageLayoutStatus
	}{
		{
			name: "pending intent with rejection",
			status: v1alpha1.GarageLayoutStatus{
				NodeID:        node.ID,
				PendingIntent: validIntent,
				Rejection:     &v1alpha1.GarageLayoutRejection{Generation: 1, BaseVersion: 0, Digest: "abc", Reason: "PlacementRejected"},
			},
		},
		{
			name: "owned without nodeID",
			status: v1alpha1.GarageLayoutStatus{
				Owned: true,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := bootstrapLayoutCR()
			layout.UID = "layout-uid"
			layout.Generation = 1
			layout.Status = tc.status
			kube := bootstrapRuntimeClient(t, layout)
			fakeGarage := &bootstrapLayoutFake{
				status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
				observed: garage.ClusterLayout{Version: 0},
			}
			_, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
			if err == nil || !strings.Contains(err.Error(), "status is inconsistent") {
				t.Fatalf("runBootstrapLayout() error = %v", err)
			}
			if fakeGarage.stageCalls != 0 || fakeGarage.applyCalls != 0 {
				t.Fatalf("unexpected Garage mutations: stage=%d apply=%d", fakeGarage.stageCalls, fakeGarage.applyCalls)
			}
		})
	}
}

func TestRunBootstrapLayoutRecoveryRestoresFinalizerBeforeDispatch(t *testing.T) {
	node := bootstrapNode()
	layout := bootstrapLayoutCR()
	layout.UID = "layout-uid"
	layout.Generation = 1
	layout.Status = v1alpha1.GarageLayoutStatus{
		NodeID:  node.ID,
		Version: bootstrapVersion(0),
		PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
			Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
			ResourceUID: "layout-uid",
			Generation:  1,
			BaseVersion: 0,
			Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
			Action:      v1alpha1.GarageLayoutIntentActionStage,
			Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: 100 << 30},
		},
	}
	kube := bootstrapRuntimeClient(t, layout)
	sawFinalizerBeforeStage := false
	fakeGarage := &bootstrapLayoutFake{
		status:   garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
		observed: garage.ClusterLayout{Version: 0},
		preview:  garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 0}},
		onStage: func() {
			current := &v1alpha1.GarageLayout{}
			if err := kube.Get(t.Context(), clientKey(), current); err == nil {
				sawFinalizerBeforeStage = controllerutil.ContainsFinalizer(current, bootstrapLayoutFinalizer)
			}
		},
	}
	if _, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true}); err != nil {
		t.Fatalf("runBootstrapLayout() error = %v", err)
	}
	if !sawFinalizerBeforeStage {
		t.Fatal("bootstrap staged Garage layout without restoring cleanup finalizer first")
	}
}

func TestRunBootstrapLayoutRejectsContradictoryCommittedOrCompensatingIntent(t *testing.T) {
	node := bootstrapNode()
	wrongCap := uint64(100 << 30)
	wrongRole := garage.LayoutRole{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: &wrongCap}

	t.Run("contradictory committed apply does not establish ownership", func(t *testing.T) {
		layout := bootstrapLayoutCR()
		layout.UID = "layout-uid"
		layout.Generation = 1
		layout.Finalizers = []string{bootstrapLayoutFinalizer}
		layout.Status = v1alpha1.GarageLayoutStatus{
			NodeID:  node.ID,
			Version: bootstrapVersion(0),
			PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
				ResourceUID: "layout-uid",
				Generation:  1,
				BaseVersion: 0,
				Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
				Action:      v1alpha1.GarageLayoutIntentActionApply,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: int64(wrongCap)},
			},
		}
		kube := bootstrapRuntimeClient(t, layout)
		committedNode := garage.Node{ID: node.ID, IsUp: true, Role: &wrongRole}
		fakeGarage := &bootstrapLayoutFake{
			status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{committedNode}},
			observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{wrongRole}},
		}
		_, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
		if err == nil || !strings.Contains(err.Error(), "status is inconsistent") {
			t.Fatalf("runBootstrapLayout() error = %v", err)
		}
		current := &v1alpha1.GarageLayout{}
		if err := kube.Get(t.Context(), clientKey(), current); err != nil {
			t.Fatal(err)
		}
		if current.Status.Owned || current.Status.PendingIntent != nil {
			t.Fatalf("contradictory bootstrap intent established ownership or stayed armed: %+v", current.Status)
		}

		// Incrementing generation after retirement must not restore authority.
		current.Spec.Zone = "zone-b"
		current.Generation = 2
		if err := kube.Update(t.Context(), current); err != nil {
			t.Fatal(err)
		}
		if _, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true}); err != nil {
			t.Fatalf("post-edit runBootstrapLayout() error = %v", err)
		}
		if err := kube.Get(t.Context(), clientKey(), current); err != nil {
			t.Fatal(err)
		}
		if current.Status.Owned {
			t.Fatal("spec edit after retired contradictory bootstrap intent established ownership")
		}
	})

	t.Run("future-generation bootstrap intent is rejected and retired", func(t *testing.T) {
		layout := bootstrapLayoutCR()
		layout.UID = "layout-uid"
		layout.Generation = 1
		layout.Finalizers = []string{bootstrapLayoutFinalizer}
		layout.Status = v1alpha1.GarageLayoutStatus{
			NodeID:  node.ID,
			Version: bootstrapVersion(0),
			PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
				ResourceUID: "layout-uid",
				Generation:  2,
				BaseVersion: 0,
				Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
				Action:      v1alpha1.GarageLayoutIntentActionApply,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "zone-a", Tags: []string{}, Capacity: int64(wrongCap)},
			},
		}
		kube := bootstrapRuntimeClient(t, layout)
		committedNode := garage.Node{ID: node.ID, IsUp: true, Role: &wrongRole}
		fakeGarage := &bootstrapLayoutFake{
			status:   garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{committedNode}},
			observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{wrongRole}},
		}
		_, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
		if err == nil || !strings.Contains(err.Error(), "status is inconsistent") {
			t.Fatalf("runBootstrapLayout() error = %v", err)
		}
		current := &v1alpha1.GarageLayout{}
		if err := kube.Get(t.Context(), clientKey(), current); err != nil {
			t.Fatal(err)
		}
		if current.Status.Owned || current.Status.PendingIntent != nil {
			t.Fatalf("future-generation bootstrap intent stayed armed or owned: %+v", current.Status)
		}
	})

	t.Run("contradictory compensation does not neutralize staging even during deletion", func(t *testing.T) {
		now := metav1.Now()
		layout := bootstrapLayoutCR()
		layout.UID = "layout-uid"
		layout.Generation = 1
		layout.DeletionTimestamp = &now
		layout.Finalizers = []string{bootstrapLayoutFinalizer}
		layout.Status = v1alpha1.GarageLayoutStatus{
			NodeID:  node.ID,
			Version: bootstrapVersion(0),
			PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
				ResourceUID: "layout-uid",
				Generation:  1,
				BaseVersion: 0,
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
				Action:      v1alpha1.GarageLayoutIntentActionCompensate,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: int64(wrongCap)},
			},
		}
		kube := bootstrapRuntimeClient(t, layout)
		fakeGarage := &bootstrapLayoutFake{
			status: garage.ClusterStatus{LayoutVersion: 0, Nodes: []garage.Node{node}},
			observed: garage.ClusterLayout{
				Version:           0,
				StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: &wrongCap}},
			},
		}
		_, err := runBootstrapLayout(t.Context(), kube, fakeGarage, bootstrapOptions{RecoveryOnly: true})
		if err == nil || !strings.Contains(err.Error(), "status is inconsistent") {
			t.Fatalf("runBootstrapLayout() error = %v", err)
		}
		if fakeGarage.stageCalls != 0 || !fakeGarage.observed.HasStaging() {
			t.Fatalf("contradictory compensation mutated staging: calls=%d staged=%#v", fakeGarage.stageCalls, fakeGarage.observed.StagedRoleChanges)
		}
	})
}

func clientKey() client.ObjectKey {
	return client.ObjectKey{Name: "cluster"}
}

func uint64Pointer(value uint64) *uint64 {
	return &value
}
