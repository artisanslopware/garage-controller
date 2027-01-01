package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type faultMode int

const (
	faultNone faultMode = iota
	faultBeforeCommit
	faultAfterCommit
)

var (
	errInjectedBeforeCommit = errors.New("injected error before commit")
	errInjectedAfterCommit  = errors.New("injected lost response after commit")
)

type faultKey struct {
	op   string
	call int
}

type faultInjector struct {
	counts map[string]int
	faults map[faultKey]faultMode
	fired  map[faultKey]int
}

func newFaultInjector(op string, call int, mode faultMode) *faultInjector {
	fi := &faultInjector{
		counts: make(map[string]int),
		faults: make(map[faultKey]faultMode),
		fired:  make(map[faultKey]int),
	}
	if mode != faultNone {
		fi.faults[faultKey{op: op, call: call}] = mode
	}
	return fi
}

func (f *faultInjector) next(op string) faultMode {
	if f == nil {
		return faultNone
	}
	f.counts[op]++
	key := faultKey{op: op, call: f.counts[op]}
	mode := f.faults[key]
	if mode != faultNone {
		f.fired[key]++
	}
	return mode
}

func (f *faultInjector) assertAllFired(t *testing.T) {
	t.Helper()
	if f == nil {
		return
	}
	for key, mode := range f.faults {
		if mode != faultNone && f.fired[key] == 0 {
			t.Fatalf("armed fault %s#%d (mode %d) never fired (seen %d calls)", key.op, key.call, mode, f.counts[key.op])
		}
	}
}

type faultyKubeState struct {
	client.Client
	faults *faultInjector
	writes int
}

func newFaultyKubeClient(t *testing.T, faults *faultInjector, objects ...client.Object) *faultyKubeState {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	state := &faultyKubeState{faults: faults}
	state.Client = newBucketFakeClientBuilder(scheme).
		WithStatusSubresource(
			&v1alpha1.GarageLayout{},
			&v1alpha1.GarageBucket{},
			&v1alpha1.GarageAccessKey{},
		).
		WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetUID() == "" {
					obj.SetUID(types.UID("uid-" + obj.GetName()))
				}
				mode := state.faults.next("kube.create")
				if mode == faultBeforeCommit {
					return errInjectedBeforeCommit
				}
				state.writes++
				if err := c.Create(ctx, obj, opts...); err != nil {
					return err
				}
				if mode == faultAfterCommit {
					return errInjectedAfterCommit
				}
				return nil
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				mode := state.faults.next("kube.update")
				if mode == faultBeforeCommit {
					return errInjectedBeforeCommit
				}
				state.writes++
				if err := c.Update(ctx, obj, opts...); err != nil {
					return err
				}
				if mode == faultAfterCommit {
					return errInjectedAfterCommit
				}
				return nil
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				mode := state.faults.next("kube.update")
				if mode == faultBeforeCommit {
					return errInjectedBeforeCommit
				}
				state.writes++
				if err := c.Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				if mode == faultAfterCommit {
					return errInjectedAfterCommit
				}
				return nil
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				mode := state.faults.next("kube.delete")
				if mode == faultBeforeCommit {
					return errInjectedBeforeCommit
				}
				state.writes++
				if err := c.Delete(ctx, obj, opts...); err != nil {
					return err
				}
				if mode == faultAfterCommit {
					return errInjectedAfterCommit
				}
				return nil
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				mode := state.faults.next("kube.status")
				if mode == faultBeforeCommit {
					return errInjectedBeforeCommit
				}
				state.writes++
				if err := c.SubResource(sub).Update(ctx, obj, opts...); err != nil {
					return err
				}
				if mode == faultAfterCommit {
					return errInjectedAfterCommit
				}
				return nil
			},
		}).
		Build()
	return state
}

// staleCacheClient serves reads from a stale snapshot while routing writes to live.
type staleCacheClient struct {
	client.Client
	stale client.Reader
}

func (c *staleCacheClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.stale.Get(ctx, key, obj, opts...)
}

func (c *staleCacheClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.stale.List(ctx, list, opts...)
}

func newStaleSnapshotClient(t *testing.T, live client.Client, staleObjects ...runtime.Object) client.Client {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	objs := make([]client.Object, 0, len(staleObjects))
	for _, o := range staleObjects {
		objs = append(objs, o.(client.Object))
	}
	stale := newBucketFakeClientBuilder(scheme).WithObjects(objs...).Build()
	return &staleCacheClient{Client: live, stale: stale}
}

// convergeWithRestarts recreates a fresh reconciler on every pass to simulate process restarts,
// checks invariants after every step, and verifies zero Garage or Kubernetes mutations after convergence.
func convergeWithRestarts(
	t *testing.T,
	maxPasses int,
	makeReconciler func() reconcile.Reconciler,
	req ctrl.Request,
	checkInvariant func(*testing.T),
	isConverged func(*testing.T) bool,
	garageMutations func() int,
	kubeWrites func() int,
) {
	t.Helper()
	converged := false
	for range maxPasses {
		r := makeReconciler()
		_, _ = r.Reconcile(context.Background(), req)
		if checkInvariant != nil {
			checkInvariant(t)
		}
		if isConverged(t) {
			converged = true
			break
		}
	}
	if !converged {
		t.Fatalf("did not converge within %d passes", maxPasses)
	}
	beforeGarage, beforeKube := garageMutations(), kubeWrites()
	for range 2 {
		r := makeReconciler()
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("steady-state Reconcile() error = %v", err)
		}
		if checkInvariant != nil {
			checkInvariant(t)
		}
	}
	if afterGarage := garageMutations(); afterGarage != beforeGarage {
		t.Fatalf("steady-state Garage mutations = %d, want 0", afterGarage-beforeGarage)
	}
	if afterKube := kubeWrites(); afterKube != beforeKube {
		t.Fatalf("steady-state Kubernetes writes = %d, want 0", afterKube-beforeKube)
	}
}

type faultyLayoutBackend struct {
	fakeLayoutClient
	faults *faultInjector
}

func (f *faultyLayoutBackend) UpdateClusterLayout(ctx context.Context, req garage.LayoutUpdateRequest) (garage.ClusterLayout, error) {
	mode := f.faults.next("garage.stage")
	if mode == faultBeforeCommit {
		return garage.ClusterLayout{}, errInjectedBeforeCommit
	}
	out, err := f.fakeLayoutClient.UpdateClusterLayout(ctx, req)
	if err != nil {
		return garage.ClusterLayout{}, err
	}
	if mode == faultAfterCommit {
		return garage.ClusterLayout{}, errInjectedAfterCommit
	}
	return out, nil
}

func (f *faultyLayoutBackend) ApplyClusterLayout(ctx context.Context, version int64) (garage.ApplyLayoutResult, error) {
	mode := f.faults.next("garage.apply")
	if mode == faultBeforeCommit {
		return garage.ApplyLayoutResult{}, errInjectedBeforeCommit
	}
	out, err := f.fakeLayoutClient.ApplyClusterLayout(ctx, version)
	if err != nil {
		return garage.ApplyLayoutResult{}, err
	}
	if mode == faultAfterCommit {
		return garage.ApplyLayoutResult{}, errInjectedAfterCommit
	}
	return out, nil
}

func (f *faultyLayoutBackend) mutations() int {
	return f.updateCalls + f.applyCalls
}

func TestGarageLayoutFaultInjectionConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"kube.update", 1, faultBeforeCommit},
		{"kube.update", 1, faultAfterCommit},
		{"kube.status", 1, faultBeforeCommit},
		{"kube.status", 1, faultAfterCommit},
		{"kube.status", 2, faultAfterCommit},
		{"kube.status", 3, faultAfterCommit},
		{"garage.stage", 1, faultBeforeCommit},
		{"garage.stage", 1, faultAfterCommit},
		{"garage.apply", 1, faultBeforeCommit},
		{"garage.apply", 1, faultAfterCommit},
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for _, ft := range faultTargets {
		t.Run(fmt.Sprintf("%s#%d/%d", ft.op, ft.call, ft.mode), func(t *testing.T) {
			faults := newFaultInjector(ft.op, ft.call, ft.mode)
			layout := newGarageLayout()
			kube := newFaultyKubeClient(t, faults, layout)
			backend := &faultyLayoutBackend{
				fakeLayoutClient: fakeLayoutClient{
					status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
					layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{}, StagedRoleChanges: []garage.LayoutRoleChange{}},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: backend}
			}

			convergeWithRestarts(
				t, 20, makeReconciler, req,
				func(t *testing.T) {
					if len(backend.layout.Roles) > 1 {
						t.Fatalf("unexpected extra roles: %#v", backend.layout.Roles)
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageLayout{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					return cur.Status.Owned &&
						cur.Status.NodeID == layoutNodeIDForControllerTests &&
						cur.Status.PendingIntent == nil &&
						len(cur.Finalizers) == 0 &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)

			// Concurrent spec change mid-flight after a lost stage response must compensate 200Gi
			// without ever committing it, then apply 300Gi in a single layout version increment.
			cur := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cap200 := mustQuantity("200Gi")
			cur.Spec.Capacity = &cap200
			cur.Generation = 2
			kube.faults = newFaultInjector("none", 0, faultNone)
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			stageFault := newFaultInjector("garage.stage", 1, faultAfterCommit)
			backend.faults = stageFault
			for range 2 {
				_, _ = makeReconciler().Reconcile(context.Background(), req)
			}
			stageFault.assertAllFired(t)
			if !backend.layout.HasStaging() {
				t.Fatal("expected 200Gi assignment to be staged before concurrent spec change")
			}

			appliesBefore := backend.applyCalls
			versionBefore := backend.layout.Version
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cap300 := mustQuantity("300Gi")
			cur.Spec.Capacity = &cap300
			cur.Generation = 3
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			backend.faults = newFaultInjector("none", 0, faultNone)
			convergeWithRestarts(
				t, 20, makeReconciler, req,
				func(t *testing.T) {
					if role, ok := backend.layout.Role(layoutNodeIDForControllerTests); ok && role.Capacity != nil && *role.Capacity == 214748364800 {
						t.Fatal("obsolete 200Gi assignment became active in Garage")
					}
				},
				func(t *testing.T) bool {
					c := &v1alpha1.GarageLayout{}
					if err := kube.Get(context.Background(), req.NamespacedName, c); err != nil {
						t.Fatal(err)
					}
					role, ok := backend.layout.Role(layoutNodeIDForControllerTests)
					return ok && role.Capacity != nil && *role.Capacity == 322122547200 &&
						c.Status.ObservedGeneration == 3 &&
						c.Status.PendingIntent == nil &&
						len(c.Finalizers) == 0 &&
						meta.IsStatusConditionTrue(c.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			if backend.applyCalls != appliesBefore+1 || backend.layout.Version != versionBefore+1 {
				t.Fatalf("after concurrent spec change: applies=%d (want %d), version=%d (want %d)", backend.applyCalls, appliesBefore+1, backend.layout.Version, versionBefore+1)
			}

			// Delete and recreate CR by name: retained layout must never be adopted or overwritten.
			if err := kube.Delete(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			recreated := newGarageLayout()
			recreated.UID = "layout-uid-recreated"
			recreated.ResourceVersion = ""
			recreated.Spec.Zone = "different-zone"
			if err := kube.Create(context.Background(), recreated); err != nil {
				t.Fatal(err)
			}
			beforeRecreate := backend.mutations()
			for range 2 {
				if _, err := makeReconciler().Reconcile(context.Background(), req); err != nil {
					t.Fatal(err)
				}
			}
			if backend.mutations() != beforeRecreate {
				t.Fatalf("recreated CR mutated retained layout: %d writes", backend.mutations()-beforeRecreate)
			}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			if cond := meta.FindStatusCondition(cur.Status.Conditions, readyConditionType); cond == nil || cond.Reason != "OwnershipConflict" || cur.Status.Owned {
				t.Fatalf("recreated status = %#v, want OwnershipConflict without ownership", cur.Status)
			}
		})
	}
}

func TestGarageLayoutConvergesDespiteStaleInformerCache(t *testing.T) {
	layout := newGarageLayout()
	staleSnapshot := layout.DeepCopy()
	live := newFaultyKubeClient(t, newFaultInjector("none", 0, faultNone), layout)
	staleClient := newStaleSnapshotClient(t, live, staleSnapshot)
	backend := &faultyLayoutBackend{
		fakeLayoutClient: fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
			layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{}, StagedRoleChanges: []garage.LayoutRoleChange{}},
		},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	makeReconciler := func() reconcile.Reconciler {
		return &GarageLayoutReconciler{Client: staleClient, APIReader: live, Layout: backend}
	}
	convergeWithRestarts(
		t, 10, makeReconciler, req,
		func(t *testing.T) {
			if len(backend.layout.Roles) > 1 {
				t.Fatalf("unexpected extra roles: %#v", backend.layout.Roles)
			}
		},
		func(t *testing.T) bool {
			cur := &v1alpha1.GarageLayout{}
			if err := live.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			return cur.Status.Owned &&
				cur.Status.NodeID == layoutNodeIDForControllerTests &&
				cur.Status.PendingIntent == nil &&
				meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
		},
		backend.mutations,
		func() int { return live.writes },
	)
}

func TestGarageLayoutAdoptionFaultInjectionConvergence(t *testing.T) {
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}}
	for _, tc := range []struct {
		name              string
		mode              faultMode
		clearAdoptOnRetry bool
		wantOwned         bool
		wantVersion       uint64
		wantCondition     metav1.ConditionStatus
		wantReason        string
		wantGarageMutated bool
	}{
		{
			name:              "failed adoption status write retries and converges",
			mode:              faultBeforeCommit,
			wantOwned:         true,
			wantVersion:       2,
			wantCondition:     metav1.ConditionTrue,
			wantReason:        "LayoutReady",
			wantGarageMutated: true,
		},
		{
			name:              "lost adoption status response retries and converges",
			mode:              faultAfterCommit,
			wantOwned:         true,
			wantVersion:       2,
			wantCondition:     metav1.ConditionTrue,
			wantReason:        "LayoutReady",
			wantGarageMutated: true,
		},
		{
			name:              "failed adoption status write then clearing adopt reports OwnershipConflict",
			mode:              faultBeforeCommit,
			clearAdoptOnRetry: true,
			wantOwned:         false,
			wantVersion:       1,
			wantCondition:     metav1.ConditionFalse,
			wantReason:        "OwnershipConflict",
			wantGarageMutated: false,
		},
		{
			name:              "lost adoption status response then clearing adopt retains ownership and converges",
			mode:              faultAfterCommit,
			clearAdoptOnRetry: true,
			wantOwned:         true,
			wantVersion:       2,
			wantCondition:     metav1.ConditionTrue,
			wantReason:        "LayoutReady",
			wantGarageMutated: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			faults := newFaultInjector("kube.status", 1, tc.mode)
			layout := newGarageLayout()
			layout.Spec.Adopt = true
			kube := newFaultyKubeClient(t, faults, layout)
			backend := &faultyLayoutBackend{
				fakeLayoutClient: fakeLayoutClient{
					status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
					layout: garage.ClusterLayout{
						Version: 1,
						Roles: []garage.LayoutRole{{
							ID:       layoutNodeIDForControllerTests,
							Zone:     "legacy",
							Tags:     []string{"old"},
							Capacity: uint64PtrForControllerTests(512),
						}},
						StagedRoleChanges: []garage.LayoutRoleChange{},
					},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: backend}
			}

			if _, err := makeReconciler().Reconcile(context.Background(), req); err == nil {
				t.Fatal("first pass unexpectedly succeeded without injected status fault")
			}
			faults.assertAllFired(t)
			if backend.mutations() != 0 {
				t.Fatalf("Garage mutations during failed adoption status write = %d, want 0", backend.mutations())
			}

			if tc.clearAdoptOnRetry {
				cur := &v1alpha1.GarageLayout{}
				if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
					t.Fatal(err)
				}
				cur.Spec.Adopt = false
				cur.Generation++
				if err := kube.Update(context.Background(), cur); err != nil {
					t.Fatal(err)
				}
			}

			convergeWithRestarts(
				t, 20, makeReconciler, req,
				func(t *testing.T) {
					if len(backend.layout.Roles) != 1 {
						t.Fatalf("unexpected role count: %#v", backend.layout.Roles)
					}
					if !tc.wantGarageMutated && backend.mutations() != 0 {
						t.Fatalf("unexpected Garage mutations = %d, want 0", backend.mutations())
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageLayout{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					cond := meta.FindStatusCondition(cur.Status.Conditions, readyConditionType)
					if cond == nil || cond.Status != tc.wantCondition || cond.Reason != tc.wantReason {
						return false
					}
					return cur.Status.Owned == tc.wantOwned &&
						cur.Status.PendingIntent == nil &&
						len(cur.Finalizers) == 0 &&
						backend.layout.Version == tc.wantVersion
				},
				backend.mutations,
				func() int { return kube.writes },
			)

			cur := &v1alpha1.GarageLayout{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			if tc.wantOwned {
				if cur.Status.NodeID != layoutNodeIDForControllerTests {
					t.Fatalf("status.nodeID = %q, want %q", cur.Status.NodeID, layoutNodeIDForControllerTests)
				}
				role, present := backend.layout.Role(layoutNodeIDForControllerTests)
				if !present || role.Zone != "dc1" || role.Capacity == nil || *role.Capacity != 107374182400 {
					t.Fatalf("Garage role after convergence = %#v", role)
				}
			} else if cur.Status.NodeID != "" {
				t.Fatalf("status.nodeID = %q, want empty", cur.Status.NodeID)
			}
		})
	}
}

type faultyBucketBackend struct {
	buckets            map[string]garage.Bucket
	nextID             int
	creates            int
	updates            int
	addAliases         int
	removeAliases      int
	addLocalAliases    int
	removeLocalAliases int
	deletes            int
	faults             *faultInjector
}

func (f *faultyBucketBackend) GetBucketInfo(_ context.Context, ref garage.BucketReference) (garage.Bucket, error) {
	for _, b := range f.buckets {
		if (ref.ID != "" && b.ID == ref.ID) || (ref.GlobalAlias != "" && slices.Contains(b.GlobalAliases, ref.GlobalAlias)) {
			return cloneGarageBucket(b), nil
		}
	}
	return garage.Bucket{}, garage.ErrNoSuchBucket
}

func (f *faultyBucketBackend) CreateBucket(_ context.Context, globalAlias string) (garage.Bucket, error) {
	mode := f.faults.next("garage.createBucket")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.creates++
	for _, b := range f.buckets {
		if slices.Contains(b.GlobalAliases, globalAlias) {
			return garage.Bucket{}, garage.ErrBucketAlreadyExists
		}
	}
	f.nextID++
	b := garage.Bucket{ID: fmt.Sprintf("bucket-%d", f.nextID), GlobalAliases: []string{globalAlias}}
	f.buckets[b.ID] = b
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) AddBucketAlias(_ context.Context, bucketID, globalAlias string) (garage.Bucket, error) {
	mode := f.faults.next("garage.addBucketAlias")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.addAliases++
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	for _, other := range f.buckets {
		if other.ID != bucketID && slices.Contains(other.GlobalAliases, globalAlias) {
			return garage.Bucket{}, fmt.Errorf("%w: %w", garage.ErrBucketAlreadyExists, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       "InvalidRequest",
				Definitive: true,
			})
		}
	}
	if !slices.Contains(b.GlobalAliases, globalAlias) {
		b.GlobalAliases = append(b.GlobalAliases, globalAlias)
		f.buckets[bucketID] = b
	}
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) RemoveBucketAlias(_ context.Context, bucketID, globalAlias string) (garage.Bucket, error) {
	mode := f.faults.next("garage.removeBucketAlias")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.removeAliases++
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	idx := slices.Index(b.GlobalAliases, globalAlias)
	if idx < 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusInternalServerError, Code: "InternalError", Definitive: true}
	}
	if len(b.GlobalAliases) == 1 && len(b.LocalAliases) == 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusBadRequest, Code: "InvalidRequest", Definitive: true}
	}
	b.GlobalAliases = slices.Delete(b.GlobalAliases, idx, idx+1)
	f.buckets[bucketID] = b
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) UpdateBucket(_ context.Context, bucketID string, update garage.BucketUpdate) (garage.Bucket, error) {
	mode := f.faults.next("garage.updateBucket")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.updates++
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	applyTestBucketUpdate(&b, update)
	f.buckets[bucketID] = b
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) AddBucketLocalAlias(_ context.Context, bucketID, accessKeyID, localAlias string) (garage.Bucket, error) {
	mode := f.faults.next("garage.addLocalAlias")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.addLocalAliases++
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	entry := garage.LocalAlias{AccessKeyID: accessKeyID, Alias: localAlias}
	if !slices.Contains(b.LocalAliases, entry) {
		b.LocalAliases = append(b.LocalAliases, entry)
		f.buckets[bucketID] = b
	}
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) RemoveBucketLocalAlias(_ context.Context, bucketID, accessKeyID, localAlias string) (garage.Bucket, error) {
	mode := f.faults.next("garage.removeLocalAlias")
	if mode == faultBeforeCommit {
		return garage.Bucket{}, errInjectedBeforeCommit
	}
	f.removeLocalAliases++
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	entry := garage.LocalAlias{AccessKeyID: accessKeyID, Alias: localAlias}
	idx := slices.Index(b.LocalAliases, entry)
	if idx < 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusInternalServerError, Code: "InternalError", Definitive: true}
	}
	b.LocalAliases = slices.Delete(b.LocalAliases, idx, idx+1)
	f.buckets[bucketID] = b
	if mode == faultAfterCommit {
		return garage.Bucket{}, errInjectedAfterCommit
	}
	return cloneGarageBucket(b), nil
}

func (f *faultyBucketBackend) DeleteBucket(_ context.Context, bucketID string) error {
	mode := f.faults.next("garage.deleteBucket")
	if mode == faultBeforeCommit {
		return errInjectedBeforeCommit
	}
	f.deletes++
	if _, ok := f.buckets[bucketID]; !ok {
		return garage.ErrNoSuchBucket
	}
	delete(f.buckets, bucketID)
	if mode == faultAfterCommit {
		return errInjectedAfterCommit
	}
	return nil
}

func (f *faultyBucketBackend) mutations() int {
	return f.creates + f.updates + f.addAliases + f.removeAliases + f.addLocalAliases + f.removeLocalAliases + f.deletes
}

func TestGarageBucketFaultInjectionConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"kube.update", 1, faultBeforeCommit},
		{"kube.update", 1, faultAfterCommit},
		{"kube.status", 1, faultBeforeCommit},
		{"kube.status", 1, faultAfterCommit},
		{"garage.createBucket", 1, faultBeforeCommit},
		{"garage.createBucket", 1, faultAfterCommit},
		{"kube.status", 2, faultBeforeCommit},
		{"kube.status", 2, faultAfterCommit},
		{"garage.addBucketAlias", 1, faultBeforeCommit},
		{"garage.addBucketAlias", 1, faultAfterCommit},
		{"garage.removeBucketAlias", 1, faultBeforeCommit},
		{"garage.removeBucketAlias", 1, faultAfterCommit},
		{"kube.status", 3, faultBeforeCommit},
		{"kube.status", 3, faultAfterCommit},
	}

	for _, policy := range []v1alpha1.GarageBucketDeletionPolicy{
		v1alpha1.GarageBucketDeletionPolicyRetain,
		v1alpha1.GarageBucketDeletionPolicyDelete,
	} {
		for _, ft := range faultTargets {
			t.Run(fmt.Sprintf("%s/%s#%d/%d", policy, ft.op, ft.call, ft.mode), func(t *testing.T) {
				faults := newFaultInjector(ft.op, ft.call, ft.mode)
				bucket := &v1alpha1.GarageBucket{
					ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-1", Generation: 1},
					Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "backups", DeletionPolicy: policy},
				}
				req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
				kube := newFaultyKubeClient(t, faults, bucket)
				backend := &faultyBucketBackend{buckets: make(map[string]garage.Bucket), faults: faults}
				makeReconciler := func() reconcile.Reconciler {
					return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
				}

				convergeWithRestarts(
					t, 25, makeReconciler, req,
					func(t *testing.T) {
						if len(backend.buckets) > 1 {
							t.Fatalf("duplicate Garage buckets created: %d", len(backend.buckets))
						}
					},
					func(t *testing.T) bool {
						cur := &v1alpha1.GarageBucket{}
						if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
							t.Fatal(err)
						}
						b, ok := backend.buckets[cur.Status.BucketID]
						wantFinalizers := 0
						if policy == v1alpha1.GarageBucketDeletionPolicyDelete {
							wantFinalizers = 1
						}
						return cur.Status.BucketID != "" &&
							cur.Status.Provisioning == nil &&
							cur.Status.InvalidGlobalAlias == "" &&
							slices.Equal(cur.Status.OwnedGlobalAliases, []string{"backups"}) &&
							ok && slices.Equal(b.GlobalAliases, []string{"backups"}) &&
							len(cur.Finalizers) == wantFinalizers &&
							meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
					},
					backend.mutations,
					func() int { return kube.writes },
				)
				faults.assertAllFired(t)

				cur := &v1alpha1.GarageBucket{}
				if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
					t.Fatal(err)
				}
				originalID := cur.Status.BucketID

				kube.faults = newFaultInjector("none", 0, faultNone)
				backend.faults = newFaultInjector("none", 0, faultNone)
				if err := kube.Delete(context.Background(), cur); err != nil {
					t.Fatal(err)
				}
				var deleteFault *faultInjector
				if policy == v1alpha1.GarageBucketDeletionPolicyDelete {
					deleteFault = newFaultInjector("garage.deleteBucket", 1, faultAfterCommit)
					backend.faults = deleteFault
				}
				wantRemaining := 1
				if policy == v1alpha1.GarageBucketDeletionPolicyDelete {
					wantRemaining = 0
				}
				convergeWithRestarts(
					t, 15, makeReconciler, req,
					nil,
					func(_ *testing.T) bool {
						err := kube.Get(context.Background(), req.NamespacedName, &v1alpha1.GarageBucket{})
						return apierrors.IsNotFound(err) && len(backend.buckets) == wantRemaining
					},
					backend.mutations,
					func() int { return kube.writes },
				)
				deleteFault.assertAllFired(t)

				// For Retain, recreating the CR by name must report BucketAlreadyExists without adopting or replacing the retained bucket.
				if policy == v1alpha1.GarageBucketDeletionPolicyRetain {
					recreated := &v1alpha1.GarageBucket{
						ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-2", Generation: 1},
						Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "backups", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete},
					}
					if err := kube.Create(context.Background(), recreated); err != nil {
						t.Fatal(err)
					}
					convergeWithRestarts(
						t, 10, makeReconciler, req,
						func(t *testing.T) {
							if _, ok := backend.buckets[originalID]; !ok || len(backend.buckets) != 1 {
								t.Fatalf("retained bucket %q lost or duplicated: %#v", originalID, backend.buckets)
							}
						},
						func(t *testing.T) bool {
							c := &v1alpha1.GarageBucket{}
							if err := kube.Get(context.Background(), req.NamespacedName, c); err != nil {
								t.Fatal(err)
							}
							cond := meta.FindStatusCondition(c.Status.Conditions, readyConditionType)
							return c.Status.BucketID == "" && c.Status.Provisioning == nil && c.Status.InvalidGlobalAlias == "" &&
								cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "BucketAlreadyExists"
						},
						backend.mutations,
						func() int { return kube.writes },
					)
				}
			})
		}
	}
}

func TestGarageBucketInvalidAliasAbandonmentConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"kube.status", 3, faultBeforeCommit},
		{"kube.status", 3, faultAfterCommit},
		{"garage.deleteBucket", 1, faultBeforeCommit},
		{"garage.deleteBucket", 1, faultAfterCommit},
		{"kube.status", 4, faultBeforeCommit},
		{"kube.status", 4, faultAfterCommit},
	}

	for _, ft := range faultTargets {
		t.Run(fmt.Sprintf("%s#%d/%d", ft.op, ft.call, ft.mode), func(t *testing.T) {
			faults := newFaultInjector(ft.op, ft.call, ft.mode)
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "apps", UID: "bucket-uid-bad", Generation: 1},
				Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "BAD_NAME", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, faults, bucket)
			backend := &invalidAliasBucketBackend{
				faultyBucketBackend: faultyBucketBackend{buckets: make(map[string]garage.Bucket), faults: faults},
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			convergeWithRestarts(
				t, 25, makeReconciler, req,
				func(t *testing.T) {
					if backend.creates > 1 {
						t.Fatalf("invalid alias retried bucket creation: creates=%d", backend.creates)
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					cond := meta.FindStatusCondition(cur.Status.Conditions, readyConditionType)
					return cur.Status.BucketID == "" &&
						cur.Status.Provisioning == nil &&
						cur.Status.InvalidGlobalAlias == "BAD_NAME" &&
						len(cur.Status.OwnedGlobalAliases) == 0 &&
						len(cur.Finalizers) == 0 &&
						len(backend.buckets) == 0 &&
						cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "InvalidGlobalAlias"
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)
		})
	}
}

type invalidAliasBucketBackend struct {
	faultyBucketBackend
}

func (f *invalidAliasBucketBackend) AddBucketAlias(_ context.Context, _, _ string) (garage.Bucket, error) {
	return garage.Bucket{}, fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
		StatusCode: http.StatusBadRequest,
		Status:     "400 Bad Request",
		Code:       "InvalidBucketName",
		Definitive: true,
	})
}

func TestGarageBucketDeletionBeforeBindingConvergence(t *testing.T) {
	for _, policy := range []v1alpha1.GarageBucketDeletionPolicy{
		v1alpha1.GarageBucketDeletionPolicyRetain,
		v1alpha1.GarageBucketDeletionPolicyDelete,
	} {
		t.Run(string(policy), func(t *testing.T) {
			createFault := newFaultInjector("garage.createBucket", 1, faultAfterCommit)
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-del", Generation: 1},
				Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "backups", DeletionPolicy: policy},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, newFaultInjector("none", 0, faultNone), bucket)
			backend := &faultyBucketBackend{buckets: make(map[string]garage.Bucket), faults: createFault}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			// Advance until CreateBucket(reservationAlias) commits in Garage then loses the response before binding.
			var gotErr error
			for range 5 {
				_, err := makeReconciler().Reconcile(context.Background(), req)
				if err != nil {
					gotErr = err
					break
				}
			}
			if !errors.Is(gotErr, errInjectedAfterCommit) {
				t.Fatalf("Reconcile() error = %v, want %v", gotErr, errInjectedAfterCommit)
			}
			createFault.assertAllFired(t)

			cur := &v1alpha1.GarageBucket{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			if cur.Status.BucketID != "" || cur.Status.Provisioning == nil || cur.Status.Provisioning.Phase != v1alpha1.GarageBucketProvisioningPhaseReserved {
				t.Fatalf("status before delete = %#v, want unbound reserved provisioning", cur.Status)
			}
			if len(backend.buckets) != 1 {
				t.Fatalf("Garage buckets before delete = %d, want 1", len(backend.buckets))
			}

			// Delete CR before binding and inject a lost DeleteBucket response.
			if err := kube.Delete(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			deleteFault := newFaultInjector("garage.deleteBucket", 1, faultAfterCommit)
			backend.faults = deleteFault
			convergeWithRestarts(
				t, 15, makeReconciler, req,
				nil,
				func(_ *testing.T) bool {
					err := kube.Get(context.Background(), req.NamespacedName, &v1alpha1.GarageBucket{})
					return apierrors.IsNotFound(err) && len(backend.buckets) == 0
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			deleteFault.assertAllFired(t)
		})
	}
}

func TestGarageBucketConvergesDespiteStaleInformerCache(t *testing.T) {
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-stale", Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "backups", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete},
	}
	staleSnapshot := bucket.DeepCopy()
	live := newFaultyKubeClient(t, newFaultInjector("none", 0, faultNone), bucket)
	staleClient := newStaleSnapshotClient(t, live, staleSnapshot)
	backend := &faultyBucketBackend{buckets: make(map[string]garage.Bucket)}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
	makeReconciler := func() reconcile.Reconciler {
		return &GarageBucketReconciler{Client: staleClient, APIReader: live, Garage: backend}
	}
	convergeWithRestarts(
		t, 15, makeReconciler, req,
		func(t *testing.T) {
			if len(backend.buckets) > 1 {
				t.Fatalf("duplicate Garage buckets created: %d", len(backend.buckets))
			}
		},
		func(t *testing.T) bool {
			cur := &v1alpha1.GarageBucket{}
			if err := live.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			b, ok := backend.buckets[cur.Status.BucketID]
			return cur.Status.BucketID != "" &&
				cur.Status.Provisioning == nil &&
				ok && slices.Equal(b.GlobalAliases, []string{"backups"}) &&
				meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
		},
		backend.mutations,
		func() int { return live.writes },
	)
}

func TestGarageBucketQuotasAndLocalAliasesFaultInjectionConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"garage.updateBucket", 1, faultBeforeCommit},
		{"garage.updateBucket", 1, faultAfterCommit},
		{"kube.status", 1, faultBeforeCommit},
		{"kube.status", 1, faultAfterCommit},
		{"garage.addLocalAlias", 1, faultBeforeCommit},
		{"garage.addLocalAlias", 1, faultAfterCommit},
	}

	for _, ft := range faultTargets {
		t.Run(fmt.Sprintf("%s#%d/%d", ft.op, ft.call, ft.mode), func(t *testing.T) {
			faults := newFaultInjector(ft.op, ft.call, ft.mode)
			key := &v1alpha1.GarageAccessKey{
				ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "apps", UID: "key-uid-1", Generation: 1},
				Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
				Status: v1alpha1.GarageAccessKeyStatus{
					AccessKeyID:        "GK000000000000000000000001",
					ObservedGeneration: 1,
					Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
				},
			}
			maxSize := resource.MustParse("5Mi")
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-cfg", Generation: 1},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias: "backups",
					Quotas:      &v1alpha1.GarageBucketQuotas{MaxSize: &maxSize, MaxObjects: ptr.To(int64(10))},
					WebsiteAccess: &v1alpha1.GarageBucketWebsiteAccess{
						Enabled:       true,
						IndexDocument: "index.html",
						ErrorDocument: "404.html",
					},
					CORSRules: &[]v1alpha1.GarageBucketCORSRule{{
						ID:             "web",
						AllowedOrigins: []string{"https://example.com"},
						AllowedMethods: []string{"GET"},
					}},
					LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "uploads"}},
				},
				Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"backups"}},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, faults, bucket, key)
			externalAlias := garage.LocalAlias{AccessKeyID: "GK999999999999999999999999", Alias: "external"}
			backend := &faultyBucketBackend{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"backups"}, LocalAliases: []garage.LocalAlias{externalAlias}},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			convergeWithRestarts(
				t, 20, makeReconciler, req,
				func(t *testing.T) {
					if !slices.Contains(backend.buckets["bucket-1"].LocalAliases, externalAlias) {
						t.Fatal("external local alias was removed")
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					b := backend.buckets["bucket-1"]
					return b.Quotas.MaxSize != nil && *b.Quotas.MaxSize == 5*1024*1024 &&
						b.Quotas.MaxObjects != nil && *b.Quotas.MaxObjects == 10 &&
						b.WebsiteAccess && b.WebsiteConfig != nil && b.WebsiteConfig.IndexDocument == "index.html" &&
						len(b.CORSRules) == 1 && b.CORSRules[0].ID == "web" &&
						slices.Contains(b.LocalAliases, garage.LocalAlias{AccessKeyID: key.Status.AccessKeyID, Alias: "uploads"}) &&
						len(cur.Status.OwnedLocalAliases) == 1 &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)

			// Remove localAlias and inject a lost RemoveBucketLocalAlias response.
			cur := &v1alpha1.GarageBucket{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cur.Spec.LocalAliases = nil
			cur.Generation = 2
			kube.faults = newFaultInjector("none", 0, faultNone)
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			removeFault := newFaultInjector("garage.removeLocalAlias", 1, faultAfterCommit)
			backend.faults = removeFault
			convergeWithRestarts(
				t, 15, makeReconciler, req,
				func(t *testing.T) {
					if !slices.Contains(backend.buckets["bucket-1"].LocalAliases, externalAlias) {
						t.Fatal("external local alias was removed during cleanup")
					}
				},
				func(t *testing.T) bool {
					c := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, c); err != nil {
						t.Fatal(err)
					}
					return slices.Equal(backend.buckets["bucket-1"].LocalAliases, []garage.LocalAlias{externalAlias}) &&
						len(c.Status.OwnedLocalAliases) == 0 &&
						meta.IsStatusConditionTrue(c.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			removeFault.assertAllFired(t)
		})
	}
}

func TestGarageBucketGlobalAliasRenameFaultInjectionConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"kube.status", 1, faultBeforeCommit},
		{"kube.status", 1, faultAfterCommit},
		{"garage.addBucketAlias", 1, faultBeforeCommit},
		{"garage.addBucketAlias", 1, faultAfterCommit},
		{"kube.update", 1, faultBeforeCommit},
		{"kube.update", 1, faultAfterCommit},
		{"garage.removeBucketAlias", 1, faultBeforeCommit},
		{"garage.removeBucketAlias", 1, faultAfterCommit},
		{"kube.status", 2, faultBeforeCommit},
		{"kube.status", 2, faultAfterCommit},
		{"kube.status", 3, faultBeforeCommit},
		{"kube.status", 3, faultAfterCommit},
	}

	for _, ft := range faultTargets {
		t.Run(fmt.Sprintf("%s#%d/%d", ft.op, ft.call, ft.mode), func(t *testing.T) {
			faults := newFaultInjector(ft.op, ft.call, ft.mode)
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "backups", Namespace: "apps", UID: "bucket-uid-rename", Generation: 2},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias:    "archive",
					DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
					ConfigMapName:  "backups-cm",
				},
				Status: v1alpha1.GarageBucketStatus{
					BucketID:           "bucket-1",
					OwnedGlobalAliases: []string{"backups"},
				},
			}
			scheme, err := newScheme()
			if err != nil {
				t.Fatal(err)
			}
			initialCM, err := renderBucketConfigMap(bucket, desiredBucketConfigMapData("backups", ""), scheme)
			if err != nil {
				t.Fatal(err)
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, faults, bucket, initialCM)
			backend := &faultyBucketBackend{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"external", "backups"}},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			checkRenameInvariants := func(t *testing.T) {
				t.Helper()
				if len(backend.buckets) != 1 || backend.creates != 0 || backend.deletes != 0 {
					t.Fatalf("rename created or deleted buckets: count=%d creates=%d deletes=%d", len(backend.buckets), backend.creates, backend.deletes)
				}
				b, ok := backend.buckets["bucket-1"]
				if !ok {
					t.Fatal("original bucket disappeared")
				}
				if !slices.Contains(b.GlobalAliases, "external") {
					t.Fatalf("external alias removed during rename: %v", b.GlobalAliases)
				}
				if len(b.GlobalAliases) < 2 {
					t.Fatalf("bucket lost all controller-managed aliases during rename: %v", b.GlobalAliases)
				}
				var cm corev1.ConfigMap
				if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "backups-cm"}, &cm); err != nil {
					t.Fatalf("bucket ConfigMap disappeared during rename: %v", err)
				}
				if !slices.Contains(b.GlobalAliases, cm.Data[bucketConfigMapNameKey]) {
					t.Fatalf("ConfigMap BUCKET_NAME %q points to alias absent from Garage %v", cm.Data[bucketConfigMapNameKey], b.GlobalAliases)
				}
			}

			convergeWithRestarts(
				t, 25, makeReconciler, req,
				checkRenameInvariants,
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					var cm corev1.ConfigMap
					if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "backups-cm"}, &cm); err != nil {
						t.Fatal(err)
					}
					b := backend.buckets["bucket-1"]
					return cur.Status.BucketID == "bucket-1" &&
						slices.Equal(cur.Status.OwnedGlobalAliases, []string{"archive"}) &&
						slices.Equal(b.GlobalAliases, []string{"external", "archive"}) &&
						cm.Data[bucketConfigMapNameKey] == "archive" &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)

			// Concurrent spec change mid-flight: archive -> mid-flight (lost add response) -> final-name.
			cur := &v1alpha1.GarageBucket{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cur.Spec.GlobalAlias = "mid-flight"
			cur.Generation = 3
			kube.faults = newFaultInjector("none", 0, faultNone)
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			midFault := newFaultInjector("garage.addBucketAlias", 1, faultAfterCommit)
			backend.faults = midFault
			for range 3 {
				if _, err := makeReconciler().Reconcile(context.Background(), req); errors.Is(err, errInjectedAfterCommit) {
					break
				}
			}
			midFault.assertAllFired(t)

			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cur.Spec.GlobalAlias = "final-name"
			cur.Generation = 4
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			backend.faults = newFaultInjector("none", 0, faultNone)
			convergeWithRestarts(
				t, 25, makeReconciler, req,
				checkRenameInvariants,
				func(t *testing.T) bool {
					c := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, c); err != nil {
						t.Fatal(err)
					}
					var cm corev1.ConfigMap
					if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "backups-cm"}, &cm); err != nil {
						t.Fatal(err)
					}
					b := backend.buckets["bucket-1"]
					return c.Status.BucketID == "bucket-1" &&
						slices.Equal(c.Status.OwnedGlobalAliases, []string{"final-name"}) &&
						slices.Equal(b.GlobalAliases, []string{"external", "final-name"}) &&
						cm.Data[bucketConfigMapNameKey] == "final-name" &&
						meta.IsStatusConditionTrue(c.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
		})
	}
}

func TestGarageBucketRenameAuthoritativeObsoleteConfigMapDespiteStaleCache(t *testing.T) {
	for _, tc := range []struct {
		name          string
		newConfigMap  string
		wantFinalCM   string
		wantFinalName string
	}{
		{name: "clear configMapName during rename", newConfigMap: ""},
		{name: "replace configMapName during rename", newConfigMap: "archive-cm", wantFinalCM: "archive-cm", wantFinalName: "archive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme, err := newScheme()
			if err != nil {
				t.Fatal(err)
			}
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "bucket-uid-stale-cm", Generation: 2},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias:    "archive",
					DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
					ConfigMapName:  tc.newConfigMap,
				},
				Status: v1alpha1.GarageBucketStatus{
					BucketID:           "bucket-1",
					OwnedGlobalAliases: []string{"media-assets"},
				},
			}
			oldCM, err := renderBucketConfigMap(&v1alpha1.GarageBucket{
				ObjectMeta: bucket.ObjectMeta,
				Spec:       v1alpha1.GarageBucketSpec{ConfigMapName: "old-cm"},
			}, desiredBucketConfigMapData("media-assets", ""), scheme)
			if err != nil {
				t.Fatal(err)
			}
			live := newFaultyKubeClient(t, newFaultInjector("none", 0, faultNone), bucket, oldCM)
			// Stale informer cache omits old-cm completely.
			staleClient := newStaleSnapshotClient(t, live, bucket.DeepCopy())
			backend := &faultyBucketBackend{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"media-assets"}},
				},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: staleClient, APIReader: live, Garage: backend}
			}

			convergeWithRestarts(
				t, 25, makeReconciler, req,
				func(t *testing.T) {
					b := backend.buckets["bucket-1"]
					var liveOld corev1.ConfigMap
					if err := live.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "old-cm"}, &liveOld); err == nil {
						if !slices.Contains(b.GlobalAliases, liveOld.Data[bucketConfigMapNameKey]) {
							t.Fatalf("obsolete ConfigMap old-cm still references %q after it was removed from Garage %v", liveOld.Data[bucketConfigMapNameKey], b.GlobalAliases)
						}
					} else if !apierrors.IsNotFound(err) {
						t.Fatal(err)
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := live.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					var oldCheck corev1.ConfigMap
					if !apierrors.IsNotFound(live.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: "old-cm"}, &oldCheck)) {
						return false
					}
					if tc.wantFinalCM != "" {
						var newCheck corev1.ConfigMap
						if err := live.Get(context.Background(), types.NamespacedName{Namespace: "apps", Name: tc.wantFinalCM}, &newCheck); err != nil || newCheck.Data[bucketConfigMapNameKey] != tc.wantFinalName {
							return false
						}
					}
					b := backend.buckets["bucket-1"]
					return slices.Equal(cur.Status.OwnedGlobalAliases, []string{"archive"}) &&
						slices.Equal(b.GlobalAliases, []string{"archive"}) &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return live.writes },
			)
		})
	}
}

func TestConvergenceGarageBucketLifecycleRulesAndRetainDeletion(t *testing.T) {
	faultSpecs := []struct {
		name string
		op   string
		call int
		mode faultMode
	}{
		{name: "baseline", op: "none", call: 0, mode: faultNone},
		{name: "updateBucket fails before commit", op: "garage.updateBucket", call: 1, mode: faultBeforeCommit},
		{name: "updateBucket loses response after commit", op: "garage.updateBucket", call: 1, mode: faultAfterCommit},
		{name: "kube.update fails after adding lifecycle finalizer", op: "kube.update", call: 1, mode: faultAfterCommit},
		{name: "kube.status fails after claiming lifecycle ownership", op: "kube.status", call: 1, mode: faultAfterCommit},
		{name: "kube.status fails after ready commit", op: "kube.status", call: 2, mode: faultAfterCommit},
	}

	for _, fs := range faultSpecs {
		t.Run(fs.name, func(t *testing.T) {
			faults := newFaultInjector(fs.op, fs.call, fs.mode)
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "apps", UID: "bucket-uid-lc", Generation: 1},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias:    "logs",
					DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
					LifecycleRules: &[]v1alpha1.GarageBucketLifecycleRule{
						{
							ID:         "expire-logs",
							Enabled:    true,
							Filter:     v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
							Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(14))},
						},
						{
							ID:                             "abort-logs-mpu",
							Enabled:                        true,
							Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
							AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 3},
						},
					},
				},
				Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, faults, bucket)
			backend := &faultyBucketBackend{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			// Invariant: once lifecycle rules exist in Garage, both status ownership and the lifecycle finalizer must be held until rules are removed.
			checkLifecycleOwnershipInvariant := func(t *testing.T) {
				t.Helper()
				cur := &v1alpha1.GarageBucket{}
				err := kube.Get(context.Background(), req.NamespacedName, cur)
				if apierrors.IsNotFound(err) {
					if len(backend.buckets["bucket-1"].LifecycleRules) > 0 {
						t.Fatal("CR deleted while managed lifecycleRules still active in Garage")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if len(backend.buckets["bucket-1"].LifecycleRules) > 0 && (!cur.Status.OwnedLifecycle || !slices.Contains(cur.Finalizers, garageBucketLifecycleFinalizer)) {
					t.Fatalf("lifecycleRules active in Garage without durable ownership: owned=%v finalizers=%v", cur.Status.OwnedLifecycle, cur.Finalizers)
				}
			}

			convergeWithRestarts(
				t, 20, makeReconciler, req,
				checkLifecycleOwnershipInvariant,
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					b := backend.buckets["bucket-1"]
					return cur.Status.OwnedLifecycle &&
						slices.Contains(cur.Finalizers, garageBucketLifecycleFinalizer) &&
						!slices.Contains(cur.Finalizers, garageBucketFinalizer) &&
						len(b.LifecycleRules) == 2 && b.LifecycleRules[0].ID == "expire-logs" &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)

			// Omitting spec.lifecycleRules must clear managed rules with a lost UpdateBucket response before releasing the lifecycle finalizer.
			kube.faults = newFaultInjector("none", 0, faultNone)
			cur := &v1alpha1.GarageBucket{}
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cur.Spec.LifecycleRules = nil
			cur.Generation++
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			omitFault := newFaultInjector("garage.updateBucket", 1, faultAfterCommit)
			backend.faults = omitFault
			convergeWithRestarts(
				t, 20, makeReconciler, req,
				checkLifecycleOwnershipInvariant,
				func(t *testing.T) bool {
					got := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, got); err != nil {
						t.Fatal(err)
					}
					return !got.Status.OwnedLifecycle &&
						!slices.Contains(got.Finalizers, garageBucketLifecycleFinalizer) &&
						len(backend.buckets["bucket-1"].LifecycleRules) == 0 &&
						got.Status.ObservedGeneration == got.Generation &&
						meta.IsStatusConditionTrue(got.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			omitFault.assertAllFired(t)

			// Re-apply lifecycleRules, then delete the Retain CR with a lost UpdateBucket clear response.
			if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
				t.Fatal(err)
			}
			cur.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
				ID:         "expire-again",
				Enabled:    true,
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}}
			cur.Generation++
			if err := kube.Update(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			backend.faults = newFaultInjector("none", 0, faultNone)
			convergeWithRestarts(
				t, 20, makeReconciler, req,
				checkLifecycleOwnershipInvariant,
				func(t *testing.T) bool {
					got := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, got); err != nil {
						t.Fatal(err)
					}
					return slices.Contains(got.Finalizers, garageBucketLifecycleFinalizer) &&
						len(backend.buckets["bucket-1"].LifecycleRules) == 1 &&
						got.Status.ObservedGeneration == got.Generation &&
						meta.IsStatusConditionTrue(got.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)

			if err := kube.Delete(context.Background(), cur); err != nil {
				t.Fatal(err)
			}
			clearFault := newFaultInjector("garage.updateBucket", 1, faultAfterCommit)
			backend.faults = clearFault
			convergeWithRestarts(
				t, 20, makeReconciler, req,
				func(t *testing.T) {
					if _, ok := backend.buckets["bucket-1"]; !ok {
						t.Fatal("Retain bucket was deleted from Garage")
					}
					checkLifecycleOwnershipInvariant(t)
				},
				func(_ *testing.T) bool {
					err := kube.Get(context.Background(), req.NamespacedName, &v1alpha1.GarageBucket{})
					return apierrors.IsNotFound(err) && len(backend.buckets["bucket-1"].LifecycleRules) == 0
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			clearFault.assertAllFired(t)
		})
	}
}

func TestGarageBucketAdoptionConvergence(t *testing.T) {
	faultTargets := []struct {
		op   string
		call int
		mode faultMode
	}{
		{"none", 0, faultNone},
		{"kube.update", 1, faultBeforeCommit},
		{"kube.update", 1, faultAfterCommit},
		{"kube.status", 1, faultBeforeCommit},
		{"kube.status", 1, faultAfterCommit},
		{"kube.status", 2, faultBeforeCommit},
		{"kube.status", 2, faultAfterCommit},
		{"garage.updateBucket", 1, faultBeforeCommit},
		{"garage.updateBucket", 1, faultAfterCommit},
	}

	for _, ft := range faultTargets {
		t.Run(fmt.Sprintf("%s#%d/%d", ft.op, ft.call, ft.mode), func(t *testing.T) {
			faults := newFaultInjector(ft.op, ft.call, ft.mode)
			maxObjects := int64(25)
			bucket := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{Name: "adopted", Namespace: "apps", UID: "adopt-conv-uid", Generation: 1},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias:    "shared",
					Adopt:          true,
					DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
					Quotas:         &v1alpha1.GarageBucketQuotas{MaxObjects: &maxObjects},
				},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
			kube := newFaultyKubeClient(t, faults, bucket)
			backend := &faultyBucketBackend{
				buckets: map[string]garage.Bucket{
					"ext-1": {ID: "ext-1", GlobalAliases: []string{"shared", "external-alias"}},
				},
				faults: faults,
			}
			makeReconciler := func() reconcile.Reconciler {
				return &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: backend}
			}

			convergeWithRestarts(
				t, 25, makeReconciler, req,
				func(t *testing.T) {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					if (cur.Status.BucketID != "" || cur.Status.AdoptingBucketID != "") && !slices.Contains(cur.Finalizers, garageBucketFinalizer) {
						t.Fatalf("Delete adoption claimed or bound before finalizer was established: finalizers=%v status=%+v", cur.Finalizers, cur.Status)
					}
					if backend.mutations() > 0 && (cur.Status.BucketID != "ext-1" || !slices.Equal(cur.Status.OwnedGlobalAliases, []string{"shared"})) {
						t.Fatalf("Garage mutated before BucketID and OwnedGlobalAliases recorded: status=%+v", cur.Status)
					}
					if b, ok := backend.buckets["ext-1"]; !ok || !slices.Contains(b.GlobalAliases, "external-alias") {
						t.Fatalf("external alias disturbed during adoption: %+v", backend.buckets["ext-1"])
					}
				},
				func(t *testing.T) bool {
					cur := &v1alpha1.GarageBucket{}
					if err := kube.Get(context.Background(), req.NamespacedName, cur); err != nil {
						t.Fatal(err)
					}
					b := backend.buckets["ext-1"]
					return cur.Status.BucketID == "ext-1" &&
						cur.Status.AdoptingBucketID == "" &&
						slices.Equal(cur.Status.OwnedGlobalAliases, []string{"shared"}) &&
						slices.Contains(cur.Finalizers, garageBucketFinalizer) &&
						b.Quotas.MaxObjects != nil && *b.Quotas.MaxObjects == 25 &&
						meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType)
				},
				backend.mutations,
				func() int { return kube.writes },
			)
			faults.assertAllFired(t)
		})
	}

	t.Run("stale cache cannot miss cross-namespace competing owner", func(t *testing.T) {
		owner := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns-a", UID: "uid-owner", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared"},
			Status:     v1alpha1.GarageBucketStatus{BucketID: "ext-1", OwnedGlobalAliases: []string{"shared"}},
		}
		adopter := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "adopter", Namespace: "ns-b", UID: "uid-adopter", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		live := newFaultyKubeClient(t, nil, owner, adopter)
		// Stale cache only knows about adopter and has not observed owner yet.
		staleClient := newStaleSnapshotClient(t, live, adopter)
		backend := &faultyBucketBackend{
			buckets: map[string]garage.Bucket{
				"ext-1": {ID: "ext-1", GlobalAliases: []string{"shared"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: staleClient, APIReader: live, Garage: backend}
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopter)); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		var got v1alpha1.GarageBucket
		if err := live.Get(context.Background(), client.ObjectKeyFromObject(adopter), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.BucketID != "" || backend.mutations() != 0 {
			t.Fatalf("stale cache allowed competing adoption: status=%+v mutations=%d", got.Status, backend.mutations())
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "OwnershipConflict" {
			t.Fatalf("condition = %+v, want OwnershipConflict", cond)
		}
	})
}
