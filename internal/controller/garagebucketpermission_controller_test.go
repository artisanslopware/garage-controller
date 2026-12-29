package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type permissionFixture struct {
	client.Client
	req                           ctrl.Request
	actual                        grants
	allows, denies, reads         int
	observeErr, allowErr, denyErr error
	skipMutationOnErr             bool
	failStatus                    bool
}

func (f *permissionFixture) GetBucketKeyPermissions(_ context.Context, b, k string) (garage.BucketPermissions, error) {
	f.reads++
	if b != "bucket-id" || k != "key-id" {
		return garage.BucketPermissions{}, errors.New("unexpected IDs")
	}
	return garage.BucketPermissions(f.actual), f.observeErr
}

func (f *permissionFixture) AllowBucketKey(_ context.Context, b, k string, mask garage.BucketPermissions) error {
	if b != "bucket-id" || k != "key-id" {
		return errors.New("unexpected grant target")
	}
	f.allows++
	if f.allowErr == nil || !f.skipMutationOnErr {
		f.actual = unionGrants(f.actual, grants(mask))
	}
	return f.allowErr
}

func (f *permissionFixture) DenyBucketKey(_ context.Context, b, k string, mask garage.BucketPermissions) error {
	if b != "bucket-id" || k != "key-id" {
		return errors.New("unexpected revocation target")
	}
	f.denies++
	if f.denyErr == nil || !f.skipMutationOnErr {
		f.actual = without(f.actual, grants(mask))
	}
	return f.denyErr
}

func newPermissionFixture(t *testing.T) *permissionFixture {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	ready := []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, ObservedGeneration: 1}}
	bucket := &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: "apps", Generation: 1}, Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-id", ObservedGeneration: 1, Conditions: ready}}
	key := &v1alpha1.GarageAccessKey{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "apps", Generation: 1}, Status: v1alpha1.GarageAccessKeyStatus{AccessKeyID: "key-id", ObservedGeneration: 1, Conditions: ready}}
	p := &v1alpha1.GarageBucketPermission{ObjectMeta: metav1.ObjectMeta{Name: "grant", Namespace: "apps", Generation: 1, UID: "original"}, Spec: v1alpha1.GarageBucketPermissionSpec{BucketRef: "data", AccessKeyRef: "service", Permissions: grants{Read: true}}}
	f := &permissionFixture{req: ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)}}
	f.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(p, bucket, key).WithStatusSubresource(p, bucket, key).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if f.failStatus {
				return context.DeadlineExceeded
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}).Build()
	return f
}

func (f *permissionFixture) step(t *testing.T) error {
	t.Helper()
	r := GarageBucketPermissionReconciler{Client: f.Client, APIReader: f.Client, Garage: f}
	_, err := r.Reconcile(t.Context(), f.req)
	return err
}

func (f *permissionFixture) checkRequeue(t *testing.T, want time.Duration) {
	t.Helper()
	r := GarageBucketPermissionReconciler{Client: f.Client, APIReader: f.Client, Garage: f}
	result, err := r.Reconcile(t.Context(), f.req)
	if err != nil {
		t.Fatal(err)
	}
	if want == 0 {
		if result != (ctrl.Result{}) {
			t.Fatalf("result = %+v, want no requeue", result)
		}
		return
	}
	assertJitteredRequeue(t, result.RequeueAfter, want)
}

func (f *permissionFixture) run(t *testing.T, n int) {
	t.Helper()
	for range n {
		if err := f.step(t); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *permissionFixture) resource(t *testing.T) *v1alpha1.GarageBucketPermission {
	t.Helper()
	var p v1alpha1.GarageBucketPermission
	if err := f.Get(t.Context(), f.req.NamespacedName, &p); err != nil {
		t.Fatal(err)
	}
	return &p
}

func (f *permissionFixture) reason(t *testing.T, want string) {
	t.Helper()
	cond := meta.FindStatusCondition(f.resource(t).Status.Conditions, readyConditionType)
	if cond == nil || cond.Reason != want {
		t.Fatalf("condition = %+v, want %s", cond, want)
	}
}

func (f *permissionFixture) remove(t *testing.T) {
	t.Helper()
	if err := f.Delete(t.Context(), f.resource(t)); err != nil {
		t.Fatal(err)
	}
}

func TestPermissionEmitsEventsOnTransitions(t *testing.T) {
	f := newPermissionFixture(t)
	rec := &fakeEventRecorder{}
	r := GarageBucketPermissionReconciler{Client: f.Client, APIReader: f.Client, Garage: f, Recorder: rec}

	for range 3 {
		if _, err := r.Reconcile(t.Context(), f.req); err != nil {
			t.Fatal(err)
		}
	}
	if len(rec.events) != 1 || rec.events[0].eventType != "Normal" || rec.events[0].reason != "PermissionsReady" {
		t.Fatalf("events = %+v, want one Normal PermissionsReady event", rec.events)
	}
	// Steady-state re-reconciliation must not emit duplicate events.
	if _, err := r.Reconcile(t.Context(), f.req); err != nil {
		t.Fatal(err)
	}
	if len(rec.events) != 1 {
		t.Fatalf("unexpected duplicate events: %+v", rec.events)
	}

	f.observeErr = errors.New("garage unavailable")
	if _, err := r.Reconcile(t.Context(), f.req); err == nil {
		t.Fatal("expected observe error")
	}
	if len(rec.events) != 2 || rec.events[1].eventType != "Warning" || rec.events[1].reason != "GarageAPIError" {
		t.Fatalf("events = %+v, want Warning GarageAPIError event", rec.events)
	}
}

func TestPermissionMutationFailuresReportUnknownWithoutOscillation(t *testing.T) {
	f := newPermissionFixture(t)
	f.skipMutationOnErr = true
	rec := &fakeEventRecorder{}
	r := GarageBucketPermissionReconciler{Client: f.Client, APIReader: f.Client, Garage: f, Recorder: rec}

	// Add finalizer first.
	if _, err := r.Reconcile(t.Context(), f.req); err != nil {
		t.Fatal(err)
	}

	// Repeated AllowBucketKey failures must report Ready=Unknown/GrantFailed with one Warning event and no status oscillation.
	f.allowErr = context.DeadlineExceeded
	if _, err := r.Reconcile(t.Context(), f.req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want %v", err, context.DeadlineExceeded)
	}
	afterFirstGrantErr := f.resource(t)
	cond := meta.FindStatusCondition(afterFirstGrantErr.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != "GrantFailed" {
		t.Fatalf("condition = %+v, want Unknown/GrantFailed", cond)
	}
	if afterFirstGrantErr.Status.Owned != (grants{Read: true}) {
		t.Fatalf("owned = %+v, want Read", afterFirstGrantErr.Status.Owned)
	}
	if len(rec.events) != 1 || rec.events[0].eventType != "Warning" || rec.events[0].reason != "GrantFailed" {
		t.Fatalf("events = %+v, want one Warning GrantFailed event", rec.events)
	}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), f.req); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want %v", err, context.DeadlineExceeded)
		}
	}
	if got := f.resource(t); got.ResourceVersion != afterFirstGrantErr.ResourceVersion {
		t.Fatalf("ResourceVersion changed across repeated grant failures: %s -> %s", afterFirstGrantErr.ResourceVersion, got.ResourceVersion)
	}
	if len(rec.events) != 1 {
		t.Fatalf("unexpected duplicate events on repeated grant failures: %+v", rec.events)
	}

	// Recover the grant.
	f.allowErr = nil
	for range 2 {
		if _, err := r.Reconcile(t.Context(), f.req); err != nil {
			t.Fatal(err)
		}
	}
	if len(rec.events) != 2 || rec.events[1].eventType != "Normal" || rec.events[1].reason != "PermissionsReady" {
		t.Fatalf("events = %+v, want Normal PermissionsReady event", rec.events)
	}

	// Repeated DenyBucketKey failures must report Ready=Unknown/RevokeFailed with one Warning event and no status oscillation.
	p := f.resource(t)
	p.Spec.Permissions = grants{}
	p.Generation++
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.denyErr = context.DeadlineExceeded
	if _, err := r.Reconcile(t.Context(), f.req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want %v", err, context.DeadlineExceeded)
	}
	afterFirstRevokeErr := f.resource(t)
	cond = meta.FindStatusCondition(afterFirstRevokeErr.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != "RevokeFailed" {
		t.Fatalf("condition = %+v, want Unknown/RevokeFailed", cond)
	}
	if afterFirstRevokeErr.Status.Owned != (grants{Read: true}) {
		t.Fatalf("owned = %+v, want Read preserved while revocation is unconfirmed", afterFirstRevokeErr.Status.Owned)
	}
	if len(rec.events) != 3 || rec.events[2].eventType != "Warning" || rec.events[2].reason != "RevokeFailed" {
		t.Fatalf("events = %+v, want Warning RevokeFailed event", rec.events)
	}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), f.req); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want %v", err, context.DeadlineExceeded)
		}
	}
	if got := f.resource(t); got.ResourceVersion != afterFirstRevokeErr.ResourceVersion {
		t.Fatalf("ResourceVersion changed across repeated revoke failures: %s -> %s", afterFirstRevokeErr.ResourceVersion, got.ResourceVersion)
	}
	if len(rec.events) != 3 {
		t.Fatalf("unexpected duplicate events on repeated revoke failures: %+v", rec.events)
	}

	// Recover the revocation.
	f.denyErr = nil
	for range 2 {
		if _, err := r.Reconcile(t.Context(), f.req); err != nil {
			t.Fatal(err)
		}
	}
	f.reason(t, "PermissionsReady")
	if f.resource(t).Status.Owned != (grants{}) {
		t.Fatalf("owned = %+v, want empty after revocation", f.resource(t).Status.Owned)
	}
	if len(rec.events) != 4 || rec.events[3].eventType != "Normal" || rec.events[3].reason != "PermissionsReady" {
		t.Fatalf("events = %+v, want Normal PermissionsReady event after recovery", rec.events)
	}
}

func TestPermissionLifecycle(t *testing.T) {
	f := newPermissionFixture(t)
	f.actual = grants{Owner: true}
	f.run(t, 1)
	if f.reads != 0 || len(f.resource(t).Finalizers) != 1 {
		t.Fatal("expected finalizer first")
	}
	f.run(t, 1)
	f.checkRequeue(t, defaultReconcileInterval)
	f.reason(t, "PermissionsReady")
	p := f.resource(t)
	if p.Status.Owned != (grants{Read: true}) || f.actual != (grants{Read: true, Owner: true}) {
		t.Fatal("incorrect grant ownership")
	}
	f.run(t, 2)
	if f.allows != 1 || p.ResourceVersion != f.resource(t).ResourceVersion {
		t.Fatal("unexpected steady-state mutation")
	}
	p.Spec.Permissions = grants{Write: true}
	p.Generation++
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	if f.actual != (grants{Owner: true}) {
		t.Fatal("old permissions must be revoked first")
	}
	f.run(t, 2)
	if f.actual != (grants{Owner: true, Write: true}) {
		t.Fatal("incorrect permission update")
	}
	f.actual.Write = false
	f.run(t, 2)
	if !f.actual.Write || f.allows != 3 {
		t.Fatal("drift not repaired")
	}
	f.remove(t)
	f.denyErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost revoke response")
	}
	f.run(t, 1)
	if f.actual != (grants{Owner: true}) || f.denies != 2 || !apierrors.IsNotFound(f.Get(t.Context(), f.req.NamespacedName, &v1alpha1.GarageBucketPermission{})) {
		t.Fatal("unsafe cleanup")
	}
}

func TestPermissionLeavesExistingGrantUntouched(t *testing.T) {
	f := newPermissionFixture(t)
	f.actual = grants{Read: true}
	f.run(t, 1)
	f.checkRequeue(t, blockedReconcileInterval)
	f.reason(t, "OwnershipConflict")
	f.remove(t)
	f.run(t, 1)
	if f.denies != 0 || f.allows != 0 || !f.actual.Read || !apierrors.IsNotFound(f.Get(t.Context(), f.req.NamespacedName, &v1alpha1.GarageBucketPermission{})) {
		t.Fatal("unexpected cleanup of foreign permission")
	}
}

func TestPermissionInterruptedGrant(t *testing.T) {
	f := newPermissionFixture(t)
	f.run(t, 1)
	f.failStatus = true
	if f.step(t) == nil || f.allows != 0 {
		t.Fatal("missing durable grant authorization")
	}
	f.failStatus = false
	f.allowErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost grant response")
	}
	f.run(t, 2)
	f.reason(t, "PermissionsReady")
	f.remove(t)
	f.run(t, 2)
	if f.denies != 1 || f.allows != 1 || f.actual != (grants{}) || !apierrors.IsNotFound(f.Get(t.Context(), f.req.NamespacedName, &v1alpha1.GarageBucketPermission{})) {
		t.Fatal("interrupted grant was not revoked")
	}
}

func TestPermissionInterruptedSpecChange(t *testing.T) {
	f := newPermissionFixture(t)
	f.actual = grants{Owner: true}
	p := f.resource(t)
	p.Spec.Permissions = grants{Read: true, Write: true}
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.run(t, 3)
	f.reason(t, "PermissionsReady")
	if f.actual != (grants{Read: true, Write: true, Owner: true}) {
		t.Fatalf("actual grants = %#v", f.actual)
	}

	p = f.resource(t)
	p.Spec.Permissions = grants{Read: true}
	p.Generation++
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.denyErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost revoke response")
	}
	f.denyErr = nil
	f.run(t, 3)
	f.reason(t, "PermissionsReady")
	converged := f.resource(t)
	if f.actual != (grants{Read: true, Owner: true}) || converged.Status.Owned != (grants{Read: true}) || converged.Status.ObservedGeneration != p.Generation {
		t.Fatalf("after spec change: actual = %#v, status = %#v", f.actual, converged.Status)
	}
	allows, denies := f.allows, f.denies
	f.run(t, 2)
	if f.allows != allows || f.denies != denies || f.resource(t).ResourceVersion != converged.ResourceVersion {
		t.Fatal("unexpected mutation after spec-change convergence")
	}
}

func TestPermissionObservationFailure(t *testing.T) {
	f := newPermissionFixture(t)
	f.run(t, 1)
	f.observeErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) || f.allows != 0 {
		t.Fatal("failed observation treated as absence")
	}
	f.reason(t, "GarageAPIError")
	f.observeErr = nil
	f.run(t, 2)
	f.reason(t, "PermissionsReady")
}

func TestPermissionReferences(t *testing.T) {
	f := newPermissionFixture(t)
	var key v1alpha1.GarageAccessKey
	if err := f.Get(t.Context(), client.ObjectKey{Name: "service", Namespace: "apps"}, &key); err != nil {
		t.Fatal(err)
	}
	key.Status.ObservedGeneration = 0
	if err := f.Status().Update(t.Context(), &key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	f.checkRequeue(t, blockedReconcileInterval)
	f.reason(t, "ReferencesUnavailable")
	if f.reads != 0 {
		t.Fatal("stale reference used")
	}
	key.Status.ObservedGeneration = 1
	if err := f.Status().Update(t.Context(), &key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)
	key.Status.AccessKeyID = "replacement"
	if err := f.Status().Update(t.Context(), &key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	f.reason(t, "ReferencesUnavailable")
	if err := f.Delete(t.Context(), &key); err != nil {
		t.Fatal(err)
	}
	f.remove(t)
	f.run(t, 2)
	if f.denies != 1 || f.allows != 1 {
		t.Fatal("cleanup failed after reference replacement")
	}
}

func TestPermissionCompetingClaim(t *testing.T) {
	f := newPermissionFixture(t)
	f.run(t, 3)
	other := f.resource(t)
	other.Name = "second"
	other.UID = "second"
	other.ResourceVersion = ""
	other.Status = v1alpha1.GarageBucketPermissionStatus{}
	if err := f.Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	f.req.Name = other.Name
	f.actual = grants{}
	f.run(t, 1)
	f.reason(t, "OwnershipConflict")
	if f.allows != 1 {
		t.Fatal("competing resource claimed drifted grant")
	}
}

func TestPermissionMissingTargetDuringCleanup(t *testing.T) {
	for _, missing := range []error{garage.ErrNoSuchBucket, garage.ErrNoSuchAccessKey} {
		t.Run(missing.Error(), func(t *testing.T) {
			f := newPermissionFixture(t)
			f.run(t, 3)
			f.remove(t)
			f.observeErr = context.DeadlineExceeded
			if !errors.Is(f.step(t), context.DeadlineExceeded) || len(f.resource(t).Finalizers) == 0 {
				t.Fatal("cleanup released after failed observation")
			}
			f.observeErr = missing
			f.run(t, 1)
			if f.denies != 0 || !apierrors.IsNotFound(f.Get(t.Context(), f.req.NamespacedName, &v1alpha1.GarageBucketPermission{})) {
				t.Fatal("cleanup did not converge")
			}
		})
	}
}

func TestPermissionInterruptedDriftRepair(t *testing.T) {
	f := newPermissionFixture(t)
	f.run(t, 3)
	f.actual = grants{}
	f.allowErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost response")
	}
	f.run(t, 1)
	f.reason(t, "PermissionsReady")
	if f.resource(t).Status.Owned != (grants{Read: true}) || f.allows != 2 {
		t.Fatal("unexpected repair retry")
	}
}

func TestPermissionWaitsForLocalReferences(t *testing.T) {
	f := newPermissionFixture(t)
	var bucket v1alpha1.GarageBucket
	if err := f.Get(t.Context(), client.ObjectKey{Namespace: "apps", Name: "data"}, &bucket); err != nil {
		t.Fatal(err)
	}
	if err := f.Delete(t.Context(), &bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Namespace = "elsewhere"
	bucket.ResourceVersion = ""
	if err := f.Create(t.Context(), &bucket); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	f.checkRequeue(t, blockedReconcileInterval)
	f.reason(t, "ReferencesUnavailable")
	if f.reads != 0 || f.allows != 0 {
		t.Fatal("cross-namespace resolution")
	}
}

func TestPermissionReferencesUnavailableRecoversViaFallbackRequeue(t *testing.T) {
	f := newPermissionFixture(t)
	var bucket v1alpha1.GarageBucket
	if err := f.Get(t.Context(), client.ObjectKey{Namespace: "apps", Name: "data"}, &bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Status.BucketID = ""
	bucket.Status.Conditions = nil
	if err := f.Status().Update(t.Context(), &bucket); err != nil {
		t.Fatal(err)
	}

	// Simulate a missed watch event: initial reconcile sees an unavailable reference
	// and must schedule a bounded blocked requeue so a subsequent fallback pass converges.
	f.run(t, 1)
	f.checkRequeue(t, blockedReconcileInterval)
	f.reason(t, "ReferencesUnavailable")

	bucket.Status.BucketID = "bucket-id"
	bucket.Status.ObservedGeneration = bucket.Generation
	bucket.Status.Conditions = []metav1.Condition{{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "BucketReady",
		ObservedGeneration: bucket.Generation,
	}}
	if err := f.Status().Update(t.Context(), &bucket); err != nil {
		t.Fatal(err)
	}

	f.run(t, 3)
	f.reason(t, "PermissionsReady")
	if f.actual != (grants{Read: true}) {
		t.Fatalf("actual = %#v", f.actual)
	}
}

func TestPermissionUpdate(t *testing.T) {
	original := &v1alpha1.GarageBucketPermission{}
	changed := original.DeepCopy()
	update := event.UpdateEvent{ObjectOld: original, ObjectNew: changed}
	changed.Status.Owned.Read = true
	if permissionUpdate(update) {
		t.Fatal("status update bypassed retry delay")
	}
	changed.Generation++
	if !permissionUpdate(update) {
		t.Fatal("missed spec change")
	}
	changed.Generation--
	changed.Finalizers = []string{permissionFinalizer}
	if !permissionUpdate(update) {
		t.Fatal("missed finalizer change")
	}
	changed.Finalizers = nil
	now := metav1.Now()
	changed.DeletionTimestamp = &now
	if !permissionUpdate(update) {
		t.Fatal("missed deletion")
	}
}

func TestPermissionDependencyIndexes(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	permission := func(ns, name, bucket, key string) *v1alpha1.GarageBucketPermission {
		return &v1alpha1.GarageBucketPermission{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: bucket, AccessKeyRef: key},
		}
	}
	p := permission("apps", "both", "shared", "shared")
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(p, bucketRefIndex, permissionBucketRef).
		WithIndex(p, accessKeyRefIndex, permissionAccessKeyRef).
		WithObjects(p, permission("apps", "bucket", "shared", "other"), permission("apps", "key", "other", "shared"), permission("other", "foreign", "shared", "shared")).Build()
	r := GarageBucketPermissionReconciler{Client: c}
	object := metav1.ObjectMeta{Namespace: "apps", Name: "shared"}
	for _, tc := range []struct {
		field string
		dep   client.Object
		other string
	}{
		{bucketRefIndex, &v1alpha1.GarageBucket{ObjectMeta: object}, "bucket"},
		{accessKeyRefIndex, &v1alpha1.GarageAccessKey{ObjectMeta: object}, "key"},
	} {
		got := r.permissionsFor(tc.field)(t.Context(), tc.dep)
		if len(got) != 2 {
			t.Fatalf("%s requests = %v", tc.field, got)
		}
		want := map[string]bool{"both": true, tc.other: true}
		for _, req := range got {
			if req.Namespace != "apps" || !want[req.Name] {
				t.Fatalf("%s unexpected request %v", tc.field, req)
			}
			delete(want, req.Name)
		}
	}
}

func TestPermissionDependencyUpdate(t *testing.T) {
	ready := []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue}}
	bucket := &v1alpha1.GarageBucket{Status: v1alpha1.GarageBucketStatus{BucketID: "id", Conditions: ready}}
	key := &v1alpha1.GarageAccessKey{Status: v1alpha1.GarageAccessKeyStatus{AccessKeyID: "id", Conditions: ready}}
	check := func(old, current client.Object, want bool) {
		t.Helper()
		if got := permissionDependencyUpdate(event.UpdateEvent{ObjectOld: old, ObjectNew: current}); got != want {
			t.Fatalf("%T update = %t, want %t", old, got, want)
		}
	}
	changed := bucket.DeepCopy()
	changed.Status.Conditions[0].Message = "another diagnostic"
	check(bucket, changed, false)
	changed.Status.Conditions[0].Status = metav1.ConditionFalse
	check(bucket, changed, true)
	check(changed, bucket, true)
	deleting := changed.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	check(changed, deleting, true)

	stale := key.DeepCopy()
	stale.Generation++
	check(key, stale, true)
	current := stale.DeepCopy()
	current.Status.ObservedGeneration = current.Generation
	check(stale, current, true)
	replacement := key.DeepCopy()
	replacement.Status.AccessKeyID = "replacement"
	check(key, replacement, true)
}

func TestPermissionMissingGarageTargetRequeues(t *testing.T) {
	f := newPermissionFixture(t)
	f.observeErr = garage.ErrNoSuchBucket
	f.run(t, 1)
	f.checkRequeue(t, blockedReconcileInterval)
	f.reason(t, "GarageResourceMissing")
}

func TestPermissionRevokesOwnedGrantsWhenDependencyUnready(t *testing.T) {
	f := newPermissionFixture(t)
	p := f.resource(t)
	p.Spec.Permissions = grants{Read: true, Write: true}
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.run(t, 3)
	f.reason(t, "PermissionsReady")
	if f.actual != (grants{Read: true, Write: true}) {
		t.Fatalf("actual = %+v", f.actual)
	}

	// Mark the referenced GarageAccessKey unready (for example SecretMismatch) while keeping its bound AccessKeyID.
	var key v1alpha1.GarageAccessKey
	if err := f.Get(t.Context(), client.ObjectKey{Namespace: "apps", Name: "service"}, &key); err != nil {
		t.Fatal(err)
	}
	key.Status.Conditions = []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionFalse, Reason: "SecretMismatch", ObservedGeneration: 1}}
	if err := f.Status().Update(t.Context(), &key); err != nil {
		t.Fatal(err)
	}

	// Reducing permissions must still revoke Write while reporting ReferencesUnavailable.
	p = f.resource(t)
	p.Spec.Permissions = grants{Read: true}
	p.Generation++
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)
	if f.actual != (grants{Read: true}) {
		t.Fatalf("Write was not revoked while key was unready: actual = %+v", f.actual)
	}
	if f.resource(t).Status.Owned != (grants{Read: true}) {
		t.Fatalf("status.Owned = %+v, want Read only", f.resource(t).Status.Owned)
	}
	f.reason(t, "ReferencesUnavailable")

	// Requesting a new grant while the dependency is unready must remain blocked.
	allowsBefore := f.allows
	p = f.resource(t)
	p.Spec.Permissions = grants{Read: true, Owner: true}
	p.Generation++
	if err := f.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)
	if f.allows != allowsBefore || f.actual != (grants{Read: true}) {
		t.Fatalf("unexpected grant while dependency unready: allows=%d actual=%+v", f.allows, f.actual)
	}
	f.reason(t, "ReferencesUnavailable")

	// Once the dependency becomes Ready again, the pending grant converges.
	key.Status.Conditions = []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified", ObservedGeneration: 1}}
	if err := f.Status().Update(t.Context(), &key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)
	if f.actual != (grants{Read: true, Owner: true}) {
		t.Fatalf("actual = %+v, want Read+Owner after recovery", f.actual)
	}
	f.reason(t, "PermissionsReady")
}

func TestPermissionPolicyHelpers(t *testing.T) {
	t.Parallel()

	t.Run("resolvePinnedTarget", func(t *testing.T) {
		for _, tc := range []struct {
			name                             string
			pinnedB, pinnedK, readyB, readyK string
			wantB, wantK                     string
			wantReady                        bool
		}{
			{name: "pins on first ready observation", readyB: "b1", readyK: "k1", wantB: "b1", wantK: "k1", wantReady: true},
			{name: "waits when dependency unready", readyB: "b1", wantReady: false},
			{name: "preserves pinned IDs when dependency unready", pinnedB: "b1", pinnedK: "k1", wantB: "b1", wantK: "k1", wantReady: false},
			{name: "accepts matching pinned IDs", pinnedB: "b1", pinnedK: "k1", readyB: "b1", readyK: "k1", wantB: "b1", wantK: "k1", wantReady: true},
			{name: "rejects recreated bucket drift without re-pinning", pinnedB: "b1", pinnedK: "k1", readyB: "b2", readyK: "k1", wantB: "b1", wantK: "k1", wantReady: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				b, k, ready := resolvePinnedTarget(tc.pinnedB, tc.pinnedK, tc.readyB, tc.readyK)
				if b != tc.wantB || k != tc.wantK || ready != tc.wantReady {
					t.Fatalf("resolvePinnedTarget() = (%q, %q, %v), want (%q, %q, %v)", b, k, ready, tc.wantB, tc.wantK, tc.wantReady)
				}
			})
		}
	})

	t.Run("canRevokePinned", func(t *testing.T) {
		if !canRevokePinned("b1", "k1", grants{Read: true, Write: true}, grants{Read: true}) {
			t.Fatal("expected pinned revocation to be eligible")
		}
		if canRevokePinned("", "k1", grants{Read: true}, grants{}) {
			t.Fatal("unpinned target should not be eligible for revocation")
		}
		if canRevokePinned("b1", "k1", grants{Read: true}, grants{Read: true, Write: true}) {
			t.Fatal("additive change should not be treated as revocation")
		}
	})

	t.Run("hasCompetingGrantClaim", func(t *testing.T) {
		peers := []v1alpha1.GarageBucketPermission{
			{ObjectMeta: metav1.ObjectMeta{Name: "self"}, Status: v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: grants{Read: true}}},
			{ObjectMeta: metav1.ObjectMeta{Name: "other-pair"}, Status: v1alpha1.GarageBucketPermissionStatus{BucketID: "b2", AccessKeyID: "k1", Owned: grants{Write: true}}},
			{ObjectMeta: metav1.ObjectMeta{Name: "disjoint-peer"}, Status: v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: grants{Owner: true}}},
		}
		if hasCompetingGrantClaim("self", "b1", "k1", grants{Read: true, Write: true}, peers) {
			t.Fatal("unexpected conflict with self, different pair, or disjoint grant")
		}
		if !hasCompetingGrantClaim("self", "b1", "k1", grants{Owner: true}, peers) {
			t.Fatal("expected conflict with peer owning overlapping grant")
		}
	})
}

func TestPermissionOwnershipReleaseHandler(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cond := func(status metav1.ConditionStatus, reason string, gen int64) []metav1.Condition {
		return []metav1.Condition{{Type: readyConditionType, Status: status, Reason: reason, ObservedGeneration: gen}}
	}
	now := metav1.Now()
	owner := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "apps", UID: "uid-owner", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true, Write: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: grants{Read: true, Write: true}, Conditions: cond(metav1.ConditionTrue, "PermissionsReady", 1)},
	}
	waitingRead := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-read", Namespace: "apps", UID: "uid-waiting-read", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}
	revokingPeer := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "revoking-peer", Namespace: "apps", UID: "uid-revoking", Generation: 2},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: grants{Write: true}, Conditions: cond(metav1.ConditionFalse, "Revoking", 2)},
	}
	grantPendingPeer := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "grant-pending-peer", Namespace: "apps", UID: "uid-grant-pending", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "GrantPending", 1)},
	}
	deletingPeer := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "deleting-peer", Namespace: "apps", UID: "uid-deleting", Generation: 1, DeletionTimestamp: &now, Finalizers: []string{permissionFinalizer}},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}
	staleGenerationPeer := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "stale-gen-peer", Namespace: "apps", UID: "uid-stale-gen", Generation: 2},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}
	waitingOwnerBit := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-owner-bit", Namespace: "apps", UID: "uid-waiting-owner", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Owner: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}
	alreadyOwned := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "already-owned", Namespace: "apps", UID: "uid-already-owned", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Write: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: grants{Write: true}, Conditions: cond(metav1.ConditionTrue, "PermissionsReady", 1)},
	}
	otherPair := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "other-pair", Namespace: "apps", UID: "uid-other-pair", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "other", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b2", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}
	otherNS := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "other-ns", Namespace: "other", UID: "uid-other-ns", Generation: 1},
		Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "media", AccessKeyRef: "service", Permissions: grants{Read: true}},
		Status:     v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Conditions: cond(metav1.ConditionFalse, "OwnershipConflict", 1)},
	}

	c := fake.NewClientBuilder().
		WithScheme(apiScheme).
		WithIndex(&v1alpha1.GarageBucketPermission{}, permissionTargetIndex, permissionTarget).
		WithObjects(owner, waitingRead, revokingPeer, grantPendingPeer, deletingPeer, staleGenerationPeer, waitingOwnerBit, alreadyOwned, otherPair, otherNS).
		Build()
	r := &GarageBucketPermissionReconciler{Client: c}
	h := r.permissionOwnershipReleaseHandler()

	drain := func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []types.NamespacedName {
		var out []types.NamespacedName
		for q.Len() > 0 {
			item, _ := q.Get()
			out = append(out, item.NamespacedName)
			q.Done(item)
		}
		return out
	}

	t.Run("update releasing owned read wakes only matching OwnershipConflict peer", func(t *testing.T) {
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		updated := owner.DeepCopy()
		updated.Status.Owned = grants{Write: true}
		h.Update(t.Context(), event.UpdateEvent{ObjectOld: owner, ObjectNew: updated}, q)
		got := drain(q)
		want := []types.NamespacedName{{Namespace: "apps", Name: "waiting-read"}}
		if !slices.Equal(got, want) {
			t.Fatalf("enqueued = %v, want %v", got, want)
		}
	})

	t.Run("update adding owned bit does not wake peers", func(t *testing.T) {
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		before := owner.DeepCopy()
		before.Status.Owned = grants{Read: true}
		h.Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: owner}, q)
		if got := drain(q); len(got) != 0 {
			t.Fatalf("enqueued = %v, want empty", got)
		}
	})

	t.Run("same-name replacement on different target wakes peer waiting on old target", func(t *testing.T) {
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		replacement := owner.DeepCopy()
		replacement.UID = "uid-owner-replacement"
		replacement.Status.BucketID = "b2"
		h.Update(t.Context(), event.UpdateEvent{ObjectOld: owner, ObjectNew: replacement}, q)
		got := drain(q)
		want := []types.NamespacedName{{Namespace: "apps", Name: "waiting-read"}}
		if !slices.Equal(got, want) {
			t.Fatalf("enqueued = %v, want %v", got, want)
		}
	})

	t.Run("delete releasing owned grants wakes only matching OwnershipConflict peer", func(t *testing.T) {
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		h.Delete(t.Context(), event.DeleteEvent{Object: owner}, q)
		got := drain(q)
		want := []types.NamespacedName{{Namespace: "apps", Name: "waiting-read"}}
		if !slices.Equal(got, want) {
			t.Fatalf("enqueued = %v, want %v", got, want)
		}
	})
}
