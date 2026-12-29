package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestDecideBucketConfigMapPureTransitions(t *testing.T) {
	now := metav1.Now()
	baseState := bucketState{
		Namespace:          "apps",
		UID:                "uid-1",
		GlobalAlias:        "media-assets",
		BucketID:           "b1",
		OwnedGlobalAliases: []string{"media-assets"},
		S3Endpoint:         "https://s3.example.test",
	}
	ownedRef := []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(),
		Kind:       "GarageBucket",
		Name:       "media",
		UID:        "uid-1",
		Controller: ptr.To(true),
	}}
	matchingCM := func(name string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            name,
				Namespace:       "apps",
				Labels:          map[string]string{bucketConfigMapManagedByLabel: bucketConfigMapManagedByValue},
				OwnerReferences: slices.Clone(ownedRef),
			},
			Data: map[string]string{
				bucketConfigMapNameKey:     "media-assets",
				bucketConfigMapEndpointKey: "https://s3.example.test",
			},
		}
	}
	withName := func(name string) bucketState {
		s := baseState
		s.ConfigMapName = name
		return s
	}

	tests := []struct {
		name       string
		state      bucketState
		obs        bucketConfigMapObservation
		wantKind   configMapActionKind
		wantReason string
	}{
		{
			name:     "unknown target observation does not create or report ready",
			state:    withName("media-cm"),
			obs:      bucketConfigMapObservation{},
			wantKind: configMapActionUnknown,
		},
		{
			name:     "contradictory target observation is treated as unknown",
			state:    withName("media-cm"),
			obs:      bucketConfigMapObservation{Target: matchingCM("media-cm"), TargetAbsent: true},
			wantKind: configMapActionUnknown,
		},
		{
			name:     "confirmed target absence creates ConfigMap",
			state:    withName("media-cm"),
			obs:      bucketConfigMapObservation{TargetAbsent: true},
			wantKind: configMapActionCreate,
		},
		{
			name:     "explicit removal deletes obsolete ConfigMap",
			state:    baseState,
			obs:      bucketConfigMapObservation{Obsolete: matchingCM("old-cm")},
			wantKind: configMapActionDelete,
		},
		{
			name:       "unowned target reports ConfigMapConflict",
			state:      withName("media-cm"),
			obs:        bucketConfigMapObservation{Target: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "media-cm"}}},
			wantKind:   configMapActionReportStatus,
			wantReason: "ConfigMapConflict",
		},
		{
			name:  "terminating target reports ConfigMapUnavailable",
			state: withName("media-cm"),
			obs: bucketConfigMapObservation{Target: func() *corev1.ConfigMap {
				cm := matchingCM("media-cm")
				cm.DeletionTimestamp = &now
				return cm
			}()},
			wantKind:   configMapActionReportStatus,
			wantReason: "ConfigMapUnavailable",
		},
		{
			name:  "drifted target data updates ConfigMap",
			state: withName("media-cm"),
			obs: bucketConfigMapObservation{Target: func() *corev1.ConfigMap {
				cm := matchingCM("media-cm")
				cm.Data[bucketConfigMapNameKey] = "stale"
				return cm
			}()},
			wantKind: configMapActionUpdate,
		},
		{
			name:  "unexpected binaryData updates ConfigMap",
			state: withName("media-cm"),
			obs: bucketConfigMapObservation{Target: func() *corev1.ConfigMap {
				cm := matchingCM("media-cm")
				cm.BinaryData = map[string][]byte{"raw": {1}}
				return cm
			}()},
			wantKind: configMapActionUpdate,
		},
		{
			name:  "immutable target rejects data drift",
			state: withName("media-cm"),
			obs: bucketConfigMapObservation{Target: func() *corev1.ConfigMap {
				cm := matchingCM("media-cm")
				cm.Immutable = ptr.To(true)
				cm.Data[bucketConfigMapNameKey] = "stale"
				return cm
			}()},
			wantKind:   configMapActionReportStatus,
			wantReason: "ConfigMapConflict",
		},
		{
			name:  "immutable target allows label-only repair",
			state: withName("media-cm"),
			obs: bucketConfigMapObservation{Target: func() *corev1.ConfigMap {
				cm := matchingCM("media-cm")
				cm.Immutable = ptr.To(true)
				delete(cm.Labels, bucketConfigMapManagedByLabel)
				return cm
			}()},
			wantKind: configMapActionUpdate,
		},
		{
			name:     "rename creates replacement before deleting obsolete ConfigMap",
			state:    withName("media-cm-v2"),
			obs:      bucketConfigMapObservation{TargetAbsent: true, Obsolete: matchingCM("media-cm")},
			wantKind: configMapActionCreate,
		},
		{
			name:     "rename deletes obsolete ConfigMap after replacement matches",
			state:    withName("media-cm-v2"),
			obs:      bucketConfigMapObservation{Target: matchingCM("media-cm-v2"), Obsolete: matchingCM("media-cm")},
			wantKind: configMapActionDelete,
		},
		{
			name:     "converged target with no obsolete ConfigMap returns none",
			state:    withName("media-cm"),
			obs:      bucketConfigMapObservation{Target: matchingCM("media-cm")},
			wantKind: configMapActionNone,
		},
		{
			name:  "terminating obsolete ConfigMap reports ConfigMapUnavailable",
			state: baseState,
			obs: bucketConfigMapObservation{Obsolete: func() *corev1.ConfigMap {
				cm := matchingCM("old-cm")
				cm.DeletionTimestamp = &now
				return cm
			}()},
			wantKind:   configMapActionReportStatus,
			wantReason: "ConfigMapUnavailable",
		},
		{
			name:     "unowned obsolete ConfigMap is ignored",
			state:    baseState,
			obs:      bucketConfigMapObservation{Obsolete: &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "foreign-cm"}}},
			wantKind: configMapActionNone,
		},
		{
			name: "ineligible state returns none",
			state: func() bucketState {
				s := withName("media-cm")
				s.Deleting = true
				return s
			}(),
			obs:      bucketConfigMapObservation{TargetAbsent: true, Obsolete: matchingCM("old-cm")},
			wantKind: configMapActionNone,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := decideBucketConfigMap(tc.state, tc.obs)
			if got.kind != tc.wantKind || got.reason != tc.wantReason {
				t.Fatalf("decideBucketConfigMap() = %+v, want kind=%d reason=%q", got, tc.wantKind, tc.wantReason)
			}
		})
	}
}

func newConfigMapTestClient(t *testing.T, interceptors interceptor.Funcs, objs ...client.Object) client.Client {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	b := newBucketFakeClientBuilder(scheme).WithObjects(objs...).WithStatusSubresource(&v1alpha1.GarageBucket{})
	if interceptors.Get != nil || interceptors.List != nil || interceptors.Create != nil || interceptors.Update != nil || interceptors.Delete != nil {
		b = b.WithInterceptorFuncs(interceptors)
	}
	return b.Build()
}

func newReadyConfigMapBucket(uid types.UID, cmName string) *v1alpha1.GarageBucket {
	return &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: uid, Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media-assets", ConfigMapName: cmName},
		Status:     v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"media-assets"}},
	}
}

func newOwnedBucketConfigMap(t *testing.T, owner *v1alpha1.GarageBucket, name string) *corev1.ConfigMap {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cm, err := renderBucketConfigMap(&v1alpha1.GarageBucket{
		ObjectMeta: owner.ObjectMeta,
		Spec:       v1alpha1.GarageBucketSpec{ConfigMapName: name},
	}, map[string]string{"BUCKET_NAME": "media-assets"}, scheme)
	if err != nil {
		t.Fatal(err)
	}
	return cm
}

func newFakeGarageWithB1() *fakeGarageClient {
	return &fakeGarageClient{buckets: map[string]garage.Bucket{
		"b1": {ID: "b1", GlobalAliases: []string{"media-assets"}},
	}}
}

func updateBucketSpec(t *testing.T, c client.Client, bucket *v1alpha1.GarageBucket, mutate func(*v1alpha1.GarageBucket)) {
	t.Helper()
	var got v1alpha1.GarageBucket
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	mutate(&got)
	got.Generation++
	if err := c.Update(t.Context(), &got); err != nil {
		t.Fatal(err)
	}
}

func assertConfigMapNotFound(t *testing.T, c client.Client, name string) {
	t.Helper()
	var cm corev1.ConfigMap
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: "apps", Name: name}, &cm); !apierrors.IsNotFound(err) {
		t.Fatalf("ConfigMap %q still exists: %v", name, err)
	}
}

func TestGarageBucketConfigMapCreateHealRenameAndClear(t *testing.T) {
	ctx := t.Context()
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "bucket-uid-cm", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "media-assets",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
			ConfigMapName:  "media-cm",
		},
	}
	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{}, bucket)
	reconciler := &GarageBucketReconciler{
		Client:     kubeClient,
		APIReader:  kubeClient,
		Garage:     &fakeGarageClient{buckets: make(map[string]garage.Bucket)},
		S3Endpoint: "https://s3.example.test/",
	}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	var cm corev1.ConfigMap
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &cm); err != nil {
		t.Fatalf("get ConfigMap: %v", err)
	}
	if !maps.Equal(cm.Data, map[string]string{"BUCKET_NAME": "media-assets", "S3_ENDPOINT": "https://s3.example.test"}) ||
		cm.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue ||
		!metav1.IsControlledBy(&cm, bucket) {
		t.Fatalf("ConfigMap = data:%v labels:%v owners:%+v", cm.Data, cm.Labels, cm.OwnerReferences)
	}

	// Drift in Data, extra key, removed managed-by label, and cleared S3Endpoint must be healed.
	cm.Data["BUCKET_NAME"] = "tampered"
	cm.Data["extra"] = "noise"
	delete(cm.Labels, bucketConfigMapManagedByLabel)
	if err := kubeClient.Update(ctx, &cm); err != nil {
		t.Fatal(err)
	}
	reconciler.S3Endpoint = ""
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &cm); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(cm.Data, map[string]string{"BUCKET_NAME": "media-assets"}) ||
		cm.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue ||
		!metav1.IsControlledBy(&cm, bucket) {
		t.Fatalf("healed ConfigMap = data:%v labels:%v owners:%+v", cm.Data, cm.Labels, cm.OwnerReferences)
	}

	// Rename to an unowned ConfigMap must fail without deleting media-cm or altering the foreign ConfigMap.
	unowned := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "taken-cm", Namespace: "apps"},
		Data:       map[string]string{"BUCKET_NAME": "foreign"},
	}
	if err := kubeClient.Create(ctx, unowned); err != nil {
		t.Fatal(err)
	}
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "taken-cm" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapConflict")
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &cm); err != nil {
		t.Fatalf("old ConfigMap deleted despite rename conflict: %v", err)
	}
	var stillUnowned corev1.ConfigMap
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(unowned), &stillUnowned); err != nil || stillUnowned.Data["BUCKET_NAME"] != "foreign" {
		t.Fatalf("unowned ConfigMap modified: %+v, %v", stillUnowned.Data, err)
	}

	// Rename to a free name creates replacement, deletes old ConfigMap, and converges.
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "media-cm-v2" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	assertConfigMapNotFound(t, kubeClient, "media-cm")
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm-v2"}, &cm); err != nil || cm.Data["BUCKET_NAME"] != "media-assets" {
		t.Fatalf("new ConfigMap = %+v, %v", cm.Data, err)
	}

	// Clearing configMapName deletes the owned ConfigMap.
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	assertConfigMapNotFound(t, kubeClient, "media-cm-v2")
}

func TestGarageBucketConfigMapOwnershipAndImmutability(t *testing.T) {
	ctx := t.Context()
	foreign := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foreign-cm",
			Namespace: "apps",
			Labels:    map[string]string{bucketConfigMapManagedByLabel: bucketConfigMapManagedByValue},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "other-owner",
				UID:        "other-controller-uid",
				Controller: ptr.To(true),
			}},
		},
		Data: map[string]string{"BUCKET_NAME": "other-data"},
	}
	bucket := newReadyConfigMapBucket("bucket-uid-own", "foreign-cm")
	var updatedDataMutated bool
	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if updatedCM, ok := obj.(*corev1.ConfigMap); ok && ptr.Deref(updatedCM.Immutable, false) {
				var existing corev1.ConfigMap
				if err := c.Get(ctx, client.ObjectKeyFromObject(updatedCM), &existing); err == nil {
					if !maps.Equal(existing.Data, updatedCM.Data) || !maps.EqualFunc(existing.BinaryData, updatedCM.BinaryData, slices.Equal) {
						updatedDataMutated = true
					}
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	}, bucket, foreign)
	events := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1(), Recorder: events}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapConflict")
	if len(events.events) == 0 || events.events[0].eventType != corev1.EventTypeWarning || events.events[0].reason != "ConfigMapConflict" {
		t.Fatalf("events = %+v, want Warning ConfigMapConflict", events.events)
	}

	// Clearing configMapName must not alter or delete the foreign-controlled ConfigMap.
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	var gotCM corev1.ConfigMap
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(foreign), &gotCM); err != nil || gotCM.Data["BUCKET_NAME"] != "other-data" {
		t.Fatalf("foreign ConfigMap altered: %+v, %v", gotCM.Data, err)
	}

	// Immutable owned ConfigMap heals label-only drift without touching Data, but rejects data drift.
	immCM := newOwnedBucketConfigMap(t, bucket, "imm-cm")
	immCM.Immutable = ptr.To(true)
	delete(immCM.Labels, bucketConfigMapManagedByLabel)
	if err := kubeClient.Create(ctx, immCM); err != nil {
		t.Fatal(err)
	}
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "imm-cm" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if updatedDataMutated {
		t.Fatal("immutable ConfigMap Data/BinaryData mutated during label-only repair")
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(immCM), &gotCM); err != nil || gotCM.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue {
		t.Fatalf("repaired immutable ConfigMap labels = %v, %v", gotCM.Labels, err)
	}

	reconciler.S3Endpoint = "https://s3.example.test"
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapConflict")
}

func TestGarageBucketConfigMapRenameCreateBeforeDelete(t *testing.T) {
	ctx := t.Context()
	bucket := newReadyConfigMapBucket("bucket-uid-rename", "media-cm")
	rejectReplacement := true
	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == "media-cm-v2" && rejectReplacement {
				return apierrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, cm.Name, field.ErrorList{
					field.Forbidden(field.NewPath("metadata", "name"), "denied by policy"),
				})
			}
			return c.Create(ctx, obj, opts...)
		},
	}, bucket)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1()}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.ConfigMapName = "media-cm-v2" })
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidConfigMapConfig")

	var oldCM, newCM corev1.ConfigMap
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &oldCM); err != nil {
		t.Fatalf("old ConfigMap deleted before replacement succeeded: %v", err)
	}

	// First pass after rejection clears creates replacement while old ConfigMap still exists.
	rejectReplacement = false
	if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm-v2"}, &newCM); err != nil {
		t.Fatalf("replacement ConfigMap not created: %v", err)
	}
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &oldCM); err != nil {
		t.Fatalf("old ConfigMap deleted before replacement was verified: %v", err)
	}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	assertConfigMapNotFound(t, kubeClient, "media-cm")
}

func TestGarageBucketConfigMapDriftRecoveryFailures(t *testing.T) {
	ctx := t.Context()
	bucket := newReadyConfigMapBucket("bucket-uid-drift", "media-cm")
	var failCreate, failUpdate, failGet bool
	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && failCreate {
				return errors.New("quota exceeded")
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && failUpdate {
				return errors.New("update webhook failed")
			}
			return c.Update(ctx, obj, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && failGet {
				return errors.New("apiserver timeout")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}, bucket)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1()}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	var cm corev1.ConfigMap
	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &cm); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Delete(ctx, &cm); err != nil {
		t.Fatal(err)
	}
	failCreate = true
	if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); err == nil || !strings.Contains(err.Error(), "quota exceeded") {
		t.Fatalf("Create failure err = %v", err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapError")

	failCreate = false
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: "media-cm"}, &cm); err != nil {
		t.Fatal(err)
	}
	cm.Data["BUCKET_NAME"] = "tampered"
	if err := kubeClient.Update(ctx, &cm); err != nil {
		t.Fatal(err)
	}
	failUpdate = true
	if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); err == nil || !strings.Contains(err.Error(), "update webhook failed") {
		t.Fatalf("Update failure err = %v", err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapError")

	failUpdate = false
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	failGet = true
	if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); err == nil || !strings.Contains(err.Error(), "apiserver timeout") {
		t.Fatalf("Get failure err = %v", err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapError")
}

func TestGarageBucketConfigMapFinalizerSyncPrecedence(t *testing.T) {
	ctx := t.Context()
	now := metav1.Now()
	bucket := newReadyConfigMapBucket("bucket-uid-fin", "")
	bucket.Spec.DeletionPolicy = v1alpha1.GarageBucketDeletionPolicyDelete
	heldCM := newOwnedBucketConfigMap(t, bucket, "media-cm")
	heldCM.Finalizers = []string{"example.org/hold"}
	heldCM.DeletionTimestamp = &now

	failCMReads := true
	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if metaList, ok := list.(*metav1.PartialObjectMetadataList); ok && metaList.GroupVersionKind() == configMapListGVK && failCMReads {
				return errors.New("configmap list failed")
			}
			return c.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && failCMReads {
				return errors.New("configmap get failed")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}, bucket, heldCM)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1()}

	// Retain -> Delete must add finalizer even while ConfigMap reads fail.
	res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("Retain->Delete reconcile = (%+v, %v)", res, err)
	}
	var gotBucket v1alpha1.GarageBucket
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(bucket), &gotBucket); err != nil || !controllerutil.ContainsFinalizer(&gotBucket, garageBucketFinalizer) {
		t.Fatalf("finalizers = %v, %v", gotBucket.Finalizers, err)
	}

	failCMReads = false
	res, err = reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res.RequeueAfter != time.Second {
		t.Fatalf("post-sync reconcile = (%+v, %v), want RequeueAfter=1s", res, err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapUnavailable")

	// Delete -> Retain must release finalizer even while ConfigMap reads fail.
	updateBucketSpec(t, kubeClient, bucket, func(b *v1alpha1.GarageBucket) { b.Spec.DeletionPolicy = v1alpha1.GarageBucketDeletionPolicyRetain })
	failCMReads = true
	res, err = reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("Delete->Retain reconcile = (%+v, %v)", res, err)
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(bucket), &gotBucket); err != nil || controllerutil.ContainsFinalizer(&gotBucket, garageBucketFinalizer) {
		t.Fatalf("finalizers = %v, %v", gotBucket.Finalizers, err)
	}
	failCMReads = false
	res, err = reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res.RequeueAfter != time.Second {
		t.Fatalf("post-release reconcile = (%+v, %v), want RequeueAfter=1s", res, err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapUnavailable")
}

func TestGarageBucketConfigMapIsolatedFromGarageUpdates(t *testing.T) {
	ctx := t.Context()
	now := metav1.Now()
	for _, tc := range []struct {
		name          string
		configMapName string
		terminating   bool
		denyGet       bool
		denyDelete    bool
		wantReason    string
		wantErr       bool
		wantRequeue   time.Duration
	}{
		{name: "terminating obsolete ConfigMap", configMapName: "", terminating: true, wantReason: "ConfigMapUnavailable", wantRequeue: time.Second},
		{name: "GET denied with configMapName cleared", configMapName: "", denyGet: true, wantReason: "ConfigMapError", wantErr: true},
		{name: "GET denied with configMapName set", configMapName: "media-cm", denyGet: true, wantReason: "ConfigMapError", wantErr: true},
		{name: "DELETE denied with configMapName cleared", configMapName: "", denyDelete: true, wantReason: "ConfigMapError", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maxObjects := int64(99)
			bucket := newReadyConfigMapBucket("bucket-uid-garage-first", tc.configMapName)
			bucket.Spec.Quotas = &v1alpha1.GarageBucketQuotas{MaxObjects: &maxObjects}
			bucket.Spec.WebsiteAccess = &v1alpha1.GarageBucketWebsiteAccess{Enabled: false}
			cm := newOwnedBucketConfigMap(t, bucket, "media-cm")
			if tc.terminating {
				cm.Finalizers = []string{"example.org/hold"}
				cm.DeletionTimestamp = &now
			}
			denyGet, denyDelete := tc.denyGet, tc.denyDelete
			kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok && denyGet {
						return errors.New("configmap get denied")
					}
					return c.Get(ctx, key, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok && denyDelete {
						return errors.New("configmap delete denied")
					}
					return c.Delete(ctx, obj, opts...)
				},
			}, bucket, cm)
			fakeGarage := &fakeGarageClient{buckets: map[string]garage.Bucket{
				"b1": {
					ID:            "b1",
					GlobalAliases: []string{"media-assets"},
					WebsiteAccess: true,
					WebsiteConfig: &garage.BucketWebsiteConfig{IndexDocument: "index.html"},
				},
			}}
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: fakeGarage}

			// First pass must apply Garage updates without being blocked by ConfigMap state.
			res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
			if err != nil || res != immediateRequeue {
				t.Fatalf("first reconcile = (%+v, %v), want immediateRequeue", res, err)
			}
			stored := fakeGarage.buckets["b1"]
			if stored.WebsiteAccess || stored.Quotas.MaxObjects == nil || *stored.Quotas.MaxObjects != 99 {
				t.Fatalf("Garage bucket after update = %+v", stored)
			}

			// Second pass sees Garage converged and surfaces the ConfigMap condition.
			res, err = reconciler.Reconcile(ctx, reconcileRequest(bucket))
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected ConfigMap error after Garage convergence")
				}
			} else if err != nil || res.RequeueAfter != tc.wantRequeue {
				t.Fatalf("second reconcile = (%+v, %v), want RequeueAfter=%v", res, err, tc.wantRequeue)
			}
			wantStatus := metav1.ConditionFalse
			if tc.wantReason == "GarageAPIError" {
				wantStatus = metav1.ConditionUnknown
			}
			assertReadyReason(t, kubeClient, bucket, wantStatus, tc.wantReason)

			if tc.denyGet || tc.denyDelete {
				denyGet, denyDelete = false, false
				driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
				assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
			}
		})
	}
}

func TestGarageBucketConfigMapExplicitRemovalDuringGarageFailures(t *testing.T) {
	ctx := t.Context()
	cors := []v1alpha1.GarageBucketCORSRule{{
		AllowedOrigins: []string{"https://invalid.example"},
		AllowedMethods: []string{"GET"},
	}}
	for _, tc := range []struct {
		name        string
		garage      *fakeGarageClient
		withCORS    bool
		wantReason  string
		wantErrSub  string
		wantRequeue time.Duration
	}{
		{
			name:        "Garage bucket missing",
			garage:      &fakeGarageClient{err: noSuchBucketErr()},
			wantReason:  "BucketNotFound",
			wantRequeue: blockedReconcileInterval,
		},
		{
			name:       "Garage observation unreachable",
			garage:     &fakeGarageClient{err: errors.New("garage unavailable")},
			wantReason: "GarageAPIError",
			wantErrSub: "garage unavailable",
		},
		{
			name:        "rejected Garage config update",
			garage:      &fakeGarageClient{buckets: map[string]garage.Bucket{"b1": {ID: "b1", GlobalAliases: []string{"media-assets"}}}, updateErr: fmt.Errorf("%w: invalid CORS origin", garage.ErrInvalidBucketConfig)},
			withCORS:    true,
			wantReason:  "InvalidBucketConfig",
			wantRequeue: blockedReconcileInterval,
		},
		{
			name:       "retryable Garage config update error",
			garage:     &fakeGarageClient{buckets: map[string]garage.Bucket{"b1": {ID: "b1", GlobalAliases: []string{"media-assets"}}}, updateErr: errors.New("garage write failed")},
			withCORS:   true,
			wantReason: "GarageAPIError",
			wantErrSub: "garage write failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bucket := newReadyConfigMapBucket("bucket-uid-indep", "")
			if tc.withCORS {
				bucket.Spec.CORSRules = &cors
			}
			cm := newOwnedBucketConfigMap(t, bucket, "media-cm")
			kubeClient := newConfigMapTestClient(t, interceptor.Funcs{}, bucket, cm)
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: tc.garage}

			res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
			if tc.wantErrSub != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErrSub) {
					t.Fatalf("Reconcile err = %v, want substring %q", err, tc.wantErrSub)
				}
			} else if err != nil {
				t.Fatalf("Reconcile error = %v", err)
			} else {
				assertJitteredRequeue(t, res.RequeueAfter, tc.wantRequeue)
			}
			wantStatus := metav1.ConditionFalse
			if tc.wantReason == "GarageAPIError" {
				wantStatus = metav1.ConditionUnknown
			}
			assertReadyReason(t, kubeClient, bucket, wantStatus, tc.wantReason)
			assertConfigMapNotFound(t, kubeClient, "media-cm")
		})
	}

	// Simultaneous terminal or retryable Garage error and transient ConfigMap deletion error must preserve Garage status and propagate cleanup errors.
	t.Run("propagates cleanup error alongside Garage errors and retries", func(t *testing.T) {
		bucket := newReadyConfigMapBucket("bucket-uid-simultaneous", "")
		bucket.Spec.CORSRules = &cors
		cm := newOwnedBucketConfigMap(t, bucket, "media-cm")
		cleanupErr := errors.New("transient configmap delete error")
		failDelete := true
		kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok && failDelete {
					return cleanupErr
				}
				return c.Delete(ctx, obj, opts...)
			},
		}, bucket, cm)
		fakeGarage := newFakeGarageWithB1()
		fakeGarage.updateErr = fmt.Errorf("%w: invalid CORS origin", garage.ErrInvalidBucketConfig)
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: fakeGarage}

		if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); !errors.Is(err, cleanupErr) {
			t.Fatalf("first reconcile err = %v, want %v", err, cleanupErr)
		}
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidBucketConfig")

		failDelete = false
		res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
		if err != nil {
			t.Fatalf("retry reconcile error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidBucketConfig")
		assertConfigMapNotFound(t, kubeClient, "media-cm")

		// Simultaneous retryable Garage error and cleanup error joins both errors while keeping GarageAPIError.
		recreated := newOwnedBucketConfigMap(t, bucket, "media-cm")
		if err := kubeClient.Create(ctx, recreated); err != nil {
			t.Fatal(err)
		}
		garageErr := errors.New("garage write timeout")
		fakeGarage.updateErr = garageErr
		failDelete = true
		if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); !errors.Is(err, garageErr) || !errors.Is(err, cleanupErr) {
			t.Fatalf("joined reconcile err = %v, want both %v and %v", err, garageErr, cleanupErr)
		}
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, "GarageAPIError")
	})

	t.Run("terminating obsolete ConfigMap preserves blocked requeue on rejected Garage update", func(t *testing.T) {
		now := metav1.Now()
		bucket := newReadyConfigMapBucket("bucket-uid-term-reject", "")
		bucket.Spec.CORSRules = &cors
		heldCM := newOwnedBucketConfigMap(t, bucket, "held-cm")
		heldCM.Finalizers = []string{"example.org/hold"}
		heldCM.DeletionTimestamp = &now

		kubeClient := newConfigMapTestClient(t, interceptor.Funcs{}, bucket, heldCM)
		fakeGarage := newFakeGarageWithB1()
		fakeGarage.updateErr = fmt.Errorf("%w: invalid CORS origin", garage.ErrInvalidBucketConfig)
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: fakeGarage}

		res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
		if err != nil {
			t.Fatalf("Reconcile error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidBucketConfig")
	})
}

func TestGarageBucketConfigMapUnreadableObsoleteDoesNotBlockProgress(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name           string
		configMapName  string
		onlyUnreadable bool
	}{
		{name: "explicit removal deletes readable obsolete ConfigMap first", configMapName: ""},
		{name: "rename creates target and deletes readable obsolete ConfigMap", configMapName: "c-new"},
		{name: "rename creates absent target when only obsolete ConfigMap is unreadable", configMapName: "c-new", onlyUnreadable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bucket := newReadyConfigMapBucket("bucket-uid-unreadable", tc.configMapName)
			cmB := newOwnedBucketConfigMap(t, bucket, "b-unreadable")
			objs := []client.Object{bucket, cmB}
			if !tc.onlyUnreadable {
				objs = append(objs, newOwnedBucketConfigMap(t, bucket, "a-removable"))
			}
			readErr := errors.New("failed to read b-unreadable")
			kubeClient := newConfigMapTestClient(t, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == "b-unreadable" {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}, objs...)
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1()}

			if tc.configMapName != "" {
				res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
				if err != nil || res != immediateRequeue {
					t.Fatalf("create rename target = (%+v, %v), want immediateRequeue", res, err)
				}
				var created corev1.ConfigMap
				if err := kubeClient.Get(ctx, client.ObjectKey{Namespace: "apps", Name: tc.configMapName}, &created); err != nil {
					t.Fatalf("expected rename target %q to be created: %v", tc.configMapName, err)
				}
			}

			if !tc.onlyUnreadable {
				res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
				if err != nil || res != immediateRequeue {
					t.Fatalf("delete a-removable = (%+v, %v), want immediateRequeue", res, err)
				}
				assertConfigMapNotFound(t, kubeClient, "a-removable")
			}

			if _, err := reconciler.Reconcile(ctx, reconcileRequest(bucket)); !errors.Is(err, readErr) {
				t.Fatalf("remaining b-unreadable err = %v, want %v", err, readErr)
			}
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapError")
		})
	}
}

func TestGarageBucketConfigMapRediscoversObsoletePastTerminating(t *testing.T) {
	ctx := t.Context()
	now := metav1.Now()
	bucket := newReadyConfigMapBucket("bucket-uid-multi", "")
	heldCM := newOwnedBucketConfigMap(t, bucket, "a-held")
	heldCM.Finalizers = []string{"example.org/hold"}
	heldCM.DeletionTimestamp = &now
	unlabeledCM := newOwnedBucketConfigMap(t, bucket, "b-unlabeled")
	unlabeledCM.Labels = nil

	kubeClient := newConfigMapTestClient(t, interceptor.Funcs{}, bucket, heldCM, unlabeledCM)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: newFakeGarageWithB1()}

	// First pass skips terminating a-held and deletes unlabeled b-unlabeled.
	res, err := reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("first reconcile = (%+v, %v), want immediateRequeue", res, err)
	}
	assertConfigMapNotFound(t, kubeClient, "b-unlabeled")

	// Second pass sees only terminating a-held remaining and reports ConfigMapUnavailable.
	res, err = reconciler.Reconcile(ctx, reconcileRequest(bucket))
	if err != nil || res.RequeueAfter != time.Second {
		t.Fatalf("second reconcile = (%+v, %v), want RequeueAfter=1s", res, err)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapUnavailable")

	// Delayed Create after converging Ready=True is also rediscovered and deleted.
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(heldCM), heldCM); err != nil {
		t.Fatal(err)
	}
	heldCM.Finalizers = nil
	if err := kubeClient.Update(ctx, heldCM); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	lateCM := newOwnedBucketConfigMap(t, bucket, "late-cm")
	if err := kubeClient.Create(ctx, lateCM); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	assertConfigMapNotFound(t, kubeClient, "late-cm")
}

func TestGarageBucketConfigMapIndexersAndWatchMapper(t *testing.T) {
	ctx := t.Context()
	bucket := newReadyConfigMapBucket("bucket-uid-idx", "media-cm")
	owned := newOwnedBucketConfigMap(t, bucket, "media-cm")
	if got := configMapControllerUID(owned); !slices.Equal(got, []string{"bucket-uid-idx"}) {
		t.Fatalf("configMapControllerUID(owned) = %v", got)
	}
	nonController := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(),
				Kind:       "GarageBucket",
				Name:       "media",
				UID:        "bucket-uid-idx",
			}},
		},
	}
	foreignKind := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "web",
				UID:        "deploy-uid",
				Controller: ptr.To(true),
			}},
		},
	}
	if len(configMapControllerUID(nonController)) != 0 || len(configMapControllerUID(foreignKind)) != 0 {
		t.Fatal("configMapControllerUID indexed non-controller or foreign kind")
	}

	waiting := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting", Namespace: "apps"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "waiting", ConfigMapName: "shared-cm"},
	}
	otherName := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "other-name", Namespace: "apps"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "other-name", ConfigMapName: "different-cm"},
	}
	otherNS := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "other-ns", Namespace: "other"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "other-ns", ConfigMapName: "shared-cm"},
	}
	noCM := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "no-cm", Namespace: "apps"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "no-cm"},
	}
	if got := bucketConfigMapName(noCM); len(got) != 0 {
		t.Fatalf("bucketConfigMapName(noCM) = %v, want empty", got)
	}
	reconciler := &GarageBucketReconciler{Client: newConfigMapTestClient(t, interceptor.Funcs{}, waiting, otherName, otherNS, noCM)}
	deleted := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "shared-cm", Namespace: "apps"}}
	want := []ctrl.Request{{NamespacedName: client.ObjectKeyFromObject(waiting)}}
	if got := reconciler.bucketsForDeletedConfigMap(ctx, deleted); !slices.Equal(got, want) {
		t.Fatalf("bucketsForDeletedConfigMap = %+v, want %+v", got, want)
	}
}
