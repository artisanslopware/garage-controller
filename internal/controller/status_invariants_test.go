package controller

import (
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestValidateGarageBucketStatus(t *testing.T) {
	valid := []struct {
		name   string
		status v1alpha1.GarageBucketStatus
	}{
		{name: "empty"},
		{name: "bound", status: v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"logs"}, OwnedLifecycle: true}},
		{name: "reserved unbound", status: v1alpha1.GarageBucketStatus{Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-1", Phase: v1alpha1.GarageBucketProvisioningPhaseReserved}}},
		{name: "abandoning bound", status: v1alpha1.GarageBucketStatus{BucketID: "b1", Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-1", Phase: v1alpha1.GarageBucketProvisioningPhaseAbandoning}}},
		{name: "adopting unbound", status: v1alpha1.GarageBucketStatus{AdoptingBucketID: "b1"}},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := validateGarageBucketStatus(&tc.status); err != nil {
				t.Fatalf("validateGarageBucketStatus() = %v", err)
			}
		})
	}

	invalid := []struct {
		name   string
		status v1alpha1.GarageBucketStatus
	}{
		{name: "bucketID and adoptingBucketID", status: v1alpha1.GarageBucketStatus{BucketID: "b1", AdoptingBucketID: "b2"}},
		{name: "provisioning and adoptingBucketID", status: v1alpha1.GarageBucketStatus{AdoptingBucketID: "b2", Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-1", Phase: v1alpha1.GarageBucketProvisioningPhaseReserved}}},
		{name: "provisioning missing alias", status: v1alpha1.GarageBucketStatus{Provisioning: &v1alpha1.GarageBucketProvisioning{Phase: v1alpha1.GarageBucketProvisioningPhaseReserved}}},
		{name: "provisioning invalid phase", status: v1alpha1.GarageBucketStatus{Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-1", Phase: "unknown"}}},
		{name: "abandoning without bucketID", status: v1alpha1.GarageBucketStatus{Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-1", Phase: v1alpha1.GarageBucketProvisioningPhaseAbandoning}}},
		{name: "ownedLifecycle without bucketID", status: v1alpha1.GarageBucketStatus{OwnedLifecycle: true}},
		{name: "ownedGlobalAliases without bucketID", status: v1alpha1.GarageBucketStatus{OwnedGlobalAliases: []string{"logs"}}},
		{name: "ownedLocalAliases without bucketID", status: v1alpha1.GarageBucketStatus{OwnedLocalAliases: []v1alpha1.GarageBucketOwnedLocalAlias{{AccessKeyID: "k1", Alias: "a"}}}},
		{name: "empty owned global alias", status: v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{""}}},
		{name: "reserved prefix in owned global aliases", status: v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{bucketReservationAlias("other-uid")}}},
		{name: "incomplete owned local alias", status: v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedLocalAliases: []v1alpha1.GarageBucketOwnedLocalAlias{{AccessKeyID: "k1"}}}},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if err := validateGarageBucketStatus(&tc.status); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestValidateGarageLayoutStatus(t *testing.T) {
	validIntent := &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: "uid-1",
		Generation:  1,
		BaseVersion: 1,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: "node-1", Zone: "dc1", Capacity: 100},
	}

	if err := validateGarageLayoutStatus(1, &v1alpha1.GarageLayoutStatus{NodeID: "node-1", Owned: true, Version: ptr.To[int64](1)}); err != nil {
		t.Fatalf("valid owned = %v", err)
	}
	if err := validateGarageLayoutStatus(1, &v1alpha1.GarageLayoutStatus{PendingIntent: validIntent}); err != nil {
		t.Fatalf("valid intent = %v", err)
	}

	invalid := []struct {
		name   string
		status v1alpha1.GarageLayoutStatus
	}{
		{name: "owned without nodeID", status: v1alpha1.GarageLayoutStatus{Owned: true}},
		{name: "negative version", status: v1alpha1.GarageLayoutStatus{Version: ptr.To[int64](-1)}},
		{name: "pendingIntent and rejection", status: v1alpha1.GarageLayoutStatus{PendingIntent: validIntent, Rejection: &v1alpha1.GarageLayoutRejection{Reason: "LayoutRejected"}}},
		{name: "future pendingIntent generation", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: v1alpha1.GarageLayoutIntentWriterController, Generation: 2, Phase: v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage, Assignment: validIntent.Assignment}}},
		{name: "invalid writer", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: "other", Phase: v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage, Assignment: validIntent.Assignment}}},
		{name: "invalid phase", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: v1alpha1.GarageLayoutIntentWriterController, Phase: "bad", Action: v1alpha1.GarageLayoutIntentActionStage, Assignment: validIntent.Assignment}}},
		{name: "invalid action", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: v1alpha1.GarageLayoutIntentWriterController, Phase: v1alpha1.GarageLayoutIntentPhasePrepared, Action: "bad", Assignment: validIntent.Assignment}}},
		{name: "negative baseVersion", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: v1alpha1.GarageLayoutIntentWriterController, Phase: v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage, BaseVersion: -1, Assignment: validIntent.Assignment}}},
		{name: "missing assignment zone", status: v1alpha1.GarageLayoutStatus{PendingIntent: &v1alpha1.GarageLayoutPendingIntent{Writer: v1alpha1.GarageLayoutIntentWriterController, Phase: v1alpha1.GarageLayoutIntentPhasePrepared, Action: v1alpha1.GarageLayoutIntentActionStage, Assignment: v1alpha1.GarageLayoutAssignment{ID: "node-1"}}}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateGarageLayoutStatus(1, &tc.status); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestValidateGarageAccessKeyStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	digest := garage.SecretDigest("secret-value")
	if err := validateGarageAccessKeyStatus(&v1alpha1.GarageAccessKeyStatus{AccessKeyID: "GK123"}); err != nil {
		t.Fatalf("valid bound = %v", err)
	}
	if err := validateGarageAccessKeyStatus(&v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: digest}}); err != nil {
		t.Fatalf("valid pending without observedAt = %v", err)
	}
	if err := validateGarageAccessKeyStatus(&v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: digest, ObservedAt: &now}}); err != nil {
		t.Fatalf("valid pending with observedAt = %v", err)
	}

	zero := metav1.Time{}
	invalid := []struct {
		name   string
		status v1alpha1.GarageAccessKeyStatus
	}{
		{name: "bound and pending", status: v1alpha1.GarageAccessKeyStatus{AccessKeyID: "GK123", PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: digest}}},
		{name: "pending missing secretUID", status: v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{AccessKeyID: "GK123", SecretDigest: digest}}},
		{name: "pending missing accessKeyID", status: v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", SecretDigest: digest}}},
		{name: "pending invalid secretDigest", status: v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: "not-a-sha256"}}},
		{name: "pending zero observedAt", status: v1alpha1.GarageAccessKeyStatus{PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: digest, ObservedAt: &zero}}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateGarageAccessKeyStatus(&tc.status); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestValidateGarageBucketPermissionStatus(t *testing.T) {
	if err := validateGarageBucketPermissionStatus(&v1alpha1.GarageBucketPermissionStatus{BucketID: "b1", AccessKeyID: "k1", Owned: v1alpha1.GarageBucketPermissions{Read: true}}); err != nil {
		t.Fatalf("valid = %v", err)
	}

	invalid := []struct {
		name   string
		status v1alpha1.GarageBucketPermissionStatus
	}{
		{name: "only bucketID", status: v1alpha1.GarageBucketPermissionStatus{BucketID: "b1"}},
		{name: "only accessKeyID", status: v1alpha1.GarageBucketPermissionStatus{AccessKeyID: "k1"}},
		{name: "owned without target", status: v1alpha1.GarageBucketPermissionStatus{Owned: v1alpha1.GarageBucketPermissions{Read: true}}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateGarageBucketPermissionStatus(&tc.status); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestReconcilersRejectCorruptedStatusWithoutMutatingGarage(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("GarageBucket", func(t *testing.T) {
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: types.UID("u1"), Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "logs"},
			Status:     v1alpha1.GarageBucketStatus{OwnedLifecycle: true},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket).WithObjects(bucket).Build()
		r := &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: nil}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		var got v1alpha1.GarageBucket
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(bucket), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("GarageLayout", func(t *testing.T) {
		layout := &v1alpha1.GarageLayout{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster", UID: types.UID("u2"), Generation: 1},
			Spec:       v1alpha1.GarageLayoutSpec{Zone: "dc1"},
			Status:     v1alpha1.GarageLayoutStatus{Owned: true},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
		r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: nil}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(layout)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		var got v1alpha1.GarageLayout
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(layout), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("GarageAccessKey", func(t *testing.T) {
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default", UID: types.UID("u3"), Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:   "GK123",
				PendingImport: &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK123", SecretDigest: garage.SecretDigest("s")},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(key).WithObjects(key).Build()
		r := &GarageAccessKeyReconciler{Client: kube, APIReader: kube, Garage: nil}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(key)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		var got v1alpha1.GarageAccessKey
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(key), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("GarageBucketPermission", func(t *testing.T) {
		perm := &v1alpha1.GarageBucketPermission{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: types.UID("u4"), Generation: 1},
			Spec:       v1alpha1.GarageBucketPermissionSpec{BucketRef: "b", AccessKeyRef: "k"},
			Status:     v1alpha1.GarageBucketPermissionStatus{Owned: v1alpha1.GarageBucketPermissions{Read: true}},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(perm).WithObjects(perm).Build()
		r := &GarageBucketPermissionReconciler{Client: kube, APIReader: kube, Garage: nil}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(perm)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		var got v1alpha1.GarageBucketPermission
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(perm), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}
	})
}

func TestDeletingBoundBucketWithForeignReservationDoesNotDelete(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	now := metav1.Now()
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "b",
			Namespace:         "default",
			UID:               types.UID("u1"),
			Generation:        1,
			DeletionTimestamp: &now,
			Finalizers:        []string{garageBucketFinalizer},
		},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "logs",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
		},
		Status: v1alpha1.GarageBucketStatus{
			BucketID: "b1",
			Provisioning: &v1alpha1.GarageBucketProvisioning{
				ReservationAlias: bucketReservationAlias("other-uid"),
				Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
			},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket).WithObjects(bucket).Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"b1": {ID: "b1", GlobalAliases: []string{"logs"}},
		},
	}
	r := &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: garageClient}
	res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	if garageClient.deleteCalls != 0 || len(garageClient.getReferences) != 0 || len(garageClient.buckets) != 1 {
		t.Fatalf("unexpected Garage activity: delete=%d gets=%d buckets=%#v", garageClient.deleteCalls, len(garageClient.getReferences), garageClient.buckets)
	}
	var got v1alpha1.GarageBucket
	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&got, garageBucketFinalizer) {
		t.Fatalf("finalizer was released on foreign reservation: %v", got.Finalizers)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "OwnershipConflict" {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestDependentReconcilersRejectInconsistentDependencyStatus(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	readyCond := []metav1.Condition{{
		Type:               readyConditionType,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: 1,
		Reason:             "Ready",
	}}

	t.Run("permission rejects bucket with conflicting adoptingBucketID", func(t *testing.T) {
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: "bu1", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "logs"},
			Status: v1alpha1.GarageBucketStatus{
				BucketID:           "b1",
				AdoptingBucketID:   "b1",
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default", UID: "ku1", Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:        "GK1",
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		perm := &v1alpha1.GarageBucketPermission{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: "pu1", Generation: 1, Finalizers: []string{permissionFinalizer}},
			Spec: v1alpha1.GarageBucketPermissionSpec{
				BucketRef:    "b",
				AccessKeyRef: "k",
				Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket, key, perm).WithObjects(bucket, key, perm).Build()
		r := &GarageBucketPermissionReconciler{Client: kube, APIReader: kube, Garage: nil}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(perm)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		var got v1alpha1.GarageBucketPermission
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(perm), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ReferencesUnavailable" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("permission rejects bucket with active provisioning", func(t *testing.T) {
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: "bu1", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "logs"},
			Status: v1alpha1.GarageBucketStatus{
				BucketID:           "b1",
				Provisioning:       &v1alpha1.GarageBucketProvisioning{ReservationAlias: bucketReservationAlias("bu1"), Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default", UID: "ku1", Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:        "GK1",
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		perm := &v1alpha1.GarageBucketPermission{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: "pu1", Generation: 1, Finalizers: []string{permissionFinalizer}},
			Spec: v1alpha1.GarageBucketPermissionSpec{
				BucketRef:    "b",
				AccessKeyRef: "k",
				Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket, key, perm).WithObjects(bucket, key, perm).Build()
		r := &GarageBucketPermissionReconciler{Client: kube, APIReader: kube, Garage: nil}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(perm)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		var got v1alpha1.GarageBucketPermission
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(perm), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ReferencesUnavailable" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("permission rejects access key with bound ID and pendingImport", func(t *testing.T) {
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: "bu1", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "logs"},
			Status: v1alpha1.GarageBucketStatus{
				BucketID:           "b1",
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default", UID: "ku1", Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:        "GK1",
				PendingImport:      &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK1", SecretDigest: garage.SecretDigest("s")},
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		perm := &v1alpha1.GarageBucketPermission{
			ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", UID: "pu1", Generation: 1, Finalizers: []string{permissionFinalizer}},
			Spec: v1alpha1.GarageBucketPermissionSpec{
				BucketRef:    "b",
				AccessKeyRef: "k",
				Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket, key, perm).WithObjects(bucket, key, perm).Build()
		r := &GarageBucketPermissionReconciler{Client: kube, APIReader: kube, Garage: nil}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(perm)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		var got v1alpha1.GarageBucketPermission
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(perm), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ReferencesUnavailable" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("bucket local alias rejects access key with inconsistent status", func(t *testing.T) {
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "k", Namespace: "default", UID: "ku1", Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:        "GK1",
				PendingImport:      &v1alpha1.GarageAccessKeyPendingImport{SecretUID: "s1", AccessKeyID: "GK1", SecretDigest: garage.SecretDigest("s")},
				ObservedGeneration: 1,
				Conditions:         readyCond,
			},
		}
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: "bu1", Generation: 1},
			Spec: v1alpha1.GarageBucketSpec{
				GlobalAlias:  "logs",
				LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "k", Alias: "app-logs"}},
			},
			Status: v1alpha1.GarageBucketStatus{
				BucketID:           "b1",
				OwnedGlobalAliases: []string{"logs"},
			},
		}
		kube := fake.NewClientBuilder().
			WithScheme(apiScheme).
			WithIndex(&corev1.ConfigMap{}, configMapControllerUIDIndex, configMapControllerUID).
			WithStatusSubresource(bucket, key).
			WithObjects(bucket, key).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"b1": {ID: "b1", GlobalAliases: []string{"logs"}},
			},
		}
		r := &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: garageClient}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		if garageClient.addLocalAliasCalls != 0 {
			t.Fatalf("unexpected AddBucketLocalAlias calls: %d", garageClient.addLocalAliasCalls)
		}
		var got v1alpha1.GarageBucket
		if err := kube.Get(t.Context(), client.ObjectKeyFromObject(bucket), &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "LocalAliasKeyUnavailable" {
			t.Fatalf("condition = %+v", cond)
		}
	})
}

func TestBucketRejectsReservedPrefixInOwnedGlobalAliases(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	foreignReservation := bucketReservationAlias("other-uid")
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "default", UID: "bu1", Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "logs"},
		Status: v1alpha1.GarageBucketStatus{
			BucketID:           "b1",
			OwnedGlobalAliases: []string{"logs", foreignReservation},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(bucket).WithObjects(bucket).Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"b1": {ID: "b1", GlobalAliases: []string{"logs", foreignReservation}},
		},
	}
	r := &GarageBucketReconciler{Client: kube, APIReader: kube, Garage: garageClient}
	res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	if garageClient.removeAliasCalls != 0 || len(garageClient.getReferences) != 0 {
		t.Fatalf("unexpected Garage calls: removeAlias=%d gets=%d", garageClient.removeAliasCalls, len(garageClient.getReferences))
	}
	var got v1alpha1.GarageBucket
	if err := kube.Get(t.Context(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
		t.Fatalf("condition = %+v", cond)
	}
}

func TestGarageLayoutRecoveryRejectsContradictoryAssignment(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cap100 := resource.MustParse("100")
	roleCap := uint64(100)
	node := garage.Node{
		ID:   layoutNodeIDForControllerTests,
		IsUp: true,
		Role: &garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{}, Capacity: &roleCap},
	}

	t.Run("refuses to dispatch contradictory current-generation assignment", func(t *testing.T) {
		layout := &v1alpha1.GarageLayout{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "cluster",
				UID:        "layout-uid",
				Generation: 2,
				Finalizers: []string{garageLayoutFinalizer},
			},
			Spec: v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100},
			Status: v1alpha1.GarageLayoutStatus{
				NodeID:  node.ID,
				Owned:   true,
				Version: ptr.To[int64](1),
				PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
					Writer:      v1alpha1.GarageLayoutIntentWriterController,
					ResourceUID: "layout-uid",
					Generation:  2,
					BaseVersion: 1,
					Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
					Action:      v1alpha1.GarageLayoutIntentActionStage,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: 100},
				},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
		garageClient := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
			layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{*node.Role}},
		}
		r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("unexpected Garage mutations: update=%d apply=%d", garageClient.updateCalls, garageClient.applyCalls)
		}
		var got v1alpha1.GarageLayout
		if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}
	})

	t.Run("committed contradictory current-generation intent does not establish ownership", func(t *testing.T) {
		committedRole := garage.LayoutRole{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: &roleCap}
		committedNode := garage.Node{ID: node.ID, IsUp: true, Role: &committedRole}
		layout := &v1alpha1.GarageLayout{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "cluster",
				UID:        "layout-uid",
				Generation: 2,
				Finalizers: []string{garageLayoutFinalizer},
			},
			Spec: v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100},
			Status: v1alpha1.GarageLayoutStatus{
				NodeID:  node.ID,
				Owned:   false,
				Version: ptr.To[int64](1),
				PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
					Writer:      v1alpha1.GarageLayoutIntentWriterController,
					ResourceUID: "layout-uid",
					Generation:  2,
					BaseVersion: 1,
					Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
					Action:      v1alpha1.GarageLayoutIntentActionApply,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: 100},
				},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
		garageClient := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{committedNode}},
			layout: garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{committedRole}},
		}
		r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("unexpected Garage mutations: update=%d apply=%d", garageClient.updateCalls, garageClient.applyCalls)
		}
		var got v1alpha1.GarageLayout
		if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Owned || got.Status.PendingIntent != nil {
			t.Fatalf("contradictory current-generation intent left armed or owned: %+v", got.Status)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}

		// A subsequent spec edit incrementing generation must not restore authority to the rejected intent.
		got.Spec.Zone = "dc2"
		got.Generation = 3
		if err := kube.Update(t.Context(), &got); err != nil {
			t.Fatal(err)
		}
		res, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
		if err != nil {
			t.Fatalf("post-edit Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("unexpected Garage mutations after spec edit: update=%d apply=%d", garageClient.updateCalls, garageClient.applyCalls)
		}
		if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Owned {
			t.Fatal("spec edit after rejected contradictory intent established ownership")
		}
	})

	t.Run("future-generation intent is rejected and retired before generation catches up", func(t *testing.T) {
		committedRole := garage.LayoutRole{ID: node.ID, Zone: "dc2", Tags: []string{}, Capacity: &roleCap}
		committedNode := garage.Node{ID: node.ID, IsUp: true, Role: &committedRole}
		layout := &v1alpha1.GarageLayout{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "cluster",
				UID:        "layout-uid",
				Generation: 1,
				Finalizers: []string{garageLayoutFinalizer},
			},
			Spec: v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100},
			Status: v1alpha1.GarageLayoutStatus{
				NodeID:  node.ID,
				Owned:   false,
				Version: ptr.To[int64](1),
				PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
					Writer:      v1alpha1.GarageLayoutIntentWriterController,
					ResourceUID: "layout-uid",
					Generation:  2,
					BaseVersion: 1,
					Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
					Action:      v1alpha1.GarageLayoutIntentActionApply,
					Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "dc2", Tags: []string{}, Capacity: 100},
				},
			},
		}
		kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
		garageClient := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 2, Nodes: []garage.Node{committedNode}},
			layout: garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{committedRole}},
		}
		r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		var got v1alpha1.GarageLayout
		if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Owned || got.Status.PendingIntent != nil {
			t.Fatalf("future-generation intent left armed or owned: %+v", got.Status)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
			t.Fatalf("condition = %+v", cond)
		}

		// Advancing generation to match the retired future intent must still refuse ownership.
		got.Spec.Zone = "dc2"
		got.Generation = 2
		if err := kube.Update(t.Context(), &got); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}}); err != nil {
			t.Fatalf("post-edit Reconcile() error = %v", err)
		}
		if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Owned || garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
			t.Fatalf("future intent regained authority: owned=%v update=%d apply=%d", got.Status.Owned, garageClient.updateCalls, garageClient.applyCalls)
		}
	})

	t.Run("contradictory current-generation compensation does not neutralize staging even during deletion", func(t *testing.T) {
		for _, deleting := range []bool{false, true} {
			name := "active"
			if deleting {
				name = "deleting"
			}
			t.Run(name, func(t *testing.T) {
				layout := &v1alpha1.GarageLayout{
					ObjectMeta: metav1.ObjectMeta{
						Name:       "cluster",
						UID:        "layout-uid",
						Generation: 2,
						Finalizers: []string{garageLayoutFinalizer},
					},
					Spec: v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap100},
					Status: v1alpha1.GarageLayoutStatus{
						NodeID:  node.ID,
						Owned:   true,
						Version: ptr.To[int64](1),
						PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
							Writer:      v1alpha1.GarageLayoutIntentWriterController,
							ResourceUID: "layout-uid",
							Generation:  2,
							BaseVersion: 1,
							Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
							Action:      v1alpha1.GarageLayoutIntentActionCompensate,
							Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: 100},
						},
					},
				}
				if deleting {
					now := metav1.Now()
					layout.DeletionTimestamp = &now
				}
				kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
				garageClient := &fakeLayoutClient{
					status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
					layout: garage.ClusterLayout{
						Version:           1,
						Roles:             []garage.LayoutRole{*node.Role},
						StagedRoleChanges: []garage.LayoutRoleChange{{ID: node.ID, Zone: "wrong", Tags: []string{}, Capacity: &roleCap}},
					},
				}
				r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
				res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
				if err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 || !garageClient.layout.HasStaging() {
					t.Fatalf("contradictory compensation mutated staging: update=%d apply=%d staged=%#v", garageClient.updateCalls, garageClient.applyCalls, garageClient.layout.StagedRoleChanges)
				}
				var got v1alpha1.GarageLayout
				getErr := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got)
				if deleting {
					if !apierrors.IsNotFound(getErr) {
						t.Fatalf("expected deleting CR released without mutating Garage, got err=%v status=%+v", getErr, got.Status)
					}
					return
				}
				assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
				if getErr != nil {
					t.Fatal(getErr)
				}
				if got.Status.PendingIntent != nil {
					t.Fatalf("contradictory compensation intent not retired: %+v", got.Status)
				}
				cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
				if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidStatus" {
					t.Fatalf("condition = %+v", cond)
				}
			})
		}
	})
}

func TestGarageLayoutRecoveryRestoresFinalizerBeforeDispatch(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	cap200 := resource.MustParse("200")
	cap100 := uint64(100)
	node := garage.Node{
		ID:   layoutNodeIDForControllerTests,
		IsUp: true,
		Role: &garage.LayoutRole{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{}, Capacity: &cap100},
	}
	layout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "cluster",
			UID:        "layout-uid",
			Generation: 2,
		},
		Spec: v1alpha1.GarageLayoutSpec{Zone: "dc1", Capacity: &cap200},
		Status: v1alpha1.GarageLayoutStatus{
			NodeID:  node.ID,
			Owned:   true,
			Version: ptr.To[int64](1),
			PendingIntent: &v1alpha1.GarageLayoutPendingIntent{
				Writer:      v1alpha1.GarageLayoutIntentWriterController,
				ResourceUID: "layout-uid",
				Generation:  2,
				BaseVersion: 1,
				Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
				Action:      v1alpha1.GarageLayoutIntentActionStage,
				Assignment:  v1alpha1.GarageLayoutAssignment{ID: node.ID, Zone: "dc1", Tags: []string{}, Capacity: 200},
			},
		},
	}
	kube := fake.NewClientBuilder().WithScheme(apiScheme).WithStatusSubresource(layout).WithObjects(layout).Build()
	garageClient := &fakeLayoutClient{
		status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{node}},
		layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{*node.Role}},
	}
	r := &GarageLayoutReconciler{Client: kube, APIReader: kube, Layout: garageClient}
	res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "cluster"}})
	if err != nil || res != immediateRequeue {
		t.Fatalf("Reconcile() = (%+v, %v), want immediateRequeue", res, err)
	}
	if garageClient.updateCalls != 0 || garageClient.applyCalls != 0 {
		t.Fatalf("dispatched Garage mutation without finalizer: update=%d apply=%d", garageClient.updateCalls, garageClient.applyCalls)
	}
	var got v1alpha1.GarageLayout
	if err := kube.Get(t.Context(), client.ObjectKey{Name: "cluster"}, &got); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&got, garageLayoutFinalizer) {
		t.Fatalf("finalizer was not restored: %v", got.Finalizers)
	}
}
