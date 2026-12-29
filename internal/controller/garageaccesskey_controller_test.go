package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type fakeKeys struct {
	id, secret, name                            string
	permissions                                 garage.AccessKeyPermissions
	expiration                                  *time.Time
	expired                                     bool
	imports, updates, deletes                   int
	observeErr, importErr, updateErr, deleteErr error
	onGet                                       func()
}

func (f *fakeKeys) GetKeyInfo(_ context.Context, id, expectedSecretDigest string) (garage.AccessKey, bool, error) {
	if f.onGet != nil {
		f.onGet()
	}
	if f.observeErr != nil {
		return garage.AccessKey{}, false, f.observeErr
	}
	if f.id != id {
		return garage.AccessKey{}, false, garage.ErrNoSuchAccessKey
	}
	var exp *time.Time
	if f.expiration != nil {
		t := *f.expiration
		exp = &t
	}
	matches := expectedSecretDigest != "" && garage.SecretDigest(f.secret) == expectedSecretDigest
	return garage.AccessKey{ID: id, Name: f.name, Permissions: f.permissions, Expiration: exp, Expired: f.expired}, matches, nil
}

func (f *fakeKeys) ImportKey(_ context.Context, id, secret, name string) (garage.AccessKey, error) {
	f.imports++
	if id == f.id {
		return garage.AccessKey{}, garage.ErrKeyAlreadyExists
	}
	if errors.Is(f.importErr, garage.ErrKeyAlreadyExists) {
		return garage.AccessKey{}, f.importErr
	}
	f.id, f.secret, f.name = id, secret, name
	return garage.AccessKey{ID: id, Name: name}, f.importErr
}

func (f *fakeKeys) UpdateKey(_ context.Context, id string, req garage.UpdateKeyRequest) (garage.AccessKey, error) {
	f.updates++
	if f.id != id {
		return garage.AccessKey{}, garage.ErrNoSuchAccessKey
	}
	if req.Name != nil {
		f.name = *req.Name
	}
	if req.Allow != nil && req.Allow.CreateBucket {
		f.permissions.CreateBucket = true
	}
	if req.Deny != nil && req.Deny.CreateBucket {
		f.permissions.CreateBucket = false
	}
	if req.Expiration != nil {
		t := *req.Expiration
		f.expiration = &t
	}
	if req.NeverExpires {
		f.expiration = nil
		f.expired = false
	}
	var exp *time.Time
	if f.expiration != nil {
		t := *f.expiration
		exp = &t
	}
	return garage.AccessKey{ID: id, Name: f.name, Permissions: f.permissions, Expiration: exp, Expired: f.expired}, f.updateErr
}

func (f *fakeKeys) DeleteKey(_ context.Context, id string) error {
	f.deletes++
	if id != f.id {
		return errors.New("unexpected deletion")
	}
	f.id = ""
	return f.deleteErr
}

type accessKeyFixture struct {
	client.Client
	keys                                  fakeKeys
	recorder                              *fakeEventRecorder
	request                               ctrl.Request
	secretName                            client.ObjectKey
	s3Endpoint, s3Region                  string
	secretSeq                             int
	loseCreate, loseDelete, failStatus    bool
	rejectCreateInvalid                   bool
	forbidGet, forbidCreate, forbidDelete bool
	now                                   func() time.Time
}

func newAccessKeyFixture(t *testing.T) *accessKeyFixture {
	t.Helper()
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: "apps", UID: "cr-1", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s3"},
	}
	f := &accessKeyFixture{
		recorder:   &fakeEventRecorder{},
		request:    ctrl.Request{NamespacedName: client.ObjectKeyFromObject(key)},
		secretName: client.ObjectKey{Name: "s3", Namespace: "apps"},
	}
	f.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(key).WithStatusSubresource(key).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isSecret := obj.(*corev1.Secret); isSecret && f.forbidGet {
				return apierrors.NewForbidden(corev1.Resource("secrets"), key.Name, errors.New("denied"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isSecret := obj.(*corev1.Secret); isSecret && f.forbidCreate {
				return apierrors.NewForbidden(corev1.Resource("secrets"), obj.GetName(), errors.New("denied"))
			}
			if _, isSecret := obj.(*corev1.Secret); isSecret && f.rejectCreateInvalid {
				return apierrors.NewInvalid(schema.GroupKind{Kind: "Secret"}, obj.GetName(), field.ErrorList{field.Invalid(field.NewPath("metadata", "annotations"), "raw-secret-value", "too large")})
			}
			if obj.GetUID() == "" {
				f.secretSeq++
				obj.SetUID(types.UID(fmt.Sprintf("secret-%d", f.secretSeq)))
			}
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if f.loseCreate {
				return context.DeadlineExceeded
			}
			return nil
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, isSecret := obj.(*corev1.Secret); isSecret && f.forbidDelete {
				return apierrors.NewForbidden(corev1.Resource("secrets"), obj.GetName(), errors.New("denied"))
			}
			if err := c.Delete(ctx, obj, opts...); err != nil {
				return err
			}
			if _, isSecret := obj.(*corev1.Secret); isSecret && f.loseDelete {
				f.loseDelete = false
				return context.DeadlineExceeded
			}
			return nil
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if f.failStatus {
				return context.DeadlineExceeded
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}).Build()
	return f
}

func (f *accessKeyFixture) stepResult(t *testing.T) (ctrl.Result, error) {
	t.Helper()
	r := GarageAccessKeyReconciler{
		Client:    f.Client,
		APIReader: f.Client,
		Garage:    &f.keys,
		Recorder:  f.recorder,
		Defaults:  AccessKeyDefaults{S3Endpoint: f.s3Endpoint, S3Region: f.s3Region},
		Now:       f.now,
	}
	return r.Reconcile(t.Context(), f.request)
}

func (f *accessKeyFixture) step(t *testing.T) error {
	t.Helper()
	_, err := f.stepResult(t)
	return err
}

func (f *accessKeyFixture) run(t *testing.T, n int) {
	t.Helper()
	for range n {
		if err := f.step(t); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *accessKeyFixture) key(t *testing.T) *v1alpha1.GarageAccessKey {
	t.Helper()
	var key v1alpha1.GarageAccessKey
	if err := f.Get(t.Context(), f.request.NamespacedName, &key); err != nil {
		t.Fatal(err)
	}
	return &key
}

func (f *accessKeyFixture) secret(t *testing.T) *corev1.Secret {
	t.Helper()
	var secret corev1.Secret
	if err := f.Get(t.Context(), f.secretName, &secret); err != nil {
		t.Fatal(err)
	}
	return &secret
}

func (f *accessKeyFixture) deleteCR(t *testing.T) {
	t.Helper()
	if err := f.Delete(t.Context(), f.key(t)); err != nil {
		t.Fatal(err)
	}
}

func (f *accessKeyFixture) updateKey(t *testing.T, fn func(*v1alpha1.GarageAccessKey)) {
	t.Helper()
	key := f.key(t)
	fn(key)
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
}

func (f *accessKeyFixture) updateSecret(t *testing.T, fn func(*corev1.Secret)) {
	t.Helper()
	secret := f.secret(t)
	fn(secret)
	if err := f.Update(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
}

func (f *accessKeyFixture) clearStatus(t *testing.T) {
	t.Helper()
	key := f.key(t)
	key.Status = v1alpha1.GarageAccessKeyStatus{}
	if err := f.Status().Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
}

func (f *accessKeyFixture) assertReadyCondition(t *testing.T, status metav1.ConditionStatus, reason string) metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(f.key(t).Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != status || cond.Reason != reason {
		t.Fatalf("condition = %+v, want %s/%s", cond, status, reason)
	}
	return *cond
}

func TestAccessKeyInterruptionRecovery(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 1)
	if len(f.key(t).Finalizers) != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
		t.Fatal("expected finalizer first")
	}
	f.loseCreate = true
	if f.step(t) == nil {
		t.Fatal("expected lost Secret response")
	}
	f.loseCreate = false
	secret := f.secret(t)
	id, password := string(secret.Data[keyIDField]), string(secret.Data[keySecretField])
	if secret.Immutable == nil || !*secret.Immutable || !strings.HasPrefix(id, "GK") || len(password) != 64 {
		t.Fatal("invalid credentials")
	}
	f.run(t, 1) // persists status.pendingImport before ImportKey
	if f.keys.imports != 0 || f.key(t).Status.PendingImport == nil {
		t.Fatalf("expected pendingImport persisted before ImportKey: imports=%d status=%+v", f.keys.imports, f.key(t).Status)
	}
	f.keys.importErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) || f.keys.secret != password || f.keys.id != id {
		t.Fatal("expected lost import response")
	}
	f.failStatus = true
	if f.step(t) == nil || f.key(t).Status.AccessKeyID != "" {
		t.Fatal("expected failed binding")
	}
	f.failStatus = false
	f.run(t, 1)
	key := f.key(t)
	if key.Status.AccessKeyID != id || !meta.IsStatusConditionTrue(key.Status.Conditions, readyConditionType) {
		t.Fatal("missing verified binding")
	}
	data, err := json.Marshal(key)
	if err != nil || strings.Contains(string(data), password) {
		t.Fatal("unsafe credential status")
	}
	f.run(t, 2)
	if f.keys.imports != 3 || f.key(t).ResourceVersion != key.ResourceVersion {
		t.Fatal("unexpected mutation after convergence")
	}
	f.deleteCR(t)
	f.keys.deleteErr = context.DeadlineExceeded
	if f.step(t) == nil {
		t.Fatal("expected lost delete response")
	}
	f.secret(t)
	f.keys.deleteErr = nil
	f.loseDelete = true
	if err := f.step(t); err == nil || f.loseDelete {
		t.Fatal("expected lost Secret delete response")
	}
	if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
		t.Fatal("expected Secret deleted before lost response")
	}
	f.run(t, 1)
	if f.keys.deletes != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) || !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("incomplete cleanup")
	}
}

func TestAccessKeyRecoversBinding(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 4)
	key := f.key(t)
	id := key.Status.AccessKeyID
	key.Status = v1alpha1.GarageAccessKeyStatus{}
	if err := f.Status().Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1) // re-records status.pendingImport before ImportKey
	f.keys.observeErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) || f.key(t).Status.AccessKeyID != "" {
		t.Fatal("failed verification claimed key")
	}
	f.keys.observeErr = nil
	f.run(t, 1)
	if id == "" || f.key(t).Status.AccessKeyID != id || f.keys.secret != string(f.secret(t).Data[keySecretField]) {
		t.Fatal("failed to recover original key")
	}
}

func TestAccessKeyReplacementSecret(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 4)
	secret := f.secret(t)
	if err := f.Delete(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
		t.Fatal("replaced lost credential")
	}
	secret.UID = "replacement"
	secret.ResourceVersion = ""
	if err := f.Create(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("rejected equivalent replacement")
	}
	f.deleteCR(t)
	f.run(t, 3)
	if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) || f.keys.deletes != 1 {
		t.Fatal("unexpected replacement cleanup")
	}
}

func TestAccessKeyDeleteDuringImport(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 3)
	f.keys.importErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost response")
	}
	f.deleteCR(t)
	f.run(t, 4)
	if f.keys.deletes != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("unbound key left behind")
	}
}

func TestAccessKeyReservedID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3)
		id := string(f.secret(t).Data[keyIDField])
		f.keys.importErr = garage.ErrKeyAlreadyExists
		f.run(t, 1)
		if string(f.secret(t).Data[keyIDField]) != id {
			t.Fatal("discarded credentials during an ambiguous import")
		}
		time.Sleep(time.Minute)
		f.run(t, 1)
		f.keys.importErr = nil
		f.run(t, 4)
		if f.keys.imports != 3 || f.keys.id == id || f.key(t).Status.AccessKeyID != f.keys.id {
			t.Fatal("reserved credential not replaced")
		}
	})
}

func TestAccessKeyReservedIDGracePeriodAfterObservationFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3)
		id := string(f.secret(t).Data[keyIDField])

		// First enter Ready=Unknown with ObservationFailed, then wait past the 1-minute window.
		f.keys.importErr = garage.ErrKeyAlreadyExists
		f.keys.observeErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected observation failure")
		}
		f.assertReadyCondition(t, metav1.ConditionUnknown, "ObservationFailed")
		time.Sleep(2 * time.Minute)

		// Transition from Unknown/ObservationFailed to Unknown/ImportUnconfirmed must start a fresh grace period.
		f.keys.observeErr = nil
		f.run(t, 1)
		f.assertReadyCondition(t, metav1.ConditionUnknown, "ImportUnconfirmed")

		// An immediate reconciliation must NOT discard the Secret.
		f.run(t, 1)
		if string(f.secret(t).Data[keyIDField]) != id {
			t.Fatal("prematurely discarded credential Secret after ObservationFailed")
		}

		time.Sleep(30 * time.Second)
		f.run(t, 1)
		if string(f.secret(t).Data[keyIDField]) != id {
			t.Fatal("discarded credential Secret before 1-minute ImportUnconfirmed grace period elapsed")
		}

		// After a full minute in ImportUnconfirmed, the Secret is replaced and converges.
		time.Sleep(30 * time.Second)
		f.run(t, 1)
		f.keys.importErr = nil
		f.run(t, 4)
		if f.keys.id == id || f.key(t).Status.AccessKeyID != f.keys.id {
			t.Fatal("reserved credential not replaced after grace period")
		}
	})
}

func TestShouldDiscardPendingImport(t *testing.T) {
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	baseTime := metav1.NewTime(base)
	laterTime := metav1.NewTime(base.Add(30 * time.Second))
	uid := types.UID("secret-1")
	digest := garage.SecretDigest("secret-value")
	if shouldDiscardPendingImport(nil, uid, base, base.Add(2*time.Minute)) {
		t.Fatal("discarded without PendingImport coordination fact")
	}
	if shouldDiscardPendingImport(&v1alpha1.GarageAccessKeyPendingImport{SecretUID: uid, AccessKeyID: "GK1", SecretDigest: digest}, uid, base, base.Add(2*time.Minute)) {
		t.Fatal("discarded without ObservedAt timestamp")
	}
	if shouldDiscardPendingImport(&v1alpha1.GarageAccessKeyPendingImport{SecretUID: "other-secret", AccessKeyID: "GK1", SecretDigest: digest, ObservedAt: &baseTime}, uid, base, base.Add(2*time.Minute)) {
		t.Fatal("discarded for mismatched SecretUID")
	}
	if shouldDiscardPendingImport(&v1alpha1.GarageAccessKeyPendingImport{SecretUID: uid, AccessKeyID: "GK1", SecretDigest: digest, ObservedAt: &laterTime}, uid, base, base.Add(time.Minute)) {
		t.Fatal("discarded before 1 minute since first unconfirmed observation")
	}
	if shouldDiscardPendingImport(&v1alpha1.GarageAccessKeyPendingImport{SecretUID: uid, AccessKeyID: "GK1", SecretDigest: digest, ObservedAt: &baseTime}, uid, base.Add(30*time.Second), base.Add(time.Minute)) {
		t.Fatal("discarded before 1 minute since Secret creation")
	}
	if !shouldDiscardPendingImport(&v1alpha1.GarageAccessKeyPendingImport{SecretUID: uid, AccessKeyID: "GK1", SecretDigest: digest, ObservedAt: &baseTime}, uid, base, base.Add(time.Minute)) {
		t.Fatal("did not discard after 1-minute grace period")
	}
}

func TestAccessKeyForeignSecret(t *testing.T) {
	f := newAccessKeyFixture(t)
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: f.secretName.Name, Namespace: f.secretName.Namespace, UID: "external"}}
	if err := f.Create(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	f.run(t, 3)
	f.deleteCR(t)
	f.run(t, 2)
	if f.keys.imports != 0 || f.keys.deletes != 0 || f.secret(t).ResourceVersion != foreign.ResourceVersion {
		t.Fatal("modified foreign credentials")
	}
}

func TestAccessKeyUnboundMismatch(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 3)
	f.keys.id = string(f.secret(t).Data[keyIDField])
	f.keys.secret = "other"
	f.run(t, 1)
	if f.key(t).Status.AccessKeyID != "" {
		t.Fatal("bound a mismatched credential")
	}
	f.deleteCR(t)
	f.run(t, 3)
	if f.keys.deletes != 0 || !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("unsafe cleanup")
	}
}

func TestAccessKeyObservationFailure(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.run(t, 4)
	f.keys.observeErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("missing lookup failure")
	}
	if !meta.IsStatusConditionPresentAndEqual(f.key(t).Status.Conditions, readyConditionType, metav1.ConditionUnknown) {
		t.Fatal("stale readiness")
	}
	f.keys.observeErr = nil
	f.run(t, 1)
	if f.keys.imports != 1 || !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("failed to recover")
	}
}

func TestAccessKeyConfigurationFieldsAndUpdates(t *testing.T) {
	f := newAccessKeyFixture(t)
	expires := metav1.NewTime(time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC))
	key := f.key(t)
	key.Spec.Name = "custom-backup"
	key.Spec.Permissions.CreateBucket = true
	key.Spec.ExpiresAt = &expires
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}

	// Converge across finalizer, secret, pendingImport, import+bind, UpdateKey (with lost response), and verification.
	f.run(t, 4)
	f.keys.updateErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost UpdateKey response")
	}
	f.keys.updateErr = nil
	f.run(t, 1)

	got := f.key(t)
	if !meta.IsStatusConditionTrue(got.Status.Conditions, readyConditionType) {
		t.Fatalf("expected Ready after UpdateKey recovery: %+v", got.Status)
	}
	if f.keys.name != "custom-backup" || !f.keys.permissions.CreateBucket || f.keys.expiration == nil || !f.keys.expiration.Equal(expires.Time) {
		t.Fatalf("unexpected Garage key state: name=%q createBucket=%v exp=%v", f.keys.name, f.keys.permissions.CreateBucket, f.keys.expiration)
	}
	updatesBefore := f.keys.updates
	rvBefore := got.ResourceVersion
	f.run(t, 2)
	if f.keys.updates != updatesBefore || f.key(t).ResourceVersion != rvBefore {
		t.Fatal("unexpected mutation in steady state")
	}

	// Update name back to default, revoke createBucket, and clear expiration via neverExpires.
	key = f.key(t)
	key.Spec.Name = ""
	key.Spec.Permissions.CreateBucket = false
	key.Spec.ExpiresAt = nil
	key.Spec.NeverExpires = true
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)
	if f.keys.name != "apps/backup" || f.keys.permissions.CreateBucket || f.keys.expiration != nil {
		t.Fatalf("unexpected Garage key state after update: name=%q createBucket=%v exp=%v", f.keys.name, f.keys.permissions.CreateBucket, f.keys.expiration)
	}
	if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("expected Ready after config update")
	}

	// Setting both expiresAt and neverExpires must report InvalidSpec without calling Garage.
	key = f.key(t)
	key.Spec.ExpiresAt = &expires
	key.Spec.NeverExpires = true
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	updatesBefore = f.keys.updates
	f.run(t, 1)
	if f.keys.updates != updatesBefore {
		t.Fatal("mutated Garage on mutually exclusive expiration spec")
	}
	cond := meta.FindStatusCondition(f.key(t).Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "InvalidSpec" {
		t.Fatalf("condition = %+v, want False/InvalidSpec", cond)
	}
}

func TestAccessKeySecretFormattingAndInterruptionRecovery(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.s3Endpoint = "http://garage-s3.garage.svc.cluster.local:3900"
	f.s3Region = "garage"

	key := f.key(t)
	key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
		Labels:      map[string]string{"app.kubernetes.io/part-of": "backups"},
		Annotations: map[string]string{"example.org/sync": "true"},
		Keys: &v1alpha1.GarageAccessKeySecretKeys{
			AccessKeyID:     "ACCESS_KEY",
			SecretAccessKey: "SECRET_KEY",
			Endpoint:        "AWS_ENDPOINT_URL_S3",
			Region:          "AWS_DEFAULT_REGION",
		},
		CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{
			Key:     "cloud",
			Profile: "velero",
		},
	}
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}

	// Finalizer first, then lost Secret create response, then lost ImportKey response, then converge.
	f.run(t, 1)
	f.loseCreate = true
	if f.step(t) == nil {
		t.Fatal("expected lost Secret response")
	}
	f.loseCreate = false
	secret := f.secret(t)
	id := string(secret.Data["ACCESS_KEY"])
	password := string(secret.Data["SECRET_KEY"])
	if secret.Immutable == nil || !*secret.Immutable {
		t.Fatal("expected immutable Secret")
	}
	if secret.Type != corev1.SecretTypeOpaque {
		t.Fatalf("Secret.Type = %q", secret.Type)
	}
	if secret.Labels["app.kubernetes.io/part-of"] != "backups" {
		t.Fatalf("Secret.Labels = %v", secret.Labels)
	}
	if secret.Annotations[keyOwner] != string(key.UID) || secret.Annotations["example.org/sync"] != "true" {
		t.Fatalf("Secret.Annotations = %v", secret.Annotations)
	}
	if _, exists := secret.Data[keyIDField]; exists {
		t.Fatal("unexpected default access key ID field")
	}
	if _, exists := secret.Data[keySecretField]; exists {
		t.Fatal("unexpected default secret access key field")
	}
	if string(secret.Data["AWS_ENDPOINT_URL_S3"]) != f.s3Endpoint ||
		string(secret.Data["AWS_DEFAULT_REGION"]) != f.s3Region {
		t.Fatalf("unexpected formatted Secret data: %v", secret.Data)
	}
	wantCreds := "[velero]\naws_access_key_id=" + id + "\naws_secret_access_key=" + password + "\n"
	if string(secret.Data["cloud"]) != wantCreds {
		t.Fatalf("credentials file = %q, want %q", string(secret.Data["cloud"]), wantCreds)
	}

	f.run(t, 1) // persists status.pendingImport before ImportKey
	f.keys.importErr = context.DeadlineExceeded
	if !errors.Is(f.step(t), context.DeadlineExceeded) {
		t.Fatal("expected lost ImportKey response")
	}
	f.keys.importErr = nil
	f.run(t, 1)
	got := f.key(t)
	if got.Status.AccessKeyID != id || !meta.IsStatusConditionTrue(got.Status.Conditions, readyConditionType) {
		t.Fatalf("unexpected status after recovery: %+v", got.Status)
	}

	// Removing controller defaults after creation must not break existing keys or deletion.
	f.s3Endpoint = ""
	f.s3Region = ""
	rvBefore := got.ResourceVersion
	f.run(t, 2)
	if f.key(t).ResourceVersion != rvBefore || !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("existing formatted key did not stay Ready")
	}

	f.deleteCR(t)
	f.run(t, 3)
	if f.keys.deletes != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) ||
		!apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("incomplete cleanup for custom-formatted Secret")
	}
}

func TestAccessKeyIncompleteReplacementSecret(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.s3Endpoint = "http://garage-s3.garage.svc.cluster.local:3900"
	f.s3Region = "garage"

	key := f.key(t)
	key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
		Labels:          map[string]string{"app.kubernetes.io/part-of": "backups"},
		IncludeEndpoint: ptr.To(true),
		IncludeRegion:   ptr.To(true),
		CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{},
	}
	if err := f.Update(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	f.run(t, 4)

	original := f.secret(t)
	id := string(original.Data[keyIDField])
	password := string(original.Data[keySecretField])
	if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("expected Ready")
	}

	// Changing controller defaults later must keep the existing Secret Ready.
	f.s3Endpoint = "https://changed.example.test"
	f.s3Region = "other"
	f.run(t, 1)
	if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatal("controller default change broke existing Secret")
	}

	// Replace the Secret with an immutable copy preserving credentials and ownership but omitting requested output.
	if err := f.Delete(t.Context(), original); err != nil {
		t.Fatal(err)
	}
	incomplete := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        original.Name,
			Namespace:   original.Namespace,
			UID:         "replacement-incomplete",
			Annotations: map[string]string{keyOwner: string(key.UID)},
		},
		Immutable: ptr.To(true),
		Type:      corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			keyIDField:     []byte(id),
			keySecretField: []byte(password),
		},
	}
	if err := f.Create(t.Context(), incomplete); err != nil {
		t.Fatal(err)
	}
	f.run(t, 2)

	cond := meta.FindStatusCondition(f.key(t).Status.Conditions, readyConditionType)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "SecretMismatch" {
		t.Fatalf("condition = %+v, want False/SecretMismatch", cond)
	}
	if strings.Contains(cond.Message, password) {
		t.Fatal("condition message leaked secret access key")
	}
	if f.keys.imports != 1 || f.key(t).Status.AccessKeyID != id {
		t.Fatal("regenerated or lost bound key on incomplete replacement")
	}

	// Restoring a complete replacement Secret returns to Ready without re-importing.
	if err := f.Delete(t.Context(), incomplete); err != nil {
		t.Fatal(err)
	}
	restored := original.DeepCopy()
	restored.UID = "replacement-complete"
	restored.ResourceVersion = ""
	if err := f.Create(t.Context(), restored); err != nil {
		t.Fatal(err)
	}
	f.run(t, 1)
	if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
		t.Fatalf("expected Ready after restoring complete Secret: %+v", f.key(t).Status)
	}

	// Even if replaced with an incomplete Secret again, deletion still cleans up Garage and the owned Secret.
	if err := f.Delete(t.Context(), restored); err != nil {
		t.Fatal(err)
	}
	incomplete.UID = "replacement-incomplete-2"
	incomplete.ResourceVersion = ""
	if err := f.Create(t.Context(), incomplete); err != nil {
		t.Fatal(err)
	}
	f.deleteCR(t)
	f.run(t, 3)
	if f.keys.deletes != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) ||
		!apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("deletion failed for owned incomplete Secret")
	}
}

func TestAccessKeyInvalidSecretCreationReportsInvalidSpec(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.rejectCreateInvalid = true
	f.run(t, 2)

	cond := f.assertReadyCondition(t, metav1.ConditionFalse, "InvalidSpec")
	if strings.Contains(cond.Message, "raw-secret-value") {
		t.Fatalf("condition message leaked Kubernetes validation detail: %q", cond.Message)
	}
	if f.keys.imports != 0 {
		t.Fatal("imported Garage key after rejected Secret creation")
	}
}

func TestAccessKeyMetadataDriftStillAppliesGarageRevocations(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.updateKey(t, func(key *v1alpha1.GarageAccessKey) {
		key.Spec.Permissions.CreateBucket = true
		key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
			Labels: map[string]string{"app.kubernetes.io/part-of": "backups"},
		}
	})
	f.run(t, 6)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
	if !f.keys.permissions.CreateBucket {
		t.Fatal("expected createBucket enabled")
	}

	// Simulate metadata drift on the immutable Secret (Kubernetes allows label updates on immutable Secrets).
	f.updateSecret(t, func(secret *corev1.Secret) { delete(secret.Labels, "app.kubernetes.io/part-of") })

	// Revoke createBucket and set expiration while the Secret has drifted metadata.
	expires := metav1.NewTime(time.Date(2031, 6, 1, 0, 0, 0, 0, time.UTC))
	f.updateKey(t, func(key *v1alpha1.GarageAccessKey) {
		key.Spec.Permissions.CreateBucket = false
		key.Spec.ExpiresAt = &expires
	})
	f.run(t, 5)

	if f.keys.permissions.CreateBucket {
		t.Fatal("createBucket permission was not revoked during Secret metadata drift")
	}
	if f.keys.expiration == nil || !f.keys.expiration.Equal(expires.Time) {
		t.Fatalf("expiration = %v, want %v", f.keys.expiration, expires.Time)
	}
	f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")

	// Restoring the missing label returns the key to Ready.
	f.updateSecret(t, func(secret *corev1.Secret) { secret.Labels = map[string]string{"app.kubernetes.io/part-of": "backups"} })
	f.run(t, 1)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
}

func TestAccessKeyRecoveryWithSecretMetadataDrift(t *testing.T) {
	withLabelTemplate := func(t *testing.T, f *accessKeyFixture, createBucket bool) {
		t.Helper()
		f.updateKey(t, func(key *v1alpha1.GarageAccessKey) {
			key.Spec.Permissions.CreateBucket = createBucket
			key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
				Labels: map[string]string{"app.kubernetes.io/part-of": "backups"},
			}
		})
	}
	driftLabel := func(t *testing.T, f *accessKeyFixture) {
		t.Helper()
		f.updateSecret(t, func(secret *corev1.Secret) { delete(secret.Labels, "app.kubernetes.io/part-of") })
	}
	setupBoundKey := func(t *testing.T) (*accessKeyFixture, string) {
		t.Helper()
		f := newAccessKeyFixture(t)
		withLabelTemplate(t, f, true)
		f.run(t, 6)
		return f, f.key(t).Status.AccessKeyID
	}

	t.Run("lost status with revocation recovers binding and revokes", func(t *testing.T) {
		f, id := setupBoundKey(t)
		driftLabel(t, f)
		f.clearStatus(t)
		f.updateKey(t, func(key *v1alpha1.GarageAccessKey) { key.Spec.Permissions.CreateBucket = false })

		importsBefore := f.keys.imports
		f.run(t, 4)
		if f.key(t).Status.AccessKeyID != id || f.keys.permissions.CreateBucket || f.keys.imports != importsBefore {
			t.Fatalf("status=%+v createBucket=%v imports=%d/%d", f.key(t).Status, f.keys.permissions.CreateBucket, f.keys.imports, importsBefore)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
	})

	t.Run("lost status without config change recovers binding and preserves SecretMismatch", func(t *testing.T) {
		f, id := setupBoundKey(t)
		driftLabel(t, f)
		f.clearStatus(t)

		importsBefore := f.keys.imports
		f.run(t, 2)
		if f.key(t).Status.AccessKeyID != id || f.keys.imports != importsBefore {
			t.Fatalf("status=%+v imports=%d/%d", f.key(t).Status, f.keys.imports, importsBefore)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
	})

	t.Run("lost import response recovers after drift", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		withLabelTemplate(t, f, false)
		f.run(t, 3)
		id := string(f.secret(t).Data[keyIDField])
		f.keys.importErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected lost ImportKey response")
		}
		f.keys.importErr = nil
		driftLabel(t, f)

		f.run(t, 2)
		if f.key(t).Status.AccessKeyID != id {
			t.Fatalf("status.AccessKeyID = %q, want %q", f.key(t).Status.AccessKeyID, id)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
	})

	t.Run("failed binding persistence recovers once status writes succeed", func(t *testing.T) {
		f, id := setupBoundKey(t)
		driftLabel(t, f)
		f.clearStatus(t)

		f.failStatus = true
		if f.step(t) == nil || f.key(t).Status.AccessKeyID != "" {
			t.Fatal("expected failed binding persistence")
		}
		f.failStatus = false
		f.run(t, 1)
		if f.key(t).Status.AccessKeyID != id {
			t.Fatalf("status.AccessKeyID = %q, want %q", f.key(t).Status.AccessKeyID, id)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
	})

	t.Run("absent Garage key remains untouched on drift", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		withLabelTemplate(t, f, false)
		f.run(t, 2)
		driftLabel(t, f)

		f.run(t, 2)
		if f.keys.imports != 0 || f.keys.updates != 0 || f.key(t).Status.AccessKeyID != "" {
			t.Fatalf("imports=%d updates=%d status=%+v", f.keys.imports, f.keys.updates, f.key(t).Status)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
	})

	t.Run("foreign Garage key remains untouched on drift", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		withLabelTemplate(t, f, false)
		f.run(t, 2)
		f.keys.id = string(f.secret(t).Data[keyIDField])
		f.keys.secret = "foreign-secret"
		driftLabel(t, f)

		f.run(t, 2)
		if f.keys.imports != 0 || f.keys.updates != 0 || f.key(t).Status.AccessKeyID != "" {
			t.Fatalf("imports=%d updates=%d status=%+v", f.keys.imports, f.keys.updates, f.key(t).Status)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "OwnershipConflict")
	})

	t.Run("observation failure propagates during drift recovery", func(t *testing.T) {
		f, _ := setupBoundKey(t)
		driftLabel(t, f)
		f.clearStatus(t)

		f.keys.observeErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected observation error to propagate")
		}
		f.assertReadyCondition(t, metav1.ConditionUnknown, "ObservationFailed")
	})
}

func TestAccessKeyEmptyValuedMetadataDriftDetected(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.updateKey(t, func(key *v1alpha1.GarageAccessKey) {
		key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
			Labels:      map[string]string{"backups.example.org/enabled": ""},
			Annotations: map[string]string{"backups.example.org/marker": ""},
		}
	})
	f.run(t, 4)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")

	f.updateSecret(t, func(secret *corev1.Secret) { delete(secret.Labels, "backups.example.org/enabled") })
	f.run(t, 1)
	f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")

	f.updateSecret(t, func(secret *corev1.Secret) {
		secret.Labels = map[string]string{"backups.example.org/enabled": ""}
		delete(secret.Annotations, "backups.example.org/marker")
	})
	f.run(t, 1)
	f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")

	f.updateSecret(t, func(secret *corev1.Secret) { secret.Annotations["backups.example.org/marker"] = "" })
	f.run(t, 1)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
}

func TestAccessKeyRenderSatisfiesVerifyInvariant(t *testing.T) {
	id := "GK0123456789abcdef01234567"
	password := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	cases := []struct {
		name       string
		s3Endpoint string
		s3Region   string
		tmpl       *v1alpha1.GarageAccessKeySecretTemplate
	}{
		{
			name: "nil template without defaults",
		},
		{
			name:       "nil template with defaults",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
		},
		{
			name:       "disabled region name reused for accessKeyID",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeRegion: ptr.To(false),
				Keys:          &v1alpha1.GarageAccessKeySecretKeys{AccessKeyID: keyRegionField},
			},
		},
		{
			name:       "disabled endpoint name reused for secretAccessKey",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeEndpoint: ptr.To(false),
				Keys:            &v1alpha1.GarageAccessKeySecretKeys{SecretAccessKey: keyEndpointField},
			},
		},
		{
			name:       "disabled endpoint name reused for credentialsFile",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeEndpoint: ptr.To(false),
				CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{Key: keyEndpointField},
			},
		},
		{
			name:       "disabled region name reused for endpoint key",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeRegion: ptr.To(false),
				Keys:          &v1alpha1.GarageAccessKeySecretKeys{Endpoint: keyRegionField},
			},
		},
		{
			name:       "disabled endpoint name reused for region key",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeEndpoint: ptr.To(false),
				Keys:            &v1alpha1.GarageAccessKeySecretKeys{Region: keyEndpointField},
			},
		},
		{
			name:       "empty-valued labels and annotations with credentials file",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Labels:          map[string]string{"empty-label": ""},
				Annotations:     map[string]string{"empty-annotation": ""},
				IncludeEndpoint: ptr.To(true),
				IncludeRegion:   ptr.To(true),
				CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{Key: "cloud", Profile: "velero"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			key := &v1alpha1.GarageAccessKey{
				ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: "apps", UID: "cr-1", Generation: 1},
				Spec: v1alpha1.GarageAccessKeySpec{
					SecretName:     "s3",
					SecretTemplate: tc.tmpl,
				},
			}
			spec, err := resolveSecretTemplate(key)
			if err != nil {
				t.Fatalf("resolveSecretTemplate() error = %v", err)
			}
			format, err := prepareSecretFormat(spec, AccessKeyDefaults{S3Endpoint: tc.s3Endpoint, S3Region: tc.s3Region})
			if err != nil {
				t.Fatalf("prepareSecretFormat() error = %v", err)
			}
			secret := renderSecret(key, format, id, password)
			secret.UID = "secret-1"
			if !ownsCredentials(key, secret) {
				t.Fatal("rendered Secret failed ownsCredentials")
			}
			if err := verifySecretOutput(spec, secret, id, password); err != nil {
				t.Fatalf("rendered Secret failed verifySecretOutput: %v", err)
			}

			// Also verify full controller convergence for each template.
			f := newAccessKeyFixture(t)
			f.s3Endpoint = tc.s3Endpoint
			f.s3Region = tc.s3Region
			f.updateKey(t, func(cr *v1alpha1.GarageAccessKey) { cr.Spec.SecretTemplate = tc.tmpl })
			f.run(t, 4)
			f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			if f.keys.imports != 1 {
				t.Fatalf("imports = %d, want 1", f.keys.imports)
			}
		})
	}
}

func TestPrepareSecretFormatTrimsS3EndpointTrailingSlashes(t *testing.T) {
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: "apps", UID: "cr-1", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "s3"},
	}
	spec, err := resolveSecretTemplate(key)
	if err != nil {
		t.Fatalf("resolveSecretTemplate() error = %v", err)
	}
	format, err := prepareSecretFormat(spec, AccessKeyDefaults{S3Endpoint: "https://s3.example.test/prefix///"})
	if err != nil {
		t.Fatalf("prepareSecretFormat() error = %v", err)
	}
	if format.endpoint != "https://s3.example.test/prefix" {
		t.Fatalf("format.endpoint = %q, want %q", format.endpoint, "https://s3.example.test/prefix")
	}
}

func TestAccessKeyControllerS3DefaultsAndOptOut(t *testing.T) {
	t.Run("includes controller defaults automatically", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.s3Endpoint = "http://garage-s3.garage.svc.cluster.local:3900"
		f.s3Region = "garage"
		f.run(t, 4)

		secret := f.secret(t)
		if string(secret.Data[keyEndpointField]) != f.s3Endpoint || string(secret.Data[keyRegionField]) != f.s3Region {
			t.Fatalf("unexpected default endpoint/region data: %v", secret.Data)
		}
		if !meta.IsStatusConditionTrue(f.key(t).Status.Conditions, readyConditionType) {
			t.Fatal("expected Ready")
		}
	})

	t.Run("opts out of controller defaults", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.s3Endpoint = "http://garage-s3.garage.svc.cluster.local:3900"
		f.s3Region = "garage"
		key := f.key(t)
		key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
			IncludeEndpoint: ptr.To(false),
			IncludeRegion:   ptr.To(false),
			CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{},
		}
		if err := f.Update(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		f.run(t, 3)

		secret := f.secret(t)
		if _, exists := secret.Data[keyEndpointField]; exists {
			t.Fatal("unexpected S3_ENDPOINT when opted out")
		}
		if _, exists := secret.Data[keyRegionField]; exists {
			t.Fatal("unexpected AWS_REGION when opted out")
		}
		wantCreds := "[default]\naws_access_key_id=" + string(secret.Data[keyIDField]) + "\naws_secret_access_key=" + string(secret.Data[keySecretField]) + "\n"
		if string(secret.Data[keyCredentialsFileField]) != wantCreds {
			t.Fatalf("credentials file = %q, want %q", string(secret.Data[keyCredentialsFileField]), wantCreds)
		}
	})

	t.Run("deletes unbound custom-keyed Secret cleanly", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		key := f.key(t)
		key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
			Keys: &v1alpha1.GarageAccessKeySecretKeys{
				AccessKeyID:     "CUSTOM_ID",
				SecretAccessKey: "CUSTOM_SECRET",
			},
		}
		if err := f.Update(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		f.run(t, 3)
		f.keys.importErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected lost ImportKey response")
		}
		f.deleteCR(t)
		f.run(t, 4)
		if f.keys.deletes != 1 || !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("unbound custom-keyed Garage key left behind")
		}
	})
}

func TestAccessKeySecretTemplateValidation(t *testing.T) {
	cases := []struct {
		name       string
		s3Endpoint string
		s3Region   string
		tmpl       *v1alpha1.GarageAccessKeySecretTemplate
		forbidden  []string
	}{
		{
			name: "reserved owner annotation",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Annotations: map[string]string{keyOwner: "spoofed"},
			},
		},
		{
			name: "invalid label value",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Labels: map[string]string{"app": "bad value"},
			},
		},
		{
			name: "invalid annotation key",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Annotations: map[string]string{"bad key": "val"},
			},
		},
		{
			name: "dot data key",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Keys: &v1alpha1.GarageAccessKeySecretKeys{AccessKeyID: ".."},
			},
		},
		{
			name: "duplicate credential keys",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Keys: &v1alpha1.GarageAccessKeySecretKeys{
					AccessKeyID:     "SAME_KEY",
					SecretAccessKey: "SAME_KEY",
				},
			},
		},
		{
			name: "credentials file collides with access key",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{Key: keyIDField},
			},
		},
		{
			name: "invalid credentials profile",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{Profile: "bad]profile"},
			},
		},
		{
			name: "endpoint requested without controller default",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeEndpoint: ptr.To(true),
			},
		},
		{
			name: "endpoint key requested without controller default",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Keys: &v1alpha1.GarageAccessKeySecretKeys{Endpoint: "AWS_ENDPOINT_URL_S3"},
			},
		},
		{
			name: "region requested without controller default",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeRegion: ptr.To(true),
			},
		},
		{
			name: "contradictory includeEndpoint false with endpoint key",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeEndpoint: ptr.To(false),
				Keys:            &v1alpha1.GarageAccessKeySecretKeys{Endpoint: "S3_ENDPOINT"},
			},
		},
		{
			name: "contradictory includeRegion false with region key",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				IncludeRegion: ptr.To(false),
				Keys:          &v1alpha1.GarageAccessKeySecretKeys{Region: "S3_REGION"},
			},
		},
		{
			name:       "duplicate endpoint and region keys",
			s3Endpoint: "http://garage-s3.garage.svc.cluster.local:3900",
			s3Region:   "garage",
			tmpl: &v1alpha1.GarageAccessKeySecretTemplate{
				Keys: &v1alpha1.GarageAccessKeySecretKeys{
					Endpoint: "SAME_KEY",
					Region:   "SAME_KEY",
				},
			},
		},
		{
			name:       "invalid controller endpoint redacts credentials and query",
			s3Endpoint: "https://secret-user:secret-pass@s3.example.test?token=secret-query",
			forbidden:  []string{"secret-user", "secret-pass", "secret-query"},
		},
		{
			name:       "hostless controller endpoint",
			s3Endpoint: "http://:3900",
		},
		{
			name:       "out-of-range controller endpoint port",
			s3Endpoint: "https://s3.example.test:99999",
		},
		{
			name:      "invalid controller region",
			s3Region:  "bad region",
			forbidden: []string{"bad region"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAccessKeyFixture(t)
			f.s3Endpoint = tc.s3Endpoint
			f.s3Region = tc.s3Region
			f.updateKey(t, func(key *v1alpha1.GarageAccessKey) { key.Spec.SecretTemplate = tc.tmpl })
			f.run(t, 2)

			cond := f.assertReadyCondition(t, metav1.ConditionFalse, "InvalidSpec")
			for _, leaked := range tc.forbidden {
				if strings.Contains(cond.Message, leaked) {
					t.Fatalf("condition message %q leaked %q", cond.Message, leaked)
				}
			}
			if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
				t.Fatal("created Secret for invalid secretTemplate")
			}
			if f.keys.imports != 0 {
				t.Fatal("imported Garage key for invalid secretTemplate")
			}

			// Deleting an invalid CR must still release its finalizer cleanly.
			f.deleteCR(t)
			f.run(t, 1)
			if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
				t.Fatal("failed to delete invalid CR")
			}
		})
	}
}

func TestDecideAccessKeyEntry(t *testing.T) {
	t.Parallel()

	now := metav1.Now()
	id := "GK0123456789abcdef01234567"
	password := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	baseKey := func() *v1alpha1.GarageAccessKey {
		return &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "app",
				Namespace:  "apps",
				UID:        "key-uid",
				Finalizers: []string{keyFinalizer},
			},
			Spec: v1alpha1.GarageAccessKeySpec{SecretName: "app-creds"},
		}
	}
	ownedSecret := func() *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "app-creds",
				Namespace:   "apps",
				UID:         "secret-uid",
				Annotations: map[string]string{keyOwner: "key-uid"},
			},
			Immutable: ptr.To(true),
			Type:      corev1.SecretTypeOpaque,
			Data: map[string][]byte{
				keyIDField:     []byte(id),
				keySecretField: []byte(password),
			},
		}
	}

	for _, tc := range []struct {
		name            string
		key             func() *v1alpha1.GarageAccessKey
		secret          func() *corev1.Secret
		missing         bool
		secretForbidden bool
		wantAction      accessKeyEntryAction
		wantReason      string
		wantIssueReason string
	}{
		{
			name: "mutually exclusive expiration reports InvalidSpec",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Spec.ExpiresAt = &now
				k.Spec.NeverExpires = true
				return k
			},
			missing:    true,
			wantAction: accessKeyEntryReport,
			wantReason: "InvalidSpec",
		},
		{
			name:       "missing secret while unbound creates Secret",
			key:        baseKey,
			missing:    true,
			wantAction: accessKeyEntryCreateSecret,
		},
		{
			name: "missing secret while bound reconciles bound with SecretUnavailable",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Status.AccessKeyID = id
				return k
			},
			missing:         true,
			wantAction:      accessKeyEntryReconcileBound,
			wantIssueReason: "SecretUnavailable",
		},
		{
			name:            "forbidden secret while unbound reports SecretForbidden",
			key:             baseKey,
			secretForbidden: true,
			wantAction:      accessKeyEntryReport,
			wantReason:      "SecretForbidden",
			wantIssueReason: "SecretForbidden",
		},
		{
			name: "forbidden secret while bound reconciles bound with SecretForbidden",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Status.AccessKeyID = id
				return k
			},
			secretForbidden: true,
			wantAction:      accessKeyEntryReconcileBound,
			wantIssueReason: "SecretForbidden",
		},
		{
			name: "foreign secret reports SecretUnavailable",
			key:  baseKey,
			secret: func() *corev1.Secret {
				s := ownedSecret()
				s.Annotations[keyOwner] = "other-uid"
				return s
			},
			wantAction: accessKeyEntryReport,
			wantReason: "SecretUnavailable",
		},
		{
			name: "terminating secret reports SecretUnavailable",
			key:  baseKey,
			secret: func() *corev1.Secret {
				s := ownedSecret()
				s.DeletionTimestamp = &now
				return s
			},
			wantAction: accessKeyEntryReport,
			wantReason: "SecretUnavailable",
		},
		{
			name: "bound key with owned secret reconciles bound",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Status.AccessKeyID = id
				return k
			},
			secret:     ownedSecret,
			wantAction: accessKeyEntryReconcileBound,
		},
		{
			name: "unbound key with secret metadata drift recovers unbound",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{
					Labels: map[string]string{"app": "wanted"},
				}
				return k
			},
			secret:     ownedSecret,
			wantAction: accessKeyEntryRecoverUnbound,
		},
		{
			name:       "unbound key with valid secret records pendingImport before import",
			key:        baseKey,
			secret:     ownedSecret,
			wantAction: accessKeyEntryRecordPendingImport,
		},
		{
			name: "unbound key with matching pendingImport imports or recovers",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Status.PendingImport = &v1alpha1.GarageAccessKeyPendingImport{
					SecretUID:    "secret-uid",
					AccessKeyID:  id,
					SecretDigest: garage.SecretDigest(password),
				}
				return k
			},
			secret:     ownedSecret,
			wantAction: accessKeyEntryImportOrRecover,
		},
		{
			name: "unbound key with pendingImport and missing secret resolves pendingImport",
			key: func() *v1alpha1.GarageAccessKey {
				k := baseKey()
				k.Status.PendingImport = &v1alpha1.GarageAccessKeyPendingImport{
					SecretUID:    "secret-uid",
					AccessKeyID:  id,
					SecretDigest: garage.SecretDigest(password),
				}
				return k
			},
			missing:    true,
			wantAction: accessKeyEntryResolvePendingImport,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var secret *corev1.Secret
			if tc.secret != nil {
				secret = tc.secret()
			} else {
				secret = &corev1.Secret{}
			}
			got := decideAccessKeyEntry(tc.key(), secret, tc.missing, tc.secretForbidden, AccessKeyDefaults{})
			if got.action != tc.wantAction {
				t.Fatalf("action = %v, want %v", got.action, tc.wantAction)
			}
			if tc.wantReason != "" && got.reason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", got.reason, tc.wantReason)
			}
			if tc.wantIssueReason != "" && (got.secretIssue == nil || got.secretIssue.reason != tc.wantIssueReason) {
				t.Fatalf("secretIssue = %#v, want reason %q", got.secretIssue, tc.wantIssueReason)
			}
		})
	}
}

func TestDecideKeyOutcomes(t *testing.T) {
	t.Parallel()

	id := "GK0123456789abcdef01234567"
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	matchingKey := garage.AccessKey{ID: id, Name: "apps/app"}
	driftedKey := garage.AccessKey{ID: id, Name: "apps/old"}
	secretErr := errors.New("label drift")
	transientErr := errors.New("network timeout")

	makeKey := func(boundID string, cond *metav1.Condition) *v1alpha1.GarageAccessKey {
		k := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "apps"},
			Status:     v1alpha1.GarageAccessKeyStatus{AccessKeyID: boundID},
		}
		if cond != nil {
			k.Status.Conditions = []metav1.Condition{*cond}
		}
		return k
	}

	for _, tc := range []struct {
		name       string
		decide     func() accessKeyOutcome
		wantKind   accessKeyOutcomeKind
		wantReason string
	}{
		{
			name: "bound absent reports KeyMissing",
			decide: func() accessKeyOutcome {
				return decideBoundKey(makeKey(id, nil), id, keyLookupObservation{err: garage.ErrNoSuchAccessKey}, nil, nil, now)
			},
			wantKind:   accessKeyOutcomeReport,
			wantReason: "KeyMissing",
		},
		{
			name: "bound lookup failure reports observation error",
			decide: func() accessKeyOutcome {
				return decideBoundKey(makeKey(id, nil), id, keyLookupObservation{err: transientErr}, nil, nil, now)
			},
			wantKind: accessKeyOutcomeObservationFailed,
		},
		{
			name: "bound matching key verifies",
			decide: func() accessKeyOutcome {
				return decideBoundKey(makeKey(id, nil), id, keyLookupObservation{key: matchingKey, matches: true}, nil, nil, now)
			},
			wantKind:   accessKeyOutcomeSaveStatus,
			wantReason: "KeyVerified",
		},
		{
			name: "bound drifted key updates in Garage",
			decide: func() accessKeyOutcome {
				return decideBoundKey(makeKey(id, nil), id, keyLookupObservation{key: driftedKey, matches: true}, nil, nil, now)
			},
			wantKind: accessKeyOutcomeUpdateKey,
		},
		{
			name: "unbound recovery absent reports SecretMismatch",
			decide: func() accessKeyOutcome {
				return decideUnboundRecovery(makeKey("", nil), id, keyLookupObservation{err: garage.ErrNoSuchAccessKey}, secretErr, now)
			},
			wantKind:   accessKeyOutcomeReport,
			wantReason: "SecretMismatch",
		},
		{
			name: "unbound recovery secret mismatch reports OwnershipConflict",
			decide: func() accessKeyOutcome {
				return decideUnboundRecovery(makeKey("", nil), id, keyLookupObservation{key: matchingKey, matches: false}, secretErr, now)
			},
			wantKind:   accessKeyOutcomeReport,
			wantReason: "OwnershipConflict",
		},
		{
			name: "unbound recovery matching drifted key binds before update",
			decide: func() accessKeyOutcome {
				return decideUnboundRecovery(makeKey("", nil), id, keyLookupObservation{key: driftedKey, matches: true}, secretErr, now)
			},
			wantKind: accessKeyOutcomeBindBeforeUpdate,
		},
		{
			name: "unbound recovery matching clean key binds and reports SecretMismatch",
			decide: func() accessKeyOutcome {
				return decideUnboundRecovery(makeKey("", nil), id, keyLookupObservation{key: matchingKey, matches: true}, secretErr, now)
			},
			wantKind:   accessKeyOutcomeSaveStatus,
			wantReason: "SecretMismatch",
		},
		{
			name: "import collision tombstone within grace period records ImportUnconfirmed",
			decide: func() accessKeyOutcome {
				return decideImportCollision(makeKey("", nil), id, garage.SecretDigest("secret"), "secret-1", keyLookupObservation{err: garage.ErrNoSuchAccessKey}, now.Add(-10*time.Second), now)
			},
			wantKind:   accessKeyOutcomeRecordUnconfirmed,
			wantReason: "ImportUnconfirmed",
		},
		{
			name: "import collision tombstone past grace period deletes Secret independent of Ready condition",
			decide: func() accessKeyOutcome {
				key := makeKey("", &metav1.Condition{
					Type:   readyConditionType,
					Status: metav1.ConditionFalse,
					Reason: "SecretForbidden",
				})
				observedAt := metav1.NewTime(now.Add(-2 * time.Minute))
				key.Status.PendingImport = &v1alpha1.GarageAccessKeyPendingImport{
					SecretUID:    "secret-1",
					AccessKeyID:  id,
					SecretDigest: garage.SecretDigest("secret"),
					ObservedAt:   &observedAt,
				}
				return decideImportCollision(key, id, garage.SecretDigest("secret"), "secret-1", keyLookupObservation{err: garage.ErrNoSuchAccessKey}, now.Add(-2*time.Minute), now)
			},
			wantKind: accessKeyOutcomeDeleteSecret,
		},
		{
			name: "import collision tombstone ignores stale PendingImport for another SecretUID",
			decide: func() accessKeyOutcome {
				key := makeKey("", nil)
				observedAt := metav1.NewTime(now.Add(-2 * time.Minute))
				key.Status.PendingImport = &v1alpha1.GarageAccessKeyPendingImport{
					SecretUID:    "old-secret",
					AccessKeyID:  id,
					SecretDigest: garage.SecretDigest("secret"),
					ObservedAt:   &observedAt,
				}
				return decideImportCollision(key, id, garage.SecretDigest("secret"), "new-secret", keyLookupObservation{err: garage.ErrNoSuchAccessKey}, now.Add(-2*time.Minute), now)
			},
			wantKind:   accessKeyOutcomeRecordUnconfirmed,
			wantReason: "ImportUnconfirmed",
		},
		{
			name: "import collision with foreign secret reports OwnershipConflict",
			decide: func() accessKeyOutcome {
				return decideImportCollision(makeKey("", nil), id, garage.SecretDigest("secret"), "secret-1", keyLookupObservation{key: matchingKey, matches: false}, now, now)
			},
			wantKind:   accessKeyOutcomeReport,
			wantReason: "OwnershipConflict",
		},
		{
			name: "import collision with matching secret verifies",
			decide: func() accessKeyOutcome {
				return decideImportCollision(makeKey("", nil), id, garage.SecretDigest("secret"), "secret-1", keyLookupObservation{key: matchingKey, matches: true}, now, now)
			},
			wantKind:   accessKeyOutcomeSaveStatus,
			wantReason: "KeyVerified",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.decide()
			if got.kind != tc.wantKind {
				t.Fatalf("kind = %v, want %v", got.kind, tc.wantKind)
			}
			if tc.wantReason != "" && got.reason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", got.reason, tc.wantReason)
			}
		})
	}
}

func TestDecideAccessKeyDeletion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		obs  accessKeyDeletionObservation
		want accessKeyDeletionAction
	}{
		{name: "bound key found deletes Garage key even without Secret", obs: accessKeyDeletionObservation{bound: true, lookupFound: true}, want: accessKeyDeletionDeleteGarageKey},
		{name: "bound key found deletes Garage key even when Secret read is forbidden", obs: accessKeyDeletionObservation{bound: true, secretForbidden: true, lookupFound: true}, want: accessKeyDeletionDeleteGarageKey},
		{name: "bound key absent with forbidden Secret read waits for Secret verification", obs: accessKeyDeletionObservation{bound: true, secretForbidden: true, lookupFound: false}, want: accessKeyDeletionSecretForbidden},
		{name: "pending import found and matching deletes Garage key even without Secret", obs: accessKeyDeletionObservation{hasPendingImport: true, lookupFound: true, secretMatches: true}, want: accessKeyDeletionDeleteGarageKey},
		{name: "pending import found and matching deletes Garage key even when Secret read is forbidden", obs: accessKeyDeletionObservation{hasPendingImport: true, secretForbidden: true, lookupFound: true, secretMatches: true}, want: accessKeyDeletionDeleteGarageKey},
		{name: "pending import absent clears pendingImport before releasing finalizer", obs: accessKeyDeletionObservation{hasPendingImport: true, lookupFound: false}, want: accessKeyDeletionClearPendingImport},
		{name: "pending import digest mismatch clears pendingImport without deleting foreign key", obs: accessKeyDeletionObservation{hasPendingImport: true, lookupFound: true, secretMatches: false}, want: accessKeyDeletionClearPendingImport},
		{name: "unbound key with forbidden Secret read waits for ownership evidence", obs: accessKeyDeletionObservation{secretForbidden: true}, want: accessKeyDeletionSecretForbidden},
		{name: "unbound key with matching Secret deletes Garage key", obs: accessKeyDeletionObservation{secretOwned: true, lookupFound: true, secretMatches: true}, want: accessKeyDeletionDeleteGarageKey},
		{name: "unbound key with mismatched Secret deletes Secret only", obs: accessKeyDeletionObservation{secretOwned: true, lookupFound: true, secretMatches: false}, want: accessKeyDeletionDeleteSecret},
		{name: "bound key absent with owned Secret deletes Secret", obs: accessKeyDeletionObservation{bound: true, secretOwned: true, lookupFound: false}, want: accessKeyDeletionDeleteSecret},
		{name: "bound key absent without Secret releases finalizer", obs: accessKeyDeletionObservation{bound: true}, want: accessKeyDeletionReleaseFinalizer},
		{name: "unbound without Secret releases finalizer", want: accessKeyDeletionReleaseFinalizer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := decideAccessKeyDeletion(tc.obs); got != tc.want {
				t.Fatalf("decideAccessKeyDeletion() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAccessKeySecretForbiddenGetTreatedAsUnknown(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.forbidGet = true

	res, err := f.stepResult(t)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	cond := f.assertReadyCondition(t, metav1.ConditionUnknown, "SecretForbidden")
	for _, want := range []string{"reading", `"s3"`, `"apps"`, "RBAC", "admission policies", "resource quotas"} {
		if !strings.Contains(cond.Message, want) {
			t.Fatalf("condition message = %q, want substring %q", cond.Message, want)
		}
	}
	if len(f.key(t).Finalizers) != 0 {
		t.Fatalf("finalizers = %v, want none while Secret read is forbidden", f.key(t).Finalizers)
	}
	if f.keys.imports != 0 {
		t.Fatalf("imports = %d, want 0", f.keys.imports)
	}
	if len(f.recorder.events) != 1 || f.recorder.events[0].eventType != corev1.EventTypeWarning || f.recorder.events[0].reason != "SecretForbidden" {
		t.Fatalf("events = %+v, want one Warning SecretForbidden event", f.recorder.events)
	}

	// Repeated forbidden reads must not emit duplicate events.
	if _, err := f.stepResult(t); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	if len(f.recorder.events) != 1 {
		t.Fatalf("events = %+v, want deduplicated Warning event", f.recorder.events)
	}

	// Deleting a never-provisioned CR whose Secret read was denied must succeed cleanly.
	f.deleteCR(t)
	if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
		t.Fatal("expected CR without finalizer to delete cleanly")
	}
}

func TestAccessKeySecretForbiddenGetRevokedAfterBindAndDelete(t *testing.T) {
	t.Run("bound key revokes Garage key before waiting on forbidden Secret cleanup", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 4)
		boundID := f.key(t).Status.AccessKeyID
		if boundID == "" {
			t.Fatal("expected bound access key ID")
		}

		f.forbidGet = true
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		f.assertReadyCondition(t, metav1.ConditionUnknown, "SecretForbidden")
		if f.key(t).Status.AccessKeyID != boundID {
			t.Fatalf("AccessKeyID = %q, want %q preserved", f.key(t).Status.AccessKeyID, boundID)
		}
		if len(f.recorder.events) != 2 || f.recorder.events[0].reason != "KeyVerified" || f.recorder.events[1].reason != "SecretForbidden" {
			t.Fatalf("events = %+v, want KeyVerified Normal then SecretForbidden Warning", f.recorder.events)
		}

		// Deleting a bound CR while Secret read is denied revokes the Garage key immediately,
		// then retains the finalizer pending Secret cleanup.
		f.deleteCR(t)
		res, err = f.stepResult(t)
		if err != nil {
			t.Fatalf("first deleting Reconcile() error = %v", err)
		}
		if res.RequeueAfter != time.Second {
			t.Fatalf("RequeueAfter = %v, want 1s after revoking bound Garage key", res.RequeueAfter)
		}
		if f.keys.deletes != 1 {
			t.Fatalf("Garage deletes = %d, want 1", f.keys.deletes)
		}
		if len(f.key(t).Finalizers) != 1 {
			t.Fatalf("finalizers = %v, want finalizer retained pending Secret cleanup", f.key(t).Finalizers)
		}

		res, err = f.stepResult(t)
		if err != nil {
			t.Fatalf("second deleting Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		f.assertReadyCondition(t, metav1.ConditionUnknown, "SecretForbidden")
		if len(f.key(t).Finalizers) != 1 {
			t.Fatalf("finalizers = %v, want finalizer retained", f.key(t).Finalizers)
		}

		// Restoring Secret access deletes the Secret and releases the finalizer.
		f.forbidGet = false
		f.run(t, 2)
		if f.keys.deletes != 1 {
			t.Fatalf("Garage deletes = %d, want 1", f.keys.deletes)
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
			t.Fatal("expected Secret deleted after access restored")
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("expected CR deleted after Secret access restored")
		}
	})

	t.Run("unbound key with pendingImport and forbidden Secret read revokes Garage key immediately", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3) // adds finalizer, creates Secret, records pendingImport
		f.keys.importErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected lost import response")
		}
		f.keys.importErr = nil
		if f.key(t).Status.AccessKeyID != "" || f.key(t).Status.PendingImport == nil {
			t.Fatalf("expected unbound CR with pendingImport: %+v", f.key(t).Status)
		}

		f.deleteCR(t)
		f.forbidGet = true
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatalf("first deleting Reconcile() error = %v", err)
		}
		if res.RequeueAfter != time.Second {
			t.Fatalf("RequeueAfter = %v, want 1s after revoking pendingImport Garage key", res.RequeueAfter)
		}
		if f.keys.deletes != 1 {
			t.Fatalf("Garage deletes = %d, want 1", f.keys.deletes)
		}
		// Second pass confirms absence in Garage and clears pendingImport.
		res, err = f.stepResult(t)
		if err != nil || res != immediateRequeue {
			t.Fatalf("second deleting Reconcile() = (%v, %v), want immediateRequeue", res, err)
		}
		if f.key(t).Status.PendingImport != nil {
			t.Fatalf("PendingImport = %+v, want cleared after revoking Garage key", f.key(t).Status.PendingImport)
		}
		// Third pass blocks on forbidden Secret read while retaining finalizer pending Secret cleanup.
		res, err = f.stepResult(t)
		if err != nil {
			t.Fatalf("third deleting Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		f.assertReadyCondition(t, metav1.ConditionUnknown, "SecretForbidden")
		if len(f.key(t).Finalizers) != 1 {
			t.Fatalf("finalizers = %v, want finalizer retained", f.key(t).Finalizers)
		}

		// Restoring Secret access deletes the Secret and finishes cleanup without another Garage delete.
		f.forbidGet = false
		f.run(t, 2)
		if f.keys.deletes != 1 {
			t.Fatalf("Garage deletes = %d, want 1", f.keys.deletes)
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
			t.Fatal("expected Secret deleted after access restored")
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("expected CR deleted after Secret access restored")
		}
	})
}

func TestAccessKeySecretForbiddenCreateAndRecovery(t *testing.T) {
	f := newAccessKeyFixture(t)
	f.forbidGet = true
	if err := f.step(t); err != nil {
		t.Fatal(err)
	}
	f.assertReadyCondition(t, metav1.ConditionUnknown, "SecretForbidden")

	// Grant get only; create remains forbidden.
	f.forbidGet = false
	f.forbidCreate = true
	f.run(t, 1) // adds finalizer
	res, err := f.stepResult(t)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	cond := f.assertReadyCondition(t, metav1.ConditionFalse, "SecretForbidden")
	if !strings.Contains(cond.Message, "creating") {
		t.Fatalf("condition message = %q, want creating detail", cond.Message)
	}
	if f.keys.imports != 0 {
		t.Fatalf("imports = %d, want 0", f.keys.imports)
	}
	if len(f.recorder.events) != 2 || !strings.Contains(f.recorder.events[1].message, "creating") {
		t.Fatalf("events = %+v, want distinct reading and creating Warning events", f.recorder.events)
	}

	// Repeated forbidden create must deduplicate the event.
	if err := f.step(t); err != nil {
		t.Fatal(err)
	}
	if len(f.recorder.events) != 2 {
		t.Fatalf("events = %+v, want deduplicated events", f.recorder.events)
	}

	// Grant create; CR self-heals to Ready=True without restart.
	f.forbidCreate = false
	f.run(t, 3)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
}

func TestAccessKeySecretForbiddenDelete(t *testing.T) {
	t.Run("during CR deletion retains finalizer until RBAC restored", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 4)
		f.deleteCR(t)
		f.forbidDelete = true

		f.run(t, 1) // deletes Garage key
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		cond := f.assertReadyCondition(t, metav1.ConditionFalse, "SecretForbidden")
		if !strings.Contains(cond.Message, "deleting") {
			t.Fatalf("condition message = %q, want deleting detail", cond.Message)
		}
		if len(f.key(t).Finalizers) != 1 {
			t.Fatalf("finalizers = %v, want retained while Secret delete is forbidden", f.key(t).Finalizers)
		}
		if len(f.recorder.events) != 2 || f.recorder.events[0].reason != "KeyVerified" || f.recorder.events[1].eventType != corev1.EventTypeWarning || f.recorder.events[1].reason != "SecretForbidden" {
			t.Fatalf("events = %+v, want KeyVerified Normal then Warning SecretForbidden event", f.recorder.events)
		}

		// Restoring delete permission finishes cleanup.
		f.forbidDelete = false
		f.run(t, 2)
		if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("expected CR deleted after Secret delete permission restored")
		}
	})

	t.Run("during ImportUnconfirmed discard preserves recovery across repeated denials", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newAccessKeyFixture(t)
			f.run(t, 3) // adds finalizer, creates Secret, records pendingImport
			initialUID := f.secret(t).UID
			f.keys.importErr = garage.ErrKeyAlreadyExists
			f.run(t, 1) // enters ImportUnconfirmed
			f.assertReadyCondition(t, metav1.ConditionUnknown, "ImportUnconfirmed")
			if f.key(t).Status.PendingImport == nil || f.key(t).Status.PendingImport.SecretUID != initialUID {
				t.Fatalf("PendingImport = %+v, want SecretUID %q", f.key(t).Status.PendingImport, initialUID)
			}

			time.Sleep(time.Minute)
			f.forbidDelete = true
			for attempt := range 3 {
				res, err := f.stepResult(t)
				if err != nil {
					t.Fatalf("attempt %d Reconcile() error = %v", attempt, err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
				cond := f.assertReadyCondition(t, metav1.ConditionFalse, "SecretForbidden")
				if !strings.Contains(cond.Message, "deleting") {
					t.Fatalf("condition message = %q, want deleting detail", cond.Message)
				}
				if len(f.recorder.events) != 2 || f.recorder.events[0].reason != "ImportUnconfirmed" || f.recorder.events[1].reason != "SecretForbidden" {
					t.Fatalf("attempt %d events = %+v, want ImportUnconfirmed then single deduplicated SecretForbidden Warning", attempt, f.recorder.events)
				}
				if f.key(t).Status.PendingImport == nil || f.key(t).Status.PendingImport.SecretUID != initialUID {
					t.Fatalf("attempt %d lost PendingImport coordination fact: %+v", attempt, f.key(t).Status.PendingImport)
				}
				time.Sleep(time.Minute)
			}

			// Clearing readiness conditions must still preserve the discard decision once delete access returns.
			key := f.key(t)
			key.Status.Conditions = nil
			if err := f.Status().Update(t.Context(), key); err != nil {
				t.Fatal(err)
			}

			f.forbidDelete = false
			f.run(t, 1) // deletes old Secret immediately without restarting grace period
			if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
				t.Fatal("expected old Secret deleted once delete permission restored")
			}

			// Even if creating the replacement Secret is forbidden, the stale PendingImport is cleared once the old Secret is absent and confirmed absent in Garage.
			f.forbidCreate = true
			f.run(t, 2)
			if f.key(t).Status.PendingImport != nil {
				t.Fatalf("PendingImport = %+v, want cleared once discarded Secret is absent", f.key(t).Status.PendingImport)
			}
			f.assertReadyCondition(t, metav1.ConditionFalse, "SecretForbidden")

			f.forbidCreate = false
			f.keys.importErr = nil
			f.run(t, 3) // creates replacement Secret, records pendingImport, and verifies
			f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			if f.key(t).Status.PendingImport != nil {
				t.Fatalf("PendingImport = %+v, want cleared after binding", f.key(t).Status.PendingImport)
			}
			if f.secret(t).UID == initialUID {
				t.Fatal("expected replacement Secret with new UID")
			}
		})
	})
}

func TestAccessKeyBoundPrivilegeReductionWithUnavailableOrForbiddenSecret(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		breakSecret   func(t *testing.T, f *accessKeyFixture)
		wantStatus    metav1.ConditionStatus
		wantReason    string
		restoreSecret bool
	}{
		{
			name: "missing Secret",
			breakSecret: func(t *testing.T, f *accessKeyFixture) {
				if err := f.Delete(t.Context(), f.secret(t)); err != nil {
					t.Fatal(err)
				}
			},
			wantStatus: metav1.ConditionFalse,
			wantReason: "SecretUnavailable",
		},
		{
			name: "forbidden Secret",
			breakSecret: func(_ *testing.T, f *accessKeyFixture) {
				f.forbidGet = true
			},
			wantStatus:    metav1.ConditionUnknown,
			wantReason:    "SecretForbidden",
			restoreSecret: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			baseTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
			f := newAccessKeyFixture(t)
			f.now = func() time.Time { return baseTime }
			f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
				k.Spec.Permissions.CreateBucket = true
			})
			f.run(t, 6)
			f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			if !f.keys.permissions.CreateBucket {
				t.Fatal("expected CreateBucket enabled before Secret failure")
			}

			tc.breakSecret(t, f)

			expiry1 := baseTime.Add(2 * time.Hour)
			f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
				k.Spec.Permissions.CreateBucket = false
				k.Spec.ExpiresAt = &metav1.Time{Time: expiry1}
			})
			f.run(t, 2)
			if f.keys.permissions.CreateBucket {
				t.Fatal("expected CreateBucket revoked despite Secret failure")
			}
			if f.keys.expiration == nil || !f.keys.expiration.Equal(expiry1) {
				t.Fatalf("expiration = %v, want %v", f.keys.expiration, expiry1)
			}
			f.assertReadyCondition(t, tc.wantStatus, tc.wantReason)

			// Tightening expiration further must also apply while Secret remains broken.
			expiry2 := baseTime.Add(time.Hour)
			f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
				k.Spec.ExpiresAt = &metav1.Time{Time: expiry2}
			})
			f.run(t, 2)
			if f.keys.expiration == nil || !f.keys.expiration.Equal(expiry2) {
				t.Fatalf("expiration = %v, want tightened %v", f.keys.expiration, expiry2)
			}
			f.assertReadyCondition(t, tc.wantStatus, tc.wantReason)

			// Privilege increases, expiration extensions, and renames must wait for verified credentials.
			updatesBefore := f.keys.updates
			f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
				k.Spec.Name = "renamed"
				k.Spec.Permissions.CreateBucket = true
				k.Spec.ExpiresAt = nil
				k.Spec.NeverExpires = true
			})
			f.run(t, 2)
			if f.keys.updates != updatesBefore || f.keys.permissions.CreateBucket || f.keys.expiration == nil {
				t.Fatalf("unexpected privilege increase while Secret broken: updates=%d createBucket=%v exp=%v", f.keys.updates, f.keys.permissions.CreateBucket, f.keys.expiration)
			}
			f.assertReadyCondition(t, tc.wantStatus, tc.wantReason)

			if tc.restoreSecret {
				f.forbidGet = false
				f.run(t, 2)
				if !f.keys.permissions.CreateBucket || f.keys.expiration != nil || f.keys.name != "renamed" {
					t.Fatalf("expected full convergence after Secret access restored: createBucket=%v exp=%v name=%q", f.keys.permissions.CreateBucket, f.keys.expiration, f.keys.name)
				}
				f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			}
		})
	}
}

func TestAccessKeyReplacedSecretWrongPasswordReportsMismatch(t *testing.T) {
	t.Parallel()
	baseTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	f := newAccessKeyFixture(t)
	f.now = func() time.Time { return baseTime }
	f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
		k.Spec.Permissions.CreateBucket = true
	})
	f.run(t, 6)
	f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")

	orig := f.secret(t)
	if err := f.Delete(t.Context(), orig); err != nil {
		t.Fatal(err)
	}
	replacement := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:        orig.Name,
			Namespace:   orig.Namespace,
			Annotations: map[string]string{keyOwner: string(f.key(t).UID)},
		},
		Immutable: ptr.To(true),
		Type:      corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			keyIDField:     orig.Data[keyIDField],
			keySecretField: []byte(strings.Repeat("f", 64)),
		},
	}
	if err := f.Create(t.Context(), replacement); err != nil {
		t.Fatal(err)
	}

	res, err := f.stepResult(t)
	if err != nil {
		t.Fatal(err)
	}
	assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")

	// Privilege reductions still apply when replacement credentials do not match Garage.
	expiry := baseTime.Add(time.Hour)
	f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
		k.Spec.Permissions.CreateBucket = false
		k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
	})
	f.run(t, 2)
	if f.keys.permissions.CreateBucket || f.keys.expiration == nil || !f.keys.expiration.Equal(expiry) {
		t.Fatalf("createBucket=%v exp=%v, want false and %v", f.keys.permissions.CreateBucket, f.keys.expiration, expiry)
	}
	f.assertReadyCondition(t, metav1.ConditionFalse, "SecretMismatch")
}

func TestAccessKeyExpirationReadinessAndScheduling(t *testing.T) {
	t.Parallel()

	t.Run("Garage expired flag reports KeyExpired", func(t *testing.T) {
		t.Parallel()
		baseTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		past := baseTime.Add(-time.Hour)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return baseTime }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: past}
		})
		f.keys.expired = true
		f.run(t, 6)
		f.assertReadyCondition(t, metav1.ConditionFalse, "KeyExpired")
	})

	t.Run("upcoming expiration schedules boundary requeue and transitions to KeyExpired", func(t *testing.T) {
		t.Parallel()
		current := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		expiry := current.Add(2 * time.Minute)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return current }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
		})
		f.run(t, 5)
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
		if res.RequeueAfter != 2*time.Minute {
			t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, 2*time.Minute)
		}

		current = expiry
		res, err = f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "KeyExpired")
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)

		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = nil
			k.Spec.NeverExpires = true
		})
		f.run(t, 1)
		res, err = f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
		assertJitteredRequeue(t, res.RequeueAfter, defaultReconcileInterval)
	})

	t.Run("distant expiration jitters periodic drift checks without overshooting deadline", func(t *testing.T) {
		t.Parallel()
		current := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		expiry := current.Add(90 * 24 * time.Hour)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return current }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
		})
		f.run(t, 5)
		seen := make(map[time.Duration]struct{})
		for range 16 {
			res, err := f.stepResult(t)
			if err != nil {
				t.Fatal(err)
			}
			f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			assertJitteredRequeue(t, res.RequeueAfter, defaultReconcileInterval)
			seen[res.RequeueAfter] = struct{}{}
		}
		if len(seen) < 2 {
			t.Fatalf("expected distant expiration requeues to be jittered, got %v", seen)
		}
	})

	t.Run("subsecond expiration deadline is honored without a one-second floor", func(t *testing.T) {
		t.Parallel()
		expiry := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		current := expiry.Add(-100 * time.Millisecond)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return current }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
		})
		f.run(t, 5)
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
		if res.RequeueAfter != 100*time.Millisecond {
			t.Fatalf("RequeueAfter = %v, want 100ms", res.RequeueAfter)
		}
	})
}

func TestKeyExpiresDuringReconciliation(t *testing.T) {
	t.Parallel()

	t.Run("clock crosses expiration during GetKeyInfo", func(t *testing.T) {
		t.Parallel()
		expiry := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		current := expiry.Add(-time.Minute)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return current }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
		})
		f.run(t, 6)
		f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")

		current = expiry.Add(-time.Millisecond)
		f.keys.onGet = func() {
			current = expiry.Add(time.Millisecond)
		}
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "KeyExpired")
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	})

	t.Run("clock crosses expiration between decision and status write", func(t *testing.T) {
		t.Parallel()
		expiry := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		current := expiry.Add(-time.Minute)
		f := newAccessKeyFixture(t)
		f.now = func() time.Time { return current }
		f.updateKey(t, func(k *v1alpha1.GarageAccessKey) {
			k.Spec.ExpiresAt = &metav1.Time{Time: expiry}
		})
		f.run(t, 6)
		f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")

		calls := 0
		f.now = func() time.Time {
			calls++
			if calls == 1 {
				return expiry.Add(-time.Millisecond)
			}
			return expiry.Add(time.Millisecond)
		}
		res, err := f.stepResult(t)
		if err != nil {
			t.Fatal(err)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "KeyExpired")
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	})
}

func TestAccessKeyPendingImportLostSecretRecovery(t *testing.T) {
	t.Run("lost ImportKey response and deleted Secret binds existing key without creating duplicate", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 2) // adds finalizer and creates Secret
		secret := f.secret(t)
		id := string(secret.Data[keyIDField])
		password := string(secret.Data[keySecretField])
		wantDigest := garage.SecretDigest(password)

		// Pass 3 persists status.pendingImport before dispatching ImportKey.
		res, err := f.stepResult(t)
		if err != nil || res != immediateRequeue {
			t.Fatalf("record pendingImport = (%v, %v), want immediateRequeue", res, err)
		}
		if f.keys.imports != 0 {
			t.Fatalf("imports = %d, want 0 before pendingImport persisted", f.keys.imports)
		}
		recorded := f.key(t)
		if recorded.Status.PendingImport == nil ||
			recorded.Status.PendingImport.SecretUID != secret.UID ||
			recorded.Status.PendingImport.AccessKeyID != id ||
			recorded.Status.PendingImport.SecretDigest != wantDigest ||
			recorded.Status.PendingImport.ObservedAt != nil {
			t.Fatalf("PendingImport = %+v", recorded.Status.PendingImport)
		}
		rawCR, err := json.Marshal(recorded)
		if err != nil || strings.Contains(string(rawCR), password) {
			t.Fatal("raw secret leaked into GarageAccessKey status")
		}

		// Pass 4 commits ImportKey in Garage and loses the response.
		f.keys.importErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected lost ImportKey response")
		}
		f.keys.importErr = nil
		if f.key(t).Status.AccessKeyID != "" || f.keys.id != id {
			t.Fatalf("expected unbound CR with committed Garage key: status=%+v garageID=%q", f.key(t).Status, f.keys.id)
		}

		// Delete the Secret before the controller can bind, simulating Secret loss + controller restart.
		if err := f.Delete(t.Context(), secret); err != nil {
			t.Fatal(err)
		}
		restarted := &GarageAccessKeyReconciler{
			Client:    f.Client,
			APIReader: f.Client,
			Garage:    &f.keys,
			Recorder:  f.recorder,
		}
		res, err = restarted.Reconcile(t.Context(), f.request)
		if err != nil {
			t.Fatalf("recovery Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)

		got := f.key(t)
		if got.Status.AccessKeyID != id || got.Status.PendingImport != nil {
			t.Fatalf("status after lost-Secret recovery = %+v, want AccessKeyID=%q and cleared PendingImport", got.Status, id)
		}
		f.assertReadyCondition(t, metav1.ConditionFalse, "SecretUnavailable")
		if f.keys.imports != 1 {
			t.Fatalf("imports = %d, want 1 (must not generate duplicate key)", f.keys.imports)
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.secretName, &corev1.Secret{})) {
			t.Fatal("controller recreated Secret for already-imported key")
		}
	})

	t.Run("lost Secret with absent Garage key clears pendingImport past grace period and provisions replacement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newAccessKeyFixture(t)
			f.run(t, 3) // adds finalizer, creates Secret, persists pendingImport
			origSecret := f.secret(t)
			origID := string(origSecret.Data[keyIDField])

			// Delete the Secret before ImportKey ever succeeded.
			if err := f.Delete(t.Context(), origSecret); err != nil {
				t.Fatal(err)
			}

			// First observation records ObservedAt and waits the grace period.
			res, err := f.stepResult(t)
			if err != nil || res.RequeueAfter != pendingImportGracePeriod {
				t.Fatalf("Reconcile() = (%v, %v), want RequeueAfter=%v", res, err, pendingImportGracePeriod)
			}
			f.assertReadyCondition(t, metav1.ConditionUnknown, "ImportUnconfirmed")
			if f.key(t).Status.PendingImport == nil || f.key(t).Status.PendingImport.ObservedAt == nil {
				t.Fatalf("PendingImport = %+v, want ObservedAt recorded", f.key(t).Status.PendingImport)
			}

			time.Sleep(30 * time.Second)
			res, err = f.stepResult(t)
			if err != nil || res.RequeueAfter != pendingImportGracePeriod {
				t.Fatalf("mid-grace Reconcile() = (%v, %v)", res, err)
			}
			if f.key(t).Status.PendingImport == nil {
				t.Fatal("cleared pendingImport before grace period elapsed")
			}

			// Past grace period: clears pendingImport, creates replacement Secret, and converges.
			time.Sleep(30 * time.Second)
			res, err = f.stepResult(t)
			if err != nil || res != immediateRequeue {
				t.Fatalf("post-grace Reconcile() = (%v, %v), want immediateRequeue", res, err)
			}
			if f.key(t).Status.PendingImport != nil {
				t.Fatalf("PendingImport = %+v, want cleared", f.key(t).Status.PendingImport)
			}

			f.run(t, 3) // creates replacement Secret, persists pendingImport, imports and binds
			f.assertReadyCondition(t, metav1.ConditionTrue, "KeyVerified")
			if f.key(t).Status.AccessKeyID == "" || f.key(t).Status.AccessKeyID == origID {
				t.Fatalf("AccessKeyID = %q, want fresh key ID distinct from %q", f.key(t).Status.AccessKeyID, origID)
			}
		})
	})

	t.Run("lost Secret with mismatched Garage digest reports OwnershipConflict and leaves external key untouched", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3)
		secret := f.secret(t)
		id := string(secret.Data[keyIDField])
		f.keys.id = id
		f.keys.secret = "external-different-secret"
		if err := f.Delete(t.Context(), secret); err != nil {
			t.Fatal(err)
		}

		res, err := f.stepResult(t)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
		f.assertReadyCondition(t, metav1.ConditionFalse, "OwnershipConflict")
		if f.key(t).Status.AccessKeyID != "" || f.keys.deletes != 0 || f.keys.id != id {
			t.Fatalf("status=%+v deletes=%d garageID=%q", f.key(t).Status, f.keys.deletes, f.keys.id)
		}
	})

	t.Run("deleting CR with lost Secret and matching Garage key revokes key via pendingImport and releases finalizer", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3)
		secret := f.secret(t)
		f.keys.importErr = context.DeadlineExceeded
		if !errors.Is(f.step(t), context.DeadlineExceeded) {
			t.Fatal("expected lost ImportKey response")
		}
		f.keys.importErr = nil

		// Delete the Secret first (as happens during namespace teardown), then delete the CR.
		if err := f.Delete(t.Context(), secret); err != nil {
			t.Fatal(err)
		}
		f.deleteCR(t)

		// Pass 1 revokes the confirmed-owned Garage key via pendingImport digest.
		res, err := f.stepResult(t)
		if err != nil || res.RequeueAfter != time.Second {
			t.Fatalf("pass 1 = (%v, %v), want 1s requeue", res, err)
		}
		if f.keys.deletes != 1 || f.keys.id != "" {
			t.Fatalf("deletes=%d garageID=%q, want deleted", f.keys.deletes, f.keys.id)
		}
		// Pass 2 confirms absence and clears pendingImport.
		res, err = f.stepResult(t)
		if err != nil || res != immediateRequeue {
			t.Fatalf("pass 2 = (%v, %v), want immediateRequeue", res, err)
		}
		if f.key(t).Status.PendingImport != nil {
			t.Fatalf("PendingImport = %+v, want cleared", f.key(t).Status.PendingImport)
		}
		// Pass 3 releases the finalizer and removes the CR.
		f.run(t, 1)
		if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("expected CR deleted after pendingImport cleanup")
		}
	})

	t.Run("deleting CR with lost Secret and mismatched Garage key leaves foreign key untouched", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 3)
		secret := f.secret(t)
		id := string(secret.Data[keyIDField])
		f.keys.id = id
		f.keys.secret = "foreign-secret"
		if err := f.Delete(t.Context(), secret); err != nil {
			t.Fatal(err)
		}
		f.deleteCR(t)

		f.run(t, 2) // clears pendingImport, releases finalizer
		if f.keys.deletes != 0 || f.keys.id != id {
			t.Fatalf("foreign key mutated: deletes=%d garageID=%q", f.keys.deletes, f.keys.id)
		}
		if !apierrors.IsNotFound(f.Get(t.Context(), f.request.NamespacedName, &v1alpha1.GarageAccessKey{})) {
			t.Fatal("expected CR deleted")
		}
	})
}
