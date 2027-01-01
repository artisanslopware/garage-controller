//go:build envtest

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

var (
	envtestConfig *rest.Config
	envtestScheme *runtime.Scheme
)

func TestMain(m *testing.M) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctrl.SetLogger(logr.FromSlogHandler(logger.Handler()))

	// Never allow USE_EXISTING_CLUSTER to point acceptance tests at a real cluster.
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "deploy", "files", "crds")},
		ErrorIfCRDPathMissing: true,
		UseExistingCluster:    ptr.To(false),
	}

	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)
		os.Exit(1)
	}

	scheme, err := newScheme()
	if err != nil {
		_ = env.Stop()
		fmt.Fprintf(os.Stderr, "build scheme: %v\n", err)
		os.Exit(1)
	}

	envtestConfig = cfg
	envtestScheme = scheme

	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintf(os.Stderr, "stop envtest: %v\n", err)
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

func newEnvtestClient(t *testing.T) client.Client {
	t.Helper()
	c, err := client.New(envtestConfig, client.Options{Scheme: envtestScheme})
	if err != nil {
		t.Fatalf("new envtest client: %v", err)
	}
	return c
}

func createTestNamespace(t *testing.T, c client.Client, prefix string) string {
	t.Helper()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: prefix + "-",
		},
	}
	if err := c.Create(t.Context(), ns); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	return ns.Name
}

// deleteAndWait deletes obj and polls until NotFound. Register via registerCleanup
// after starting a controller so LIFO cleanup runs while finalizers can still be released.
func deleteAndWait(ctx context.Context, c client.Client, obj client.Object, timeout time.Duration) error {
	key := client.ObjectKeyFromObject(obj)
	if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	deadline := time.Now().Add(timeout)
	for {
		check := obj.DeepCopyObject().(client.Object)
		err := c.Get(ctx, key, check)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("get %T %s: %w", obj, key, err)
			}
			return fmt.Errorf("%T %s still exists", obj, key)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func registerCleanup(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	snapshot := obj.DeepCopyObject().(client.Object)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := deleteAndWait(ctx, c, snapshot, 15*time.Second); err != nil {
			t.Errorf("cleanup %T %s: %v", snapshot, client.ObjectKeyFromObject(snapshot), err)
		}
	})
}

func startEnvtestController(t *testing.T, api GarageClient, defaults AccessKeyDefaults) {
	t.Helper()
	startEnvtestControllerWithConfig(t, envtestConfig, api, defaults)
}

func startEnvtestControllerWithConfig(t *testing.T, cfg *rest.Config, api GarageClient, defaults AccessKeyDefaults) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctrlInstance, err := newWithControllerOptions(ctx, cfg, logger, Options{}, ctrlconfig.Controller{
		SkipNameValidation: ptr.To(true),
	})
	if err != nil {
		cancel()
		t.Fatalf("controller.New: %v", err)
	}

	activated := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		done <- ctrlInstance.Run(ctx, func(runCtx context.Context) error {
			err := ctrlInstance.Activate(api, defaults)
			activated <- err
			if err != nil {
				return err
			}
			<-runCtx.Done()
			return nil
		})
	}()

	select {
	case err := <-activated:
		if err != nil {
			cancel()
			t.Fatalf("controller.Activate: %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("timed out waiting for controller activation")
	}

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("controller.Run exited with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("timed out waiting for controller shutdown")
		}
	})
}

func updateWithRetry[T client.Object](t *testing.T, c client.Client, obj T, mutate func(T)) {
	t.Helper()
	ctx := t.Context()
	key := client.ObjectKeyFromObject(obj)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := c.Get(ctx, key, obj); err != nil {
			return err
		}
		mutate(obj)
		return c.Update(ctx, obj)
	}); err != nil {
		t.Fatalf("update %T %s: %v", obj, key, err)
	}
}

func eventually(t *testing.T, timeout time.Duration, check func() error) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		lastErr = check()
		if lastErr == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s: %v", timeout, lastErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func assertAPIErrorContains(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected API error containing %q, got nil", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("API error = %q, want substring %q", err.Error(), want)
	}
}

func TestEnvtestCRDAdmissionAndTableAPI(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "crd-admission")
	ctx := t.Context()

	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: ns},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media-assets"},
	}
	if err := c.Create(ctx, bucket); err != nil {
		t.Fatalf("create GarageBucket: %v", err)
	}
	registerCleanup(t, c, bucket)
	if bucket.Spec.DeletionPolicy != v1alpha1.GarageBucketDeletionPolicyRetain {
		t.Fatalf("default deletionPolicy = %q, want Retain", bucket.Spec.DeletionPolicy)
	}
	if bucket.Spec.Adopt {
		t.Fatal("default adopt = true, want false")
	}

	bucket.Spec.GlobalAlias = "gc-uid-12345"
	assertAPIErrorContains(t, c.Update(ctx, bucket), "globalAlias must not use the reserved gc-uid- prefix")

	if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Spec.GlobalAlias = "renamed-assets"
	if err := c.Update(ctx, bucket); err != nil {
		t.Fatalf("rename GarageBucket globalAlias: %v", err)
	}

	invalidCMBucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "invalid-cm", Namespace: ns},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "valid-alias", ConfigMapName: "INVALID_NAME"},
	}
	assertAPIErrorContains(t, c.Create(ctx, invalidCMBucket), "spec.configMapName")

	if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Status.BucketID = "bkt-table-1"
	meta.SetStatusCondition(&bucket.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "Ready",
		Message:            "ready",
		ObservedGeneration: bucket.Generation,
	})
	if err := c.Status().Update(ctx, bucket); err != nil {
		t.Fatalf("update GarageBucket status: %v", err)
	}

	httpClient, err := rest.HTTPClientFor(envtestConfig)
	if err != nil {
		t.Fatalf("rest.HTTPClientFor: %v", err)
	}
	assertTable := func(resourcePath string, wantCols []string, wantPrefix []any) {
		t.Helper()
		tableURL := strings.TrimRight(envtestConfig.Host, "/") + "/apis/garage.artisanslopware.github.io/v1alpha1" + resourcePath
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, tableURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", "application/json;as=Table;g=meta.k8s.io;v=v1")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("GET Table %s: %v", resourcePath, err)
		}
		defer func() {
			if err := resp.Body.Close(); err != nil {
				t.Errorf("close Table response body: %v", err)
			}
		}()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("GET Table %s status = %d: %s", resourcePath, resp.StatusCode, body)
		}
		var table metav1.Table
		if err := json.NewDecoder(resp.Body).Decode(&table); err != nil {
			t.Fatalf("decode Table %s: %v", resourcePath, err)
		}
		var colNames []string
		for _, col := range table.ColumnDefinitions {
			colNames = append(colNames, col.Name)
		}
		if !slices.Equal(colNames, wantCols) {
			t.Fatalf("%s table columns = %v, want %v", resourcePath, colNames, wantCols)
		}
		if len(table.Rows) != 1 || len(table.Rows[0].Cells) != len(wantCols) {
			t.Fatalf("%s unexpected table rows: %#v", resourcePath, table.Rows)
		}
		cells := table.Rows[0].Cells
		for i, want := range wantPrefix {
			if cells[i] != want {
				t.Fatalf("%s table cells[%d] = %#v, want %#v (all: %#v)", resourcePath, i, cells[i], want, cells)
			}
		}
	}
	assertTable(
		"/namespaces/"+ns+"/garagebuckets/media",
		[]string{"Name", "GlobalAlias", "Ready", "Reason", "BucketID", "Age"},
		[]any{"media", "renamed-assets", "True", "Ready", "bkt-table-1"},
	)

	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: ns},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-s3"},
	}
	if err := c.Create(ctx, key); err != nil {
		t.Fatalf("create GarageAccessKey: %v", err)
	}
	registerCleanup(t, c, key)
	key.Spec.SecretName = "other-s3"
	assertAPIErrorContains(t, c.Update(ctx, key), "secretName is immutable")

	if err := c.Get(ctx, client.ObjectKeyFromObject(key), key); err != nil {
		t.Fatal(err)
	}
	key.Spec.SecretTemplate = &v1alpha1.GarageAccessKeySecretTemplate{Labels: map[string]string{"a": "b"}}
	assertAPIErrorContains(t, c.Update(ctx, key), "secretTemplate is immutable")

	if err := c.Get(ctx, client.ObjectKeyFromObject(key), key); err != nil {
		t.Fatal(err)
	}
	key.Status.AccessKeyID = "GK0123456789"
	meta.SetStatusCondition(&key.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "KeyReady",
		Message:            "ready",
		ObservedGeneration: key.Generation,
	})
	if err := c.Status().Update(ctx, key); err != nil {
		t.Fatalf("update GarageAccessKey status: %v", err)
	}
	assertTable(
		"/namespaces/"+ns+"/garageaccesskeys/app-key",
		[]string{"Name", "SecretName", "Ready", "Reason", "AccessKeyID", "Age"},
		[]any{"app-key", "app-s3", "True", "KeyReady", "GK0123456789"},
	)

	perm := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "media-rw", Namespace: ns},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    "media",
			AccessKeyRef: "app-key",
			Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
		},
	}
	if err := c.Create(ctx, perm); err != nil {
		t.Fatalf("create GarageBucketPermission: %v", err)
	}
	registerCleanup(t, c, perm)
	perm.Spec.BucketRef = "other-media"
	assertAPIErrorContains(t, c.Update(ctx, perm), "bucketRef and accessKeyRef are immutable")

	if err := c.Get(ctx, client.ObjectKeyFromObject(perm), perm); err != nil {
		t.Fatal(err)
	}
	meta.SetStatusCondition(&perm.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             "ReferencesUnavailable",
		Message:            "waiting",
		ObservedGeneration: perm.Generation,
	})
	if err := c.Status().Update(ctx, perm); err != nil {
		t.Fatalf("update GarageBucketPermission status: %v", err)
	}
	assertTable(
		"/namespaces/"+ns+"/garagebucketpermissions/media-rw",
		[]string{"Name", "Bucket", "AccessKey", "Ready", "Reason", "Age"},
		[]any{"media-rw", "media", "app-key", "False", "ReferencesUnavailable"},
	)

	badLayout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "not-cluster"},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc1",
			Capacity: ptr.To(resource.MustParse("1Gi")),
		},
	}
	assertAPIErrorContains(t, c.Create(ctx, badLayout), "GarageLayout must be named cluster")

	layout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc1",
			Capacity: ptr.To(resource.MustParse("1Gi")),
		},
	}
	if err := c.Create(ctx, layout); err != nil {
		t.Fatalf("create GarageLayout: %v", err)
	}
	registerCleanup(t, c, layout)

	nodeID := strings.Repeat("a", 64)
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: string(layout.UID),
		Generation:  0,
		BaseVersion: 0,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: nodeID, Zone: "dc1", Tags: []string{}, Capacity: 1 << 30},
	}
	assertAPIErrorContains(t, c.Status().Update(ctx, layout), "status.pendingIntent.generation")

	if err := c.Get(ctx, client.ObjectKeyFromObject(layout), layout); err != nil {
		t.Fatal(err)
	}
	layout.Status.Version = ptr.To[int64](2)
	meta.SetStatusCondition(&layout.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             "LayoutReady",
		Message:            "ready",
		ObservedGeneration: layout.Generation,
	})
	layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: string(layout.UID),
		Generation:  1,
		BaseVersion: 0,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
		Assignment:  v1alpha1.GarageLayoutAssignment{ID: nodeID, Zone: "dc1", Tags: []string{}, Capacity: 1 << 30},
	}
	if err := c.Status().Update(ctx, layout); err != nil {
		t.Fatalf("update GarageLayout status with generation 1: %v", err)
	}
	assertTable(
		"/garagelayouts/cluster",
		[]string{"Name", "Ready", "Reason", "Version", "Age"},
		[]any{"cluster", "True", "LayoutReady", float64(2)},
	)
}

func TestEnvtestAccessKeyBucketAndPermissionLifecycle(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "lifecycle")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{
		S3Endpoint: "https://s3.example.test",
		S3Region:   "garage",
	})

	// Empty labels map and empty credentialsFile exercise typed-struct finalizer round-trip against real CEL immutability.
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: ns},
		Spec: v1alpha1.GarageAccessKeySpec{
			SecretName: "app-s3",
			SecretTemplate: &v1alpha1.GarageAccessKeySecretTemplate{
				Labels:          map[string]string{},
				CredentialsFile: &v1alpha1.GarageAccessKeyCredentialsFile{},
			},
		},
	}
	if err := c.Create(ctx, key); err != nil {
		t.Fatalf("create GarageAccessKey: %v", err)
	}
	registerCleanup(t, c, key)

	var accessKeyID string
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageAccessKey
		if err := c.Get(ctx, client.ObjectKeyFromObject(key), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageAccessKey not ready: %+v", current.Status.Conditions)
		}
		if current.Status.AccessKeyID == "" {
			return errors.New("missing status.accessKeyID")
		}
		accessKeyID = current.Status.AccessKeyID
		return nil
	})

	var secret corev1.Secret
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "app-s3"}, &secret); err != nil {
		t.Fatalf("get generated Secret: %v", err)
	}
	if secret.Immutable == nil || !*secret.Immutable {
		t.Fatal("generated Secret is not immutable")
	}
	if string(secret.Data["AWS_ACCESS_KEY_ID"]) != accessKeyID {
		t.Fatalf("Secret AWS_ACCESS_KEY_ID = %q, want %q", secret.Data["AWS_ACCESS_KEY_ID"], accessKeyID)
	}
	if string(secret.Data["S3_ENDPOINT"]) != "https://s3.example.test" || string(secret.Data["AWS_REGION"]) != "garage" {
		t.Fatalf("unexpected Secret endpoint/region: %q / %q", secret.Data["S3_ENDPOINT"], secret.Data["AWS_REGION"])
	}
	if !strings.Contains(string(secret.Data["credentials"]), accessKeyID) {
		t.Fatalf("Secret credentials file missing access key ID: %q", secret.Data["credentials"])
	}

	maxObjects := int64(500)
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: ns},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "envtest-media",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
			Quotas:         &v1alpha1.GarageBucketQuotas{MaxObjects: &maxObjects},
			LocalAliases:   []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "media-local"}},
			ConfigMapName:  "media-config",
		},
	}
	if err := c.Create(ctx, bucket); err != nil {
		t.Fatalf("create GarageBucket: %v", err)
	}
	registerCleanup(t, c, bucket)

	var bucketID string
	var bucketUID types.UID
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageBucket not ready: %+v", current.Status.Conditions)
		}
		if current.Status.BucketID == "" {
			return fmt.Errorf("incomplete bucket status: %+v", current.Status)
		}
		bucketID = current.Status.BucketID
		bucketUID = current.UID
		return nil
	})

	var bucketCM corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "media-config"}, &bucketCM); err != nil {
		t.Fatalf("get generated ConfigMap: %v", err)
	}
	if bucketCM.Data["BUCKET_NAME"] != "envtest-media" || bucketCM.Data["S3_ENDPOINT"] != "https://s3.example.test" {
		t.Fatalf("ConfigMap data = %v", bucketCM.Data)
	}
	if bucketCM.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue {
		t.Fatalf("ConfigMap labels = %v", bucketCM.Labels)
	}
	if !metav1.IsControlledBy(&bucketCM, &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{UID: bucketUID}}) {
		t.Fatalf("ConfigMap ownerReferences = %+v", bucketCM.OwnerReferences)
	}

	// External ConfigMap deletion must be healed promptly via Owns(&corev1.ConfigMap{}).
	if err := c.Delete(ctx, &bucketCM); err != nil {
		t.Fatalf("delete generated ConfigMap: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		var recreated corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "media-config"}, &recreated); err != nil {
			return err
		}
		if recreated.UID == bucketCM.UID {
			return errors.New("waiting for deleted ConfigMap to be recreated")
		}
		if recreated.Data["BUCKET_NAME"] != "envtest-media" || recreated.Data["S3_ENDPOINT"] != "https://s3.example.test" {
			return fmt.Errorf("recreated ConfigMap data = %v", recreated.Data)
		}
		return nil
	})

	// In-place globalAlias rename preserves bucketID, updates Garage aliases, and updates the owned ConfigMap.
	renameBucket := v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Name: bucket.Name, Namespace: bucket.Namespace}}
	updateWithRetry(t, c, &renameBucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.GlobalAlias = "envtest-media-renamed"
	})
	wantRenameGen := renameBucket.Generation
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != wantRenameGen || !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for renamed bucket Ready at gen %d: %+v", wantRenameGen, current.Status)
		}
		if current.Status.BucketID != bucketID {
			return fmt.Errorf("bucketID changed across rename: got %q, want %q", current.Status.BucketID, bucketID)
		}
		if !slices.Equal(current.Status.OwnedGlobalAliases, []string{"envtest-media-renamed"}) {
			return fmt.Errorf("ownedGlobalAliases = %v, want [envtest-media-renamed]", current.Status.OwnedGlobalAliases)
		}
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "media-config"}, &cm); err != nil {
			return err
		}
		if cm.Data["BUCKET_NAME"] != "envtest-media-renamed" || cm.Data["S3_ENDPOINT"] != "https://s3.example.test" {
			return fmt.Errorf("ConfigMap data after rename = %v", cm.Data)
		}
		return nil
	})
	renamedGarageBucket, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
	if err != nil {
		t.Fatalf("GetBucketInfo after rename: %v", err)
	}
	if !slices.Equal(renamedGarageBucket.GlobalAliases, []string{"envtest-media-renamed"}) {
		t.Fatalf("Garage globalAliases after rename = %v, want [envtest-media-renamed]", renamedGarageBucket.GlobalAliases)
	}

	// Clearing configMapName must delete the owned ConfigMap.
	latestBucket := v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Name: bucket.Name, Namespace: bucket.Namespace}}
	updateWithRetry(t, c, &latestBucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = ""
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "media-config"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("ConfigMap still present: %w", err)
		}
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not converged after clearing configMapName: %+v", current.Status)
		}
		return nil
	})

	storedBucket, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
	if err != nil {
		t.Fatalf("GetBucketInfo: %v", err)
	}
	if storedBucket.Quotas.MaxObjects == nil || *storedBucket.Quotas.MaxObjects != 500 {
		t.Fatalf("bucket quotas.maxObjects = %v, want 500", storedBucket.Quotas.MaxObjects)
	}
	if !slices.Contains(storedBucket.LocalAliases, garage.LocalAlias{AccessKeyID: accessKeyID, Alias: "media-local"}) {
		t.Fatalf("bucket localAliases = %v, want media-local for %s", storedBucket.LocalAliases, accessKeyID)
	}

	perm := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "media-rw", Namespace: ns},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    "media",
			AccessKeyRef: "app-key",
			Permissions:  v1alpha1.GarageBucketPermissions{Read: true, Write: true},
		},
	}
	if err := c.Create(ctx, perm); err != nil {
		t.Fatalf("create GarageBucketPermission: %v", err)
	}
	registerCleanup(t, c, perm)

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucketPermission
		if err := c.Get(ctx, client.ObjectKeyFromObject(perm), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageBucketPermission not ready: %+v", current.Status.Conditions)
		}
		if !current.Status.Owned.Read || !current.Status.Owned.Write {
			return fmt.Errorf("unexpected owned permissions: %+v", current.Status.Owned)
		}
		return nil
	})

	gotPerm, err := fakeGarage.GetBucketKeyPermissions(ctx, bucketID, accessKeyID)
	if err != nil {
		t.Fatal(err)
	}
	if gotPerm != (garage.BucketPermissions{Read: true, Write: true}) {
		t.Fatalf("garage permissions = %+v, want read+write", gotPerm)
	}

	if err := c.Get(ctx, client.ObjectKeyFromObject(perm), perm); err != nil {
		t.Fatal(err)
	}
	patch := client.MergeFrom(perm.DeepCopy())
	perm.Spec.Permissions.Write = false
	if err := c.Patch(ctx, perm, patch); err != nil {
		t.Fatalf("patch GarageBucketPermission: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		p, err := fakeGarage.GetBucketKeyPermissions(ctx, bucketID, accessKeyID)
		if err != nil {
			return err
		}
		if p != (garage.BucketPermissions{Read: true, Write: false}) {
			return fmt.Errorf("garage permissions = %+v, want read-only", p)
		}
		return nil
	})

	if err := deleteAndWait(ctx, c, perm, 15*time.Second); err != nil {
		t.Fatalf("delete GarageBucketPermission: %v", err)
	}
	// Verify the permission reconciler revoked remaining grants while bucket and access key still exist.
	gotPerm, err = fakeGarage.GetBucketKeyPermissions(ctx, bucketID, accessKeyID)
	if err != nil {
		t.Fatalf("GetBucketKeyPermissions after permission deletion: %v", err)
	}
	if gotPerm != (garage.BucketPermissions{}) {
		t.Fatalf("garage permissions after deletion = %+v, want none", gotPerm)
	}

	if err := deleteAndWait(ctx, c, key, 15*time.Second); err != nil {
		t.Fatalf("delete GarageAccessKey: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "app-s3"}, &secret); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Secret deletion, got err=%v", err)
	}
	if _, _, err := fakeGarage.GetKeyInfo(ctx, accessKeyID, ""); !errors.Is(err, garage.ErrNoSuchAccessKey) {
		t.Fatalf("expected Garage key deletion, got err=%v", err)
	}

	if err := deleteAndWait(ctx, c, bucket, 15*time.Second); err != nil {
		t.Fatalf("delete GarageBucket: %v", err)
	}
	if _, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID}); !errors.Is(err, garage.ErrNoSuchBucket) {
		t.Fatalf("expected Garage bucket deletion, got err=%v", err)
	}
}

func TestEnvtestLayoutLifecycle(t *testing.T) {
	c := newEnvtestClient(t)
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	initialCapacity := uint64(1024 * 1024 * 1024)
	fakeGarage.layout.Version = 1
	fakeGarage.layout.Roles = []garage.LayoutRole{
		{ID: envtestNodeID, Zone: "dc1", Tags: []string{"ssd"}, Capacity: &initialCapacity},
	}

	layout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc1",
			Capacity: ptr.To(resource.MustParse("1Gi")),
			Tags:     []string{"ssd"},
		},
	}
	if err := c.Create(ctx, layout); err != nil {
		t.Fatalf("create GarageLayout: %v", err)
	}

	// Seed bootstrap-established ownership status before starting steady-state reconciliation.
	layout.Status.NodeID = envtestNodeID
	layout.Status.Owned = true
	layout.Status.Version = ptr.To(int64(1))
	if err := c.Status().Update(ctx, layout); err != nil {
		t.Fatalf("seed GarageLayout ownership status: %v", err)
	}

	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})
	registerCleanup(t, c, layout)

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(layout), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageLayout not ready: %+v", current.Status.Conditions)
		}
		if current.Status.Version == nil || *current.Status.Version != 1 || !current.Status.Owned {
			return fmt.Errorf("unexpected layout status: %+v", current.Status)
		}
		return nil
	})

	updateWithRetry(t, c, layout, func(l *v1alpha1.GarageLayout) {
		l.Spec.Zone = "dc2"
		l.Spec.Tags = []string{"nvme"}
	})
	wantGen := layout.Generation

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(layout), &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != wantGen || current.Status.Version == nil || *current.Status.Version != 2 {
			return fmt.Errorf("waiting for layout v2/gen %d, got status %+v", wantGen, current.Status)
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageLayout not ready after update: %+v", current.Status.Conditions)
		}
		return nil
	})

	if err := deleteAndWait(ctx, c, layout, 15*time.Second); err != nil {
		t.Fatalf("delete GarageLayout: %v", err)
	}

	storedLayout, err := fakeGarage.GetClusterLayout(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if storedLayout.Version != 2 || len(storedLayout.Roles) != 1 || storedLayout.Roles[0].Zone != "dc2" {
		t.Fatalf("expected Retain deletion to preserve Garage layout role, got %+v", storedLayout)
	}
}

func TestEnvtestGarageLayoutAdoption(t *testing.T) {
	c := newEnvtestClient(t)
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	initialCapacity := uint64(1024 * 1024 * 1024)
	fakeGarage.layout.Version = 1
	fakeGarage.layout.Roles = []garage.LayoutRole{
		{ID: envtestNodeID, Zone: "dc1", Tags: []string{"ssd"}, Capacity: &initialCapacity},
	}

	layout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc2",
			Capacity: ptr.To(resource.MustParse("2Gi")),
			Tags:     []string{"nvme"},
		},
	}
	if err := c.Create(ctx, layout); err != nil {
		t.Fatalf("create GarageLayout: %v", err)
	}

	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})
	registerCleanup(t, c, layout)

	// Without adopt: true, the pre-existing role reports OwnershipConflict and stays untouched.
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(layout), &current); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(current.Status.Conditions, "Ready")
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "OwnershipConflict" {
			return fmt.Errorf("waiting for OwnershipConflict, got %+v", current.Status.Conditions)
		}
		if current.Status.Owned || current.Status.NodeID != "" {
			return fmt.Errorf("unexpected ownership before adopt: %+v", current.Status)
		}
		return nil
	})

	// Enabling adopt: true adopts ownership and reconciles the declared spec to v2.
	updateWithRetry(t, c, layout, func(l *v1alpha1.GarageLayout) {
		l.Spec.Adopt = true
	})
	wantGen := layout.Generation

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(layout), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageLayout not ready after adopt: %+v", current.Status.Conditions)
		}
		if !current.Status.Owned || current.Status.NodeID != envtestNodeID || current.Status.ObservedGeneration != wantGen || current.Status.Version == nil || *current.Status.Version != 2 {
			return fmt.Errorf("unexpected layout status after adopt: %+v", current.Status)
		}
		return nil
	})

	storedLayout, err := fakeGarage.GetClusterLayout(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if storedLayout.Version != 2 || len(storedLayout.Roles) != 1 || storedLayout.Roles[0].Zone != "dc2" {
		t.Fatalf("unexpected Garage layout after adopt: %+v", storedLayout)
	}

	// Clearing adopt retains ownership and allows subsequent updates.
	updateWithRetry(t, c, layout, func(l *v1alpha1.GarageLayout) {
		l.Spec.Adopt = false
		l.Spec.Zone = "dc3"
	})
	wantGen = layout.Generation

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(layout), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageLayout not ready after clearing adopt: %+v", current.Status.Conditions)
		}
		if !current.Status.Owned || current.Status.ObservedGeneration != wantGen || current.Status.Version == nil || *current.Status.Version != 3 {
			return fmt.Errorf("unexpected layout status after clearing adopt: %+v", current.Status)
		}
		return nil
	})

	// Deleting retains the committed layout, and recreating with adopt: true re-adopts it without mutation.
	if err := deleteAndWait(ctx, c, layout, 15*time.Second); err != nil {
		t.Fatalf("delete GarageLayout: %v", err)
	}

	recreated := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: v1alpha1.GarageLayoutSpec{
			Zone:     "dc3",
			Capacity: ptr.To(resource.MustParse("2Gi")),
			Tags:     []string{"nvme"},
			Adopt:    true,
		},
	}
	if err := c.Create(ctx, recreated); err != nil {
		t.Fatalf("recreate GarageLayout: %v", err)
	}
	registerCleanup(t, c, recreated)

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageLayout
		if err := c.Get(ctx, client.ObjectKeyFromObject(recreated), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("recreated GarageLayout not ready: %+v", current.Status.Conditions)
		}
		if !current.Status.Owned || current.Status.NodeID != envtestNodeID || current.Status.Version == nil || *current.Status.Version != 3 {
			return fmt.Errorf("unexpected recreated layout status: %+v", current.Status)
		}
		return nil
	})
}

func TestEnvtestActivationReplaysPreexistingResources(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "replay")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()

	runCtx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctrlInstance, err := newWithControllerOptions(runCtx, envtestConfig, logger, Options{}, ctrlconfig.Controller{
		SkipNameValidation: ptr.To(true),
	})
	if err != nil {
		cancel()
		t.Fatalf("controller.New: %v", err)
	}

	synced := make(chan struct{})
	releaseActivate := make(chan struct{})
	activated := make(chan error, 1)
	done := make(chan error, 1)

	go func() {
		done <- ctrlInstance.Run(runCtx, func(obsCtx context.Context) error {
			close(synced)
			select {
			case <-releaseActivate:
			case <-obsCtx.Done():
				return obsCtx.Err()
			}
			err := ctrlInstance.Activate(fakeGarage, AccessKeyDefaults{})
			activated <- err
			if err != nil {
				return err
			}
			<-obsCtx.Done()
			return nil
		})
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("controller.Run exited with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("timed out waiting for controller shutdown")
		}
	})

	select {
	case <-synced:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for manager cache sync")
	}

	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "preexisting", Namespace: ns},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "preexisting-replay",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
		},
	}
	if err := c.Create(ctx, bucket); err != nil {
		t.Fatalf("create GarageBucket before activation: %v", err)
	}
	registerCleanup(t, c, bucket)

	// Confirm the bucket is already in the synced informer cache before attaching reconciler handlers.
	eventually(t, 15*time.Second, func() error {
		var cached v1alpha1.GarageBucket
		if err := ctrlInstance.manager.GetClient().Get(ctx, client.ObjectKeyFromObject(bucket), &cached); err != nil {
			return err
		}
		if cached.Status.BucketID != "" || len(cached.Finalizers) > 0 {
			return fmt.Errorf("bucket reconciled before activation: status=%+v finalizers=%v", cached.Status, cached.Finalizers)
		}
		return nil
	})

	close(releaseActivate)
	select {
	case err := <-activated:
		if err != nil {
			t.Fatalf("Activate: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for Activate")
	}

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") || current.Status.BucketID == "" {
			return fmt.Errorf("waiting for replayed GarageBucket to converge: %+v", current.Status)
		}
		return nil
	})
}

func TestEnvtestBucketConfigMapEdgeCases(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "bucket-cm")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{
		S3Endpoint: "https://s3.example.test",
	})

	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: ns},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "envtest-cm-edges",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
			ConfigMapName:  "immutable-cm",
		},
	}
	if err := c.Create(ctx, bucket); err != nil {
		t.Fatalf("create GarageBucket: %v", err)
	}
	registerCleanup(t, c, bucket)

	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("GarageBucket not ready: %+v", current.Status.Conditions)
		}
		var cm corev1.ConfigMap
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "immutable-cm"}, &cm)
	})

	// Immutable ConfigMap must recover from label-only drift against the real API server.
	immCM := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "immutable-cm", Namespace: ns}}
	updateWithRetry(t, c, &immCM, func(cm *corev1.ConfigMap) {
		cm.Immutable = ptr.To(true)
		delete(cm.Labels, bucketConfigMapManagedByLabel)
	})
	eventually(t, 15*time.Second, func() error {
		var current corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "immutable-cm"}, &current); err != nil {
			return err
		}
		if current.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue {
			return fmt.Errorf("waiting for managed-by label restoration: %v", current.Labels)
		}
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &b); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(b.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready after label repair: %+v", b.Status.Conditions)
		}
		return nil
	})

	// Clear configMapName and verify delayed ConfigMap creation is rediscovered and deleted via the indexed cache.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = ""
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "immutable-cm"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("immutable-cm still exists: %w", err)
		}
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &b); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(b.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready: %+v", b.Status.Conditions)
		}
		return nil
	})

	if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), bucket); err != nil {
		t.Fatal(err)
	}
	lateCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "late-cm",
			Namespace: ns,
			Labels:    map[string]string{bucketConfigMapManagedByLabel: bucketConfigMapManagedByValue},
		},
		Data: map[string]string{"BUCKET_NAME": "envtest-cm-edges"},
	}
	if err := controllerutil.SetControllerReference(bucket, lateCM, envtestScheme); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, lateCM); err != nil {
		t.Fatalf("create delayed ConfigMap: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "late-cm"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("delayed ConfigMap still exists: %w", err)
		}
		return nil
	})

	// Obsolete ConfigMaps with a valid controller owner reference must be rediscovered and deleted even without the managed-by label.
	unlabeledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unlabeled-cm",
			Namespace: ns,
		},
		Data: map[string]string{"BUCKET_NAME": "envtest-cm-edges"},
	}
	if err := controllerutil.SetControllerReference(bucket, unlabeledCM, envtestScheme); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, unlabeledCM); err != nil {
		t.Fatalf("create unlabeled ConfigMap: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "unlabeled-cm"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("unlabeled ConfigMap still exists: %w", err)
		}
		return nil
	})

	// Real terminating ConfigMap (finalizer-held) reports ConfigMapUnavailable while independently deleting other obsolete ConfigMaps.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = "held-cm"
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "held-cm"}, &cm)
	})

	heldCM := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "held-cm", Namespace: ns}}
	updateWithRetry(t, c, &heldCM, func(cm *corev1.ConfigMap) {
		if !slices.Contains(cm.Finalizers, "example.org/hold") {
			cm.Finalizers = append(cm.Finalizers, "example.org/hold")
		}
	})
	t.Cleanup(func() {
		_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cm corev1.ConfigMap
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "held-cm"}, &cm); err != nil {
				return client.IgnoreNotFound(err)
			}
			cm.Finalizers = nil
			return c.Update(context.Background(), &cm)
		})
	})

	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = ""
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "held-cm"}, &cm); err != nil {
			return err
		}
		if cm.DeletionTimestamp.IsZero() {
			return errors.New("waiting for held-cm deletion request")
		}
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &b); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(b.Status.Conditions, "Ready")
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ConfigMapUnavailable" {
			return fmt.Errorf("waiting for ConfigMapUnavailable, got %+v", cond)
		}
		return nil
	})

	// A second independently removable obsolete ConfigMap must be deleted without waiting for terminating held-cm.
	if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), bucket); err != nil {
		t.Fatal(err)
	}
	removableCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "z-removable-cm",
			Namespace: ns,
		},
		Data: map[string]string{"BUCKET_NAME": "envtest-cm-edges"},
	}
	if err := controllerutil.SetControllerReference(bucket, removableCM, envtestScheme); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, removableCM); err != nil {
		t.Fatalf("create z-removable-cm: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "z-removable-cm"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("z-removable-cm still exists while held-cm is terminating: %w", err)
		}
		var stillHeld corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "held-cm"}, &stillHeld); err != nil {
			return fmt.Errorf("held-cm unexpectedly disappeared: %w", err)
		}
		return nil
	})

	// Releasing held-cm allows final convergence back to Ready=True.
	updateWithRetry(t, c, &heldCM, func(cm *corev1.ConfigMap) {
		cm.Finalizers = nil
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "held-cm"}, &cm); !apierrors.IsNotFound(err) {
			return fmt.Errorf("held-cm still exists: %w", err)
		}
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &b); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(b.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready after held-cm deletion: %+v", b.Status.Conditions)
		}
		return nil
	})

	// Resolving a ConfigMapConflict by freeing the ConfigMap name must promptly unblock a waiting bucket.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = "shared-config"
	})
	eventually(t, 15*time.Second, func() error {
		var cm corev1.ConfigMap
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "shared-config"}, &cm)
	})

	bucketB := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media-b", Namespace: ns},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "envtest-cm-edges-b",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
			ConfigMapName:  "shared-config",
		},
	}
	if err := c.Create(ctx, bucketB); err != nil {
		t.Fatalf("create bucket B: %v", err)
	}
	registerCleanup(t, c, bucketB)

	eventually(t, 15*time.Second, func() error {
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &b); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(b.Status.Conditions, "Ready")
		if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ConfigMapConflict" {
			return fmt.Errorf("waiting for bucket B ConfigMapConflict, got %+v", cond)
		}
		return nil
	})

	// Bucket A renames away from shared-config, freeing the name for bucket B.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.ConfigMapName = "bucket-a-config"
	})

	eventually(t, 15*time.Second, func() error {
		var b v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &b); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(b.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for bucket B recovery from ConfigMapConflict: %+v", b.Status.Conditions)
		}
		var cm corev1.ConfigMap
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "shared-config"}, &cm); err != nil {
			return err
		}
		if !metav1.IsControlledBy(&cm, &b) || cm.Data["BUCKET_NAME"] != "envtest-cm-edges-b" {
			return fmt.Errorf("shared-config not owned by bucket B: owners=%+v data=%v", cm.OwnerReferences, cm.Data)
		}
		return nil
	})
}

func TestEnvtestBucketLifecycleRulesAdmissionAndRetainCleanup(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "bucket-lifecycle")
	ctx := t.Context()

	// Reject invalid typed lifecycle rules at CRD admission time.
	for _, tc := range []struct {
		name    string
		rules   []v1alpha1.GarageBucketLifecycleRule
		wantErr string
	}{
		{
			name:    "missing action",
			rules:   []v1alpha1.GarageBucketLifecycleRule{{ID: "noop", Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}}},
			wantErr: "at least one of expiration or abortIncompleteMultipartUpload must be set",
		},
		{
			name: "empty filter",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}},
			wantErr: "filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan",
		},
		{
			name: "matchAll combined with prefix",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true, Prefix: ptr.To("logs/")},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}},
			wantErr: "filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan",
		},
		{
			name: "empty prefix",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("")},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}},
			wantErr: "spec.lifecycleRules",
		},
		{
			name: "both expiration days and date",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7)), Date: "2030-01-01"},
			}},
			wantErr: "exactly one of days or date must be set",
		},
		{
			name: "empty expiration",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{},
			}},
			wantErr: "exactly one of days or date must be set",
		},
		{
			name: "invalid expiration date pattern",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Date: "2030-01-01T12:00:00Z"},
			}},
			wantErr: "spec.lifecycleRules",
		},
		{
			name: "expiration days below minimum",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(0))},
			}},
			wantErr: "spec.lifecycleRules",
		},
		{
			name: "abortIncompleteMultipartUpload days below minimum",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:                         v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 0},
			}},
			wantErr: "spec.lifecycleRules",
		},
		{
			name: "size filter combined with abortIncompleteMultipartUpload",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:                         v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("1Ki")},
				AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 7},
			}},
			wantErr: "objectSizeGreaterThan and objectSizeLessThan cannot be combined with abortIncompleteMultipartUpload",
		},
		{
			name: "objectSizeGreaterThan >= objectSizeLessThan",
			rules: []v1alpha1.GarageBucketLifecycleRule{{
				Filter:     v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("10Mi"), ObjectSizeLessThan: ptr.To("1Ki")},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}},
			wantErr: "objectSizeGreaterThan must be less than objectSizeLessThan",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rules := tc.rules
			invalid := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{GenerateName: "bad-lc-", Namespace: ns},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias:    "valid-alias",
					LifecycleRules: &rules,
				},
			}
			assertAPIErrorContains(t, c.Create(ctx, invalid), tc.wantErr)
		})
	}

	// Reject unstructured inputs that typed Go structs cannot represent (misspelled/pruned fields, int32 overflow, malformed quantities).
	for _, tc := range []struct {
		name    string
		rule    map[string]any
		wantErr string
	}{
		{
			name: "misspelled capitalized Prefix pruned to empty filter",
			rule: map[string]any{
				"enabled":    true,
				"filter":     map[string]any{"Prefix": "tmp/"},
				"expiration": map[string]any{"days": int64(1)},
			},
			wantErr: "filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan",
		},
		{
			name: "misspelled capitalized Filter omitted",
			rule: map[string]any{
				"enabled":    true,
				"Filter":     map[string]any{"prefix": "tmp/"},
				"expiration": map[string]any{"days": int64(1)},
			},
			wantErr: "filter",
		},
		{
			name: "misspelled capitalized Enabled pruned leaving required enabled missing",
			rule: map[string]any{
				"Enabled":    false,
				"filter":     map[string]any{"matchAll": true},
				"expiration": map[string]any{"days": int64(1)},
			},
			wantErr: "enabled",
		},
		{
			name: "expiration.days overflows int32",
			rule: map[string]any{
				"enabled":    true,
				"filter":     map[string]any{"matchAll": true},
				"expiration": map[string]any{"days": int64(2147483648)},
			},
			wantErr: "2147483647",
		},
		{
			name: "daysAfterInitiation overflows int32",
			rule: map[string]any{
				"enabled":                        true,
				"filter":                         map[string]any{"matchAll": true},
				"abortIncompleteMultipartUpload": map[string]any{"daysAfterInitiation": int64(2147483648)},
			},
			wantErr: "2147483647",
		},
		{
			name: "malformed scientific notation quantity 1e1.2",
			rule: map[string]any{
				"enabled":    true,
				"filter":     map[string]any{"objectSizeGreaterThan": "1e1.2"},
				"expiration": map[string]any{"days": int64(7)},
			},
			wantErr: "objectSizeGreaterThan must be a non-negative Kubernetes quantity",
		},
		{
			name: "negative quantity -1Ki",
			rule: map[string]any{
				"enabled":    true,
				"filter":     map[string]any{"objectSizeLessThan": "-1Ki"},
				"expiration": map[string]any{"days": int64(7)},
			},
			wantErr: "objectSizeLessThan must be a non-negative Kubernetes quantity",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": v1alpha1.GroupVersion.String(),
					"kind":       "GarageBucket",
					"metadata": map[string]any{
						"generateName": "bad-unstructured-",
						"namespace":    ns,
					},
					"spec": map[string]any{
						"globalAlias":    "valid-alias",
						"lifecycleRules": []any{tc.rule},
					},
				},
			}
			assertAPIErrorContains(t, c.Create(ctx, raw), tc.wantErr)
		})
	}

	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: ns},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "envtest-lifecycle-logs",
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
			LifecycleRules: &[]v1alpha1.GarageBucketLifecycleRule{
				{
					ID:      "expire-logs",
					Enabled: true,
					Filter: v1alpha1.GarageBucketLifecycleFilter{
						Prefix:                ptr.To("logs/"),
						ObjectSizeGreaterThan: ptr.To("0.5Mi"),
						ObjectSizeLessThan:    ptr.To("1.5Gi"),
					},
					Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(30))},
				},
				{
					ID:      "max-int64-bound",
					Enabled: true,
					Filter: v1alpha1.GarageBucketLifecycleFilter{
						ObjectSizeGreaterThan: ptr.To("1.000"),
						ObjectSizeLessThan:    ptr.To("9223372036854775807"),
					},
					Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(30))},
				},
				{
					ID:                             "abort-logs-mpu",
					Enabled:                        true,
					Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
					AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 7},
				},
			},
		},
	}
	if err := c.Create(ctx, bucket); err != nil {
		t.Fatalf("create GarageBucket: %v", err)
	}

	var bucketID string
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready: %+v", current.Status.Conditions)
		}
		if !controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) {
			return errors.New("expected Retain bucket with lifecycleRules to hold lifecycle finalizer")
		}
		if controllerutil.ContainsFinalizer(&current, garageBucketFinalizer) {
			return errors.New("unexpected bucket deletion finalizer on Retain bucket")
		}
		bucketID = current.Status.BucketID
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 3 ||
			got.LifecycleRules[0].ID != "expire-logs" || !got.LifecycleRules[0].Enabled ||
			ptr.Deref(got.LifecycleRules[0].Filter.ObjectSizeGreaterThan, 0) != 524288 ||
			ptr.Deref(got.LifecycleRules[0].Filter.ObjectSizeLessThan, 0) != 1610612736 ||
			ptr.Deref(got.LifecycleRules[1].Filter.ObjectSizeGreaterThan, 0) != 1 ||
			ptr.Deref(got.LifecycleRules[1].Filter.ObjectSizeLessThan, 0) != 9223372036854775807 {
			return fmt.Errorf("unexpected Garage lifecycleRules: %+v", got.LifecycleRules)
		}
		return nil
	})

	// Omitting spec.lifecycleRules after managing rules must clear them and release the lifecycle finalizer.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.LifecycleRules = nil
	})
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != current.Generation || !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready after omitting lifecycleRules: gen=%d obs=%d conds=%+v", current.Generation, current.Status.ObservedGeneration, current.Status.Conditions)
		}
		if controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) {
			return errors.New("expected lifecycle finalizer released after omission cleanup")
		}
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 0 {
			return fmt.Errorf("lifecycleRules still present after omission: %+v", got.LifecycleRules)
		}
		return nil
	})

	// Re-apply lifecycleRules with matchAll: true and delete the Retain bucket: managed rules must be cleared while retaining the bucket itself.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
			ID:         "expire-again",
			Enabled:    true,
			Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
			Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
		}}
	})
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != current.Generation || !controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) || !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for re-applied lifecycleRules: finalizers=%v conditions=%+v", current.Finalizers, current.Status.Conditions)
		}
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 1 || got.LifecycleRules[0].Filter != nil {
			return fmt.Errorf("expected 1 matchAll lifecycle rule, got %+v", got.LifecycleRules)
		}
		return nil
	})

	// Hold the CR alive with a third-party finalizer during Retain deletion to verify
	// status.ownedLifecycle is cleared before the controller releases its lifecycle finalizer.
	const thirdPartyFinalizer = "third-party.example/hold"
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		controllerutil.AddFinalizer(b, thirdPartyFinalizer)
	})
	if err := c.Delete(ctx, bucket); err != nil {
		t.Fatalf("delete Retain bucket: %v", err)
	}
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &current); err != nil {
			return err
		}
		if current.Status.OwnedLifecycle || controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) {
			return fmt.Errorf("waiting for lifecycle ownership and finalizer release: owned=%v finalizers=%v", current.Status.OwnedLifecycle, current.Finalizers)
		}
		return nil
	})
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		controllerutil.RemoveFinalizer(b, thirdPartyFinalizer)
	})
	if err := deleteAndWait(ctx, c, bucket, 15*time.Second); err != nil {
		t.Fatalf("wait for Retain bucket deletion: %v", err)
	}
	retained, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
	if err != nil {
		t.Fatalf("expected retained bucket %q in Garage: %v", bucketID, err)
	}
	if len(retained.LifecycleRules) != 0 {
		t.Fatalf("retained bucket still has lifecycleRules: %+v", retained.LifecycleRules)
	}
}

func TestEnvtestBucketLifecycleServerSideApplyFieldOwnership(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "bucket-ssa")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	const gitopsManager = "gitops-controller"
	applySpec := func(spec map[string]any) {
		t.Helper()
		obj := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.GroupVersion.String(),
				"kind":       "GarageBucket",
				"metadata": map[string]any{
					"name":      "ssa-logs",
					"namespace": ns,
				},
				"spec": spec,
			},
		}
		if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(gitopsManager)); err != nil {
			t.Fatalf("SSA apply spec %v: %v", spec, err)
		}
	}

	initialSpec := map[string]any{
		"globalAlias":    "envtest-ssa-logs",
		"deletionPolicy": "Retain",
		"lifecycleRules": []any{
			map[string]any{
				"id":      "",
				"enabled": true,
				"filter": map[string]any{
					"matchAll": false,
					"prefix":   "logs/",
				},
				"expiration": map[string]any{
					"days": int64(7),
				},
			},
		},
	}
	applySpec(initialSpec)
	registerCleanup(t, c, &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Name: "ssa-logs", Namespace: ns}})

	key := types.NamespacedName{Namespace: ns, Name: "ssa-logs"}
	var bucketID string
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, key, &current); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("bucket not ready: %+v", current.Status.Conditions)
		}
		if !controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) {
			return errors.New("missing lifecycle finalizer")
		}
		if current.Generation != 1 {
			return fmt.Errorf("generation = %d, want 1 (finalizer patch must not mutate spec)", current.Generation)
		}
		bucketID = current.Status.BucketID
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 1 {
			return fmt.Errorf("expected 1 lifecycle rule, got %+v", got.LifecycleRules)
		}
		return nil
	})

	// Re-applying the identical manifest without force must succeed with no field ownership conflict.
	applySpec(initialSpec)

	// Setting lifecycleRules: [] via SSA without force must succeed and clear Garage rules.
	applySpec(map[string]any{
		"globalAlias":    "envtest-ssa-logs",
		"deletionPolicy": "Retain",
		"lifecycleRules": []any{},
	})
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, key, &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != current.Generation || !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for empty lifecycleRules: gen=%d obs=%d", current.Generation, current.Status.ObservedGeneration)
		}
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 0 {
			return fmt.Errorf("expected empty lifecycleRules, got %+v", got.LifecycleRules)
		}
		return nil
	})

	// Re-apply rule, then omit lifecycleRules via SSA: must clear Garage rules and release lifecycle finalizer.
	applySpec(initialSpec)
	eventually(t, 15*time.Second, func() error {
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 1 {
			return fmt.Errorf("waiting for re-applied rule, got %+v", got.LifecycleRules)
		}
		return nil
	})

	applySpec(map[string]any{
		"globalAlias":    "envtest-ssa-logs",
		"deletionPolicy": "Retain",
	})
	eventually(t, 15*time.Second, func() error {
		var current v1alpha1.GarageBucket
		if err := c.Get(ctx, key, &current); err != nil {
			return err
		}
		if current.Status.ObservedGeneration != current.Generation || !meta.IsStatusConditionTrue(current.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for omission cleanup: gen=%d obs=%d", current.Generation, current.Status.ObservedGeneration)
		}
		if controllerutil.ContainsFinalizer(&current, garageBucketLifecycleFinalizer) {
			return errors.New("expected lifecycle finalizer released after SSA omission")
		}
		got, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
		if err != nil {
			return err
		}
		if len(got.LifecycleRules) != 0 {
			return fmt.Errorf("expected empty lifecycleRules after SSA omission, got %+v", got.LifecycleRules)
		}
		return nil
	})
}

func TestEnvtestGarageBucketAdoption(t *testing.T) {
	c := newEnvtestClient(t)
	nsA := createTestNamespace(t, c, "adopt-a")
	nsB := createTestNamespace(t, c, "adopt-b")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	// Pre-populate an external bucket with two global aliases and an existing key grant.
	seedBucket, err := fakeGarage.CreateBucket(ctx, "shared-media")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fakeGarage.AddBucketAlias(ctx, seedBucket.ID, "legacy-media"); err != nil {
		t.Fatal(err)
	}
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	// Provision an access key and grant it read directly in Garage to verify existing grants remain unowned.
	accessKey := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "reader-key", Namespace: nsA},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "reader-key-secret"},
	}
	if err := c.Create(ctx, accessKey); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, accessKey)
	var keyID string
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageAccessKey
		if err := c.Get(ctx, client.ObjectKeyFromObject(accessKey), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.AccessKeyID == "" {
			return fmt.Errorf("waiting for access key: %+v", cur.Status)
		}
		keyID = cur.Status.AccessKeyID
		return nil
	})
	if err := fakeGarage.AllowBucketKey(ctx, seedBucket.ID, keyID, garage.BucketPermissions{Read: true}); err != nil {
		t.Fatal(err)
	}

	// Without adopt: true, the existing bucket must be rejected with BucketAlreadyExists.
	bucketA := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media-a", Namespace: nsA},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared-media", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain},
	}
	if err := c.Create(ctx, bucketA); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, bucketA)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketA), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "BucketAlreadyExists" {
			return fmt.Errorf("waiting for BucketAlreadyExists, got %+v", cond)
		}
		return nil
	})

	// Enabling adopt binds bucketA to seedBucket.ID and owns only shared-media.
	updateWithRetry(t, c, bucketA, func(b *v1alpha1.GarageBucket) {
		b.Spec.Adopt = true
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketA), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for bucketA Ready: %+v", cur.Status.Conditions)
		}
		if cur.Status.BucketID != seedBucket.ID || !slices.Equal(cur.Status.OwnedGlobalAliases, []string{"shared-media"}) {
			return fmt.Errorf("unexpected adopted status: %+v", cur.Status)
		}
		return nil
	})

	// Pre-existing grant on the adopted bucket must remain unowned when declared via GarageBucketPermission.
	perm := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "reader-perm", Namespace: nsA},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    bucketA.Name,
			AccessKeyRef: accessKey.Name,
			Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
		},
	}
	if err := c.Create(ctx, perm); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, perm)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucketPermission
		if err := c.Get(ctx, client.ObjectKeyFromObject(perm), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "OwnershipConflict" {
			return fmt.Errorf("waiting for permission OwnershipConflict, got %+v", cond)
		}
		return nil
	})

	// Competing CR in another namespace targeting another alias of the same bucket ID must be rejected.
	bucketB := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media-b", Namespace: nsB},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "legacy-media",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
		},
	}
	if err := c.Create(ctx, bucketB); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, bucketB)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "OwnershipConflict" || cur.Status.BucketID != "" {
			return fmt.Errorf("waiting for bucketB OwnershipConflict, got status=%+v", cur.Status)
		}
		return nil
	})

	// Clearing adopt on bucketA must never relinquish ownership.
	updateWithRetry(t, c, bucketA, func(b *v1alpha1.GarageBucket) {
		b.Spec.Adopt = false
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketA), &cur); err != nil {
			return err
		}
		if cur.Status.ObservedGeneration != cur.Generation || !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.BucketID != seedBucket.ID {
			return fmt.Errorf("bucketA lost ownership after clearing adopt: %+v", cur.Status)
		}
		return nil
	})

	// Deleting Retain owner bucketA wakes bucketB, which adopts the retained bucket under legacy-media.
	if err := deleteAndWait(ctx, c, bucketA, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for bucketB to adopt retained bucket: %+v", cur.Status.Conditions)
		}
		if cur.Status.BucketID != seedBucket.ID || !slices.Equal(cur.Status.OwnedGlobalAliases, []string{"legacy-media"}) || !controllerutil.ContainsFinalizer(&cur, garageBucketFinalizer) {
			return fmt.Errorf("unexpected bucketB adopted state: status=%+v finalizers=%v", cur.Status, cur.Finalizers)
		}
		return nil
	})

	// Leaving adopt: true must never transfer ownership to a replacement bucket after external deletion.
	if err := fakeGarage.DeleteBucket(ctx, seedBucket.ID); err != nil {
		t.Fatal(err)
	}
	replacement, err := fakeGarage.CreateBucket(ctx, "legacy-media")
	if err != nil {
		t.Fatal(err)
	}
	maxObjects := int64(10)
	updateWithRetry(t, c, bucketB, func(b *v1alpha1.GarageBucket) {
		b.Spec.Quotas = &v1alpha1.GarageBucketQuotas{MaxObjects: &maxObjects}
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "BucketNotFound" || cur.Status.BucketID != seedBucket.ID {
			return fmt.Errorf("waiting for BucketNotFound on original ID, got status=%+v", cur.Status)
		}
		return nil
	})

	// Deleting bucketB (DeletionPolicy=Delete) must not delete the replacement bucket.
	if err := deleteAndWait(ctx, c, bucketB, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: replacement.ID}); err != nil {
		t.Fatalf("replacement bucket unexpectedly removed: %v", err)
	}
}

func TestEnvtestGarageBucketAdoptionOrphanedLifecycleFinalizer(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "adopt-orphan-lc")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	seedBucket, err := fakeGarage.CreateBucket(ctx, "external-lc-bucket")
	if err != nil {
		t.Fatal(err)
	}
	extRules := []garage.BucketLifecycleRule{{
		ID:         "ext-expire",
		Enabled:    true,
		Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
	}}
	if _, err := fakeGarage.UpdateBucket(ctx, seedBucket.ID, garage.BucketUpdate{LifecycleRules: &extRules}); err != nil {
		t.Fatal(err)
	}

	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	// Simulate GitOps Server-Side Apply of an exported manifest carrying a copied lifecycle finalizer and omitted lifecycleRules.
	applyExportedManifest := func() {
		t.Helper()
		obj := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.GroupVersion.String(),
				"kind":       "GarageBucket",
				"metadata": map[string]any{
					"name":       "recreated",
					"namespace":  ns,
					"finalizers": []any{garageBucketLifecycleFinalizer},
				},
				"spec": map[string]any{
					"globalAlias":    "external-lc-bucket",
					"adopt":          true,
					"deletionPolicy": "Retain",
				},
			},
		}
		if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner("gitops-test")); err != nil {
			t.Fatalf("SSA apply exported manifest: %v", err)
		}
	}
	bucket := &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Name: "recreated", Namespace: ns}}
	applyExportedManifest()
	registerCleanup(t, c, bucket)

	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.BucketID != seedBucket.ID {
			return fmt.Errorf("waiting for adoption Ready: status=%+v", cur.Status)
		}
		if cur.Status.OwnedLifecycle || controllerutil.ContainsFinalizer(&cur, garageBucketLifecycleFinalizer) {
			return fmt.Errorf("orphaned lifecycle finalizer was not released: owned=%v finalizers=%v", cur.Status.OwnedLifecycle, cur.Finalizers)
		}
		return nil
	})

	// Reapplying the identical exported manifest via SSA restores the copied finalizer on the now-bound CR.
	// The controller must strip it again without erasing the external lifecycle rule.
	applyExportedManifest()
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.OwnedLifecycle || controllerutil.ContainsFinalizer(&cur, garageBucketLifecycleFinalizer) {
			return fmt.Errorf("waiting for re-applied lifecycle finalizer release: owned=%v finalizers=%v", cur.Status.OwnedLifecycle, cur.Finalizers)
		}
		return nil
	})

	// The pre-existing external lifecycle rule must remain untouched.
	live, err := fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: seedBucket.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(live.LifecycleRules) != 1 || live.LifecycleRules[0].ID != "ext-expire" {
		t.Fatalf("external lifecycle rules erased or modified after repeated SSA apply: %+v", live.LifecycleRules)
	}

	// Declaring lifecycleRules now must refuse to overwrite the pre-existing external rule.
	updateWithRetry(t, c, bucket, func(b *v1alpha1.GarageBucket) {
		b.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
			ID:         "managed",
			Enabled:    true,
			Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
			Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
		}}
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cur.Status.ObservedGeneration != cur.Generation || cond == nil || cond.Reason != "OwnershipConflict" {
			return fmt.Errorf("waiting for lifecycle OwnershipConflict, got gen=%d obs=%d cond=%+v", cur.Generation, cur.Status.ObservedGeneration, cond)
		}
		return nil
	})
	live, err = fakeGarage.GetBucketInfo(ctx, garage.BucketReference{ID: seedBucket.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(live.LifecycleRules) != 1 || live.LifecycleRules[0].ID != "ext-expire" {
		t.Fatalf("external lifecycle rules overwritten: %+v", live.LifecycleRules)
	}
}

type flakyAliasEnvtestGarage struct {
	*envtestGarage
	flakyAlias string
	calls      atomic.Int32
	failing    atomic.Bool
}

func (g *flakyAliasEnvtestGarage) GetBucketInfo(ctx context.Context, ref garage.BucketReference) (garage.Bucket, error) {
	if ref.GlobalAlias == g.flakyAlias {
		n := g.calls.Add(1)
		if n >= 2 && g.failing.Load() {
			return garage.Bucket{}, errors.New("transient garage error")
		}
	}
	return g.envtestGarage.GetBucketInfo(ctx, ref)
}

func TestEnvtestGarageBucketAdoptionClaimReleaseWakesPeer(t *testing.T) {
	c := newEnvtestClient(t)
	nsA := createTestNamespace(t, c, "claim-wake-a")
	nsB := createTestNamespace(t, c, "claim-wake-b")
	ctx := t.Context()

	baseGarage := newEnvtestGarage()
	seedBucket, err := baseGarage.CreateBucket(ctx, "claim-alias-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := baseGarage.AddBucketAlias(ctx, seedBucket.ID, "claim-alias-b"); err != nil {
		t.Fatal(err)
	}
	flakyGarage := &flakyAliasEnvtestGarage{
		envtestGarage: baseGarage,
		flakyAlias:    "claim-alias-a",
	}
	flakyGarage.failing.Store(true)
	startEnvtestController(t, flakyGarage, AccessKeyDefaults{})

	// 1. A claims seedBucket, then hits a transient Garage error before promoting.
	bucketA := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "adopter-a", Namespace: nsA},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "claim-alias-a", Adopt: true},
	}
	if err := c.Create(ctx, bucketA); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, bucketA)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketA), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cur.Status.AdoptingBucketID != seedBucket.ID || cur.Status.BucketID != "" || cond == nil || cond.Reason != "GarageAPIError" {
			return fmt.Errorf("waiting for A claimed + GarageAPIError: status=%+v", cur.Status)
		}
		return nil
	})

	// 2. B observes A's active claim and reports OwnershipConflict (1h fallback interval).
	bucketB := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "adopter-b", Namespace: nsB},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "claim-alias-b", Adopt: true},
	}
	if err := c.Create(ctx, bucketB); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, bucketB)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "OwnershipConflict" || cur.Status.BucketID != "" {
			return fmt.Errorf("waiting for B OwnershipConflict: status=%+v", cur.Status)
		}
		return nil
	})

	// 3. A disables adoption and clears its claim; Garage recovers.
	updateWithRetry(t, c, bucketA, func(b *v1alpha1.GarageBucket) {
		b.Spec.Adopt = false
	})
	flakyGarage.failing.Store(false)

	// 4. B must be woken by A's claim-release update and adopt seedBucket promptly without waiting 1h.
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucketB), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.BucketID != seedBucket.ID {
			return fmt.Errorf("waiting for B to wake and adopt: status=%+v", cur.Status)
		}
		return nil
	})
}

func TestEnvtestGarageBucketAdoptionRenameReleaseWakesPeer(t *testing.T) {
	c := newEnvtestClient(t)
	nsA := createTestNamespace(t, c, "rename-wake-a")
	nsB := createTestNamespace(t, c, "rename-wake-b")
	ctx := t.Context()

	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	owner := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: nsA},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared-rename"},
	}
	if err := c.Create(ctx, owner); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, owner)
	var ownerBucketID string
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.BucketID == "" {
			return fmt.Errorf("waiting for owner Ready: status=%+v", cur.Status)
		}
		ownerBucketID = cur.Status.BucketID
		return nil
	})

	waiting := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting", Namespace: nsB},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared-rename", Adopt: true},
	}
	if err := c.Create(ctx, waiting); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, waiting)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(waiting), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "OwnershipConflict" {
			return fmt.Errorf("waiting for OwnershipConflict: cond=%+v", cond)
		}
		return nil
	})

	// Owner renames away from shared-rename; waiting must wake promptly and create its own bucket.
	updateWithRetry(t, c, owner, func(b *v1alpha1.GarageBucket) {
		b.Spec.GlobalAlias = "moved-rename"
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(waiting), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") || cur.Status.BucketID == "" || cur.Status.BucketID == ownerBucketID {
			return fmt.Errorf("waiting for peer to wake after rename and create its own bucket: status=%+v", cur.Status)
		}
		return nil
	})
}

type countingAliasEnvtestGarage struct {
	*envtestGarage
	countedAlias string
	aliasLookups atomic.Int32
}

func (g *countingAliasEnvtestGarage) GetBucketInfo(ctx context.Context, ref garage.BucketReference) (garage.Bucket, error) {
	if ref.GlobalAlias == g.countedAlias {
		g.aliasLookups.Add(1)
	}
	return g.envtestGarage.GetBucketInfo(ctx, ref)
}

func TestEnvtestGarageBucketAdoptionPromotionDoesNotWakeUnrelatedPeer(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "adopt-no-fanout")
	ctx := t.Context()

	baseGarage := newEnvtestGarage()
	countingGarage := &countingAliasEnvtestGarage{
		envtestGarage: baseGarage,
		countedAlias:  "blocked-shared",
	}
	startEnvtestController(t, countingGarage, AccessKeyDefaults{})

	owner := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: ns},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "blocked-shared"},
	}
	if err := c.Create(ctx, owner); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, owner)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for owner Ready: %+v", cur.Status)
		}
		return nil
	})

	blocked := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "blocked", Namespace: ns},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "blocked-shared", Adopt: true},
	}
	if err := c.Create(ctx, blocked); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, blocked)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if err := c.Get(ctx, client.ObjectKeyFromObject(blocked), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cond == nil || cond.Reason != "OwnershipConflict" {
			return fmt.Errorf("waiting for blocked OwnershipConflict: cond=%+v", cond)
		}
		return nil
	})

	lookupsBefore := countingGarage.aliasLookups.Load()

	// Five unrelated successful adoptions must NOT wake the blocked adopter.
	for i := range 5 {
		alias := fmt.Sprintf("unrelated-adopt-%d", i)
		if _, err := baseGarage.CreateBucket(ctx, alias); err != nil {
			t.Fatal(err)
		}
		unrelated := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: alias, Namespace: ns},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: alias, Adopt: true},
		}
		if err := c.Create(ctx, unrelated); err != nil {
			t.Fatal(err)
		}
		registerCleanup(t, c, unrelated)
		eventually(t, 15*time.Second, func() error {
			var cur v1alpha1.GarageBucket
			if err := c.Get(ctx, client.ObjectKeyFromObject(unrelated), &cur); err != nil {
				return err
			}
			if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") {
				return fmt.Errorf("waiting for %s Ready: %+v", alias, cur.Status)
			}
			return nil
		})
	}

	if lookupsAfter := countingGarage.aliasLookups.Load(); lookupsAfter != lookupsBefore {
		t.Fatalf("unrelated successful adoptions triggered %d extra lookups for blocked adopter (before=%d after=%d)",
			lookupsAfter-lookupsBefore, lookupsBefore, lookupsAfter)
	}
}

func TestEnvtestNamespaceScopedSecretRBAC(t *testing.T) {
	ctx := t.Context()
	admin := newEnvtestClient(t)
	operatorNS := createTestNamespace(t, admin, "operator")
	allowedNS := createTestNamespace(t, admin, "allowed")
	deniedNS := createTestNamespace(t, admin, "denied")

	saName := "garage-controller-scoped"
	clusterRoleName := "garage-controller-no-secrets-" + operatorNS
	clusterRole := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"create", "delete", "get", "list", "update", "watch"}},
			{APIGroups: []string{"events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch"}},
			{APIGroups: []string{"garage.artisanslopware.github.io"}, Resources: []string{"garageaccesskeys", "garagebucketpermissions", "garagebuckets", "garagelayouts"}, Verbs: []string{"get", "list", "patch", "watch"}},
			{APIGroups: []string{"garage.artisanslopware.github.io"}, Resources: []string{"garageaccesskeys/finalizers", "garagebucketpermissions/finalizers", "garagebuckets/finalizers", "garagelayouts/finalizers"}, Verbs: []string{"update"}},
			{APIGroups: []string{"garage.artisanslopware.github.io"}, Resources: []string{"garageaccesskeys/status", "garagebucketpermissions/status", "garagebuckets/status", "garagelayouts/status"}, Verbs: []string{"get", "patch", "update"}},
		},
	}
	if err := admin.Create(ctx, clusterRole); err != nil {
		t.Fatalf("create ClusterRole: %v", err)
	}
	t.Cleanup(func() { _ = admin.Delete(context.Background(), clusterRole) })

	clusterRoleBinding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: clusterRoleName},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: clusterRoleName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: operatorNS}},
	}
	if err := admin.Create(ctx, clusterRoleBinding); err != nil {
		t.Fatalf("create ClusterRoleBinding: %v", err)
	}
	t.Cleanup(func() { _ = admin.Delete(context.Background(), clusterRoleBinding) })

	grantNamespaceSecrets := func(ns string) {
		t.Helper()
		role := &rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: "garage-controller-secrets", Namespace: ns},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get", "create", "delete"}}},
		}
		if err := admin.Create(ctx, role); err != nil {
			t.Fatalf("create Role in %s: %v", ns, err)
		}
		binding := &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "garage-controller-secrets", Namespace: ns},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: operatorNS}},
		}
		if err := admin.Create(ctx, binding); err != nil {
			t.Fatalf("create RoleBinding in %s: %v", ns, err)
		}
	}
	grantNamespaceSecrets(allowedNS)

	impersonated := rest.CopyConfig(envtestConfig)
	impersonated.Impersonate = rest.ImpersonationConfig{
		UserName: fmt.Sprintf("system:serviceaccount:%s:%s", operatorNS, saName),
	}
	fakeGarage := newEnvtestGarage()
	startEnvtestControllerWithConfig(t, impersonated, fakeGarage, AccessKeyDefaults{})

	allowedKey := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "allowed-key", Namespace: allowedNS},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "allowed-secret"},
	}
	if err := admin.Create(ctx, allowedKey); err != nil {
		t.Fatalf("create allowed GarageAccessKey: %v", err)
	}
	registerCleanup(t, admin, allowedKey)

	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageAccessKey
		if err := admin.Get(ctx, client.ObjectKeyFromObject(allowedKey), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType) {
			return fmt.Errorf("allowed key not ready: %+v", cur.Status.Conditions)
		}
		return nil
	})

	deniedKey := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "denied-key", Namespace: deniedNS},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "denied-secret"},
	}
	if err := admin.Create(ctx, deniedKey); err != nil {
		t.Fatalf("create denied GarageAccessKey: %v", err)
	}
	registerCleanup(t, admin, deniedKey)

	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageAccessKey
		if err := admin.Get(ctx, client.ObjectKeyFromObject(deniedKey), &cur); err != nil {
			return err
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, readyConditionType)
		if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != "SecretForbidden" {
			return fmt.Errorf("denied key condition = %+v, want Unknown/SecretForbidden", cond)
		}
		if len(cur.Finalizers) != 0 {
			return fmt.Errorf("denied key finalizers = %v, want empty", cur.Finalizers)
		}
		return nil
	})

	eventually(t, 15*time.Second, func() error {
		var events eventsv1.EventList
		if err := admin.List(ctx, &events, client.InNamespace(deniedNS)); err != nil {
			return err
		}
		for _, ev := range events.Items {
			if ev.Regarding.Kind == "GarageAccessKey" && ev.Regarding.Name == deniedKey.Name &&
				ev.Type == corev1.EventTypeWarning && ev.Reason == "SecretForbidden" {
				return nil
			}
		}
		return fmt.Errorf("waiting for Warning SecretForbidden event in %s (saw %d events)", deniedNS, len(events.Items))
	})

	// Granting namespace-scoped Secret RBAC later lets the CR converge without restarting the controller.
	grantNamespaceSecrets(deniedNS)
	var latest v1alpha1.GarageAccessKey
	if err := admin.Get(ctx, client.ObjectKeyFromObject(deniedKey), &latest); err != nil {
		t.Fatal(err)
	}
	latest.Spec.Name = "recovered-key"
	if err := admin.Update(ctx, &latest); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageAccessKey
		if err := admin.Get(ctx, client.ObjectKeyFromObject(deniedKey), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType) {
			return fmt.Errorf("recovered key not ready: %+v", cur.Status.Conditions)
		}
		return nil
	})
}

func TestEnvtestGarageBucketPermissionOwnershipReleaseWakesPeer(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "perm-handoff")
	ctx := t.Context()
	fakeGarage := newEnvtestGarage()
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-bucket", Namespace: ns},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "perm-handoff-bucket"},
	}
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-key", Namespace: ns},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "shared-key-s3"},
	}
	for _, obj := range []client.Object{bucket, key} {
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		registerCleanup(t, c, obj)
	}
	eventually(t, 15*time.Second, func() error {
		var b v1alpha1.GarageBucket
		var k v1alpha1.GarageAccessKey
		if err := c.Get(ctx, client.ObjectKeyFromObject(bucket), &b); err != nil {
			return err
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(key), &k); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(b.Status.Conditions, readyConditionType) || !meta.IsStatusConditionTrue(k.Status.Conditions, readyConditionType) {
			return fmt.Errorf("waiting for bucket and key ready")
		}
		return nil
	})

	owner := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: ns},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    bucket.Name,
			AccessKeyRef: key.Name,
			Permissions:  v1alpha1.GarageBucketPermissions{Read: true, Write: true},
		},
	}
	if err := c.Create(ctx, owner); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, owner)
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucketPermission
		if err := c.Get(ctx, client.ObjectKeyFromObject(owner), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType) {
			return fmt.Errorf("waiting for owner ready: %+v", cur.Status)
		}
		return nil
	})

	waitingRevoke := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-revoke", Namespace: ns},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    bucket.Name,
			AccessKeyRef: key.Name,
			Permissions:  v1alpha1.GarageBucketPermissions{Write: true},
		},
	}
	waitingDelete := &v1alpha1.GarageBucketPermission{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-delete", Namespace: ns},
		Spec: v1alpha1.GarageBucketPermissionSpec{
			BucketRef:    bucket.Name,
			AccessKeyRef: key.Name,
			Permissions:  v1alpha1.GarageBucketPermissions{Read: true},
		},
	}
	for _, perm := range []*v1alpha1.GarageBucketPermission{waitingRevoke, waitingDelete} {
		if err := c.Create(ctx, perm); err != nil {
			t.Fatal(err)
		}
		registerCleanup(t, c, perm)
		eventually(t, 15*time.Second, func() error {
			var cur v1alpha1.GarageBucketPermission
			if err := c.Get(ctx, client.ObjectKeyFromObject(perm), &cur); err != nil {
				return err
			}
			cond := meta.FindStatusCondition(cur.Status.Conditions, readyConditionType)
			if cond == nil || cond.Reason != "OwnershipConflict" {
				return fmt.Errorf("waiting for %s OwnershipConflict: %+v", perm.Name, cond)
			}
			return nil
		})
	}

	// Revoking Write on owner must wake waiting-revoke immediately via status update watch.
	updateWithRetry(t, c, owner, func(p *v1alpha1.GarageBucketPermission) {
		p.Spec.Permissions.Write = false
	})
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucketPermission
		if err := c.Get(ctx, client.ObjectKeyFromObject(waitingRevoke), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType) || !cur.Status.Owned.Write {
			return fmt.Errorf("waiting for waiting-revoke ready after owner revoked write: %+v", cur.Status)
		}
		return nil
	})

	// Deleting owner must wake waiting-delete immediately via delete watch.
	if err := c.Delete(ctx, owner); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucketPermission
		if err := c.Get(ctx, client.ObjectKeyFromObject(waitingDelete), &cur); err != nil {
			return err
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, readyConditionType) || !cur.Status.Owned.Read {
			return fmt.Errorf("waiting for waiting-delete ready after owner deleted: %+v", cur.Status)
		}
		return nil
	})
}

type lostImportEnvtestGarage struct {
	*envtestGarage
	mu          sync.Mutex
	importedID  string
	blockImport bool
	importedCh  chan struct{}
}

func (g *lostImportEnvtestGarage) ImportKey(ctx context.Context, id, secret, name string) (garage.AccessKey, error) {
	g.mu.Lock()
	if g.importedID == "" {
		g.importedID = id
		g.mu.Unlock()
		if _, err := g.envtestGarage.ImportKey(ctx, id, secret, name); err != nil {
			return garage.AccessKey{}, err
		}
		close(g.importedCh)
		return garage.AccessKey{}, context.DeadlineExceeded
	}
	block := g.blockImport
	g.mu.Unlock()
	if block {
		return garage.AccessKey{}, context.DeadlineExceeded
	}
	return g.envtestGarage.ImportKey(ctx, id, secret, name)
}

func TestEnvtestGarageAccessKeyNamespaceTerminationDuringUnboundImport(t *testing.T) {
	c := newEnvtestClient(t)
	ns := createTestNamespace(t, c, "key-ns-teardown")
	ctx := t.Context()

	baseGarage := newEnvtestGarage()
	fakeGarage := &lostImportEnvtestGarage{
		envtestGarage: baseGarage,
		blockImport:   true,
		importedCh:    make(chan struct{}),
	}
	startEnvtestController(t, fakeGarage, AccessKeyDefaults{})

	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "unbound-key", Namespace: ns},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "unbound-secret"},
	}
	if err := c.Create(ctx, key); err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, c, key)

	// Wait until ImportKey has committed in Garage with a lost response while CR remains unbound.
	select {
	case <-fakeGarage.importedCh:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for ImportKey dispatch")
	}

	var observedKey v1alpha1.GarageAccessKey
	eventually(t, 15*time.Second, func() error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(key), &observedKey); err != nil {
			return err
		}
		if observedKey.Status.AccessKeyID != "" {
			return fmt.Errorf("expected unbound CR, got AccessKeyID=%q", observedKey.Status.AccessKeyID)
		}
		if observedKey.Status.PendingImport == nil || observedKey.Status.PendingImport.AccessKeyID == "" {
			return fmt.Errorf("waiting for status.pendingImport: %+v", observedKey.Status)
		}
		return nil
	})
	importedID := observedKey.Status.PendingImport.AccessKeyID

	// Simulate Kubernetes namespace termination: Namespace enters Terminating, Secret (no finalizer)
	// is removed immediately, and the GarageAccessKey receives a DeletionTimestamp.
	var namespace corev1.Namespace
	if err := c.Get(ctx, client.ObjectKey{Name: ns}, &namespace); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &namespace); err != nil {
		t.Fatal(err)
	}
	var secret corev1.Secret
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: key.Spec.SecretName}, &secret); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &secret); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &observedKey); err != nil {
		t.Fatal(err)
	}

	// Controller must verify the digest from status.pendingImport, delete the Garage key,
	// clear pendingImport, and release the CR finalizer cleanly inside the Terminating namespace.
	eventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageAccessKey
		err := c.Get(ctx, client.ObjectKeyFromObject(key), &cur)
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("waiting for GarageAccessKey removal (status=%+v finalizers=%v): %w", cur.Status, cur.Finalizers, err)
		}
		if _, _, gErr := baseGarage.GetKeyInfo(ctx, importedID, ""); !errors.Is(gErr, garage.ErrNoSuchAccessKey) {
			return fmt.Errorf("expected Garage key %q deleted: %w", importedID, gErr)
		}
		return nil
	})
}
