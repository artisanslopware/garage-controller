package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type fakeManager struct {
	ctrlmanager.Manager
	elected chan struct{}
	started chan struct{}
}

func (m *fakeManager) Elected() <-chan struct{} {
	return m.elected
}

func (m *fakeManager) Start(ctx context.Context) error {
	close(m.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestNewScheme(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatalf("newScheme() error = %v", err)
	}

	want := v1alpha1.GroupVersion.WithKind("GarageBucket")
	known, _, err := apiScheme.ObjectKinds(&v1alpha1.GarageBucket{})
	if err != nil {
		t.Fatalf("ObjectKinds() error = %v", err)
	}
	if len(known) != 1 || known[0] != want {
		t.Fatalf("GarageBucket kinds = %v, want [%v]", known, want)
	}
}

func TestActivateRejectsMissingGarageClient(t *testing.T) {
	if err := (&Controller{}).Activate(nil, AccessKeyDefaults{}); err == nil {
		t.Fatal("accepted nil Garage client")
	}
}

func TestNew(t *testing.T) {
	gv := v1alpha1.GroupVersion
	version := metav1.GroupVersionForDiscovery{GroupVersion: gv.String(), Version: gv.Version}
	discovery := map[string]any{
		"/api":  metav1.APIVersions{Versions: []string{"v1"}},
		"/apis": metav1.APIGroupList{Groups: []metav1.APIGroup{{Name: gv.Group, Versions: []metav1.GroupVersionForDiscovery{version}, PreferredVersion: version}}},
		"/apis/" + gv.String(): metav1.APIResourceList{GroupVersion: gv.String(), APIResources: []metav1.APIResource{
			{Name: "garagebuckets", Kind: "GarageBucket", Namespaced: true},
			{Name: "garageaccesskeys", Kind: "GarageAccessKey", Namespaced: true},
			{Name: "garagelayouts", Kind: "GarageLayout"},
			{Name: "garagebucketpermissions", Kind: "GarageBucketPermission", Namespaced: true},
		}},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		response, ok := discovery[req.URL.Path]
		if !ok {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()

	if c, err := New(t.Context(), &rest.Config{Host: server.URL}, slog.Default(), Options{}); err != nil {
		t.Fatalf("New() error = %v", err)
	} else if c.reconcileInterval != defaultReconcileInterval {
		t.Fatalf("default reconcileInterval = %v, want %v", c.reconcileInterval, defaultReconcileInterval)
	}
	if c, err := New(t.Context(), &rest.Config{Host: server.URL}, slog.Default(), Options{MetricsBindAddress: "127.0.0.1:0", ReconcileInterval: 15 * time.Minute}); err != nil {
		t.Fatalf("New(metrics) error = %v", err)
	} else if c.reconcileInterval != 15*time.Minute {
		t.Fatalf("reconcileInterval = %v, want %v", c.reconcileInterval, 15*time.Minute)
	}
}

func TestRunObservesCredentialsAfterCacheSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fake := &fakeManager{elected: make(chan struct{}), started: make(chan struct{})}
	controller := &Controller{manager: fake}
	stopped := errors.New("credential changed")
	done := make(chan error, 1)
	go func() {
		done <- controller.Run(ctx, func(context.Context) error {
			select {
			case <-fake.elected:
				return stopped
			default:
				return errors.New("observed credentials before cache sync")
			}
		})
	}()
	select {
	case <-fake.started:
		close(fake.elected)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-done; !errors.Is(err, stopped) {
		t.Fatal(err)
	}
}

func TestRunCancelsWhileCachesAreSyncing(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fake := &fakeManager{elected: make(chan struct{}), started: make(chan struct{})}
	controller := &Controller{manager: fake}
	done := make(chan error, 1)
	go func() {
		done <- controller.Run(ctx, func(context.Context) error {
			t.Error("observed credentials before cache sync")
			return nil
		})
	}()
	select {
	case <-fake.started:
		cancel()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestControllerStartupErrorExplainsMissingCRDs(t *testing.T) {
	err := controllerStartupError(errors.New("no matches for kind GarageLayout in groupVersion garage.artisanslopware.github.io/v1alpha1"))
	if err == nil || !strings.Contains(err.Error(), "install the chart CRDs") {
		t.Fatalf("controllerStartupError() = %v", err)
	}
}

func TestLogReadyTransition(t *testing.T) {
	var out bytes.Buffer
	logger := logr.FromSlogHandler(slog.NewJSONHandler(&out, nil)).WithValues("controller", "garagebucket")
	ctx := log.IntoContext(t.Context(), logger)
	conditions := []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionFalse, Reason: "Pending", Message: "private diagnostic"}}
	logReadyTransition(ctx, nil, conditions)
	var entry map[string]any
	if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["controller"] != "garagebucket" || entry["ready"] != "False" || entry["reason"] != "Pending" || strings.Contains(out.String(), "private diagnostic") {
		t.Fatalf("unexpected log: %s", out.String())
	}
	out.Reset()
	next := []metav1.Condition{conditions[0]}
	next[0].Message = "changed diagnostic"
	logReadyTransition(ctx, conditions, next)
	if out.Len() != 0 {
		t.Fatalf("unexpected log: %s", out.String())
	}
	next[0].Reason = "Conflict"
	logReadyTransition(ctx, conditions, next)
	if !strings.Contains(out.String(), "Conflict") {
		t.Fatal("missing reason change")
	}
}

func TestReleaseFinalizerLogsOnlySuccessfulUpdates(t *testing.T) {
	var out bytes.Buffer
	ctx := log.IntoContext(t.Context(), logr.FromSlogHandler(slog.NewJSONHandler(&out, nil)))
	c, _, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	stale := bucket.DeepCopy()
	stale.ResourceVersion = "1"
	if err := releaseFinalizer(ctx, c, stale, garageBucketFinalizer); err == nil {
		t.Fatal("expected update conflict")
	}
	if out.Len() != 0 {
		t.Fatalf("unexpected log: %s", out.String())
	}
	if err := releaseFinalizer(ctx, c, bucket, garageBucketFinalizer); err != nil {
		t.Fatal(err)
	}
	if err := releaseFinalizer(ctx, c, bucket, garageBucketFinalizer); err != nil {
		t.Fatal(err)
	}
	var entry map[string]any
	if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["finalizer"] != garageBucketFinalizer {
		t.Fatalf("unexpected log: %s", out.String())
	}
}

type blockingFinalizerGarage struct {
	garage.Client
	garage.AccessKeyClient
	garage.BucketPermissionClient
	garage.LayoutClient
	keyPresent  bool
	permPresent garage.BucketPermissions
}

func waitForDeadline(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("missing RPC deadline")
	}
	<-ctx.Done()
	return ctx.Err()
}

func (b *blockingFinalizerGarage) DeleteBucket(ctx context.Context, _ string) error {
	return waitForDeadline(ctx)
}

func (b *blockingFinalizerGarage) GetKeyInfo(ctx context.Context, id, _ string) (garage.AccessKey, bool, error) {
	if b.keyPresent {
		return garage.AccessKey{ID: id}, true, nil
	}
	return garage.AccessKey{}, false, waitForDeadline(ctx)
}

func (b *blockingFinalizerGarage) DeleteKey(ctx context.Context, _ string) error {
	return waitForDeadline(ctx)
}

func (b *blockingFinalizerGarage) GetBucketKeyPermissions(ctx context.Context, _, _ string) (garage.BucketPermissions, error) {
	if b.permPresent != (garage.BucketPermissions{}) {
		return b.permPresent, nil
	}
	return garage.BucketPermissions{}, waitForDeadline(ctx)
}

func (b *blockingFinalizerGarage) DenyBucketKey(ctx context.Context, _, _ string, _ garage.BucketPermissions) error {
	return waitForDeadline(ctx)
}

func (b *blockingFinalizerGarage) GetClusterStatus(ctx context.Context) (garage.ClusterStatus, error) {
	return garage.ClusterStatus{}, waitForDeadline(ctx)
}

func TestFinalizerRPCTimeoutHelper(t *testing.T) {
	deletingCtx, cancel := finalizerRPCContext(t.Context(), 0)
	defer cancel()
	deadline, hasDeadline := deletingCtx.Deadline()
	if !hasDeadline {
		t.Fatal("deleting context missing deadline")
	}
	remaining := time.Until(deadline)
	if remaining <= 0 || remaining > defaultFinalizerRPCTimeout+time.Second {
		t.Fatalf("deleting deadline remaining = %s, want within %s", remaining, defaultFinalizerRPCTimeout)
	}
}

func TestFinalizerRPCTimeoutsBoundReconcilers(t *testing.T) {
	const testTimeout = 25 * time.Millisecond

	assertTimeout := func(t *testing.T, c client.Client, r reconcile.Reconciler, obj client.Object, finalizer, wantReason string, conditions func(client.Object) []metav1.Condition) {
		t.Helper()
		key := client.ObjectKeyFromObject(obj)
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Reconcile() error = %v, want DeadlineExceeded", err)
		}
		if err := c.Get(t.Context(), key, obj); err != nil {
			t.Fatal(err)
		}
		if !controllerutil.ContainsFinalizer(obj, finalizer) {
			t.Fatalf("finalizer %q removed on timeout", finalizer)
		}
		if wantReason != "" {
			if cond := meta.FindStatusCondition(conditions(obj), readyConditionType); cond == nil || cond.Reason != wantReason {
				t.Fatalf("condition = %#v, want %s", cond, wantReason)
			}
		}
	}

	t.Run("GarageBucket", func(t *testing.T) {
		c, _, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
		r := &GarageBucketReconciler{Client: c, APIReader: c, Garage: &blockingFinalizerGarage{}, FinalizerRPCTimeout: testTimeout}
		assertTimeout(t, c, r, bucket, garageBucketFinalizer, "BucketDeleteFailed", func(o client.Object) []metav1.Condition {
			return o.(*v1alpha1.GarageBucket).Status.Conditions
		})
	})

	t.Run("GarageAccessKey", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			keyPresent bool
			wantReason string
		}{
			{name: "observe timeout", wantReason: "ObservationFailed"},
			{name: "delete timeout", keyPresent: true, wantReason: "DeletionFailed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newAccessKeyFixture(t)
				var key v1alpha1.GarageAccessKey
				if err := f.Get(t.Context(), f.request.NamespacedName, &key); err != nil {
					t.Fatal(err)
				}
				controllerutil.AddFinalizer(&key, keyFinalizer)
				if err := f.Update(t.Context(), &key); err != nil {
					t.Fatal(err)
				}
				key.Status.AccessKeyID = "GK0123456789abcdef01234567"
				if err := f.Status().Update(t.Context(), &key); err != nil {
					t.Fatal(err)
				}
				if err := f.Delete(t.Context(), &key); err != nil {
					t.Fatal(err)
				}
				r := &GarageAccessKeyReconciler{Client: f.Client, APIReader: f.Client, Garage: &blockingFinalizerGarage{keyPresent: tc.keyPresent}, FinalizerRPCTimeout: testTimeout}
				assertTimeout(t, f.Client, r, &key, keyFinalizer, tc.wantReason, func(o client.Object) []metav1.Condition {
					return o.(*v1alpha1.GarageAccessKey).Status.Conditions
				})
			})
		}
	})

	t.Run("GarageBucketPermission", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			permPresent garage.BucketPermissions
			wantReason  string
		}{
			{name: "observe timeout", wantReason: "GarageAPIError"},
			{name: "deny timeout", permPresent: garage.BucketPermissions{Read: true}, wantReason: "RevokeFailed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newPermissionFixture(t)
				var perm v1alpha1.GarageBucketPermission
				if err := f.Get(t.Context(), f.req.NamespacedName, &perm); err != nil {
					t.Fatal(err)
				}
				controllerutil.AddFinalizer(&perm, permissionFinalizer)
				if err := f.Update(t.Context(), &perm); err != nil {
					t.Fatal(err)
				}
				perm.Status.BucketID, perm.Status.AccessKeyID, perm.Status.Owned = "bucket-id", "key-id", grants{Read: true}
				if err := f.Status().Update(t.Context(), &perm); err != nil {
					t.Fatal(err)
				}
				if err := f.Delete(t.Context(), &perm); err != nil {
					t.Fatal(err)
				}
				r := &GarageBucketPermissionReconciler{Client: f.Client, APIReader: f.Client, Garage: &blockingFinalizerGarage{permPresent: tc.permPresent}, FinalizerRPCTimeout: testTimeout}
				assertTimeout(t, f.Client, r, &perm, permissionFinalizer, tc.wantReason, func(o client.Object) []metav1.Condition {
					return o.(*v1alpha1.GarageBucketPermission).Status.Conditions
				})
			})
		}
	})

	t.Run("GarageLayout", func(t *testing.T) {
		now := metav1.Now()
		layout := newGarageLayout()
		layout.Finalizers = []string{garageLayoutFinalizer}
		layout.DeletionTimestamp = &now
		layout.Status.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
			Writer:      v1alpha1.GarageLayoutIntentWriterController,
			ResourceUID: string(layout.UID),
			Generation:  layout.Generation,
			BaseVersion: 1,
			Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
			Action:      v1alpha1.GarageLayoutIntentActionStage,
			Assignment:  v1alpha1.GarageLayoutAssignment{ID: layoutNodeIDForControllerTests, Zone: "dc1"},
		}
		c := newLayoutTestClient(t, layout)
		r := &GarageLayoutReconciler{Client: c, APIReader: c, Layout: &blockingFinalizerGarage{}, FinalizerRPCTimeout: testTimeout}
		assertTimeout(t, c, r, layout, garageLayoutFinalizer, "GarageUnavailable", func(o client.Object) []metav1.Condition {
			return o.(*v1alpha1.GarageLayout).Status.Conditions
		})
	})
}

func assertJitteredRequeue(t *testing.T, got, base time.Duration) {
	t.Helper()
	if base <= time.Second {
		if got != time.Second {
			t.Fatalf("RequeueAfter = %v, want %v", got, time.Second)
		}
		return
	}
	low := max(time.Duration(float64(base)*(1-reconcileJitterFraction)), time.Second)
	high := time.Duration(float64(base) * (1 + reconcileJitterFraction))
	if got < low || got > high {
		t.Fatalf("RequeueAfter = %v, want within [%v, %v] (base %v)", got, low, high, base)
	}
}

func TestCustomReconcileIntervalAppliedByReconcilers(t *testing.T) {
	const customInterval = 15 * time.Minute

	t.Run("GarageBucket", func(t *testing.T) {
		c, bucket := newActiveBucket(t, "bucket-id")
		g := &fakeGarageClient{bucket: garage.Bucket{ID: "bucket-id", GlobalAliases: []string{"logs"}}}
		r := &GarageBucketReconciler{Client: c, APIReader: c, Garage: g, ReconcileInterval: customInterval}
		res, err := r.Reconcile(t.Context(), reconcileRequest(bucket))
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, customInterval)
	})

	t.Run("GarageAccessKey", func(t *testing.T) {
		f := newAccessKeyFixture(t)
		f.run(t, 4)
		r := &GarageAccessKeyReconciler{
			Client:            f.Client,
			APIReader:         f.Client,
			Garage:            &f.keys,
			Recorder:          f.recorder,
			ReconcileInterval: customInterval,
		}
		res, err := r.Reconcile(t.Context(), f.request)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, customInterval)
	})

	t.Run("GarageBucketPermission", func(t *testing.T) {
		f := newPermissionFixture(t)
		f.run(t, 2)
		r := &GarageBucketPermissionReconciler{
			Client:            f.Client,
			APIReader:         f.Client,
			Garage:            f,
			ReconcileInterval: customInterval,
		}
		res, err := r.Reconcile(t.Context(), f.req)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, customInterval)
	})

	t.Run("GarageLayout", func(t *testing.T) {
		layout := newGarageLayout()
		layout.Status.Version = int64PtrForControllerTests(1)
		layout.Status.NodeID = layoutNodeIDForControllerTests
		layout.Status.Owned = true
		c := newLayoutTestClient(t, layout)
		g := &fakeLayoutClient{
			status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
			layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}, StagedRoleChanges: []garage.LayoutRoleChange{}},
		}
		r := &GarageLayoutReconciler{Client: c, APIReader: c, Layout: g, ReconcileInterval: customInterval}
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, customInterval)
	})
}

func TestReconcileScheduleJitter(t *testing.T) {
	t.Run("clamps at 1s and stays within bounds", func(t *testing.T) {
		for _, base := range []time.Duration{time.Second, 2 * time.Second, blockedReconcileInterval, defaultReconcileInterval} {
			for range 64 {
				res, err := scheduleDriftCheck().result(base)
				if err != nil {
					t.Fatal(err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, base)
			}
		}
		for _, base := range []time.Duration{time.Second, time.Minute, defaultReconcileInterval} {
			for range 64 {
				res, err := scheduleBlocked().result(base)
				if err != nil {
					t.Fatal(err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, effectiveBlockedReconcileInterval(base))
			}
		}
	})

	t.Run("spreads drift and blocked intervals across samples", func(t *testing.T) {
		seen := make(map[time.Duration]struct{})
		for range 32 {
			res, err := scheduleDriftCheck().result(defaultReconcileInterval)
			if err != nil {
				t.Fatal(err)
			}
			assertJitteredRequeue(t, res.RequeueAfter, defaultReconcileInterval)
			seen[res.RequeueAfter] = struct{}{}
		}
		if len(seen) < 2 {
			t.Fatalf("expected jittered drift intervals to vary, got %v", seen)
		}
	})

	t.Run("never jitters explicit delays or immediate transitions", func(t *testing.T) {
		for _, d := range []time.Duration{250 * time.Millisecond, time.Second, pendingImportGracePeriod, 2 * time.Minute} {
			for range 16 {
				res, err := scheduleAfter(d).result(defaultReconcileInterval)
				if err != nil || res.RequeueAfter != d {
					t.Fatalf("scheduleAfter(%v) = (%v, %v)", d, res, err)
				}
			}
		}
		res, err := scheduleImmediate().result(defaultReconcileInterval)
		if err != nil || res != immediateRequeue {
			t.Fatalf("scheduleImmediate() = (%v, %v)", res, err)
		}
	})

	t.Run("jitters drift interval before capping at deadline", func(t *testing.T) {
		seen := make(map[time.Duration]struct{})
		for range 32 {
			res, err := scheduleDriftCheckBefore(90 * 24 * time.Hour).result(defaultReconcileInterval)
			if err != nil {
				t.Fatal(err)
			}
			assertJitteredRequeue(t, res.RequeueAfter, defaultReconcileInterval)
			seen[res.RequeueAfter] = struct{}{}
		}
		if len(seen) < 2 {
			t.Fatalf("expected distant deadline drift intervals to vary, got %v", seen)
		}
		for range 32 {
			deadline := 2 * time.Minute
			res, err := scheduleDriftCheckBefore(deadline).result(defaultReconcileInterval)
			if err != nil || res.RequeueAfter != deadline {
				t.Fatalf("scheduleDriftCheckBefore(%v) = (%v, %v)", deadline, res, err)
			}
		}
	})
}

func TestEffectiveReconcileIntervals(t *testing.T) {
	for _, tc := range []struct {
		configured  time.Duration
		wantReady   time.Duration
		wantBlocked time.Duration
	}{
		{0, time.Hour, 5 * time.Minute},
		{24 * time.Hour, 24 * time.Hour, 5 * time.Minute},
		{15 * time.Minute, 15 * time.Minute, 5 * time.Minute},
		{5 * time.Minute, 5 * time.Minute, 5 * time.Minute},
		{time.Minute, time.Minute, time.Minute},
		{time.Second, time.Second, time.Second},
	} {
		if got := effectiveReconcileInterval(tc.configured); got != tc.wantReady {
			t.Fatalf("effectiveReconcileInterval(%v) = %v, want %v", tc.configured, got, tc.wantReady)
		}
		if got := effectiveBlockedReconcileInterval(tc.configured); got != tc.wantBlocked {
			t.Fatalf("effectiveBlockedReconcileInterval(%v) = %v, want %v", tc.configured, got, tc.wantBlocked)
		}
	}
}

func TestCustomReconcileIntervalAppliesReadyAndBlockedCaps(t *testing.T) {
	for _, tc := range []struct {
		name        string
		configured  time.Duration
		wantBlocked time.Duration
	}{
		{"default", 0, blockedReconcileInterval},
		{"longer than blocked cap", 24 * time.Hour, blockedReconcileInterval},
		{"equal to blocked cap", 5 * time.Minute, 5 * time.Minute},
		{"shorter than blocked cap", time.Minute, time.Minute},
		{"one second", time.Second, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("GarageBucket blocked lifecycle deletion", func(t *testing.T) {
				kubeClient, bucket := newActiveBucket(t, "bucket-1")
				bucket.Spec.DeletionPolicy = v1alpha1.GarageBucketDeletionPolicyRetain
				controllerutil.AddFinalizer(bucket, garageBucketFinalizer)
				controllerutil.AddFinalizer(bucket, garageBucketLifecycleFinalizer)
				if err := kubeClient.Update(t.Context(), bucket); err != nil {
					t.Fatal(err)
				}
				bucket.Status.OwnedLifecycle = true
				if err := kubeClient.Status().Update(t.Context(), bucket); err != nil {
					t.Fatal(err)
				}
				if err := kubeClient.Delete(t.Context(), bucket); err != nil {
					t.Fatal(err)
				}

				days := int64(30)
				garageClient := &fakeGarageClient{
					buckets: map[string]garage.Bucket{
						"bucket-1": {
							ID:             "bucket-1",
							GlobalAliases:  []string{"logs"},
							LifecycleRules: []garage.BucketLifecycleRule{{ID: "expire-logs", Enabled: true, Expiration: &garage.BucketLifecycleExpiration{Days: &days}}},
						},
					},
					ignoreLifecycleWrite: true,
				}
				r := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, ReconcileInterval: tc.configured}
				res, err := r.Reconcile(t.Context(), reconcileRequest(bucket))
				if err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, tc.wantBlocked)
			})

			t.Run("GarageAccessKey blocked SecretForbidden", func(t *testing.T) {
				f := newAccessKeyFixture(t)
				f.forbidGet = true
				r := &GarageAccessKeyReconciler{
					Client:            f.Client,
					APIReader:         f.Client,
					Garage:            &f.keys,
					Recorder:          f.recorder,
					ReconcileInterval: tc.configured,
				}
				res, err := r.Reconcile(t.Context(), f.request)
				if err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, tc.wantBlocked)
			})

			t.Run("GarageAccessKey preserves ImportUnconfirmed grace period", func(t *testing.T) {
				f := newAccessKeyFixture(t)
				f.run(t, 3)
				f.keys.importErr = garage.ErrKeyAlreadyExists
				r := &GarageAccessKeyReconciler{
					Client:            f.Client,
					APIReader:         f.Client,
					Garage:            &f.keys,
					Recorder:          f.recorder,
					ReconcileInterval: tc.configured,
				}
				res, err := r.Reconcile(t.Context(), f.request)
				if err != nil || res != (ctrl.Result{RequeueAfter: pendingImportGracePeriod}) {
					t.Fatalf("Reconcile() = (%v, %v), want RequeueAfter=%v", res, err, pendingImportGracePeriod)
				}
			})

			t.Run("GarageBucketPermission blocked OwnershipConflict", func(t *testing.T) {
				f := newPermissionFixture(t)
				f.actual = grants{Read: true}
				f.run(t, 1)
				r := &GarageBucketPermissionReconciler{
					Client:            f.Client,
					APIReader:         f.Client,
					Garage:            f,
					ReconcileInterval: tc.configured,
				}
				res, err := r.Reconcile(t.Context(), f.req)
				if err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, tc.wantBlocked)
			})

			t.Run("GarageLayout blocked ownership conflict", func(t *testing.T) {
				layout := newGarageLayout()
				c := newLayoutTestClient(t, layout)
				g := &fakeLayoutClient{
					status: garage.ClusterStatus{LayoutVersion: 1, Nodes: []garage.Node{{ID: layoutNodeIDForControllerTests, IsUp: true}}},
					layout: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{{ID: layoutNodeIDForControllerTests, Zone: "dc1", Tags: []string{"storage"}, Capacity: uint64PtrForControllerTests(107374182400)}}, StagedRoleChanges: []garage.LayoutRoleChange{}},
				}
				r := &GarageLayoutReconciler{Client: c, APIReader: c, Layout: g, ReconcileInterval: tc.configured}
				res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster"}})
				if err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				assertJitteredRequeue(t, res.RequeueAfter, tc.wantBlocked)
			})
		})
	}
}

func TestReconcilersRequireAPIReader(t *testing.T) {
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "example"}}
	for _, tc := range []struct {
		name string
		fn   func() (ctrl.Result, error)
	}{
		{"GarageBucket", func() (ctrl.Result, error) { return (&GarageBucketReconciler{}).Reconcile(t.Context(), req) }},
		{"GarageAccessKey", func() (ctrl.Result, error) { return (&GarageAccessKeyReconciler{}).Reconcile(t.Context(), req) }},
		{"GarageBucketPermission", func() (ctrl.Result, error) { return (&GarageBucketPermissionReconciler{}).Reconcile(t.Context(), req) }},
		{"GarageLayout", func() (ctrl.Result, error) { return (&GarageLayoutReconciler{}).Reconcile(t.Context(), req) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.fn(); err == nil || !strings.Contains(err.Error(), "API reader is required") {
				t.Fatalf("Reconcile() err = %v, want missing API reader error", err)
			}
		})
	}
}
