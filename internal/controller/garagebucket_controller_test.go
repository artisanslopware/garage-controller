package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type fakeGarageClient struct {
	buckets               map[string]garage.Bucket
	bucket                garage.Bucket
	err                   error
	createBucket          garage.Bucket
	createErr             error
	createCalls           int
	createdGlobalAlias    string
	onCreate              func(alias string)
	addAliasErr           error
	addAliasCalls         int
	addedGlobalAlias      string
	onAddAlias            func(bucketID, alias string)
	removeAliasErr        error
	removeAliasCalls      int
	removedGlobalAlias    string
	onRemoveAlias         func(bucketID, alias string)
	updateErr             error
	updateCalls           int
	lastUpdate            garage.BucketUpdate
	ignoreLifecycleWrite  bool
	echoLifecycleOnly     bool
	addLocalAliasErr      error
	addLocalAliasCalls    int
	onAddLocalAlias       func(bucketID, accessKeyID, alias string)
	removeLocalAliasErr   error
	removeLocalAliasCalls int
	deleteErr             error
	deleteCalls           int
	deletedBucketIDs      []string
	onDelete              func(bucketID string)
	getReferences         []garage.BucketReference
}

type recordedEvent struct {
	eventType string
	reason    string
	message   string
}

type fakeEventRecorder struct {
	events []recordedEvent
}

func (r *fakeEventRecorder) Eventf(_ runtime.Object, _ runtime.Object, eventType, reason, _ string, note string, args ...interface{}) {
	r.events = append(r.events, recordedEvent{eventType: eventType, reason: reason, message: fmt.Sprintf(note, args...)})
}

func (r *fakeEventRecorder) AnnotatedEventf(_ runtime.Object, _ runtime.Object, _ map[string]string, eventType, reason, _ string, note string, args ...interface{}) {
	r.Eventf(nil, nil, eventType, reason, "", note, args...)
}

type conflictStatusClient struct {
	client.Client
	conflicts     int
	statusUpdates int
	onConflict    func()
	statusErr     error
}

func (c *conflictStatusClient) Status() client.SubResourceWriter {
	return &conflictStatusWriter{
		SubResourceWriter: c.Client.Status(),
		client:            c,
	}
}

type conflictStatusWriter struct {
	client.SubResourceWriter
	client *conflictStatusClient
}

func (w *conflictStatusWriter) Update(ctx context.Context, object client.Object, opts ...client.SubResourceUpdateOption) error {
	if w.client.statusErr != nil {
		return w.client.statusErr
	}
	if w.client.conflicts > 0 {
		w.client.conflicts--
		if w.client.onConflict != nil {
			w.client.onConflict()
		}
		return apierrors.NewConflict(schema.GroupResource{Group: "garage.artisanslopware.github.io", Resource: "garagebuckets"}, object.GetName(), errors.New("injected conflict"))
	}
	w.client.statusUpdates++
	return w.SubResourceWriter.Update(ctx, object, opts...)
}

func (f *fakeGarageClient) GetBucketInfo(_ context.Context, reference garage.BucketReference) (garage.Bucket, error) {
	f.getReferences = append(f.getReferences, reference)
	if f.err != nil {
		return garage.Bucket{}, f.err
	}
	if f.buckets != nil {
		for _, b := range f.buckets {
			if (reference.ID != "" && b.ID == reference.ID) || (reference.GlobalAlias != "" && slices.Contains(b.GlobalAliases, reference.GlobalAlias)) {
				return cloneGarageBucket(b), nil
			}
		}
		return garage.Bucket{}, noSuchBucketErr()
	}
	if reference.ID != "" {
		return cloneGarageBucket(f.bucket), nil
	}
	return garage.Bucket{}, noSuchBucketErr()
}

func (f *fakeGarageClient) CreateBucket(_ context.Context, globalAlias string) (garage.Bucket, error) {
	f.createCalls++
	f.createdGlobalAlias = globalAlias
	if f.onCreate != nil {
		f.onCreate(globalAlias)
	}
	if f.createErr != nil {
		return garage.Bucket{}, f.createErr
	}
	if f.buckets == nil {
		f.buckets = make(map[string]garage.Bucket)
	}
	for _, existing := range f.buckets {
		if slices.Contains(existing.GlobalAliases, globalAlias) {
			return garage.Bucket{}, garage.ErrBucketAlreadyExists
		}
	}
	created := f.createBucket
	if created.ID == "" {
		created.ID = fmt.Sprintf("created-bucket-%d", f.createCalls)
	}
	if len(created.GlobalAliases) == 0 {
		created.GlobalAliases = []string{globalAlias}
	}
	f.buckets[created.ID] = cloneGarageBucket(created)
	return cloneGarageBucket(created), nil
}

func (f *fakeGarageClient) AddBucketAlias(_ context.Context, bucketID, globalAlias string) (garage.Bucket, error) {
	f.addAliasCalls++
	f.addedGlobalAlias = globalAlias
	if f.onAddAlias != nil {
		f.onAddAlias(bucketID, globalAlias)
	}
	if f.addAliasErr != nil {
		return garage.Bucket{}, f.addAliasErr
	}
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, noSuchBucketErr()
	}
	for _, existing := range f.buckets {
		if existing.ID != bucketID && slices.Contains(existing.GlobalAliases, globalAlias) {
			return garage.Bucket{}, fmt.Errorf("%w: %w", garage.ErrBucketAlreadyExists, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidRequest",
				Definitive: true,
			})
		}
	}
	if !slices.Contains(b.GlobalAliases, globalAlias) {
		b.GlobalAliases = append(b.GlobalAliases, globalAlias)
		f.buckets[bucketID] = b
	}
	return cloneGarageBucket(b), nil
}

func (f *fakeGarageClient) RemoveBucketAlias(_ context.Context, bucketID, globalAlias string) (garage.Bucket, error) {
	f.removeAliasCalls++
	f.removedGlobalAlias = globalAlias
	if f.onRemoveAlias != nil {
		f.onRemoveAlias(bucketID, globalAlias)
	}
	if f.removeAliasErr != nil {
		return garage.Bucket{}, f.removeAliasErr
	}
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, noSuchBucketErr()
	}
	idx := slices.Index(b.GlobalAliases, globalAlias)
	if idx < 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusInternalServerError, Status: "500 Internal Server Error", Code: "InternalError", Definitive: true}
	}
	if len(b.GlobalAliases) == 1 && len(b.LocalAliases) == 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusBadRequest, Status: "400 Bad Request", Code: "InvalidRequest", Definitive: true}
	}
	b.GlobalAliases = slices.Delete(b.GlobalAliases, idx, idx+1)
	f.buckets[bucketID] = b
	return cloneGarageBucket(b), nil
}

func (f *fakeGarageClient) UpdateBucket(_ context.Context, bucketID string, update garage.BucketUpdate) (garage.Bucket, error) {
	f.updateCalls++
	f.lastUpdate = update
	if f.updateErr != nil {
		return garage.Bucket{}, f.updateErr
	}
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, noSuchBucketErr()
	}
	if f.ignoreLifecycleWrite {
		update.LifecycleRules = nil
		applyTestBucketUpdate(&b, update)
		f.buckets[bucketID] = b
		return cloneGarageBucket(b), nil
	}
	if f.echoLifecycleOnly {
		echoed := cloneGarageBucket(b)
		applyTestBucketUpdate(&echoed, update)
		update.LifecycleRules = nil
		applyTestBucketUpdate(&b, update)
		f.buckets[bucketID] = b
		return echoed, nil
	}
	applyTestBucketUpdate(&b, update)
	f.buckets[bucketID] = b
	return cloneGarageBucket(b), nil
}

func (f *fakeGarageClient) AddBucketLocalAlias(_ context.Context, bucketID, accessKeyID, localAlias string) (garage.Bucket, error) {
	f.addLocalAliasCalls++
	if f.onAddLocalAlias != nil {
		f.onAddLocalAlias(bucketID, accessKeyID, localAlias)
	}
	if f.addLocalAliasErr != nil {
		return garage.Bucket{}, f.addLocalAliasErr
	}
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, noSuchBucketErr()
	}
	entry := garage.LocalAlias{AccessKeyID: accessKeyID, Alias: localAlias}
	for _, existing := range f.buckets {
		if existing.ID != bucketID && slices.Contains(existing.LocalAliases, entry) {
			return garage.Bucket{}, fmt.Errorf("%w: %w", garage.ErrBucketAlreadyExists, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidRequest",
				Definitive: true,
			})
		}
	}
	if !slices.Contains(b.LocalAliases, entry) {
		b.LocalAliases = append(b.LocalAliases, entry)
		f.buckets[bucketID] = b
	}
	return cloneGarageBucket(b), nil
}

func (f *fakeGarageClient) RemoveBucketLocalAlias(_ context.Context, bucketID, accessKeyID, localAlias string) (garage.Bucket, error) {
	f.removeLocalAliasCalls++
	if f.removeLocalAliasErr != nil {
		return garage.Bucket{}, f.removeLocalAliasErr
	}
	b, ok := f.buckets[bucketID]
	if !ok {
		return garage.Bucket{}, noSuchBucketErr()
	}
	entry := garage.LocalAlias{AccessKeyID: accessKeyID, Alias: localAlias}
	idx := slices.Index(b.LocalAliases, entry)
	if idx < 0 {
		return garage.Bucket{}, &garage.APIError{StatusCode: http.StatusInternalServerError, Status: "500 Internal Server Error", Code: "InternalError", Definitive: true}
	}
	b.LocalAliases = slices.Delete(b.LocalAliases, idx, idx+1)
	f.buckets[bucketID] = b
	return cloneGarageBucket(b), nil
}

func (f *fakeGarageClient) DeleteBucket(_ context.Context, bucketID string) error {
	f.deleteCalls++
	f.deletedBucketIDs = append(f.deletedBucketIDs, bucketID)
	if f.onDelete != nil {
		f.onDelete(bucketID)
	}
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if f.buckets != nil {
		if _, ok := f.buckets[bucketID]; !ok {
			return noSuchBucketErr()
		}
		delete(f.buckets, bucketID)
	}
	return nil
}

func cloneGarageBucket(b garage.Bucket) garage.Bucket {
	return garage.Bucket{
		ID:            b.ID,
		GlobalAliases: slices.Clone(b.GlobalAliases),
		LocalAliases:  slices.Clone(b.LocalAliases),
		Quotas: garage.BucketQuotas{
			MaxSize:    copyPtr(b.Quotas.MaxSize),
			MaxObjects: copyPtr(b.Quotas.MaxObjects),
		},
		WebsiteAccess:  b.WebsiteAccess,
		WebsiteConfig:  cloneTestWebsiteConfig(b.WebsiteConfig),
		CORSRules:      cloneTestCORSRules(b.CORSRules),
		LifecycleRules: cloneTestLifecycleRules(b.LifecycleRules),
	}
}

func applyTestBucketUpdate(b *garage.Bucket, update garage.BucketUpdate) {
	if update.Quotas != nil {
		b.Quotas = garage.BucketQuotas{
			MaxSize:    copyPtr(update.Quotas.MaxSize),
			MaxObjects: copyPtr(update.Quotas.MaxObjects),
		}
	}
	if update.WebsiteAccess != nil {
		if update.WebsiteAccess.Enabled {
			b.WebsiteAccess = true
			var rules []garage.BucketWebsiteRoutingRule
			if update.WebsiteAccess.RoutingRules != nil {
				rules = make([]garage.BucketWebsiteRoutingRule, len(*update.WebsiteAccess.RoutingRules))
				for i, r := range *update.WebsiteAccess.RoutingRules {
					code := ptr.Deref(r.Redirect.HTTPRedirectCode, 302)
					r.Redirect.HTTPRedirectCode = &code
					rules[i] = r
				}
			} else if b.WebsiteConfig != nil {
				rules = b.WebsiteConfig.RoutingRules
			}
			b.WebsiteConfig = cloneTestWebsiteConfig(&garage.BucketWebsiteConfig{
				IndexDocument: ptr.Deref(update.WebsiteAccess.IndexDocument, ""),
				ErrorDocument: copyPtr(update.WebsiteAccess.ErrorDocument),
				RoutingRules:  rules,
			})
		} else {
			b.WebsiteAccess = false
			b.WebsiteConfig = nil
		}
	}
	if update.CORSRules != nil {
		b.CORSRules = cloneTestCORSRules(*update.CORSRules)
	}
	if update.LifecycleRules != nil {
		b.LifecycleRules = cloneTestLifecycleRules(*update.LifecycleRules)
	}
}

func cloneTestWebsiteConfig(cfg *garage.BucketWebsiteConfig) *garage.BucketWebsiteConfig {
	if cfg == nil {
		return nil
	}
	rules := make([]garage.BucketWebsiteRoutingRule, len(cfg.RoutingRules))
	for i, r := range cfg.RoutingRules {
		var cond *garage.BucketWebsiteCondition
		if r.Condition != nil {
			cond = &garage.BucketWebsiteCondition{
				HTTPErrorCodeReturnedEquals: copyPtr(r.Condition.HTTPErrorCodeReturnedEquals),
				KeyPrefixEquals:             copyPtr(r.Condition.KeyPrefixEquals),
			}
		}
		rules[i] = garage.BucketWebsiteRoutingRule{
			Condition: cond,
			Redirect: garage.BucketWebsiteRedirect{
				HostName:             r.Redirect.HostName,
				Protocol:             r.Redirect.Protocol,
				HTTPRedirectCode:     copyPtr(r.Redirect.HTTPRedirectCode),
				ReplaceKeyPrefixWith: copyPtr(r.Redirect.ReplaceKeyPrefixWith),
				ReplaceKeyWith:       copyPtr(r.Redirect.ReplaceKeyWith),
			},
		}
	}
	return &garage.BucketWebsiteConfig{
		IndexDocument: cfg.IndexDocument,
		ErrorDocument: copyPtr(cfg.ErrorDocument),
		RoutingRules:  rules,
	}
}

func cloneTestCORSRules(rules []garage.BucketCORSRule) []garage.BucketCORSRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]garage.BucketCORSRule, len(rules))
	for i, r := range rules {
		out[i] = garage.BucketCORSRule{
			ID:             r.ID,
			MaxAgeSeconds:  copyPtr(r.MaxAgeSeconds),
			AllowedOrigins: slices.Clone(r.AllowedOrigins),
			AllowedMethods: slices.Clone(r.AllowedMethods),
			AllowedHeaders: slices.Clone(r.AllowedHeaders),
			ExposeHeaders:  slices.Clone(r.ExposeHeaders),
		}
	}
	return out
}

func cloneTestLifecycleRules(rules []garage.BucketLifecycleRule) []garage.BucketLifecycleRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]garage.BucketLifecycleRule, len(rules))
	for i, r := range rules {
		var filter *garage.BucketLifecycleFilter
		if r.Filter != nil {
			filter = &garage.BucketLifecycleFilter{
				Prefix:                copyPtr(r.Filter.Prefix),
				ObjectSizeGreaterThan: copyPtr(r.Filter.ObjectSizeGreaterThan),
				ObjectSizeLessThan:    copyPtr(r.Filter.ObjectSizeLessThan),
			}
		}
		var expiration *garage.BucketLifecycleExpiration
		if r.Expiration != nil {
			expiration = &garage.BucketLifecycleExpiration{
				Days: copyPtr(r.Expiration.Days),
				Date: r.Expiration.Date,
			}
		}
		var abortMPU *garage.BucketLifecycleAbortIncompleteMPU
		if r.AbortIncompleteMultipartUpload != nil {
			copied := *r.AbortIncompleteMultipartUpload
			abortMPU = &copied
		}
		out[i] = garage.BucketLifecycleRule{
			ID:                             r.ID,
			Enabled:                        r.Enabled,
			Filter:                         filter,
			Expiration:                     expiration,
			AbortIncompleteMultipartUpload: abortMPU,
		}
	}
	return out
}

func noSuchBucketErr() error {
	return garage.ErrNoSuchBucket
}

func driveBucketReconcile(t *testing.T, reconciler *GarageBucketReconciler, req ctrl.Request, maxPasses int) ctrl.Result {
	t.Helper()
	for range maxPasses {
		result, err := reconciler.Reconcile(context.Background(), req)
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if result != immediateRequeue {
			return result
		}
	}
	t.Fatalf("Reconcile() did not settle within %d passes", maxPasses)
	return ctrl.Result{}
}

func TestBucketUpdatePredicateFiltersStatusOnlyUpdates(t *testing.T) {
	base := &v1alpha1.GarageBucket{}
	base.Generation = 1
	statusOnly := base.DeepCopy()
	statusOnly.Status.BucketID = "b1"
	if bucketUpdate(event.UpdateEvent{ObjectOld: base, ObjectNew: statusOnly}) {
		t.Fatal("status-only update should be filtered")
	}

	specChanged := base.DeepCopy()
	specChanged.Generation = 2
	if !bucketUpdate(event.UpdateEvent{ObjectOld: base, ObjectNew: specChanged}) {
		t.Fatal("generation change should trigger reconcile")
	}

	finalizerChanged := base.DeepCopy()
	finalizerChanged.Finalizers = []string{garageBucketFinalizer}
	if !bucketUpdate(event.UpdateEvent{ObjectOld: base, ObjectNew: finalizerChanged}) {
		t.Fatal("finalizer change should trigger reconcile")
	}

	deleting := base.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	if !bucketUpdate(event.UpdateEvent{ObjectOld: base, ObjectNew: deleting}) {
		t.Fatal("deletion timestamp change should trigger reconcile")
	}
}

func TestGarageBucketReconcileObservesExistingResource(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-id")
	garageClient := &fakeGarageClient{bucket: garage.Bucket{ID: "bucket-id", GlobalAliases: []string{"logs"}}}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	result, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, result.RequeueAfter, time.Hour)
	if garageClient.createCalls != 0 {
		t.Fatalf("CreateBucket calls = %d, want 0", garageClient.createCalls)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
}

func TestGarageBucketReconcileCreatesMissingResourceWithReservationAlias(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	wantReservation := bucketReservationAlias(bucket.UID)
	var observedReservationAtCreate string
	var observedPhaseAtCreate v1alpha1.GarageBucketProvisioningPhase
	var observedBucketIDAtCreate string
	var observedFinalizersAtCreate []string
	var observedBucketIDAtAddAlias string

	garageClient := &fakeGarageClient{
		createBucket: garage.Bucket{ID: "created-bucket-id"},
		onCreate: func(string) {
			cur := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), cur); err != nil {
				t.Fatalf("Get() at CreateBucket error = %v", err)
			}
			if cur.Status.Provisioning != nil {
				observedReservationAtCreate = cur.Status.Provisioning.ReservationAlias
				observedPhaseAtCreate = cur.Status.Provisioning.Phase
			}
			observedBucketIDAtCreate = cur.Status.BucketID
			observedFinalizersAtCreate = slices.Clone(cur.Finalizers)
		},
		onAddAlias: func(_, _ string) {
			cur := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), cur); err != nil {
				t.Fatalf("Get() at AddBucketAlias error = %v", err)
			}
			observedBucketIDAtAddAlias = cur.Status.BucketID
		},
	}
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Garage:    garageClient,
		Recorder:  recorder,
	}

	result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertJitteredRequeue(t, result.RequeueAfter, time.Hour)
	if observedReservationAtCreate != wantReservation || observedPhaseAtCreate != v1alpha1.GarageBucketProvisioningPhaseReserved || observedBucketIDAtCreate != "" {
		t.Fatalf("at CreateBucket: reservation=%q phase=%q bucketID=%q", observedReservationAtCreate, observedPhaseAtCreate, observedBucketIDAtCreate)
	}
	if !slices.Equal(observedFinalizersAtCreate, []string{garageBucketFinalizer}) {
		t.Fatalf("finalizers at CreateBucket = %v, want [%q]", observedFinalizersAtCreate, garageBucketFinalizer)
	}
	if observedBucketIDAtAddAlias != "created-bucket-id" {
		t.Fatalf("BucketID at AddBucketAlias = %q, want created-bucket-id", observedBucketIDAtAddAlias)
	}
	if garageClient.createCalls != 1 || garageClient.createdGlobalAlias != wantReservation {
		t.Fatalf("CreateBucket = (%d, %q), want (1, %q)", garageClient.createCalls, garageClient.createdGlobalAlias, wantReservation)
	}
	if garageClient.addAliasCalls != 1 || garageClient.addedGlobalAlias != "logs" {
		t.Fatalf("AddBucketAlias = (%d, %q), want (1, logs)", garageClient.addAliasCalls, garageClient.addedGlobalAlias)
	}
	if garageClient.removeAliasCalls != 1 || garageClient.removedGlobalAlias != wantReservation {
		t.Fatalf("RemoveBucketAlias = (%d, %q), want (1, %q)", garageClient.removeAliasCalls, garageClient.removedGlobalAlias, wantReservation)
	}
	if !slices.Equal(garageClient.buckets["created-bucket-id"].GlobalAliases, []string{"logs"}) {
		t.Fatalf("Garage global aliases = %v, want [logs]", garageClient.buckets["created-bucket-id"].GlobalAliases)
	}

	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "created-bucket-id" || got.Status.Provisioning != nil || got.Status.InvalidGlobalAlias != "" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"logs"}) {
		t.Fatalf("status = %+v, want bound BucketID with owned global alias and cleared Provisioning", got.Status)
	}
	if len(got.Finalizers) != 0 {
		t.Fatalf("finalizers after Retain ready = %v, want empty", got.Finalizers)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if len(recorder.events) != 1 || recorder.events[0].eventType != "Normal" || recorder.events[0].reason != "BucketReady" {
		t.Fatalf("events = %+v, want one Normal BucketReady event", recorder.events)
	}
}

func TestGarageBucketReconcileRejectsReservedPrefixGlobalAlias(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	crA := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "bucket-a", Namespace: "default", UID: "uid-a", Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "bucket-a", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain},
	}
	crB := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "bucket-b", Namespace: "default", UID: "uid-b", Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: bucketReservationAlias(crA.UID), DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).WithStatusSubresource(crA, crB).WithObjects(crA, crB).Build()
	garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket)}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	result := driveBucketReconcile(t, reconciler, reconcileRequest(crB), 5)
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	assertReadyReason(t, kubeClient, crB, metav1.ConditionFalse, "InvalidGlobalAlias")
	gotB := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(crB), gotB); err != nil {
		t.Fatal(err)
	}
	if gotB.Status.InvalidGlobalAlias != crB.Spec.GlobalAlias || gotB.Status.BucketID != "" || gotB.Status.Provisioning != nil {
		t.Fatalf("status = %+v, want InvalidGlobalAlias without bucket or provisioning", gotB.Status)
	}
	if garageClient.createCalls != 0 || len(garageClient.getReferences) != 0 {
		t.Fatalf("reserved prefix CR must not call Garage: creates=%d gets=%d", garageClient.createCalls, len(garageClient.getReferences))
	}
}

func TestGarageBucketReconcileDoesNotTouchReleasedReservationAliasInSteadyState(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	releasedAlias := bucketReservationAlias(bucket.UID)
	garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket)}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)

	// Simulate an external bucket later using the released reservation alias.
	garageClient.buckets["external-id"] = garage.Bucket{ID: "external-id", GlobalAliases: []string{releasedAlias}}
	deletesBefore := garageClient.deleteCalls
	for range 3 {
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
			t.Fatalf("steady-state Reconcile() error = %v", err)
		}
	}
	if garageClient.deleteCalls != deletesBefore {
		t.Fatalf("steady-state reconcile deleted bucket: deleteCalls=%d (before=%d)", garageClient.deleteCalls, deletesBefore)
	}
	if _, ok := garageClient.buckets["external-id"]; !ok {
		t.Fatal("external bucket using released reservation alias was deleted")
	}
}

func TestGarageBucketReconcilePinsBucketIDBeforeDeletingUnboundBucket(t *testing.T) {
	for _, policy := range []v1alpha1.GarageBucketDeletionPolicy{
		v1alpha1.GarageBucketDeletionPolicyRetain,
		v1alpha1.GarageBucketDeletionPolicyDelete,
	} {
		t.Run(string(policy), func(t *testing.T) {
			kubeClient, garageClient, bucket := newDeletingBucket(t, policy)
			wantReservation := bucketReservationAlias(bucket.UID)
			bucket.Status.BucketID = ""
			bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
				ReservationAlias: wantReservation,
				Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
			}
			if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
				t.Fatal(err)
			}
			garageClient.buckets = map[string]garage.Bucket{
				"committed": {ID: "committed", GlobalAliases: []string{wantReservation}},
			}
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

			// First pass must pin BucketID and Phase=Abandoning without deleting yet.
			res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
			if err != nil || res != immediateRequeue {
				t.Fatalf("pass 1 = (%v, %v), want immediateRequeue", res, err)
			}
			if garageClient.deleteCalls != 0 {
				t.Fatalf("pass 1 deleteCalls = %d, want 0", garageClient.deleteCalls)
			}
			got := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
				t.Fatal(err)
			}
			if got.Status.BucketID != "committed" || got.Status.Provisioning == nil || got.Status.Provisioning.Phase != v1alpha1.GarageBucketProvisioningPhaseAbandoning {
				t.Fatalf("status after pin = %+v, want BucketID=committed Phase=abandoning", got.Status)
			}

			// Second pass commits DeleteBucket("committed") and loses the response.
			lostErr := errors.New("lost delete response")
			garageClient.deleteErr = lostErr
			garageClient.onDelete = func(id string) {
				delete(garageClient.buckets, id)
			}
			if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); !errors.Is(err, lostErr) {
				t.Fatalf("pass 2 error = %v, want %v", err, lostErr)
			}

			// Another bucket now occupies the freed reservation alias before the retry runs.
			garageClient.deleteErr = nil
			garageClient.onDelete = nil
			garageClient.buckets["other-bucket"] = garage.Bucket{ID: "other-bucket", GlobalAliases: []string{wantReservation}}

			// Retry must only target the pinned ID ("committed") and leave "other-bucket" untouched.
			driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
			if _, ok := garageClient.buckets["other-bucket"]; !ok {
				t.Fatal("retry deleted unrelated bucket reusing reservation alias")
			}
			for _, id := range garageClient.deletedBucketIDs {
				if id != "committed" {
					t.Fatalf("deleted unexpected bucket ID %q (all=%v)", id, garageClient.deletedBucketIDs)
				}
			}
			assertFinalizerRemoved(t, kubeClient, bucket)
		})
	}
}

func TestGarageBucketReconcileRecoversWhenExternalConflictClears(t *testing.T) {
	t.Run("pre-existing globalAlias conflict clears", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"external-id": {ID: "external-id", GlobalAliases: []string{"logs"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		if garageClient.createCalls != 0 {
			t.Fatalf("CreateBucket calls while conflicted = %d, want 0", garageClient.createCalls)
		}

		// Removing the external bucket must allow subsequent reconciliation to provision the CR.
		delete(garageClient.buckets, "external-id")
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
		if garageClient.createCalls != 1 {
			t.Fatalf("CreateBucket calls after conflict cleared = %d, want 1", garageClient.createCalls)
		}
	})

	t.Run("AddBucketAlias conflict abandons staging bucket then recovers once external bucket is removed", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket)}
		// Inject competing bucket right after CreateBucket so AddBucketAlias hits BucketAlreadyExists.
		garageClient.onCreate = func(string) {
			garageClient.buckets["external-id"] = garage.Bucket{ID: "external-id", GlobalAliases: []string{"logs"}}
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		if len(garageClient.buckets) != 1 || garageClient.buckets["external-id"].ID != "external-id" {
			t.Fatalf("buckets = %+v, want only external-id after staging abandonment", garageClient.buckets)
		}

		// Once the external bucket is removed, the CR must recover and become Ready.
		garageClient.onCreate = nil
		delete(garageClient.buckets, "external-id")
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	})

	t.Run("pre-existing reservation alias conflict clears", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		wantReservation := bucketReservationAlias(bucket.UID)
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"foreign-id": {ID: "foreign-id", GlobalAliases: []string{wantReservation}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
		if garageClient.createCalls != 0 {
			t.Fatalf("CreateBucket calls = %d, want 0", garageClient.createCalls)
		}

		delete(garageClient.buckets, "foreign-id")
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	})
}

func TestGarageBucketReconcileConvergesWithoutLoopOnInvalidGlobalAlias(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "BAD_NAME"
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: make(map[string]garage.Bucket),
		addAliasErr: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Code:       "InvalidBucketName",
			Definitive: true,
		}),
	}
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, Recorder: recorder}

	result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	if garageClient.createCalls != 1 || garageClient.deleteCalls != 1 || len(garageClient.buckets) != 0 {
		t.Fatalf("after rejection: creates=%d deletes=%d buckets=%+v", garageClient.createCalls, garageClient.deleteCalls, garageClient.buckets)
	}

	// Repeated reconciliations must produce zero Garage calls and zero mutations.
	refsBefore := len(garageClient.getReferences)
	for range 3 {
		res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			t.Fatalf("steady-state Reconcile() error = %v", err)
		}
		assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
	}
	if garageClient.createCalls != 1 || garageClient.deleteCalls != 1 || len(garageClient.getReferences) != refsBefore {
		t.Fatalf("repeated passes mutated or queried Garage: creates=%d deletes=%d gets=%d", garageClient.createCalls, garageClient.deleteCalls, len(garageClient.getReferences)-refsBefore)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "" || got.Status.Provisioning != nil || got.Status.InvalidGlobalAlias != "BAD_NAME" || len(got.Finalizers) != 0 {
		t.Fatalf("status=%+v finalizers=%v, want unbound InvalidGlobalAlias without finalizers", got.Status, got.Finalizers)
	}
	if len(recorder.events) != 1 || recorder.events[0].eventType != "Warning" || recorder.events[0].reason != "InvalidGlobalAlias" {
		t.Fatalf("events = %+v, want one Warning InvalidGlobalAlias event", recorder.events)
	}
}

func TestGarageBucketReconcileRecoversFromLostDeleteDuringAbandonment(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "BAD_NAME"
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	lostDeleteErr := errors.New("lost response after staging delete")
	garageClient := &fakeGarageClient{
		buckets: make(map[string]garage.Bucket),
		addAliasErr: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Code:       "InvalidBucketName",
			Definitive: true,
		}),
		deleteErr: lostDeleteErr,
	}
	garageClient.onDelete = func(bucketID string) {
		delete(garageClient.buckets, bucketID)
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	var gotErr error
	for range 10 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			gotErr = err
			break
		}
	}
	if !errors.Is(gotErr, lostDeleteErr) {
		t.Fatalf("error = %v, want %v", gotErr, lostDeleteErr)
	}

	garageClient.deleteErr = nil
	garageClient.onDelete = nil
	restarted := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
	driveBucketReconcile(t, restarted, reconcileRequest(bucket), 10)

	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "" || got.Status.Provisioning != nil || got.Status.InvalidGlobalAlias != "BAD_NAME" {
		t.Fatalf("status = %+v, want clean InvalidGlobalAlias rejection", got.Status)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidGlobalAlias")
}

func TestGarageBucketReconcileRecoversLostCreateBucketResponse(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	lostErr := errors.New("connection reset after commit")
	garageClient := &fakeGarageClient{
		createBucket: garage.Bucket{ID: "recovered-bucket-id"},
		createErr:    lostErr,
	}
	garageClient.onCreate = func(alias string) {
		if garageClient.buckets == nil {
			garageClient.buckets = make(map[string]garage.Bucket)
		}
		garageClient.buckets["recovered-bucket-id"] = garage.Bucket{ID: "recovered-bucket-id", GlobalAliases: []string{alias}}
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	var gotErr error
	for range 5 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			gotErr = err
			break
		}
	}
	if !errors.Is(gotErr, lostErr) {
		t.Fatalf("error = %v, want %v", gotErr, lostErr)
	}

	garageClient.createErr = nil
	garageClient.onCreate = nil
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	if garageClient.createCalls != 1 {
		t.Fatalf("CreateBucket calls = %d, want 1", garageClient.createCalls)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "recovered-bucket-id" || got.Status.Provisioning != nil {
		t.Fatalf("status = %+v, want bound recovered-bucket-id", got.Status)
	}
	if !slices.Equal(garageClient.buckets["recovered-bucket-id"].GlobalAliases, []string{"logs"}) {
		t.Fatalf("Garage global aliases = %v, want [logs]", garageClient.buckets["recovered-bucket-id"].GlobalAliases)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
}

func TestGarageBucketReconcileVerifiesReservationOwnershipAndUniqueness(t *testing.T) {
	t.Run("mismatched persisted reservation alias", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: bucketReservationAlias("other-uid"),
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"other-id": {ID: "other-id", GlobalAliases: []string{bucket.Status.Provisioning.ReservationAlias}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
		if garageClient.createCalls != 0 || garageClient.addAliasCalls != 0 || garageClient.deleteCalls != 0 {
			t.Fatalf("unexpected Garage mutations")
		}
	})

	t.Run("recovered bucket has extra global alias", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"shared-id": {ID: "shared-id", GlobalAliases: []string{wantReservation, "external-alias"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
		if garageClient.addAliasCalls != 0 || garageClient.removeAliasCalls != 0 || garageClient.deleteCalls != 0 {
			t.Fatalf("unexpected mutations on shared bucket")
		}
	})

	t.Run("recovered bucket has local alias", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"local-id": {
					ID:            "local-id",
					GlobalAliases: []string{wantReservation},
					LocalAliases:  []garage.LocalAlias{{AccessKeyID: "GK1", Alias: "local-alias"}},
				},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
		if garageClient.addAliasCalls != 0 || garageClient.deleteCalls != 0 {
			t.Fatalf("unexpected mutations on bucket with local alias")
		}
	})
}

func TestGarageBucketReconcileLeavesNonPureReservationBucketUntouchedOnUnboundDeletion(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	wantReservation := bucketReservationAlias(bucket.UID)
	bucket.Status.BucketID = ""
	bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
		ReservationAlias: wantReservation,
		Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
	}
	if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	garageClient.buckets = map[string]garage.Bucket{
		"external-id": {ID: "external-id", GlobalAliases: []string{wantReservation, "external"}},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if garageClient.deleteCalls != 0 {
		t.Fatalf("DeleteBucket calls = %d, want 0", garageClient.deleteCalls)
	}
	assertFinalizerRemoved(t, kubeClient, bucket)
}

func TestGarageBucketReconcileCleansUpRetainedReservationOnDeletion(t *testing.T) {
	t.Run("removes reservation alias from retained bucket that already has globalAlias", func(t *testing.T) {
		kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyRetain)
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		garageClient.buckets = map[string]garage.Bucket{
			"bucket-id": {ID: "bucket-id", GlobalAliases: []string{wantReservation, "logs"}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		if garageClient.deleteCalls != 0 {
			t.Fatalf("DeleteBucket calls = %d, want 0", garageClient.deleteCalls)
		}
		if garageClient.removeAliasCalls != 1 || garageClient.removedGlobalAlias != wantReservation {
			t.Fatalf("RemoveBucketAlias = (%d, %q), want (1, %q)", garageClient.removeAliasCalls, garageClient.removedGlobalAlias, wantReservation)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"logs"}) {
			t.Fatalf("retained bucket aliases = %v, want [logs]", garageClient.buckets["bucket-id"].GlobalAliases)
		}
		assertFinalizerRemoved(t, kubeClient, bucket)
	})

	t.Run("deletes incomplete unaliased staging bucket under Retain", func(t *testing.T) {
		kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyRetain)
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		garageClient.buckets = map[string]garage.Bucket{
			"bucket-id": {ID: "bucket-id", GlobalAliases: []string{wantReservation}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if garageClient.deleteCalls != 1 || !slices.Equal(garageClient.deletedBucketIDs, []string{"bucket-id"}) {
			t.Fatalf("DeleteBucket = (%d, %v), want (1, [bucket-id])", garageClient.deleteCalls, garageClient.deletedBucketIDs)
		}
		assertFinalizerRemoved(t, kubeClient, bucket)
	})
}

func TestGarageBucketReconcileReturnsCreateError(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	wantErr := errors.New("Garage bucket creation failed")
	reconciler := &GarageBucketReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Garage:    &fakeGarageClient{createErr: wantErr},
	}

	var gotErr error
	for range 5 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			gotErr = err
			break
		}
	}
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("Reconcile() error = %v, want %v", gotErr, wantErr)
	}
}

func TestGarageBucketReconcileRetainsBucketOnResourceDeletion(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyRetain)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if garageClient.deleteCalls != 0 {
		t.Fatalf("DeleteBucket calls = %d, want 0", garageClient.deleteCalls)
	}
	assertFinalizerRemoved(t, kubeClient, bucket)
}

func TestGarageBucketReconcileDeletesOwnedBucket(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if garageClient.deleteCalls != 1 || !slices.Equal(garageClient.deletedBucketIDs, []string{"bucket-id"}) {
		t.Fatalf("DeleteBucket = (%d, %v), want (1, [bucket-id])", garageClient.deleteCalls, garageClient.deletedBucketIDs)
	}
	assertFinalizerRemoved(t, kubeClient, bucket)
}

func TestGarageBucketReconcileTreatsDeletedBucketAsComplete(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	garageClient.deleteErr = noSuchBucketErr()
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertFinalizerRemoved(t, kubeClient, bucket)
}

func TestGarageBucketReconcileKeepsFinalizerOnDeleteError(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	wantErr := &garage.APIError{StatusCode: http.StatusConflict, Status: "409 Conflict"}
	garageClient.deleteErr = wantErr
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if !errors.Is(err, wantErr) {
		t.Fatalf("Reconcile() error = %v, want %v", err, wantErr)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 || got.Finalizers[0] != garageBucketFinalizer {
		t.Fatalf("finalizers = %v, want [%q]", got.Finalizers, garageBucketFinalizer)
	}
}

func TestGarageBucketReconcileDeletedResource(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).Build()
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient}

	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "default", Name: "logs"},
	})
	if err != nil || result != (ctrl.Result{}) {
		t.Fatalf("Reconcile() = (%v, %v), want zero", result, err)
	}
}

func TestGarageBucketReconcileRecoversAfterStatusConflictWithoutDuplicateCreate(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	conflictClient := &conflictStatusClient{Client: kubeClient}
	garageClient := &fakeGarageClient{createBucket: garage.Bucket{ID: "created-bucket-id"}}
	garageClient.onCreate = func(string) {
		conflictClient.conflicts = 1
	}
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{
		Client:    conflictClient,
		APIReader: kubeClient,
		Garage:    garageClient,
		Recorder:  recorder,
	}

	var conflictErr error
	for range 5 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			conflictErr = err
			break
		}
	}
	if !apierrors.IsConflict(conflictErr) {
		t.Fatalf("error = %v, want Conflict", conflictErr)
	}
	if garageClient.createCalls != 1 {
		t.Fatalf("CreateBucket calls = %d, want 1", garageClient.createCalls)
	}

	garageClient.onCreate = nil
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	if garageClient.createCalls != 1 {
		t.Fatalf("CreateBucket calls after recovery = %d, want 1", garageClient.createCalls)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if len(recorder.events) != 1 || recorder.events[0].eventType != "Normal" || recorder.events[0].reason != "BucketReady" {
		t.Fatalf("events = %+v, want one Normal BucketReady event", recorder.events)
	}
}

func TestGarageBucketReconcileReturnsStatusErrorOnPreExistingConflict(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	statusErr := errors.New("status write failed")
	reconciler := &GarageBucketReconciler{
		Client:    &conflictStatusClient{Client: kubeClient, statusErr: statusErr},
		APIReader: kubeClient,
		Garage: &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"existing-id": {ID: "existing-id", GlobalAliases: []string{"logs"}},
			},
		},
	}

	result, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if result != (ctrl.Result{}) || !errors.Is(err, statusErr) {
		t.Fatalf("Reconcile() = (%v, %v), want statusErr", result, err)
	}
	assertNoReadyCondition(t, kubeClient, bucket)
}

func TestGarageBucketReconcileClassifiesAddAliasErrors(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantReason string
		terminal   bool
	}{
		{
			name: "bucket already exists from AddBucketAlias",
			err: fmt.Errorf("%w: %w", garage.ErrBucketAlreadyExists, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidRequest",
			}),
			wantReason: "BucketAlreadyExists",
			terminal:   true,
		},
		{
			name: "invalid alias code from AddBucketAlias",
			err: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidBucketName",
			}),
			wantReason: "InvalidGlobalAlias",
			terminal:   true,
		},
		{
			name: "invalid alias message",
			err: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidRequest",
			}),
			wantReason: "InvalidGlobalAlias",
			terminal:   true,
		},
		{
			name: "generic error",
			err: &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidRequest",
			},
			wantReason: "GarageAPIError",
		},
		{
			name: "server error",
			err: &garage.APIError{
				StatusCode: http.StatusBadGateway,
				Status:     "502 Bad Gateway",
			},
			wantReason: "GarageAPIError",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			kubeClient, bucket := newActiveBucket(t, "")
			recorder := &fakeEventRecorder{}
			garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket), addAliasErr: test.err}
			if test.wantReason == "BucketAlreadyExists" {
				// Keep an external bucket present so post-abandonment pre-check observes the conflict.
				garageClient.onCreate = func(string) {
					garageClient.buckets["existing"] = garage.Bucket{ID: "existing", GlobalAliases: []string{"logs"}}
				}
			}
			reconciler := &GarageBucketReconciler{
				Client:    kubeClient,
				APIReader: kubeClient,
				Garage:    garageClient,
				Recorder:  recorder,
			}

			if test.terminal {
				driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
				got := &v1alpha1.GarageBucket{}
				if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
					t.Fatal(err)
				}
				if got.Status.BucketID != "" || got.Status.Provisioning != nil {
					t.Fatalf("after rejection: status=%+v", got.Status)
				}
				assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, test.wantReason)
				cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
				if !strings.Contains(cond.Message, bucket.Spec.GlobalAlias) {
					t.Fatalf("condition message = %q, want alias %q", cond.Message, bucket.Spec.GlobalAlias)
				}
				if len(recorder.events) != 1 || recorder.events[0].eventType != "Warning" {
					t.Fatalf("events = %+v, want one Warning event", recorder.events)
				}
				return
			}

			var gotErr error
			for range 10 {
				_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
				if err != nil {
					gotErr = err
					break
				}
			}
			if gotErr == nil {
				t.Fatal("expected retryable GarageAPIError")
			}
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, test.wantReason)
			if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err == nil {
				t.Fatal("second retry should still return error")
			}
			if len(recorder.events) != 1 {
				t.Fatalf("events after retry = %+v, want one deduplicated event", recorder.events)
			}
		})
	}
}

func TestGarageBucketReconcilePreservesPercentSignsInEvents(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "logs%bad"
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Garage: &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"existing-id": {ID: "existing-id", GlobalAliases: []string{"logs%bad"}},
			},
		},
		Recorder: recorder,
	}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if len(recorder.events) != 1 || !strings.Contains(recorder.events[0].message, "logs%bad") || strings.Contains(recorder.events[0].message, "%!") {
		t.Fatalf("events = %+v, want intact percent sign", recorder.events)
	}
}

func TestGarageBucketReconcileHealsOwnedAliasDriftAndDetectsConflict(t *testing.T) {
	t.Run("reattaches missing owned global alias while preserving external aliases", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"external-alias"}},
			},
		}
		recorder := &fakeEventRecorder{}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, Recorder: recorder}

		result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertJitteredRequeue(t, result.RequeueAfter, time.Hour)
		if garageClient.addAliasCalls != 1 || garageClient.addedGlobalAlias != "logs" {
			t.Fatalf("AddBucketAlias = (%d, %q), want (1, logs)", garageClient.addAliasCalls, garageClient.addedGlobalAlias)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"external-alias", "logs"}) {
			t.Fatalf("Garage global aliases = %v, want [external-alias logs]", garageClient.buckets["bucket-id"].GlobalAliases)
		}
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	})

	t.Run("reports BucketAlreadyExists when drifted alias was moved to another bucket", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"external-alias"}},
				"other-id":  {ID: "other-id", GlobalAliases: []string{"logs"}},
			},
		}
		recorder := &fakeEventRecorder{}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, Recorder: recorder}

		result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		if len(recorder.events) != 1 || recorder.events[0].eventType != "Warning" {
			t.Fatalf("events = %+v, want one Warning event", recorder.events)
		}
		got := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		if len(got.Status.OwnedGlobalAliases) != 0 {
			t.Fatalf("OwnedGlobalAliases after conflict = %v, want empty", got.Status.OwnedGlobalAliases)
		}

		// Repeated reconciliations while other-id holds logs must not mutate Garage or emit duplicate events.
		addsBefore := garageClient.addAliasCalls
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
			t.Fatalf("repeated conflict Reconcile() error = %v", err)
		}
		if garageClient.addAliasCalls != addsBefore || len(recorder.events) != 1 {
			t.Fatalf("repeated conflict mutated Garage (%d -> %d) or emitted duplicate events (%+v)", addsBefore, garageClient.addAliasCalls, recorder.events)
		}
	})
}

func TestGarageBucketReconcileReportsStructuredMissingBoundBucket(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-id")
	garageClient := &fakeGarageClient{err: noSuchBucketErr()}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	result, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketNotFound")
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "bucket-id" || garageClient.createCalls != 0 {
		t.Fatalf("BucketID=%q creates=%d, want bucket-id and 0", got.Status.BucketID, garageClient.createCalls)
	}
}

func TestGarageBucketReconcileRequiresStructuredMissingBucketError(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-id")
	garageClient := &fakeGarageClient{err: &garage.APIError{StatusCode: http.StatusNotFound, Status: "404 Not Found"}}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err == nil {
		t.Fatal("Reconcile() error = nil, want retryable Garage error")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, "GarageAPIError")
}

func TestGarageBucketReconcileBoundsDiagnosticMessages(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Garage:    &fakeGarageClient{createErr: errors.New(strings.Repeat("x", 2*maxEventNoteLength))},
		Recorder:  recorder,
	}

	for range 5 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			break
		}
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if condition == nil || len([]rune(condition.Message)) > maxDiagnosticLength {
		t.Fatalf("Ready condition message length = %d, want at most %d", len([]rune(condition.Message)), maxDiagnosticLength)
	}
	if len(recorder.events) != 1 || len(recorder.events[0].message) > maxEventNoteLength {
		t.Fatalf("events = %+v, want one bounded event", recorder.events)
	}
}

func TestGarageBucketReconcileRemovesFinalizerForUnboundDelete(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	bucket.Status.BucketID = ""
	if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if garageClient.deleteCalls != 0 {
		t.Fatalf("DeleteBucket calls = %d, want 0", garageClient.deleteCalls)
	}
	assertFinalizerRemoved(t, kubeClient, bucket)
}

func TestGarageBucketReconcileDeduplicatesDeleteFailureEvents(t *testing.T) {
	kubeClient, garageClient, bucket := newDeletingBucket(t, v1alpha1.GarageBucketDeletionPolicyDelete)
	garageClient.deleteErr = &garage.APIError{
		StatusCode: http.StatusConflict,
		Status:     "409 Conflict",
		Code:       "BucketNotEmpty",
		Definitive: true,
	}
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, Recorder: recorder}

	for range 2 {
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err == nil {
			t.Fatal("Reconcile() error = nil, want retryable delete error")
		}
	}
	if len(recorder.events) != 1 || recorder.events[0].reason != "BucketDeleteFailed" {
		t.Fatalf("events = %+v, want one BucketDeleteFailed event", recorder.events)
	}
	if !strings.Contains(recorder.events[0].message, "409 Conflict (BucketNotEmpty)") {
		t.Fatalf("event message = %q, want sanitized diagnostic", recorder.events[0].message)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, "BucketDeleteFailed")
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Finalizers) != 1 {
		t.Fatalf("finalizers = %v, want finalizer retained", got.Finalizers)
	}
}

func TestGarageBucketReconcileTracksLocalAliasOwnership(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	readyKey := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", UID: "key-uid-1", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK000000000000000000000001",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid-1", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:  "logs",
			LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "uploads"}},
		},
		Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket, readyKey).
		WithObjects(bucket, readyKey).
		Build()

	var ownedAtAdd []v1alpha1.GarageBucketOwnedLocalAlias
	externalAlias := garage.LocalAlias{AccessKeyID: "GK999999999999999999999999", Alias: "external"}
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {
				ID:            "bucket-1",
				GlobalAliases: []string{"logs"},
				LocalAliases:  []garage.LocalAlias{externalAlias},
			},
		},
		onAddLocalAlias: func(_, _, _ string) {
			cur := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), cur); err != nil {
				t.Fatal(err)
			}
			ownedAtAdd = slices.Clone(cur.Status.OwnedLocalAliases)
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	wantOwned := []v1alpha1.GarageBucketOwnedLocalAlias{{AccessKeyID: readyKey.Status.AccessKeyID, Alias: "uploads"}}
	if !slices.Equal(ownedAtAdd, wantOwned) {
		t.Fatalf("OwnedLocalAliases at AddBucketLocalAlias = %+v, want %+v", ownedAtAdd, wantOwned)
	}
	if !slices.Contains(garageClient.buckets["bucket-1"].LocalAliases, garage.LocalAlias{AccessKeyID: readyKey.Status.AccessKeyID, Alias: "uploads"}) {
		t.Fatalf("local alias missing in Garage: %+v", garageClient.buckets["bucket-1"].LocalAliases)
	}
	if !slices.Contains(garageClient.buckets["bucket-1"].LocalAliases, externalAlias) {
		t.Fatal("external local alias was unexpectedly modified")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// When the referenced key temporarily becomes NotReady, owned local aliases must not be revoked.
	notReadyKey := &v1alpha1.GarageAccessKey{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(readyKey), notReadyKey); err != nil {
		t.Fatal(err)
	}
	meta.SetStatusCondition(&notReadyKey.Status.Conditions, metav1.Condition{Type: readyConditionType, Status: metav1.ConditionFalse, Reason: "ObservationFailed"})
	if err := kubeClient.Status().Update(context.Background(), notReadyKey); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "LocalAliasKeyUnavailable")
	if garageClient.removeLocalAliasCalls != 0 {
		t.Fatalf("revoked owned local alias while key was unavailable: %d", garageClient.removeLocalAliasCalls)
	}

	// Removing spec.localAliases removes only the controller-owned local alias and leaves externalAlias untouched.
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LocalAliases = nil
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	if !slices.Equal(garageClient.buckets["bucket-1"].LocalAliases, []garage.LocalAlias{externalAlias}) {
		t.Fatalf("local aliases after removal = %+v, want only external", garageClient.buckets["bucket-1"].LocalAliases)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("OwnedLocalAliases after removal = %+v, want empty", got.Status.OwnedLocalAliases)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Attempting to declare an already-existing unowned local alias must report OwnershipConflict without adopting it.
	meta.SetStatusCondition(&notReadyKey.Status.Conditions, metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"})
	if err := kubeClient.Status().Update(context.Background(), notReadyKey); err != nil {
		t.Fatal(err)
	}
	garageClient.buckets["bucket-1"] = garage.Bucket{
		ID:            "bucket-1",
		GlobalAliases: []string{"logs"},
		LocalAliases:  []garage.LocalAlias{{AccessKeyID: readyKey.Status.AccessKeyID, Alias: "preexisting"}},
	}
	got.Spec.LocalAliases = []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "preexisting"}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	addsBefore := garageClient.addLocalAliasCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
	if garageClient.addLocalAliasCalls != addsBefore {
		t.Fatal("mutated pre-existing unowned local alias")
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("adopted unowned local alias into status: %+v", got.Status.OwnedLocalAliases)
	}
}

func TestGarageBucketReconcileReleasesClaimOnRejectedLocalAlias(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	readyKey := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK000000000000000000000001",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:  "logs",
			LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "shared"}},
		},
		Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket, readyKey).
		WithObjects(bucket, readyKey).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
		addLocalAliasErr: fmt.Errorf("%w: %w", garage.ErrBucketAlreadyExists, &garage.APIError{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Code:       "InvalidRequest",
		}),
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	// Pass 1 claims ownership; pass 2 gets LocalAliasConflict and releases the unapplied claim.
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "LocalAliasConflict")
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("OwnedLocalAliases after conflict = %+v, want empty", got.Status.OwnedLocalAliases)
	}

	// If an external writer later attaches the same alias to this bucket, it must report OwnershipConflict.
	garageClient.addLocalAliasErr = nil
	garageClient.buckets["bucket-1"] = garage.Bucket{
		ID:            "bucket-1",
		GlobalAliases: []string{"logs"},
		LocalAliases:  []garage.LocalAlias{{AccessKeyID: readyKey.Status.AccessKeyID, Alias: "shared"}},
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("adopted externally added local alias after prior rejection: %+v", got.Status.OwnedLocalAliases)
	}
}

func TestGarageBucketReconcileRotatesLocalAliasOnRecreatedAccessKey(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK000000000000000000000001",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:  "logs",
			LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "uploads"}},
		},
		Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket, key).
		WithObjects(bucket, key).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Simulate GarageAccessKey recreation with a new AccessKeyID.
	key.Status.AccessKeyID = "GK000000000000000000000002"
	if err := kubeClient.Status().Update(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	wantAliases := []garage.LocalAlias{{AccessKeyID: "GK000000000000000000000002", Alias: "uploads"}}
	if !slices.Equal(garageClient.buckets["bucket-1"].LocalAliases, wantAliases) {
		t.Fatalf("local aliases after key rotation = %+v, want %+v", garageClient.buckets["bucket-1"].LocalAliases, wantAliases)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	wantOwned := []v1alpha1.GarageBucketOwnedLocalAlias{{AccessKeyID: "GK000000000000000000000002", Alias: "uploads"}}
	if !slices.Equal(got.Status.OwnedLocalAliases, wantOwned) {
		t.Fatalf("OwnedLocalAliases after key rotation = %+v, want %+v", got.Status.OwnedLocalAliases, wantOwned)
	}
}

func TestGarageBucketReconcileAddsReplacementLocalAliasBeforeRemovingOld(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK000000000000000000000001",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:  "logs",
			LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "uploads"}},
		},
		Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket, key).
		WithObjects(bucket, key).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Replace uploads with an invalid/conflicting alias: uploads must stay intact.
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LocalAliases = []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "BAD_ALIAS"}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	garageClient.addLocalAliasErr = fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
		StatusCode: http.StatusBadRequest,
		Status:     "400 Bad Request",
		Code:       "InvalidRequest",
		Definitive: true,
	})
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidLocalAlias")
	if !slices.Equal(garageClient.buckets["bucket-1"].LocalAliases, []garage.LocalAlias{{AccessKeyID: key.Status.AccessKeyID, Alias: "uploads"}}) {
		t.Fatalf("working local alias removed on failed replacement: %+v", garageClient.buckets["bucket-1"].LocalAliases)
	}
	if garageClient.removeLocalAliasCalls != 0 {
		t.Fatalf("RemoveBucketLocalAlias calls = %d, want 0", garageClient.removeLocalAliasCalls)
	}

	// Replace uploads with a valid alias: documents must be added before uploads is removed.
	garageClient.addLocalAliasErr = nil
	sawBothDuringAdd := false
	garageClient.onAddLocalAlias = func(bucketID, _, alias string) {
		if alias == "documents" && slices.Contains(garageClient.buckets[bucketID].LocalAliases, garage.LocalAlias{AccessKeyID: key.Status.AccessKeyID, Alias: "uploads"}) {
			sawBothDuringAdd = true
		}
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LocalAliases = []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "documents"}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if !sawBothDuringAdd {
		t.Fatal("expected uploads to remain present until documents was added")
	}
	if !slices.Equal(garageClient.buckets["bucket-1"].LocalAliases, []garage.LocalAlias{{AccessKeyID: key.Status.AccessKeyID, Alias: "documents"}}) {
		t.Fatalf("local aliases after swap = %+v, want [documents]", garageClient.buckets["bucket-1"].LocalAliases)
	}
}

func TestGarageBucketReconcileRenamesGlobalAliasInPlace(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-id")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.ConfigMapName = "logs-cm"
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	var ownedAtAdd []string
	var aliasesAtAdd []string
	var aliasesAtRemove []string
	var configMapBucketAtRemove string
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"logs", "external"}},
		},
	}
	reconciler := &GarageBucketReconciler{
		Client:     kubeClient,
		APIReader:  kubeClient,
		Garage:     garageClient,
		S3Endpoint: "https://s3.example.test",
	}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	garageClient.onAddAlias = func(bucketID, _ string) {
		cur := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), cur); err != nil {
			t.Fatal(err)
		}
		ownedAtAdd = slices.Clone(cur.Status.OwnedGlobalAliases)
		aliasesAtAdd = slices.Clone(garageClient.buckets[bucketID].GlobalAliases)
	}
	garageClient.onRemoveAlias = func(bucketID, _ string) {
		aliasesAtRemove = slices.Clone(garageClient.buckets[bucketID].GlobalAliases)
		cm := &corev1.ConfigMap{}
		if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, cm); err != nil {
			t.Fatal(err)
		}
		configMapBucketAtRemove = cm.Data[bucketConfigMapNameKey]
	}

	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "archive"
	stored.Generation++
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertJitteredRequeue(t, result.RequeueAfter, time.Hour)
	if !slices.Equal(ownedAtAdd, []string{"archive", "logs"}) {
		t.Fatalf("OwnedGlobalAliases at AddBucketAlias = %v, want [archive logs]", ownedAtAdd)
	}
	if !slices.Contains(aliasesAtAdd, "logs") {
		t.Fatalf("old alias missing during AddBucketAlias: %v", aliasesAtAdd)
	}
	if !slices.Contains(aliasesAtRemove, "archive") || !slices.Contains(aliasesAtRemove, "logs") {
		t.Fatalf("Garage aliases at RemoveBucketAlias = %v, want both archive and logs", aliasesAtRemove)
	}
	if configMapBucketAtRemove != "archive" {
		t.Fatalf("ConfigMap BUCKET_NAME at RemoveBucketAlias = %q, want archive", configMapBucketAtRemove)
	}
	if garageClient.createCalls != 0 || garageClient.deleteCalls != 0 {
		t.Fatalf("unexpected create/delete during rename: creates=%d deletes=%d", garageClient.createCalls, garageClient.deleteCalls)
	}
	if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"external", "archive"}) {
		t.Fatalf("Garage global aliases after rename = %v, want [external archive]", garageClient.buckets["bucket-id"].GlobalAliases)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "bucket-id" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"archive"}) || got.Status.InvalidGlobalAlias != "" {
		t.Fatalf("status after rename = %+v", got.Status)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	cm := &corev1.ConfigMap{}
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, cm); err != nil {
		t.Fatal(err)
	}
	if cm.Data[bucketConfigMapNameKey] != "archive" {
		t.Fatalf("ConfigMap BUCKET_NAME = %q, want archive", cm.Data[bucketConfigMapNameKey])
	}
}

func TestGarageBucketReconcileRenameFailurePreservesOwnedAlias(t *testing.T) {
	t.Run("target alias already exists on another bucket then clears", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		stored := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.ConfigMapName = "logs-cm"
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"logs"}},
				"other-id":  {ID: "other-id", GlobalAliases: []string{"taken"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)

		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.GlobalAlias = "taken"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		if garageClient.addAliasCalls != 0 || garageClient.removeAliasCalls != 0 {
			t.Fatalf("conflicted rename mutated Garage: add=%d remove=%d", garageClient.addAliasCalls, garageClient.removeAliasCalls)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"logs"}) {
			t.Fatalf("working alias disturbed: %v", garageClient.buckets["bucket-id"].GlobalAliases)
		}
		cm := &corev1.ConfigMap{}
		if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, cm); err != nil {
			t.Fatal(err)
		}
		if cm.Data[bucketConfigMapNameKey] != "logs" {
			t.Fatalf("ConfigMap updated during failed rename: %v", cm.Data)
		}

		// Once the competing bucket is removed, rename converges cleanly.
		delete(garageClient.buckets, "other-id")
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"taken"}) {
			t.Fatalf("Garage aliases after conflict cleared = %v, want [taken]", garageClient.buckets["bucket-id"].GlobalAliases)
		}
	})

	t.Run("AddBucketAlias race conflict releases claim and refuses later external adoption", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		stored := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.GlobalAlias = "raced"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"logs"}},
			},
		}
		garageClient.onAddAlias = func(_, alias string) {
			if alias == "raced" {
				garageClient.buckets["other-id"] = garage.Bucket{ID: "other-id", GlobalAliases: []string{"raced"}}
			}
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		got := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got.Status.OwnedGlobalAliases, []string{"logs"}) {
			t.Fatalf("OwnedGlobalAliases after race conflict = %v, want [logs]", got.Status.OwnedGlobalAliases)
		}

		// If an external writer later attaches "raced" to bucket-id, controller must report OwnershipConflict.
		garageClient.onAddAlias = nil
		delete(garageClient.buckets, "other-id")
		garageClient.buckets["bucket-id"] = garage.Bucket{ID: "bucket-id", GlobalAliases: []string{"logs", "raced"}}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
		if garageClient.removeAliasCalls != 0 {
			t.Fatalf("RemoveBucketAlias calls = %d, want 0", garageClient.removeAliasCalls)
		}
	})

	t.Run("invalid target alias preserves working alias, stops retrying, and recovers on spec fix", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		stored := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.GlobalAlias = "BAD_NAME"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"logs"}},
			},
			addAliasErr: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
				StatusCode: http.StatusBadRequest,
				Status:     "400 Bad Request",
				Code:       "InvalidBucketName",
				Definitive: true,
			}),
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidGlobalAlias")
		got := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		if got.Status.InvalidGlobalAlias != "BAD_NAME" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"logs"}) {
			t.Fatalf("status after invalid rename = %+v", got.Status)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"logs"}) {
			t.Fatalf("working alias disturbed: %v", garageClient.buckets["bucket-id"].GlobalAliases)
		}

		// Repeated reconciles while BAD_NAME remains set must not retry AddBucketAlias.
		addsBefore := garageClient.addAliasCalls
		for range 3 {
			if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
				t.Fatal(err)
			}
		}
		if garageClient.addAliasCalls != addsBefore {
			t.Fatalf("AddBucketAlias retried for known invalid alias: %d -> %d", addsBefore, garageClient.addAliasCalls)
		}

		// Fixing spec.globalAlias to a valid alias completes the rename and clears InvalidGlobalAlias.
		garageClient.addAliasErr = nil
		got.Spec.GlobalAlias = "good-archive"
		got.Generation++
		if err := kubeClient.Update(context.Background(), got); err != nil {
			t.Fatal(err)
		}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		if got.Status.InvalidGlobalAlias != "" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"good-archive"}) {
			t.Fatalf("status after recovery = %+v", got.Status)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"good-archive"}) {
			t.Fatalf("Garage aliases after recovery = %v, want [good-archive]", garageClient.buckets["bucket-id"].GlobalAliases)
		}
	})
}

func TestGarageBucketReconcileRecoversUnboundInvalidGlobalAliasAfterSpecEdit(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "BAD_NAME"
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	garageClient := &fakeGarageClient{
		buckets: make(map[string]garage.Bucket),
		addAliasErr: fmt.Errorf("%w: %w", garage.ErrInvalidBucketAlias, &garage.APIError{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Code:       "InvalidBucketName",
			Definitive: true,
		}),
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidGlobalAlias")

	// Updating spec.globalAlias to a valid alias unblocks provisioning.
	garageClient.addAliasErr = nil
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "good-logs"
	stored.Generation++
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID == "" || got.Status.InvalidGlobalAlias != "" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"good-logs"}) {
		t.Fatalf("status after unbound recovery = %+v", got.Status)
	}
	if !slices.Equal(garageClient.buckets[got.Status.BucketID].GlobalAliases, []string{"good-logs"}) {
		t.Fatalf("Garage aliases = %v, want [good-logs]", garageClient.buckets[got.Status.BucketID].GlobalAliases)
	}
}

func TestGarageBucketReconcileMidProvisioningRename(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	wantReservation := bucketReservationAlias(bucket.UID)
	bucket.Finalizers = []string{garageBucketFinalizer}
	bucket.Spec.GlobalAlias = "second"
	bucket.Generation = 2
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Status.BucketID = "staging-id"
	bucket.Status.OwnedGlobalAliases = []string{"first"}
	bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
		ReservationAlias: wantReservation,
		Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
	}
	if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}

	// Simulate AddBucketAlias("first") already committed before user changed spec.globalAlias to "second".
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"staging-id": {ID: "staging-id", GlobalAliases: []string{wantReservation, "first"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Provisioning != nil || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"second"}) {
		t.Fatalf("status = %+v, want cleared provisioning and owned [second]", got.Status)
	}
	if !slices.Equal(garageClient.buckets["staging-id"].GlobalAliases, []string{"second"}) {
		t.Fatalf("Garage aliases = %v, want [second]", garageClient.buckets["staging-id"].GlobalAliases)
	}
}

func TestGarageBucketReconcileRenamePublishesConfigMapBeforeRemovingOldAlias(t *testing.T) {
	t.Run("immutable ConfigMap retains old alias until replaced", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "bucket-id")
		stored := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.ConfigMapName = "logs-cm"
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"logs"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)

		cm := &corev1.ConfigMap{}
		if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, cm); err != nil {
			t.Fatal(err)
		}
		cm.Immutable = ptr.To(true)
		if err := kubeClient.Update(context.Background(), cm); err != nil {
			t.Fatal(err)
		}

		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.GlobalAlias = "archive"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "ConfigMapConflict")
		if garageClient.removeAliasCalls != 0 {
			t.Fatalf("RemoveBucketAlias calls while immutable ConfigMap conflicted = %d, want 0", garageClient.removeAliasCalls)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"logs", "archive"}) {
			t.Fatalf("Garage aliases = %v, want [logs archive]", garageClient.buckets["bucket-id"].GlobalAliases)
		}

		// Pointing to a replacement ConfigMap publishes archive and deletes logs-cm before removing logs.
		var sawNewCM, sawOldCMGone bool
		garageClient.onRemoveAlias = func(_, alias string) {
			if alias != "logs" {
				return
			}
			var newCM corev1.ConfigMap
			if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "archive-cm"}, &newCM); err == nil && newCM.Data[bucketConfigMapNameKey] == "archive" {
				sawNewCM = true
			}
			var oldCM corev1.ConfigMap
			if apierrors.IsNotFound(kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, &oldCM)) {
				sawOldCMGone = true
			}
		}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.ConfigMapName = "archive-cm"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
		if !sawNewCM || !sawOldCMGone {
			t.Fatalf("at RemoveBucketAlias(logs): sawNewCM=%v sawOldCMGone=%v, want both true", sawNewCM, sawOldCMGone)
		}
		if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"archive"}) {
			t.Fatalf("Garage aliases = %v, want [archive]", garageClient.buckets["bucket-id"].GlobalAliases)
		}
	})

	t.Run("unresolved localAlias dependency keeps old alias attached while ConfigMap still references it", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		key := &v1alpha1.GarageAccessKey{
			ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", Generation: 1},
			Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
			Status: v1alpha1.GarageAccessKeyStatus{
				AccessKeyID:        "GK000000000000000000000001",
				ObservedGeneration: 1,
				Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
			},
		}
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid-local", Generation: 1},
			Spec: v1alpha1.GarageBucketSpec{
				GlobalAlias:   "logs",
				ConfigMapName: "logs-cm",
				LocalAliases:  []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "u"}},
			},
			Status: v1alpha1.GarageBucketStatus{BucketID: "bucket-1", OwnedGlobalAliases: []string{"logs"}},
		}
		kubeClient := newBucketFakeClientBuilder(apiScheme).WithStatusSubresource(bucket, key).WithObjects(bucket, key).Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

		// Make key unavailable, then rename globalAlias.
		meta.SetStatusCondition(&key.Status.Conditions, metav1.Condition{Type: readyConditionType, Status: metav1.ConditionFalse, Reason: "ObservationFailed"})
		if err := kubeClient.Status().Update(context.Background(), key); err != nil {
			t.Fatal(err)
		}
		stored := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
			t.Fatal(err)
		}
		stored.Spec.GlobalAlias = "archive"
		stored.Generation++
		if err := kubeClient.Update(context.Background(), stored); err != nil {
			t.Fatal(err)
		}

		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "LocalAliasKeyUnavailable")
		if garageClient.removeAliasCalls != 0 {
			t.Fatalf("RemoveBucketAlias calls while blocked on localAlias = %d, want 0", garageClient.removeAliasCalls)
		}
		if !slices.Equal(garageClient.buckets["bucket-1"].GlobalAliases, []string{"logs", "archive"}) {
			t.Fatalf("Garage aliases = %v, want [logs archive]", garageClient.buckets["bucket-1"].GlobalAliases)
		}
		var cm corev1.ConfigMap
		if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, &cm); err != nil {
			t.Fatal(err)
		}
		if cm.Data[bucketConfigMapNameKey] != "logs" {
			t.Fatalf("ConfigMap BUCKET_NAME = %q, want logs", cm.Data[bucketConfigMapNameKey])
		}

		// Recovering the key finishes ConfigMap update and removes logs.
		meta.SetStatusCondition(&key.Status.Conditions, metav1.Condition{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"})
		if err := kubeClient.Status().Update(context.Background(), key); err != nil {
			t.Fatal(err)
		}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
		if !slices.Equal(garageClient.buckets["bucket-1"].GlobalAliases, []string{"archive"}) {
			t.Fatalf("Garage aliases after key recovery = %v, want [archive]", garageClient.buckets["bucket-1"].GlobalAliases)
		}
		if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: bucket.Namespace, Name: "logs-cm"}, &cm); err != nil {
			t.Fatal(err)
		}
		if cm.Data[bucketConfigMapNameKey] != "archive" {
			t.Fatalf("ConfigMap BUCKET_NAME after key recovery = %q, want archive", cm.Data[bucketConfigMapNameKey])
		}
	})
}

func TestGarageBucketReconcilePrunesAbsentClaimBeforeBlockedRename(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-id")
	// Simulate state immediately after Garage removed "logs" during logs -> archive, before "logs" was pruned.
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.GlobalAlias = "taken"
	stored.Generation = 3
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	stored.Status.OwnedGlobalAliases = []string{"archive", "logs"}
	if err := kubeClient.Status().Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-id": {ID: "bucket-id", GlobalAliases: []string{"archive"}},
			"other-id":  {ID: "other-id", GlobalAliases: []string{"taken"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(stored.Status.OwnedGlobalAliases, []string{"archive"}) {
		t.Fatalf("OwnedGlobalAliases while blocked on taken = %v, want [archive]", stored.Status.OwnedGlobalAliases)
	}

	// An external writer reattaches "logs" to bucket-id; reverting spec back to "archive" must not delete it.
	garageClient.buckets["bucket-id"] = garage.Bucket{ID: "bucket-id", GlobalAliases: []string{"archive", "logs"}}
	stored.Spec.GlobalAlias = "archive"
	stored.Generation = 4
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if garageClient.removeAliasCalls != 0 {
		t.Fatalf("deleted externally reattached logs alias: removeAliasCalls=%d", garageClient.removeAliasCalls)
	}
	if !slices.Equal(garageClient.buckets["bucket-id"].GlobalAliases, []string{"archive", "logs"}) {
		t.Fatalf("Garage aliases = %v, want [archive logs]", garageClient.buckets["bucket-id"].GlobalAliases)
	}
}

func TestGarageBucketReconcileFinishAbandonReevaluatesUpdatedAliasAfterConflict(t *testing.T) {
	t.Run("changed to available alias during abandonment does not report stale conflict", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Finalizers = []string{garageBucketFinalizer}
		bucket.Spec.GlobalAlias = "available"
		bucket.Generation = 2
		if err := kubeClient.Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		bucket.Status.BucketID = "deleted-staging"
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
		}
		meta.SetStatusCondition(&bucket.Status.Conditions, metav1.Condition{
			Type:               readyConditionType,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: 1,
			Reason:             "BucketAlreadyExists",
			Message:            `Garage bucket with global alias "taken" already exists.`,
		})
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}

		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"other-id": {ID: "other-id", GlobalAliases: []string{"taken"}},
			},
		}
		recorder := &fakeEventRecorder{}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient, Recorder: recorder}

		// First pass finishes abandonment and must NOT report BucketAlreadyExists on generation 2.
		res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil || res != immediateRequeue {
			t.Fatalf("finishAbandon Reconcile() = (%v, %v), want immediateRequeue", res, err)
		}
		got := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.ObservedGeneration != 2 || cond.Reason != "BucketCreating" {
			t.Fatalf("condition after finishAbandon = %+v, want BucketCreating at gen 2", cond)
		}
		if len(recorder.events) != 0 {
			t.Fatalf("unexpected events on finishAbandon retry: %+v", recorder.events)
		}

		// Subsequent passes provision the available alias cleanly.
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
		assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	})

	t.Run("changed to another conflicted alias reports the current alias", func(t *testing.T) {
		kubeClient, bucket := newActiveBucket(t, "")
		wantReservation := bucketReservationAlias(bucket.UID)
		bucket.Finalizers = []string{garageBucketFinalizer}
		bucket.Spec.GlobalAlias = "also-taken"
		bucket.Generation = 2
		if err := kubeClient.Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}
		bucket.Status.BucketID = "deleted-staging"
		bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: wantReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
		}
		meta.SetStatusCondition(&bucket.Status.Conditions, metav1.Condition{
			Type:               readyConditionType,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: 1,
			Reason:             "BucketAlreadyExists",
			Message:            `Garage bucket with global alias "taken" already exists.`,
		})
		if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
			t.Fatal(err)
		}

		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{
				"other-id": {ID: "other-id", GlobalAliases: []string{"taken"}},
				"third-id": {ID: "third-id", GlobalAliases: []string{"also-taken"}},
			},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil || res != immediateRequeue {
			t.Fatalf("finishAbandon Reconcile() = (%v, %v), want immediateRequeue", res, err)
		}
		got := &v1alpha1.GarageBucket{}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
		if cond == nil || cond.ObservedGeneration != 2 || cond.Reason != "BucketAlreadyExists" || !strings.Contains(cond.Message, "also-taken") {
			t.Fatalf("condition after finishAbandon = %+v, want BucketAlreadyExists for also-taken at gen 2", cond)
		}
	})
}

func TestGarageBucketReconcilePrunesUnusedClaimDuringProvisioningRename(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	wantReservation := bucketReservationAlias(bucket.UID)
	bucket.Finalizers = []string{garageBucketFinalizer}
	bucket.Spec.GlobalAlias = "archive"
	bucket.Generation = 2
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Status.BucketID = "staging-id"
	bucket.Status.OwnedGlobalAliases = []string{"logs"}
	bucket.Status.Provisioning = &v1alpha1.GarageBucketProvisioning{
		ReservationAlias: wantReservation,
		Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
	}
	if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"staging-id": {ID: "staging-id", GlobalAliases: []string{wantReservation}},
		},
	}
	var ownedAtAdd []string
	garageClient.onAddAlias = func(_, alias string) {
		if alias == "archive" {
			cur := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), cur); err != nil {
				t.Fatal(err)
			}
			ownedAtAdd = slices.Clone(cur.Status.OwnedGlobalAliases)
		}
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if !slices.Equal(ownedAtAdd, []string{"archive"}) {
		t.Fatalf("OwnedGlobalAliases at AddBucketAlias(archive) = %v, want [archive] (unused logs claim pruned first)", ownedAtAdd)
	}

	// If an external writer later attaches "logs" to staging-id, the controller must not delete it.
	garageClient.buckets["staging-id"] = garage.Bucket{ID: "staging-id", GlobalAliases: []string{"archive", "logs"}}
	removesBefore := garageClient.removeAliasCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.removeAliasCalls != removesBefore {
		t.Fatalf("deleted externally attached logs alias after provisioning rename: removes %d -> %d", removesBefore, garageClient.removeAliasCalls)
	}
	if !slices.Equal(garageClient.buckets["staging-id"].GlobalAliases, []string{"archive", "logs"}) {
		t.Fatalf("Garage aliases = %v, want [archive logs]", garageClient.buckets["staging-id"].GlobalAliases)
	}
}

func TestGarageBucketReconcilePrunesAbsentClaimDespiteAccessKeyReadFailure(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "default", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK000000000000000000000001",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "logs", Namespace: "default", UID: "bucket-uid-prune-dep", Generation: 2},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:  "archive",
			LocalAliases: []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "u"}},
		},
		Status: v1alpha1.GarageBucketStatus{
			BucketID:           "bucket-1",
			OwnedGlobalAliases: []string{"archive", "logs"},
		},
	}
	failKeyGet := true
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket, key).
		WithObjects(bucket, key).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, objKey client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.GarageAccessKey); ok && failKeyGet {
					return errors.New("transient access key read failure")
				}
				return c.Get(ctx, objKey, obj, opts...)
			},
		}).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"archive"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	// Even while GarageAccessKey reads fail, the confirmed-absent "logs" claim must be pruned immediately.
	res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("prune pass Reconcile() = (%v, %v), want immediateRequeue", res, err)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.Status.OwnedGlobalAliases, []string{"archive"}) {
		t.Fatalf("OwnedGlobalAliases after prune pass = %v, want [archive]", got.Status.OwnedGlobalAliases)
	}

	// An external writer reattaches "logs"; once GarageAccessKey reads recover, "logs" stays untouched.
	garageClient.buckets["bucket-1"] = garage.Bucket{ID: "bucket-1", GlobalAliases: []string{"archive", "logs"}}
	failKeyGet = false
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if garageClient.removeAliasCalls != 0 {
		t.Fatalf("deleted externally reattached logs alias: removeAliasCalls=%d", garageClient.removeAliasCalls)
	}
	if !slices.Equal(garageClient.buckets["bucket-1"].GlobalAliases, []string{"archive", "logs"}) {
		t.Fatalf("Garage aliases = %v, want [archive logs]", garageClient.buckets["bucket-1"].GlobalAliases)
	}
}

func newBucketFakeClientBuilder(scheme *runtime.Scheme) *fake.ClientBuilder {
	cmMeta := &metav1.PartialObjectMetadata{}
	cmMeta.SetGroupVersionKind(configMapGVK)
	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&v1alpha1.GarageBucket{}, bucketConfigMapNameIndex, bucketConfigMapName).
		WithIndex(&v1alpha1.GarageBucket{}, bucketUnboundAdoptIndex, bucketUnboundAdopt).
		WithIndex(&v1alpha1.GarageBucket{}, bucketUnboundGlobalAliasIndex, bucketUnboundGlobalAlias).
		WithIndex(cmMeta, configMapControllerUIDIndex, configMapControllerUID)
}

func newDeletingBucket(t *testing.T, policy v1alpha1.GarageBucketDeletionPolicy) (client.Client, *fakeGarageClient, *v1alpha1.GarageBucket) {
	t.Helper()
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	deletionTimestamp := metav1.Now()
	bucket := &v1alpha1.GarageBucket{}
	bucket.Name = "logs"
	bucket.Namespace = "default"
	bucket.UID = "bucket-uid"
	bucket.DeletionTimestamp = &deletionTimestamp
	bucket.Finalizers = []string{garageBucketFinalizer}
	bucket.Spec.GlobalAlias = "logs"
	bucket.Spec.DeletionPolicy = policy
	bucket.Status.BucketID = "bucket-id"
	garageClient := &fakeGarageClient{}
	kubeClient := newBucketFakeClientBuilder(apiScheme).WithStatusSubresource(bucket).WithObjects(bucket).Build()
	return kubeClient, garageClient, bucket
}

func newActiveBucket(t *testing.T, bucketID string) (client.Client, *v1alpha1.GarageBucket) {
	t.Helper()
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	bucket := &v1alpha1.GarageBucket{}
	bucket.Name = "logs"
	bucket.Namespace = "default"
	bucket.UID = "bucket-uid"
	bucket.Generation = 1
	bucket.Spec.GlobalAlias = "logs"
	bucket.Status.BucketID = bucketID
	if bucketID != "" {
		bucket.Status.OwnedGlobalAliases = []string{"logs"}
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(bucket).
		WithObjects(bucket).
		Build()
	return kubeClient, bucket
}

func reconcileRequest(bucket *v1alpha1.GarageBucket) ctrl.Request {
	return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(bucket)}
}

func assertFinalizerRemoved(t *testing.T, kubeClient client.Client, bucket *v1alpha1.GarageBucket) {
	t.Helper()
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		t.Fatal(err)
	}
	if len(got.Finalizers) != 0 {
		t.Fatalf("finalizers = %v, want empty", got.Finalizers)
	}
}

func assertReadyReason(t *testing.T, kubeClient client.Client, bucket *v1alpha1.GarageBucket, status metav1.ConditionStatus, reason string) {
	t.Helper()
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
	if condition == nil || condition.Status != status || condition.Reason != reason {
		t.Fatalf("Ready condition = %+v, want %s/%s", condition, status, reason)
	}
}

func assertNoReadyCondition(t *testing.T, kubeClient client.Client, bucket *v1alpha1.GarageBucket) {
	t.Helper()
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if condition := meta.FindStatusCondition(got.Status.Conditions, readyConditionType); condition != nil {
		t.Fatalf("Ready condition = %+v, want none", condition)
	}
}

func TestGarageBucketHTTPClientRejectsUnverifiableObservationAndAmbiguousUpdateError(t *testing.T) {
	tests := []struct {
		name           string
		getBody        string
		updateStatus   int
		updateBody     string
		wantUpdates    int
		wantReason     string
		wantRetryError bool
	}{
		{
			name:           "GetBucketInfo returns different bucket ID prevents mutation",
			getBody:        `{"id":"other-bucket","globalAliases":["logs"],"keys":[]}`,
			wantUpdates:    0,
			wantReason:     "GarageAPIError",
			wantRetryError: true,
		},
		{
			name:           "GetBucketInfo returns empty bucket ID prevents mutation",
			getBody:        `{"id":"","globalAliases":["logs"],"keys":[]}`,
			wantUpdates:    0,
			wantReason:     "GarageAPIError",
			wantRetryError: true,
		},
		{
			name:           "UpdateBucket unstructured HTTP 400 stays retryable",
			getBody:        `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			updateStatus:   http.StatusBadRequest,
			updateBody:     "<html>proxy 400 bad request</html>",
			wantUpdates:    1,
			wantReason:     "GarageAPIError",
			wantRetryError: true,
		},
		{
			name:           "UpdateBucket structured proxy HTTP 400 stays retryable",
			getBody:        `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			updateStatus:   http.StatusBadRequest,
			updateBody:     `{"code":"ProxyError","message":"rejected by proxy"}`,
			wantUpdates:    1,
			wantReason:     "GarageAPIError",
			wantRetryError: true,
		},
		{
			name:           "UpdateBucket structured Garage 400 reports InvalidBucketConfig",
			getBody:        `{"id":"bucket-id","globalAliases":["logs"],"keys":[]}`,
			updateStatus:   http.StatusBadRequest,
			updateBody:     `{"code":"InvalidRequest","message":"Bad request: invalid header"}`,
			wantUpdates:    1,
			wantReason:     "InvalidBucketConfig",
			wantRetryError: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			updateCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v2/GetBucketInfo":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, tc.getBody)
				case "/v2/UpdateBucket":
					updateCalls++
					w.WriteHeader(tc.updateStatus)
					_, _ = io.WriteString(w, tc.updateBody)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			httpClient, err := garage.NewHTTPClient(server.URL, "test-token", nil)
			if err != nil {
				t.Fatal(err)
			}
			kubeClient, bucket := newActiveBucket(t, "bucket-id")
			stored := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
				t.Fatal(err)
			}
			maxSize := resource.MustParse("1Gi")
			stored.Spec.Quotas = &v1alpha1.GarageBucketQuotas{MaxSize: &maxSize}
			if err := kubeClient.Update(context.Background(), stored); err != nil {
				t.Fatal(err)
			}

			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: httpClient}
			res, gotErr := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
			if (gotErr != nil) != tc.wantRetryError {
				t.Fatalf("Reconcile() = (%v, %v), wantRetryError=%v", res, gotErr, tc.wantRetryError)
			}
			if !tc.wantRetryError {
				assertJitteredRequeue(t, res.RequeueAfter, blockedReconcileInterval)
			}
			if updateCalls != tc.wantUpdates {
				t.Fatalf("UpdateBucket calls = %d, want %d", updateCalls, tc.wantUpdates)
			}
			wantStatus := metav1.ConditionFalse
			if tc.wantReason == "GarageAPIError" {
				wantStatus = metav1.ConditionUnknown
			}
			assertReadyReason(t, kubeClient, bucket, wantStatus, tc.wantReason)
		})
	}
}

func TestGarageBucketHTTPClientRejectsForeignCreateResponseAndProtectsForeignBucket(t *testing.T) {
	deleteCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/GetBucketInfo":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"NoSuchBucket","message":"missing"}`)
		case "/v2/CreateBucket":
			_, _ = io.WriteString(w, `{"id":"foreign","globalAliases":["unrelated"],"keys":[]}`)
		case "/v2/DeleteBucket":
			deleteCalls++
			_, _ = io.WriteString(w, "null")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	httpClient, err := garage.NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	stored.Spec.DeletionPolicy = v1alpha1.GarageBucketDeletionPolicyDelete
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: httpClient}
	// Pass 1 adds finalizer, pass 2 reserves, pass 3 calls CreateBucket and must reject the foreign response.
	for range 2 {
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket)); err == nil {
		t.Fatal("expected error for foreign CreateBucket response")
	}

	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "" {
		t.Fatalf("status.BucketID = %q, want empty", got.Status.BucketID)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, "GarageAPIError")

	// Deleting the CR with DeletionPolicy=Delete must never delete the foreign bucket.
	if err := kubeClient.Delete(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if deleteCalls != 0 {
		t.Fatalf("DeleteBucket calls = %d, want 0", deleteCalls)
	}
}

func TestGarageBucketHTTPClientRejectsIncompleteObservationDuringProvisioning(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	resAlias := bucketReservationAlias(bucket.UID)
	aliases := []string{resAlias}
	incompleteReadDone := false
	created := false

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/GetBucketInfo":
			if !created {
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `{"code":"NoSuchBucket","message":"missing"}`)
				return
			}
			if r.URL.Query().Get("id") == "staging" && !incompleteReadDone {
				incompleteReadDone = true
				_, _ = io.WriteString(w, `{"id":"staging","keys":[]}`)
				return
			}
			encoded := `"` + strings.Join(aliases, `","`) + `"`
			_, _ = fmt.Fprintf(w, `{"id":"staging","globalAliases":[%s],"keys":[]}`, encoded)
		case "/v2/CreateBucket":
			created = true
			_, _ = fmt.Fprintf(w, `{"id":"staging","globalAliases":[%q],"keys":[]}`, resAlias)
		case "/v2/AddBucketAlias":
			aliases = append(aliases, "logs")
			encoded := `"` + strings.Join(aliases, `","`) + `"`
			_, _ = fmt.Fprintf(w, `{"id":"staging","globalAliases":[%s],"keys":[]}`, encoded)
		case "/v2/RemoveBucketAlias":
			aliases = []string{"logs"}
			_, _ = io.WriteString(w, `{"id":"staging","globalAliases":["logs"],"keys":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	httpClient, err := garage.NewHTTPClient(server.URL, "test-token", nil)
	if err != nil {
		t.Fatal(err)
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: httpClient}

	// Drive through finalizer, reserve, create, and hit the incomplete GetBucketInfo read.
	var gotErr error
	for range 6 {
		_, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil {
			gotErr = err
			break
		}
	}
	if gotErr == nil || !incompleteReadDone {
		t.Fatalf("incomplete read err = %v, incompleteReadDone = %v", gotErr, incompleteReadDone)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Provisioning == nil || got.Status.BucketID != "staging" {
		t.Fatalf("provisioning state lost on incomplete read: %+v", got.Status)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionUnknown, "GarageAPIError")

	// Subsequent complete observations must finish provisioning cleanly.
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
}

func TestGarageBucketAdoptExistingBucket(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	maxObjects := int64(50)
	key := &v1alpha1.GarageAccessKey{
		ObjectMeta: metav1.ObjectMeta{Name: "app-key", Namespace: "apps", UID: "key-uid-1", Generation: 1},
		Spec:       v1alpha1.GarageAccessKeySpec{SecretName: "app-key-secret"},
		Status: v1alpha1.GarageAccessKeyStatus{
			AccessKeyID:        "GK1",
			ObservedGeneration: 1,
			Conditions:         []metav1.Condition{{Type: readyConditionType, Status: metav1.ConditionTrue, Reason: "KeyVerified"}},
		},
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "adopt-uid-1", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "media",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
			Quotas:         &v1alpha1.GarageBucketQuotas{MaxObjects: &maxObjects},
			ConfigMapName:  "media-config",
		},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}, &v1alpha1.GarageAccessKey{}).
		WithObjects(key, bucket).
		Build()

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"ext-bucket-1": {
				ID:            "ext-bucket-1",
				GlobalAliases: []string{"media", "legacy-media"},
				LocalAliases:  []garage.LocalAlias{{AccessKeyID: "GK1", Alias: "existing-local"}},
				LifecycleRules: []garage.BucketLifecycleRule{{
					ID:         "ext-rule",
					Enabled:    true,
					Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
				}},
			},
		},
	}
	reconciler := &GarageBucketReconciler{
		Client:     kubeClient,
		APIReader:  kubeClient,
		Garage:     garageClient,
		S3Endpoint: "https://s3.example.test",
	}

	// Pass 1 records an adoption claim without binding or mutating Garage.
	res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("first Reconcile = (%+v, %v), want immediateRequeue", res, err)
	}
	if garageClient.createCalls != 0 || garageClient.updateCalls != 0 || garageClient.addAliasCalls != 0 || garageClient.removeAliasCalls != 0 {
		t.Fatalf("unexpected Garage mutation during adoption claim: create=%d update=%d addAlias=%d removeAlias=%d",
			garageClient.createCalls, garageClient.updateCalls, garageClient.addAliasCalls, garageClient.removeAliasCalls)
	}
	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.AdoptingBucketID != "ext-bucket-1" || got.Status.BucketID != "" || len(got.Status.OwnedGlobalAliases) != 0 {
		t.Fatalf("status after adoption claim = %+v", got.Status)
	}

	// Pass 2 promotes the exclusive claim, recording bucketID and spec.globalAlias together before any Garage mutation or ConfigMap creation.
	res, err = reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil || res != immediateRequeue {
		t.Fatalf("second Reconcile = (%+v, %v), want immediateRequeue", res, err)
	}
	if garageClient.createCalls != 0 || garageClient.updateCalls != 0 || garageClient.addAliasCalls != 0 || garageClient.removeAliasCalls != 0 {
		t.Fatalf("unexpected Garage mutation during adoption binding: create=%d update=%d addAlias=%d removeAlias=%d",
			garageClient.createCalls, garageClient.updateCalls, garageClient.addAliasCalls, garageClient.removeAliasCalls)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "ext-bucket-1" || got.Status.AdoptingBucketID != "" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"media"}) || len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("status after adoption bind = %+v", got.Status)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKey{Namespace: "apps", Name: "media-config"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Fatalf("ConfigMap should not exist before bound verification, got err=%v", err)
	}

	// Drive to Ready: quotas and ConfigMap are applied, while legacy alias, local alias, and external lifecycle rules remain untouched.
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	stored := garageClient.buckets["ext-bucket-1"]
	if stored.Quotas.MaxObjects == nil || *stored.Quotas.MaxObjects != 50 {
		t.Fatalf("quotas = %+v, want maxObjects=50", stored.Quotas)
	}
	if !slices.Equal(stored.GlobalAliases, []string{"media", "legacy-media"}) {
		t.Fatalf("GlobalAliases = %v, want [media legacy-media]", stored.GlobalAliases)
	}
	if !slices.Equal(stored.LocalAliases, []garage.LocalAlias{{AccessKeyID: "GK1", Alias: "existing-local"}}) {
		t.Fatalf("LocalAliases = %v, want existing-local untouched", stored.LocalAliases)
	}
	if len(stored.LifecycleRules) != 1 || stored.LifecycleRules[0].ID != "ext-rule" {
		t.Fatalf("LifecycleRules = %+v, want ext-rule untouched", stored.LifecycleRules)
	}

	// Renaming spec.globalAlias removes only the adopted alias and leaves unowned legacy-media intact.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	got.Spec.GlobalAlias = "media-v2"
	got.Generation++
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 12)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	stored = garageClient.buckets["ext-bucket-1"]
	if slices.Contains(stored.GlobalAliases, "media") || !slices.Contains(stored.GlobalAliases, "media-v2") || !slices.Contains(stored.GlobalAliases, "legacy-media") {
		t.Fatalf("GlobalAliases after rename = %v, want [legacy-media media-v2]", stored.GlobalAliases)
	}

	// Declaring the pre-existing unowned local alias must report OwnershipConflict without adopting it.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LocalAliases = []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "app-key", Alias: "existing-local"}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Status.OwnedLocalAliases) != 0 {
		t.Fatalf("OwnedLocalAliases = %+v, want empty", got.Status.OwnedLocalAliases)
	}

	// Declaring lifecycleRules on an adopted bucket with pre-existing rules must report OwnershipConflict.
	got.Spec.LocalAliases = nil
	got.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
		ID:         "managed",
		Enabled:    true,
		Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
		Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
	}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
	if len(garageClient.buckets["ext-bucket-1"].LifecycleRules) != 1 || garageClient.buckets["ext-bucket-1"].LifecycleRules[0].ID != "ext-rule" {
		t.Fatalf("pre-existing lifecycle rules mutated: %+v", garageClient.buckets["ext-bucket-1"].LifecycleRules)
	}
}

func TestGarageBucketAdoptCreatesWhenAliasAbsent(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "fresh", Namespace: "apps", UID: "adopt-absent-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "fresh-bucket",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
		},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}).
		WithObjects(bucket).
		Build()
	garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket)}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 12)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if garageClient.createCalls != 1 {
		t.Fatalf("createCalls = %d, want 1", garageClient.createCalls)
	}
	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID == "" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"fresh-bucket"}) {
		t.Fatalf("status = %+v", got.Status)
	}
}

func TestGarageBucketAdoptRejectsCompetingOwnersAndProvisioning(t *testing.T) {
	now := metav1.Now()
	tests := []struct {
		name           string
		existingBucket garage.Bucket
		peers          []client.Object
		wantMessageSub string
	}{
		{
			name:           "rejects same-namespace owner by bucket ID even via different globalAlias",
			existingBucket: garage.Bucket{ID: "b1", GlobalAliases: []string{"primary", "secondary"}},
			peers: []client.Object{
				&v1alpha1.GarageBucket{
					ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns-b", UID: "owner-uid"},
					Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "primary"},
					Status:     v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"primary"}},
				},
			},
			wantMessageSub: "already owned by another resource",
		},
		{
			name:           "rejects cross-namespace owner by bucket ID",
			existingBucket: garage.Bucket{ID: "b1", GlobalAliases: []string{"secondary"}},
			peers: []client.Object{
				&v1alpha1.GarageBucket{
					ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns-a", UID: "owner-uid"},
					Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "primary"},
					Status:     v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"primary"}},
				},
			},
			wantMessageSub: "already owned by another resource",
		},
		{
			name:           "rejects competing owner currently deleting",
			existingBucket: garage.Bucket{ID: "b1", GlobalAliases: []string{"secondary"}},
			peers: []client.Object{
				&v1alpha1.GarageBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:              "deleting-owner",
						Namespace:         "ns-a",
						UID:               "del-uid",
						DeletionTimestamp: &now,
						Finalizers:        []string{garageBucketFinalizer},
					},
					Spec:   v1alpha1.GarageBucketSpec{GlobalAlias: "secondary", DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete},
					Status: v1alpha1.GarageBucketStatus{BucketID: "b1"},
				},
			},
			wantMessageSub: "already owned by another resource",
		},
		{
			name:           "rejects competing owner still provisioning after reservation alias removal",
			existingBucket: garage.Bucket{ID: "b1", GlobalAliases: []string{"secondary"}},
			peers: []client.Object{
				&v1alpha1.GarageBucket{
					ObjectMeta: metav1.ObjectMeta{Name: "prov-owner", Namespace: "ns-a", UID: "prov-uid"},
					Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "secondary"},
					Status: v1alpha1.GarageBucketStatus{
						BucketID:           "b1",
						OwnedGlobalAliases: []string{"secondary"},
						Provisioning:       &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-prov", Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
					},
				},
			},
			wantMessageSub: "still being provisioned",
		},
		{
			name:           "rejects bucket holding reservation alias even without peer CR",
			existingBucket: garage.Bucket{ID: "b1", GlobalAliases: []string{"gc-uid-orphan", "secondary"}},
			wantMessageSub: "still being provisioned",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			apiScheme, err := newScheme()
			if err != nil {
				t.Fatal(err)
			}
			adopter := &v1alpha1.GarageBucket{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "adopter",
					Namespace:  "ns-b",
					UID:        "adopter-uid",
					Generation: 1,
					Finalizers: []string{garageBucketFinalizer},
				},
				Spec: v1alpha1.GarageBucketSpec{
					GlobalAlias: "secondary",
					Adopt:       true,
				},
			}
			objects := append([]client.Object{adopter}, tc.peers...)
			kubeClient := newBucketFakeClientBuilder(apiScheme).
				WithStatusSubresource(&v1alpha1.GarageBucket{}).
				WithObjects(objects...).
				Build()
			garageClient := &fakeGarageClient{
				buckets: map[string]garage.Bucket{tc.existingBucket.ID: tc.existingBucket},
			}
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

			driveBucketReconcile(t, reconciler, reconcileRequest(adopter), 5)
			assertReadyReason(t, kubeClient, adopter, metav1.ConditionFalse, "OwnershipConflict")
			var got v1alpha1.GarageBucket
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopter), &got); err != nil {
				t.Fatal(err)
			}
			if got.Status.BucketID != "" || len(got.Status.OwnedGlobalAliases) != 0 {
				t.Fatalf("adopter unexpectedly bound: %+v", got.Status)
			}
			if len(got.Finalizers) != 0 {
				t.Fatalf("stray finalizer not released: %v", got.Finalizers)
			}
			cond := meta.FindStatusCondition(got.Status.Conditions, readyConditionType)
			if cond == nil || !strings.Contains(cond.Message, tc.wantMessageSub) {
				t.Fatalf("condition = %+v, want message containing %q", cond, tc.wantMessageSub)
			}
		})
	}
}

func TestGarageBucketAdoptListErrorRetriesWithoutGarageAPIError(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	adopter := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "adopter", Namespace: "apps", UID: "adopter-err-uid", Generation: 1},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media", Adopt: true},
	}
	listErr := errors.New("apiserver list timeout")
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}).
		WithObjects(adopter).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
				return listErr
			},
		}).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{"b1": {ID: "b1", GlobalAliases: []string{"media"}}},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	_, err = reconciler.Reconcile(context.Background(), reconcileRequest(adopter))
	if !errors.Is(err, listErr) {
		t.Fatalf("Reconcile() err = %v, want %v", err, listErr)
	}
	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopter), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "" || len(got.Status.Conditions) != 0 {
		t.Fatalf("status mutated on Kubernetes list failure: %+v", got.Status)
	}
}

func TestGarageBucketAdoptOwnershipStabilityAndDeletionPolicy(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "stable-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "media",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
		},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}).
		WithObjects(bucket).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{"orig-id": {ID: "orig-id", GlobalAliases: []string{"media"}}},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "orig-id" || !slices.Contains(got.Finalizers, garageBucketFinalizer) {
		t.Fatalf("adopted Delete bucket state = bucketID=%q finalizers=%v", got.Status.BucketID, got.Finalizers)
	}

	// Clearing adopt must never relinquish ownership.
	got.Spec.Adopt = false
	got.Generation++
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "orig-id" || !slices.Equal(got.Status.OwnedGlobalAliases, []string{"media"}) {
		t.Fatalf("clearing adopt altered ownership: %+v", got.Status)
	}

	// Re-enabling adopt and replacing the Garage bucket must never transfer ownership.
	got.Spec.Adopt = true
	got.Generation++
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	delete(garageClient.buckets, "orig-id")
	garageClient.buckets["replacement-id"] = garage.Bucket{ID: "replacement-id", GlobalAliases: []string{"media"}}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketNotFound")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "orig-id" {
		t.Fatalf("BucketID = %q, want orig-id (must not transfer to replacement)", got.Status.BucketID)
	}

	// Deleting the CR with DeletionPolicy=Delete targets orig-id and never deletes replacement-id.
	if err := kubeClient.Delete(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if !slices.Equal(garageClient.deletedBucketIDs, []string{"orig-id"}) {
		t.Fatalf("deletedBucketIDs = %v, want [orig-id]", garageClient.deletedBucketIDs)
	}
	if _, ok := garageClient.buckets["replacement-id"]; !ok {
		t.Fatal("replacement bucket was deleted")
	}
}

func TestGarageBucketAdoptDeletionPolicyDeletesAdoptedBucket(t *testing.T) {
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "adopt-del-uid", Generation: 1},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "media",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
		},
	}
	kubeClient := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}).
		WithObjects(bucket).
		Build()
	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{"ext-del": {ID: "ext-del", GlobalAliases: []string{"media"}}},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Delete(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if _, ok := garageClient.buckets["ext-del"]; ok {
		t.Fatal("adopted Delete bucket still exists in Garage")
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); !apierrors.IsNotFound(err) {
		t.Fatalf("expected CR deleted, got err=%v", err)
	}
}

func newAdoptTestReconciler(t *testing.T, buckets map[string]garage.Bucket, intercept *interceptor.Funcs, objects ...client.Object) (client.Client, *fakeGarageClient, *GarageBucketReconciler) {
	t.Helper()
	apiScheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	builder := newBucketFakeClientBuilder(apiScheme).
		WithStatusSubresource(&v1alpha1.GarageBucket{}, &v1alpha1.GarageAccessKey{}).
		WithObjects(objects...)
	if intercept != nil {
		builder = builder.WithInterceptorFuncs(*intercept)
	}
	kubeClient := builder.Build()
	if buckets == nil {
		buckets = make(map[string]garage.Bucket)
	}
	garageClient := &fakeGarageClient{buckets: buckets}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
	return kubeClient, garageClient, reconciler
}

func drainReconcileQueue(q workqueue.TypedRateLimitingInterface[reconcile.Request]) []reconcile.Request {
	var out []reconcile.Request
	for q.Len() > 0 {
		item, shutdown := q.Get()
		if shutdown {
			break
		}
		out = append(out, item)
		q.Done(item)
	}
	return out
}

func TestGarageBucketOwnershipReleaseWatch(t *testing.T) {
	waitingMedia := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-media", Namespace: "ns-b", UID: "uid-wait-media"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media", Adopt: true},
	}
	waitingOther := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "waiting-other", Namespace: "ns-e", UID: "uid-wait-other"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "other-alias", Adopt: true},
	}
	boundAdopt := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "bound", Namespace: "ns-c", UID: "uid-bound"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "other", Adopt: true},
		Status:     v1alpha1.GarageBucketStatus{BucketID: "b-other"},
	}
	nonAdoptMedia := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "non-adopt", Namespace: "ns-d", UID: "uid-non"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media", Adopt: false},
	}
	_, _, reconciler := newAdoptTestReconciler(t, nil, nil, waitingMedia, waitingOther, boundAdopt, nonAdoptMedia)
	watchHandler := reconciler.bucketOwnershipReleaseHandler()

	owner := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns-a", UID: "uid-owner"},
		Status:     v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"media", "renamed"}},
	}
	ownerRenamed := owner.DeepCopy()
	ownerRenamed.Status.OwnedGlobalAliases = []string{"renamed"}

	claiming := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "claiming", Namespace: "ns-a", UID: "uid-claiming"},
		Status:     v1alpha1.GarageBucketStatus{AdoptingBucketID: "b1"},
	}
	promoted := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "claiming", Namespace: "ns-a", UID: "uid-claiming"},
		Status:     v1alpha1.GarageBucketStatus{BucketID: "b1", OwnedGlobalAliases: []string{"media"}},
	}
	cleared := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "claiming", Namespace: "ns-a", UID: "uid-claiming"},
	}
	unbound := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "unbound", Namespace: "ns-a", UID: "uid-unbound"},
	}

	// Same-ID claim promotion must NOT enqueue unrelated adopters.
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer q.ShutDown()
	watchHandler.UpdateFunc(context.Background(), event.UpdateEvent{ObjectOld: claiming, ObjectNew: promoted}, q)
	if got := drainReconcileQueue(q); len(got) != 0 {
		t.Fatalf("same-ID promotion enqueued %+v, want empty", got)
	}

	// Releasing an owned global alias during rename must enqueue only unbound buckets targeting that alias.
	watchHandler.UpdateFunc(context.Background(), event.UpdateEvent{ObjectOld: owner, ObjectNew: ownerRenamed}, q)
	got := drainReconcileQueue(q)
	if len(got) != 2 ||
		!slices.Contains(got, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(waitingMedia)}) ||
		!slices.Contains(got, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(nonAdoptMedia)}) {
		t.Fatalf("alias release enqueued %+v, want waiting-media and non-adopt only", got)
	}

	// Withdrawing a claim must enqueue unbound adopting buckets across namespaces.
	watchHandler.UpdateFunc(context.Background(), event.UpdateEvent{ObjectOld: claiming, ObjectNew: cleared}, q)
	got = drainReconcileQueue(q)
	if len(got) != 2 ||
		!slices.Contains(got, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(waitingMedia)}) ||
		!slices.Contains(got, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(waitingOther)}) {
		t.Fatalf("claim withdrawal enqueued %+v, want both waiting adopters", got)
	}

	// Deleting a bound or claiming owner wakes waiting adopters; deleting an unbound bucket does not.
	watchHandler.DeleteFunc(context.Background(), event.DeleteEvent{Object: unbound}, q)
	if got := drainReconcileQueue(q); len(got) != 0 {
		t.Fatalf("unbound delete enqueued %+v, want empty", got)
	}
	watchHandler.DeleteFunc(context.Background(), event.DeleteEvent{Object: owner}, q)
	if got := drainReconcileQueue(q); len(got) != 2 {
		t.Fatalf("bound delete enqueued %+v, want 2 waiting adopters", got)
	}
}

func TestGarageBucketAdoptReleasesOrphanedLifecycleFinalizer(t *testing.T) {
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "media",
			Namespace:  "apps",
			UID:        "orphan-lc-uid",
			Generation: 1,
			Finalizers: []string{garageBucketLifecycleFinalizer},
		},
		Spec: v1alpha1.GarageBucketSpec{
			GlobalAlias:    "media",
			Adopt:          true,
			DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyRetain,
		},
	}
	kubeClient, garageClient, reconciler := newAdoptTestReconciler(t, map[string]garage.Bucket{
		"ext-lc": {
			ID:            "ext-lc",
			GlobalAliases: []string{"media"},
			LifecycleRules: []garage.BucketLifecycleRule{{
				ID:         "ext-expire",
				Enabled:    true,
				Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
			}},
		},
	}, nil, bucket)

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	var got v1alpha1.GarageBucket
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.BucketID != "ext-lc" || got.Status.OwnedLifecycle || slices.Contains(got.Finalizers, garageBucketLifecycleFinalizer) {
		t.Fatalf("adopted state = bucketID=%q ownedLifecycle=%v finalizers=%v", got.Status.BucketID, got.Status.OwnedLifecycle, got.Finalizers)
	}

	// Re-adding the lifecycle finalizer onto the already-bound CR (e.g. reapplying an exported manifest) must NOT erase external rules.
	got.Finalizers = append(got.Finalizers, garageBucketLifecycleFinalizer)
	if err := kubeClient.Update(context.Background(), &got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.OwnedLifecycle || slices.Contains(got.Finalizers, garageBucketLifecycleFinalizer) {
		t.Fatalf("re-applied lifecycle finalizer not stripped: ownedLifecycle=%v finalizers=%v", got.Status.OwnedLifecycle, got.Finalizers)
	}
	if garageClient.updateCalls != 0 {
		t.Fatalf("UpdateBucket calls = %d, want 0", garageClient.updateCalls)
	}
	if rules := garageClient.buckets["ext-lc"].LifecycleRules; len(rules) != 1 || rules[0].ID != "ext-expire" {
		t.Fatalf("external lifecycle rules altered: %+v", rules)
	}
}

func TestGarageBucketAdoptDeleteFinalizerEstablishedBeforeBinding(t *testing.T) {
	t.Run("establishes finalizer before claim and bind so immediate deletion removes bucket", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		bucket := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "media", Namespace: "apps", UID: "adopt-del-first", Generation: 1},
			Spec: v1alpha1.GarageBucketSpec{
				GlobalAlias:    "media",
				Adopt:          true,
				DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
			},
		}
		kubeClient := newBucketFakeClientBuilder(apiScheme).
			WithStatusSubresource(&v1alpha1.GarageBucket{}).
			WithObjects(bucket).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{"ext-del": {ID: "ext-del", GlobalAliases: []string{"media"}}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		// Pass 1 must add the cleanup finalizer before claiming or binding ownership.
		res, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
		if err != nil || res != immediateRequeue {
			t.Fatalf("pass 1 = (%+v, %v), want immediateRequeue", res, err)
		}
		var got v1alpha1.GarageBucket
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(got.Finalizers, garageBucketFinalizer) || got.Status.BucketID != "" || got.Status.AdoptingBucketID != "" {
			t.Fatalf("after pass 1: finalizers=%v status=%+v", got.Finalizers, got.Status)
		}

		// Pass 2 claims adoption; Pass 3 binds ownership with the finalizer already established.
		for range 2 {
			res, err = reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
			if err != nil || res != immediateRequeue {
				t.Fatalf("adopt step = (%+v, %v), want immediateRequeue", res, err)
			}
		}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.BucketID != "ext-del" || !slices.Contains(got.Finalizers, garageBucketFinalizer) {
			t.Fatalf("after bind: bucketID=%q finalizers=%v", got.Status.BucketID, got.Finalizers)
		}

		// Deleting immediately after binding (before reaching Ready) must still delete the adopted bucket.
		if err := kubeClient.Delete(context.Background(), &got); err != nil {
			t.Fatal(err)
		}
		driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
		if _, ok := garageClient.buckets["ext-del"]; ok {
			t.Fatal("adopted bucket was left behind after deletion immediately following bind")
		}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &got); !apierrors.IsNotFound(err) {
			t.Fatalf("expected CR deleted, got err=%v", err)
		}
	})

	t.Run("repeats ownership precheck after adding finalizer and releases finalizer on conflict", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		adopter := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "adopter", Namespace: "ns-b", UID: "adopt-recheck-uid", Generation: 1},
			Spec: v1alpha1.GarageBucketSpec{
				GlobalAlias:    "media",
				Adopt:          true,
				DeletionPolicy: v1alpha1.GarageBucketDeletionPolicyDelete,
			},
		}
		kubeClient := newBucketFakeClientBuilder(apiScheme).
			WithStatusSubresource(&v1alpha1.GarageBucket{}).
			WithObjects(adopter).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{"ext-1": {ID: "ext-1", GlobalAliases: []string{"media"}}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		// Pass 1 adds finalizer.
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopter)); err != nil {
			t.Fatal(err)
		}

		// A competing owner binds the bucket before Pass 2 runs.
		competing := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "owner", Namespace: "ns-a", UID: "owner-uid", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "media"},
			Status:     v1alpha1.GarageBucketStatus{BucketID: "ext-1", OwnedGlobalAliases: []string{"media"}},
		}
		if err := kubeClient.Create(context.Background(), competing); err != nil {
			t.Fatal(err)
		}

		driveBucketReconcile(t, reconciler, reconcileRequest(adopter), 5)
		assertReadyReason(t, kubeClient, adopter, metav1.ConditionFalse, "OwnershipConflict")
		var got v1alpha1.GarageBucket
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopter), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.BucketID != "" || got.Status.AdoptingBucketID != "" || len(got.Finalizers) != 0 {
			t.Fatalf("adopter did not cleanly abort after conflict: finalizers=%v status=%+v", got.Finalizers, got.Status)
		}
	})
}

func TestGarageBucketAdoptDelayedStatusWritesPreventCompetingOwners(t *testing.T) {
	t.Run("delayed claim write committing after peer binds never creates dual owners", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		adopterA := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "ns-a", UID: "uid-a", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		adopterB := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns-b", UID: "uid-b", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		var delayedWrite *v1alpha1.GarageBucket
		delayA := true
		kubeClient := newBucketFakeClientBuilder(apiScheme).
			WithStatusSubresource(&v1alpha1.GarageBucket{}).
			WithObjects(adopterA, adopterB).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if delayA && obj.GetNamespace() == "ns-a" && obj.GetName() == "a" {
						delayA = false
						delayedWrite = obj.DeepCopyObject().(*v1alpha1.GarageBucket)
						return context.DeadlineExceeded
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			}).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{"ext-1": {ID: "ext-1", GlobalAliases: []string{"shared"}}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		// Adopter A attempts to claim adoption, but its status update times out before reaching the API server.
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterA)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("adopterA err = %v, want DeadlineExceeded", err)
		}
		if delayedWrite == nil || delayedWrite.Status.AdoptingBucketID != "ext-1" || delayedWrite.Status.BucketID != "" {
			t.Fatalf("unexpected delayed write payload: %+v", delayedWrite)
		}

		// Adopter B passes ownership checks, binds ext-1, and reaches BucketReady.
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterB), 10)
		assertReadyReason(t, kubeClient, adopterB, metav1.ConditionTrue, "BucketReady")

		// Now A's delayed status update arrives at the API server and commits (matching RV).
		if err := kubeClient.Status().Update(context.Background(), delayedWrite); err != nil {
			t.Fatalf("delayed status commit failed: %v", err)
		}

		// Reconciling A must observe B's ownership, clear its claim, and report OwnershipConflict without binding.
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterA), 10)
		assertReadyReason(t, kubeClient, adopterA, metav1.ConditionFalse, "OwnershipConflict")
		var gotA, gotB v1alpha1.GarageBucket
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopterA), &gotA); err != nil {
			t.Fatal(err)
		}
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopterB), &gotB); err != nil {
			t.Fatal(err)
		}
		if gotA.Status.BucketID != "" || gotA.Status.AdoptingBucketID != "" {
			t.Fatalf("adopterA unexpectedly retained claim or ownership: %+v", gotA.Status)
		}
		if gotB.Status.BucketID != "ext-1" {
			t.Fatalf("adopterB lost ownership: %+v", gotB.Status)
		}
	})

	t.Run("delayed bind write while claim is persisted blocks peer adoption", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		adopterA := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "ns-a", UID: "uid-a", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		adopterB := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns-b", UID: "uid-b", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		var delayedBind *v1alpha1.GarageBucket
		delayABind := false
		kubeClient := newBucketFakeClientBuilder(apiScheme).
			WithStatusSubresource(&v1alpha1.GarageBucket{}).
			WithObjects(adopterA, adopterB).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if delayABind && obj.GetNamespace() == "ns-a" && obj.GetName() == "a" {
						delayABind = false
						delayedBind = obj.DeepCopyObject().(*v1alpha1.GarageBucket)
						return context.DeadlineExceeded
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			}).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{"ext-1": {ID: "ext-1", GlobalAliases: []string{"shared"}}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		// Pass 1: A durably records its claim.
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterA)); err != nil {
			t.Fatal(err)
		}
		// Pass 2: A's promotion write times out in flight.
		delayABind = true
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterA)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("adopterA bind err = %v, want DeadlineExceeded", err)
		}
		if delayedBind == nil || delayedBind.Status.BucketID != "ext-1" {
			t.Fatalf("unexpected delayed bind payload: %+v", delayedBind)
		}

		// While A's bind write is in flight, B observes A's durable claim and must be rejected.
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterB), 5)
		assertReadyReason(t, kubeClient, adopterB, metav1.ConditionFalse, "OwnershipConflict")
		var gotB v1alpha1.GarageBucket
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopterB), &gotB); err != nil {
			t.Fatal(err)
		}
		if gotB.Status.BucketID != "" || gotB.Status.AdoptingBucketID != "" {
			t.Fatalf("adopterB claimed or bound despite active claim: %+v", gotB.Status)
		}

		// A's delayed bind commits and A finishes reconciling cleanly as the sole owner.
		if err := kubeClient.Status().Update(context.Background(), delayedBind); err != nil {
			t.Fatalf("delayed bind commit failed: %v", err)
		}
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterA), 5)
		assertReadyReason(t, kubeClient, adopterA, metav1.ConditionTrue, "BucketReady")
	})

	t.Run("dual claims with delayed bind on loser wait for loser fence before winner binds", func(t *testing.T) {
		apiScheme, err := newScheme()
		if err != nil {
			t.Fatal(err)
		}
		// uid-a < uid-b, so A precedes B in tie-breaking.
		adopterA := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "ns-a", UID: "uid-a", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		adopterB := &v1alpha1.GarageBucket{
			ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns-b", UID: "uid-b", Generation: 1},
			Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "shared", Adopt: true},
		}
		var delayedAClaim, delayedBBind *v1alpha1.GarageBucket
		interceptAClaim := true
		interceptBBind := false
		kubeClient := newBucketFakeClientBuilder(apiScheme).
			WithStatusSubresource(&v1alpha1.GarageBucket{}).
			WithObjects(adopterA, adopterB).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if interceptAClaim && obj.GetNamespace() == "ns-a" && obj.GetName() == "a" {
						interceptAClaim = false
						delayedAClaim = obj.DeepCopyObject().(*v1alpha1.GarageBucket)
						return context.DeadlineExceeded
					}
					if interceptBBind && obj.GetNamespace() == "ns-b" && obj.GetName() == "b" {
						interceptBBind = false
						delayedBBind = obj.DeepCopyObject().(*v1alpha1.GarageBucket)
						return context.DeadlineExceeded
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			}).
			Build()
		garageClient := &fakeGarageClient{
			buckets: map[string]garage.Bucket{"ext-1": {ID: "ext-1", GlobalAliases: []string{"shared"}}},
		}
		reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

		// 1. A's claim write is delayed in flight.
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterA)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("adopterA claim err = %v, want DeadlineExceeded", err)
		}
		// 2. B commits its claim, then B's bind write is also delayed in flight.
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterB)); err != nil {
			t.Fatal(err)
		}
		interceptBBind = true
		if _, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterB)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("adopterB bind err = %v, want DeadlineExceeded", err)
		}
		// 3. A's delayed claim commits: both A and B now hold AdoptingBucketID=ext-1 while B's bind is in flight.
		if err := kubeClient.Status().Update(context.Background(), delayedAClaim); err != nil {
			t.Fatalf("delayedAClaim commit failed: %v", err)
		}
		// 4. Winner A reconciles: MUST wait without binding while loser B still holds a claim.
		res, err := reconciler.Reconcile(context.Background(), reconcileRequest(adopterA))
		if err != nil || res.RequeueAfter != adoptionClaimWaitInterval {
			t.Fatalf("winner A wait = (%+v, %v), want RequeueAfter=%v", res, err, adoptionClaimWaitInterval)
		}
		var gotA v1alpha1.GarageBucket
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopterA), &gotA); err != nil {
			t.Fatal(err)
		}
		if gotA.Status.BucketID != "" || gotA.Status.AdoptingBucketID != "ext-1" {
			t.Fatalf("winner A promoted before loser cleared claim: %+v", gotA.Status)
		}
		// 5. Loser B reconciles: clears its claim (bumping RV) and reports OwnershipConflict.
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterB), 5)
		assertReadyReason(t, kubeClient, adopterB, metav1.ConditionFalse, "OwnershipConflict")
		// 6. B's delayed bind arrives with stale RV and MUST be rejected by optimistic concurrency.
		if err := kubeClient.Status().Update(context.Background(), delayedBBind); !apierrors.IsConflict(err) {
			t.Fatalf("stale delayedBBind err = %v, want 409 Conflict", err)
		}
		// 7. Winner A now sees zero competing claims and binds cleanly as sole owner.
		driveBucketReconcile(t, reconciler, reconcileRequest(adopterA), 10)
		assertReadyReason(t, kubeClient, adopterA, metav1.ConditionTrue, "BucketReady")
		if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(adopterA), &gotA); err != nil {
			t.Fatal(err)
		}
		if gotA.Status.BucketID != "ext-1" {
			t.Fatalf("winner A BucketID = %q, want ext-1", gotA.Status.BucketID)
		}
	})
}

func TestGarageBucketReconcileNeverLeaksAdminTokenFromUpstreamError(t *testing.T) {
	const tokenMarker = "adm-token-id.reconciler-secret-marker"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = fmt.Fprintf(w, "reflected header: %s", r.Header.Get("Authorization"))
	}))
	defer server.Close()

	httpClient, err := garage.NewHTTPClient(server.URL, tokenMarker, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	kubeClient, bucket := newActiveBucket(t, "")
	recorder := &fakeEventRecorder{}
	reconciler := &GarageBucketReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Garage:    httpClient,
		Recorder:  recorder,
	}

	var reconcileErr error
	for range 5 {
		_, reconcileErr = reconciler.Reconcile(t.Context(), reconcileRequest(bucket))
		if reconcileErr != nil {
			break
		}
	}
	if reconcileErr == nil {
		t.Fatal("expected reconciliation error from 502 upstream")
	}
	if strings.Contains(fmt.Sprintf("%v %#v", reconcileErr, reconcileErr), tokenMarker) {
		t.Fatalf("reconciliation error leaked admin token: %v", reconcileErr)
	}
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(t.Context(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	for _, cond := range got.Status.Conditions {
		if strings.Contains(cond.Message, tokenMarker) {
			t.Fatalf("status condition leaked admin token: %+v", cond)
		}
	}
	if len(recorder.events) == 0 {
		t.Fatal("expected Warning event for GarageAPIError")
	}
	for _, ev := range recorder.events {
		if strings.Contains(ev.message, tokenMarker) {
			t.Fatalf("event leaked admin token: %+v", ev)
		}
	}
}
