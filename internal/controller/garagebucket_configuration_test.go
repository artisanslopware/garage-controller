package controller

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestGarageBucketReconcileManagesQuotas(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "")
	stored := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stored); err != nil {
		t.Fatal(err)
	}
	maxSize := resource.MustParse("10Mi")
	stored.Spec.Quotas = &v1alpha1.GarageBucketQuotas{MaxSize: &maxSize, MaxObjects: ptr.To(int64(250))}
	if err := kubeClient.Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{buckets: make(map[string]garage.Bucket)}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 15)

	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	b := garageClient.buckets[got.Status.BucketID]
	if b.Quotas.MaxSize == nil || *b.Quotas.MaxSize != 10*1024*1024 || b.Quotas.MaxObjects == nil || *b.Quotas.MaxObjects != 250 {
		t.Fatalf("Garage quotas = %+v, want 10Mi / 250", b.Quotas)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Omitting spec.quotas leaves existing Garage quotas untouched.
	updatesBefore := garageClient.updateCalls
	got.Spec.Quotas = nil
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("UpdateBucket called when spec.quotas was omitted: %d -> %d", updatesBefore, garageClient.updateCalls)
	}
	b = garageClient.buckets[got.Status.BucketID]
	if b.Quotas.MaxSize == nil || *b.Quotas.MaxSize != 10*1024*1024 || b.Quotas.MaxObjects == nil || *b.Quotas.MaxObjects != 250 {
		t.Fatalf("Garage quotas modified when spec.quotas omitted = %+v", b.Quotas)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Setting spec.quotas to {} explicitly clears limits in Garage back to unlimited.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.Quotas = &v1alpha1.GarageBucketQuotas{}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	b = garageClient.buckets[got.Status.BucketID]
	if b.Quotas.MaxSize != nil || b.Quotas.MaxObjects != nil {
		t.Fatalf("Garage quotas after explicit clear = %+v, want nil/nil", b.Quotas)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Invalid fractional MaxSize reports InvalidQuotas without calling UpdateBucket.
	updatesBefore = garageClient.updateCalls
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	badSize := resource.MustParse("100m")
	got.Spec.Quotas = &v1alpha1.GarageBucketQuotas{MaxSize: &badSize}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("UpdateBucket called on invalid quota: %d -> %d", updatesBefore, garageClient.updateCalls)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidQuotas")
}

func TestGarageBucketReconcileManagesWebsiteAccessAndCORS(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-1")
	bucket.Spec.WebsiteAccess = &v1alpha1.GarageBucketWebsiteAccess{
		Enabled:       true,
		IndexDocument: "index.html",
		ErrorDocument: "404.html",
		RoutingRules: []v1alpha1.GarageBucketWebsiteRoutingRule{{
			Condition: &v1alpha1.GarageBucketWebsiteCondition{
				HTTPErrorCodeReturnedEquals: ptr.To(int32(404)),
				KeyPrefixEquals:             ptr.To("docs/"),
			},
			Redirect: v1alpha1.GarageBucketWebsiteRedirect{
				HostName:             "example.com",
				Protocol:             "https",
				ReplaceKeyPrefixWith: ptr.To("guide/"),
			},
		}},
	}
	bucket.Spec.CORSRules = &[]v1alpha1.GarageBucketCORSRule{{
		ID:             "web",
		MaxAgeSeconds:  ptr.To(int64(3600)),
		AllowedOrigins: []string{"https://example.com"},
		AllowedMethods: []string{"GET", "HEAD"},
		AllowedHeaders: []string{"*"},
		ExposeHeaders:  []string{"ETag"},
	}}
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	live := garageClient.buckets["bucket-1"]
	if !live.WebsiteAccess || live.WebsiteConfig == nil || live.WebsiteConfig.IndexDocument != "index.html" ||
		ptr.Deref(live.WebsiteConfig.ErrorDocument, "") != "404.html" || len(live.WebsiteConfig.RoutingRules) != 1 ||
		ptr.Deref(live.WebsiteConfig.RoutingRules[0].Redirect.HTTPRedirectCode, 0) != 302 {
		t.Fatalf("website after apply = %v, %+v", live.WebsiteAccess, live.WebsiteConfig)
	}
	if garageClient.lastUpdate.WebsiteAccess == nil || garageClient.lastUpdate.WebsiteAccess.RoutingRules == nil ||
		(*garageClient.lastUpdate.WebsiteAccess.RoutingRules)[0].Redirect.HTTPRedirectCode != nil {
		t.Fatalf("UpdateBucket populated omitted httpRedirectCode: %+v", garageClient.lastUpdate.WebsiteAccess)
	}
	if len(live.CORSRules) != 1 || live.CORSRules[0].ID != "web" {
		t.Fatalf("corsRules after apply = %+v", live.CORSRules)
	}
	// Steady-state reconcile must not loop even when httpRedirectCode was omitted in spec.
	updatesBefore := garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("unexpected UpdateBucket in steady state: %d -> %d", updatesBefore, garageClient.updateCalls)
	}

	// Clearing routingRules while keeping websiteAccess enabled must clear them in Garage.
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.WebsiteAccess.RoutingRules = nil
	got.Spec.WebsiteAccess.ErrorDocument = ""
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	live = garageClient.buckets["bucket-1"]
	if !live.WebsiteAccess || live.WebsiteConfig == nil || len(live.WebsiteConfig.RoutingRules) != 0 || live.WebsiteConfig.ErrorDocument != nil {
		t.Fatalf("website after clearing routingRules = %v, %+v", live.WebsiteAccess, live.WebsiteConfig)
	}

	// Omitting websiteAccess and corsRules leaves existing Garage settings untouched.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.WebsiteAccess = nil
	got.Spec.CORSRules = nil
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	updatesBefore = garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("UpdateBucket called when websiteAccess and corsRules were omitted: %d -> %d", updatesBefore, garageClient.updateCalls)
	}
	live = garageClient.buckets["bucket-1"]
	if !live.WebsiteAccess || len(live.CORSRules) != 1 {
		t.Fatalf("omitted websiteAccess/corsRules modified Garage state: %+v", live)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Explicitly setting websiteAccess.enabled=false and corsRules=[] disables website hosting and clears CORS rules.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	emptyCORS := []v1alpha1.GarageBucketCORSRule{}
	got.Spec.WebsiteAccess = &v1alpha1.GarageBucketWebsiteAccess{Enabled: false}
	got.Spec.CORSRules = &emptyCORS
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	live = garageClient.buckets["bucket-1"]
	if live.WebsiteAccess || live.WebsiteConfig != nil || len(live.CORSRules) != 0 {
		t.Fatalf("bucket after clearing website and CORS = %+v", live)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Invalid websiteAccess spec must report InvalidWebsiteAccess without calling UpdateBucket.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.WebsiteAccess = &v1alpha1.GarageBucketWebsiteAccess{Enabled: true}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	updatesBefore = garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatal("called UpdateBucket on invalid websiteAccess")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidWebsiteAccess")

	// Invalid CORS spec must report InvalidCORSRules without calling UpdateBucket.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.WebsiteAccess = nil
	got.Spec.CORSRules = &[]v1alpha1.GarageBucketCORSRule{{AllowedMethods: []string{"GET"}}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	updatesBefore = garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatal("called UpdateBucket on invalid corsRules")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidCORSRules")

	// Garage 400 rejection on UpdateBucket must report InvalidBucketConfig without returning an error.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.CORSRules = &[]v1alpha1.GarageBucketCORSRule{{AllowedOrigins: []string{"*"}, AllowedMethods: []string{"GET"}, AllowedHeaders: []string{"bad header"}}}
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	garageClient.updateErr = fmt.Errorf("%w: %w", garage.ErrInvalidBucketConfig, &garage.APIError{
		StatusCode: http.StatusBadRequest,
		Status:     "400 Bad Request",
		Code:       "InvalidRequest",
		Definitive: true,
	})
	result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidBucketConfig")
}

func TestGarageBucketReconcileManagesLifecycleRulesAndReadback(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-1")
	bucket.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{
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
			ID:                             "abort-logs-mpu",
			Enabled:                        true,
			Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
			AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 7},
		},
		{
			ID:         "archive-cutoff",
			Enabled:    false,
			Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
			Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Date: "2032-06-15T00:00:00Z"},
		},
	}
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Retain bucket must hold only the dedicated lifecycle finalizer while spec.lifecycleRules is managed.
	got := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(got, garageBucketLifecycleFinalizer) {
		t.Fatal("expected lifecycle finalizer while spec.lifecycleRules is managed")
	}
	if controllerutil.ContainsFinalizer(got, garageBucketFinalizer) {
		t.Fatal("unexpected bucket deletion finalizer on Retain bucket")
	}

	live := garageClient.buckets["bucket-1"]
	if len(live.LifecycleRules) != 3 ||
		live.LifecycleRules[0].ID != "expire-logs" || !live.LifecycleRules[0].Enabled ||
		live.LifecycleRules[0].Filter == nil || ptr.Deref(live.LifecycleRules[0].Filter.Prefix, "") != "logs/" ||
		ptr.Deref(live.LifecycleRules[0].Filter.ObjectSizeGreaterThan, 0) != 524288 ||
		ptr.Deref(live.LifecycleRules[0].Filter.ObjectSizeLessThan, 0) != 1610612736 ||
		live.LifecycleRules[0].Expiration == nil || ptr.Deref(live.LifecycleRules[0].Expiration.Days, 0) != 30 ||
		live.LifecycleRules[1].ID != "abort-logs-mpu" || !live.LifecycleRules[1].Enabled ||
		live.LifecycleRules[1].Filter == nil || ptr.Deref(live.LifecycleRules[1].Filter.Prefix, "") != "logs/" ||
		live.LifecycleRules[1].AbortIncompleteMultipartUpload == nil || live.LifecycleRules[1].AbortIncompleteMultipartUpload.DaysAfterInitiation != 7 ||
		live.LifecycleRules[2].ID != "archive-cutoff" || live.LifecycleRules[2].Enabled ||
		live.LifecycleRules[2].Filter != nil ||
		live.LifecycleRules[2].Expiration == nil || live.LifecycleRules[2].Expiration.Date != "2032-06-15T00:00:00Z" {
		t.Fatalf("lifecycleRules after apply = %+v", live.LifecycleRules)
	}

	// Steady-state reconcile must not call UpdateBucket again.
	updatesBefore := garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("unexpected UpdateBucket in steady state: %d -> %d", updatesBefore, garageClient.updateCalls)
	}

	// Omitting spec.lifecycleRules after previously managing rules must clear them, verify removal, and release the lifecycle finalizer.
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LifecycleRules = nil
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	if len(garageClient.buckets["bucket-1"].LifecycleRules) != 0 {
		t.Fatalf("omitted managed lifecycleRules left active rules in Garage: %+v", garageClient.buckets["bucket-1"].LifecycleRules)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if controllerutil.ContainsFinalizer(got, garageBucketLifecycleFinalizer) {
		t.Fatal("expected lifecycle finalizer released after verified cleanup on omission")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// External rules added while unmanaged must stay untouched when spec.lifecycleRules is omitted,
	// including negative and 64-bit provider values.
	negOne := int64(-1)
	b := garageClient.buckets["bucket-1"]
	b.LifecycleRules = []garage.BucketLifecycleRule{{
		ID:                             "external-rule",
		Enabled:                        false,
		Filter:                         &garage.BucketLifecycleFilter{ObjectSizeLessThan: &negOne},
		Expiration:                     &garage.BucketLifecycleExpiration{Days: &negOne},
		AbortIncompleteMultipartUpload: &garage.BucketLifecycleAbortIncompleteMPU{DaysAfterInitiation: -1},
	}}
	garageClient.buckets["bucket-1"] = b
	updatesBefore = garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatalf("UpdateBucket called on unmanaged lifecycle rules: %d -> %d", updatesBefore, garageClient.updateCalls)
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

	// Setting spec.lifecycleRules (even []) while pre-existing external rules exist must report OwnershipConflict without claiming finalizer.
	emptyLifecycle := []v1alpha1.GarageBucketLifecycleRule{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	got.Spec.LifecycleRules = &emptyLifecycle
	got.Generation++
	if err := kubeClient.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	updatesBefore = garageClient.updateCalls
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	if garageClient.updateCalls != updatesBefore {
		t.Fatal("called UpdateBucket on externally managed lifecycle rules")
	}
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "OwnershipConflict")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if controllerutil.ContainsFinalizer(got, garageBucketLifecycleFinalizer) {
		t.Fatal("claimed lifecycle finalizer despite OwnershipConflict")
	}

	// Once external rules are removed, setting spec.lifecycleRules=[] claims ownership and enforces empty rules.
	b = garageClient.buckets["bucket-1"]
	b.LifecycleRules = nil
	garageClient.buckets["bucket-1"] = b
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(got, garageBucketLifecycleFinalizer) {
		t.Fatal("expected lifecycle finalizer while managing explicit []")
	}

	// Invalid lifecycle specs must report InvalidLifecycleRules without calling UpdateBucket.
	invalidSpecs := []struct {
		name  string
		rules []v1alpha1.GarageBucketLifecycleRule
	}{
		{name: "no action", rules: []v1alpha1.GarageBucketLifecycleRule{{ID: "noop", Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}}}},
		{name: "empty filter", rules: []v1alpha1.GarageBucketLifecycleRule{{Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
		{name: "empty prefix", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("")}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
		{name: "matchAll combined with prefix", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true, Prefix: ptr.To("logs/")}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
		{name: "both days and date", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1)), Date: "2030-01-01"}}}},
		{name: "empty expiration", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{}}}},
		{name: "zero expiration days", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(0))}}}},
		{name: "invalid calendar date", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Date: "2026-02-30"}}}},
		{name: "non-midnight date", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Date: "2026-06-15T12:00:00Z"}}}},
		{name: "zero mpu days", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 0}}}},
		{name: "size filter with mpu abort", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("1Ki")}, AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}}},
		{name: "malformed quantity", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("1e1.2")}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
		{name: "fractional size filter", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("100m")}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
		{name: "inverted size bounds", rules: []v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{ObjectSizeGreaterThan: ptr.To("1Ki"), ObjectSizeLessThan: ptr.To("1Ki")}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(1))}}}},
	}
	for _, tc := range invalidSpecs {
		t.Run(tc.name, func(t *testing.T) {
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
				t.Fatal(err)
			}
			rules := tc.rules
			got.Spec.LifecycleRules = &rules
			got.Generation++
			if err := kubeClient.Update(context.Background(), got); err != nil {
				t.Fatal(err)
			}
			updatesBefore := garageClient.updateCalls
			driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
			if garageClient.updateCalls != updatesBefore {
				t.Fatalf("called UpdateBucket on invalid lifecycleRules (%s)", tc.name)
			}
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "InvalidLifecycleRules")
		})
	}
}

func TestGarageBucketLifecycleReconcilesAheadOfAliasConflict(t *testing.T) {
	for _, tc := range []struct {
		name      string
		nextRules *[]v1alpha1.GarageBucketLifecycleRule
		verify    func(*testing.T, []garage.BucketLifecycleRule)
	}{
		{
			name:      "clear to empty list",
			nextRules: &[]v1alpha1.GarageBucketLifecycleRule{},
			verify: func(t *testing.T, rules []garage.BucketLifecycleRule) {
				if len(rules) != 0 {
					t.Fatalf("rules = %+v, want empty", rules)
				}
			},
		},
		{
			name: "disable expiration rule",
			nextRules: &[]v1alpha1.GarageBucketLifecycleRule{{
				ID:         "expire-logs",
				Enabled:    false,
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
			}},
			verify: func(t *testing.T, rules []garage.BucketLifecycleRule) {
				if len(rules) != 1 || rules[0].Enabled {
					t.Fatalf("rules = %+v, want single disabled rule", rules)
				}
			},
		},
		{
			name: "remove expiration while retaining mpu cleanup",
			nextRules: &[]v1alpha1.GarageBucketLifecycleRule{{
				ID:                             "abort-mpu",
				Enabled:                        true,
				Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
				AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 3},
			}},
			verify: func(t *testing.T, rules []garage.BucketLifecycleRule) {
				if len(rules) != 1 || rules[0].Expiration != nil || rules[0].AbortIncompleteMultipartUpload == nil {
					t.Fatalf("rules = %+v, want only mpu cleanup rule", rules)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient, bucket := newActiveBucket(t, "bucket-1")
			bucket.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{
				{
					ID:         "expire-logs",
					Enabled:    true,
					Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
					Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
				},
				{
					ID:                             "abort-mpu",
					Enabled:                        true,
					Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
					AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 3},
				},
			}
			if err := kubeClient.Update(context.Background(), bucket); err != nil {
				t.Fatal(err)
			}

			garageClient := &fakeGarageClient{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
					"bucket-2": {ID: "bucket-2", GlobalAliases: []string{"taken"}},
				},
			}
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

			driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")

			got := &v1alpha1.GarageBucket{}
			if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), got); err != nil {
				t.Fatal(err)
			}
			got.Spec.GlobalAlias = "taken"
			got.Spec.LifecycleRules = tc.nextRules
			got.Generation++
			if err := kubeClient.Update(context.Background(), got); err != nil {
				t.Fatal(err)
			}

			driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
			tc.verify(t, garageClient.buckets["bucket-1"].LifecycleRules)
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketAlreadyExists")
		})
	}
}

func TestGarageBucketLifecycleReadbackVerification(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		ignoreLifecycleWrite bool
		echoLifecycleOnly    bool
	}{
		{name: "UpdateBucket drops lifecycleRules", ignoreLifecycleWrite: true},
		{name: "UpdateBucket echoes lifecycleRules that fail to persist on GetBucketInfo readback", echoLifecycleOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient, bucket := newActiveBucket(t, "bucket-1")
			bucket.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
				ID:         "expire-tmp",
				Enabled:    true,
				Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
				Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(14))},
			}}
			if err := kubeClient.Update(context.Background(), bucket); err != nil {
				t.Fatal(err)
			}

			garageClient := &fakeGarageClient{
				buckets: map[string]garage.Bucket{
					"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
				},
				ignoreLifecycleWrite: tc.ignoreLifecycleWrite,
				echoLifecycleOnly:    tc.echoLifecycleOnly,
			}
			reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

			result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
			assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
			if garageClient.updateCalls != 1 {
				t.Fatalf("UpdateBucket calls = %d, want 1 (must not hot-loop)", garageClient.updateCalls)
			}
			assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "LifecycleRulesNotVerified")
		})
	}
}

func TestGarageBucketRetainDeletionClearsManagedLifecycleRules(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-1")
	bucket.Spec.LifecycleRules = &[]v1alpha1.GarageBucketLifecycleRule{{
		ID:         "expire-logs",
		Enabled:    true,
		Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
		Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(30))},
	}}
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}

	garageClient := &fakeGarageClient{
		buckets: map[string]garage.Bucket{
			"bucket-1": {ID: "bucket-1", GlobalAliases: []string{"logs"}},
		},
	}
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionTrue, "BucketReady")
	if len(garageClient.buckets["bucket-1"].LifecycleRules) != 1 {
		t.Fatalf("expected active lifecycle rule before deletion: %+v", garageClient.buckets["bucket-1"].LifecycleRules)
	}

	// Simulate failed readback during Retain deletion: must keep lifecycle finalizer and report BucketDeleteFailed.
	if err := kubeClient.Delete(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	garageClient.ignoreLifecycleWrite = true
	result := driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 5)
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketDeleteFailed")
	stillPresent := &v1alpha1.GarageBucket{}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), stillPresent); err != nil {
		t.Fatalf("expected bucket CR to remain while lifecycle clear failed readback: %v", err)
	}
	if !controllerutil.ContainsFinalizer(stillPresent, garageBucketLifecycleFinalizer) {
		t.Fatal("expected lifecycle finalizer preserved while lifecycle clear failed readback")
	}

	// Once Garage persists the cleared lifecycle rules, Retain deletion clears rules, verifies removal, preserves bucket, and releases finalizer.
	garageClient.ignoreLifecycleWrite = false
	driveBucketReconcile(t, reconciler, reconcileRequest(bucket), 10)
	if garageClient.deleteCalls != 0 {
		t.Fatalf("DeleteBucket calls = %d, want 0 for Retain bucket", garageClient.deleteCalls)
	}
	retained, ok := garageClient.buckets["bucket-1"]
	if !ok {
		t.Fatal("Retain bucket was deleted from Garage")
	}
	if len(retained.LifecycleRules) != 0 {
		t.Fatalf("retained bucket lifecycleRules = %+v, want empty", retained.LifecycleRules)
	}
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(bucket), &v1alpha1.GarageBucket{}); err == nil {
		t.Fatal("expected GarageBucket CR to be deleted after clearing lifecycle rules")
	}
}

func TestGarageBucketBlockedDeletionWithBothFinalizersDoesNotHotLoop(t *testing.T) {
	kubeClient, bucket := newActiveBucket(t, "bucket-1")
	bucket.Spec.DeletionPolicy = v1alpha1.GarageBucketDeletionPolicyRetain
	controllerutil.AddFinalizer(bucket, garageBucketFinalizer)
	controllerutil.AddFinalizer(bucket, garageBucketLifecycleFinalizer)
	if err := kubeClient.Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	bucket.Status.OwnedLifecycle = true
	if err := kubeClient.Status().Update(context.Background(), bucket); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Delete(context.Background(), bucket); err != nil {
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
	reconciler := &GarageBucketReconciler{Client: kubeClient, APIReader: kubeClient, Garage: garageClient}

	result, err := reconciler.Reconcile(context.Background(), reconcileRequest(bucket))
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	assertJitteredRequeue(t, result.RequeueAfter, blockedReconcileInterval)
	assertReadyReason(t, kubeClient, bucket, metav1.ConditionFalse, "BucketDeleteFailed")
}
