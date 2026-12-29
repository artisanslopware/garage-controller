package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type stubBucketInfoReader struct {
	mu      sync.Mutex
	buckets map[string]garage.Bucket
	errs    map[string]error
	block   map[string]bool
	calls   []string
}

func (s *stubBucketInfoReader) GetBucketInfo(ctx context.Context, ref garage.BucketReference) (garage.Bucket, error) {
	s.mu.Lock()
	s.calls = append(s.calls, ref.ID)
	shouldBlock := s.block[ref.ID]
	err := s.errs[ref.ID]
	bucket, ok := s.buckets[ref.ID]
	s.mu.Unlock()

	if shouldBlock {
		<-ctx.Done()
		return garage.Bucket{}, ctx.Err()
	}
	if err != nil {
		return garage.Bucket{}, err
	}
	if !ok {
		return garage.Bucket{}, garage.ErrNoSuchBucket
	}
	return bucket, nil
}

type toggleFailListReader struct {
	client.Reader
	failList bool
}

func (r *toggleFailListReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.failList {
		return errors.New("cache list failed")
	}
	return r.Reader.List(ctx, list, opts...)
}

func gatherMetricValues(t *testing.T, reg *prometheus.Registry) map[string]map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]map[string]float64, len(families))
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), "garage_controller_bucket_") {
			continue
		}
		series := make(map[string]float64, len(family.GetMetric()))
		for _, m := range family.GetMetric() {
			key := metricLabelKey(m)
			series[key] = m.GetGauge().GetValue()
		}
		out[family.GetName()] = series
	}
	return out
}

func metricLabelKey(m *dto.Metric) string {
	parts := make([]string, 0, len(m.GetLabel()))
	for _, lp := range m.GetLabel() {
		parts = append(parts, lp.GetName()+"="+lp.GetValue())
	}
	return strings.Join(parts, ",")
}

func assertGaugeValue(t *testing.T, got map[string]map[string]float64, family, key string, want float64) {
	t.Helper()
	series, ok := got[family]
	if !ok {
		t.Fatalf("missing metric family %q in %v", family, got)
	}
	val, ok := series[key]
	if !ok {
		t.Fatalf("missing series %s{%s} in %v", family, key, series)
	}
	if val != want {
		t.Fatalf("%s{%s} = %v, want %v", family, key, val, want)
	}
}

func assertGaugeAbsent(t *testing.T, got map[string]map[string]float64, family, key string) {
	t.Helper()
	if series, ok := got[family]; ok {
		if val, exists := series[key]; exists {
			t.Fatalf("unexpected series %s{%s} = %v", family, key, val)
		}
	}
}

func newBoundBucket(namespace, name, bucketID string, deleting bool) *v1alpha1.GarageBucket {
	b := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Status: v1alpha1.GarageBucketStatus{
			BucketID: bucketID,
		},
	}
	if deleting {
		now := metav1.Now()
		b.DeletionTimestamp = &now
		b.Finalizers = []string{garageBucketFinalizer}
	}
	return b
}

func TestBucketMetricsPollerExportsUsageQuotasAndCleansUpDeletedBuckets(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		newBoundBucket("apps", "backups", "id-backups", false),
		newBoundBucket("apps", "unbounded", "id-unbounded", false),
		newBoundBucket("apps", "negative", "id-negative", false),
		newBoundBucket("apps", "unbound", "", false),
		newBoundBucket("apps", "deleting", "id-deleting", true),
		newBoundBucket("apps", "failing", "id-failing", false),
	).Build()

	api := &stubBucketInfoReader{
		buckets: map[string]garage.Bucket{
			"id-backups": {
				ID:                             "id-backups",
				Bytes:                          ptr.To(int64(2048)),
				UnfinishedMultipartUploadBytes: ptr.To(int64(512)),
				Objects:                        ptr.To(int64(7)),
				Quotas: garage.BucketQuotas{
					MaxSize:    ptr.To(uint64(10240)),
					MaxObjects: ptr.To(uint64(100)),
				},
			},
			"id-unbounded": {
				ID:      "id-unbounded",
				Bytes:   ptr.To(int64(0)),
				Objects: ptr.To(int64(0)),
			},
			"id-negative": {
				ID:                             "id-negative",
				Bytes:                          ptr.To(int64(-1)),
				UnfinishedMultipartUploadBytes: ptr.To(int64(-2)),
				Objects:                        ptr.To(int64(-3)),
				Quotas: garage.BucketQuotas{
					MaxSize: ptr.To(uint64(1024)),
				},
			},
		},
		errs: map[string]error{
			"id-failing": errors.New("temporary garage error"),
		},
	}

	reg := prometheus.NewRegistry()
	m, err := newMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}

	// Before first poll, no bucket metrics should be emitted.
	if got := gatherMetricValues(t, reg); len(got) != 0 {
		t.Fatalf("unexpected metrics before first poll: %v", got)
	}

	m.RunBucketMetricsPoller(t.Context(), k8sClient, api, BucketMetricsOptions{
		PollTimeout:    time.Second,
		RequestTimeout: time.Second,
		MaxBuckets:     10,
	}, slog.Default())

	got := gatherMetricValues(t, reg)
	assertGaugeValue(t, got, "garage_controller_bucket_metrics_truncated", "", 0)

	const backupsKey = "bucket_name=backups,bucket_namespace=apps"
	const unboundedKey = "bucket_name=unbounded,bucket_namespace=apps"
	const negativeKey = "bucket_name=negative,bucket_namespace=apps"

	assertGaugeValue(t, got, "garage_controller_bucket_bytes", backupsKey, 2048)
	assertGaugeValue(t, got, "garage_controller_bucket_unfinished_multipart_upload_bytes", backupsKey, 512)
	assertGaugeValue(t, got, "garage_controller_bucket_objects", backupsKey, 7)
	assertGaugeValue(t, got, "garage_controller_bucket_quota_max_bytes", backupsKey, 10240)
	assertGaugeValue(t, got, "garage_controller_bucket_quota_max_objects", backupsKey, 100)

	// Unbounded empty bucket exports explicit zeros while omitting nil quota and unfinished MPU fields.
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", unboundedKey, 0)
	assertGaugeValue(t, got, "garage_controller_bucket_objects", unboundedKey, 0)
	assertGaugeAbsent(t, got, "garage_controller_bucket_unfinished_multipart_upload_bytes", unboundedKey)
	assertGaugeAbsent(t, got, "garage_controller_bucket_quota_max_bytes", unboundedKey)
	assertGaugeAbsent(t, got, "garage_controller_bucket_quota_max_objects", unboundedKey)

	// Negative usage counters are omitted while valid unsigned quotas are still exported.
	assertGaugeAbsent(t, got, "garage_controller_bucket_bytes", negativeKey)
	assertGaugeAbsent(t, got, "garage_controller_bucket_unfinished_multipart_upload_bytes", negativeKey)
	assertGaugeAbsent(t, got, "garage_controller_bucket_objects", negativeKey)
	assertGaugeValue(t, got, "garage_controller_bucket_quota_max_bytes", negativeKey, 1024)

	// Failing, unbound, and deleting buckets must not appear.
	for _, omitted := range []string{
		"bucket_name=failing,bucket_namespace=apps",
		"bucket_name=unbound,bucket_namespace=apps",
		"bucket_name=deleting,bucket_namespace=apps",
	} {
		assertGaugeAbsent(t, got, "garage_controller_bucket_bytes", omitted)
	}

	// Deleting the backups CR removes its series on the next poll without stale leaks.
	if err := k8sClient.Delete(t.Context(), &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "backups"}}); err != nil {
		t.Fatal(err)
	}
	m.RunBucketMetricsPoller(t.Context(), k8sClient, api, BucketMetricsOptions{
		PollTimeout:    time.Second,
		RequestTimeout: time.Second,
		MaxBuckets:     10,
	}, slog.Default())

	got = gatherMetricValues(t, reg)
	assertGaugeAbsent(t, got, "garage_controller_bucket_bytes", backupsKey)
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", unboundedKey, 0)
}

func TestBucketMetricsPollerInvalidatesSnapshotOnListFailureAndRecovers(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	baseClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		newBoundBucket("apps", "backups", "id-backups", false),
	).Build()
	reader := &toggleFailListReader{Reader: baseClient}

	api := &stubBucketInfoReader{
		buckets: map[string]garage.Bucket{
			"id-backups": {
				ID:    "id-backups",
				Bytes: ptr.To(int64(4096)),
				Quotas: garage.BucketQuotas{
					MaxSize: ptr.To(uint64(8192)),
				},
			},
		},
	}

	reg := prometheus.NewRegistry()
	m, err := newMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}

	opts := BucketMetricsOptions{
		PollTimeout:    time.Second,
		RequestTimeout: time.Second,
		MaxBuckets:     10,
	}
	const key = "bucket_name=backups,bucket_namespace=apps"

	// 1. Initial successful poll exports metrics.
	m.RunBucketMetricsPoller(t.Context(), reader, api, opts, slog.Default())
	got := gatherMetricValues(t, reg)
	assertGaugeValue(t, got, "garage_controller_bucket_metrics_truncated", "", 0)
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", key, 4096)

	// 2. Subsequent list failure invalidates the snapshot so stale values disappear.
	reader.failList = true
	m.RunBucketMetricsPoller(t.Context(), reader, api, opts, slog.Default())
	if got := gatherMetricValues(t, reg); len(got) != 0 {
		t.Fatalf("stale metrics remained after list failure: %v", got)
	}

	// 3. Recovery restores fresh observations on the next poll.
	reader.failList = false
	m.RunBucketMetricsPoller(t.Context(), reader, api, opts, slog.Default())
	got = gatherMetricValues(t, reg)
	assertGaugeValue(t, got, "garage_controller_bucket_metrics_truncated", "", 0)
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", key, 4096)
}

func TestBucketMetricsPollerCardinalityCapIsDeterministicAndObservable(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		newBoundBucket("z-ns", "b", "id-z", false),
		newBoundBucket("a-ns", "b", "id-ab", false),
		newBoundBucket("a-ns", "a", "id-aa", false),
	).Build()

	api := &stubBucketInfoReader{
		buckets: map[string]garage.Bucket{
			"id-aa": {ID: "id-aa", Bytes: ptr.To(int64(1))},
			"id-ab": {ID: "id-ab", Bytes: ptr.To(int64(2))},
			"id-z":  {ID: "id-z", Bytes: ptr.To(int64(3))},
		},
	}

	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
	reg := prometheus.NewRegistry()
	m, err := newMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}

	m.RunBucketMetricsPoller(t.Context(), k8sClient, api, BucketMetricsOptions{
		PollTimeout:    time.Second,
		RequestTimeout: time.Second,
		MaxBuckets:     2,
	}, logger)

	got := gatherMetricValues(t, reg)
	assertGaugeValue(t, got, "garage_controller_bucket_metrics_truncated", "", 1)
	if len(got["garage_controller_bucket_bytes"]) != 2 {
		t.Fatalf("bucket series count = %d, want 2", len(got["garage_controller_bucket_bytes"]))
	}
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", "bucket_name=a,bucket_namespace=a-ns", 1)
	assertGaugeValue(t, got, "garage_controller_bucket_bytes", "bucket_name=b,bucket_namespace=a-ns", 2)
	if !strings.Contains(out.String(), "truncated to cardinality limit") {
		t.Fatalf("expected truncation warning, got %s", out.String())
	}
}

func TestBucketMetricsPollerTimeoutAndCancellation(t *testing.T) {
	scheme, err := newScheme()
	if err != nil {
		t.Fatal(err)
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		newBoundBucket("apps", "a", "id-a", false),
		newBoundBucket("apps", "b", "id-b", false),
	).Build()

	t.Run("poll deadline marks snapshot truncated", func(t *testing.T) {
		api := &stubBucketInfoReader{
			buckets: map[string]garage.Bucket{
				"id-a": {ID: "id-a", Bytes: ptr.To(int64(42))},
			},
			block: map[string]bool{
				"id-b": true,
			},
		}
		reg := prometheus.NewRegistry()
		m, err := newMetrics(reg)
		if err != nil {
			t.Fatal(err)
		}
		m.RunBucketMetricsPoller(t.Context(), k8sClient, api, BucketMetricsOptions{
			PollTimeout:    25 * time.Millisecond,
			RequestTimeout: time.Second,
			MaxBuckets:     10,
		}, slog.Default())

		got := gatherMetricValues(t, reg)
		assertGaugeValue(t, got, "garage_controller_bucket_metrics_truncated", "", 1)
		assertGaugeValue(t, got, "garage_controller_bucket_bytes", "bucket_name=a,bucket_namespace=apps", 42)
	})

	t.Run("parent cancellation does not publish partial snapshot", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		api := &stubBucketInfoReader{
			buckets: map[string]garage.Bucket{
				"id-a": {ID: "id-a", Bytes: ptr.To(int64(42))},
			},
		}
		reg := prometheus.NewRegistry()
		m, err := newMetrics(reg)
		if err != nil {
			t.Fatal(err)
		}
		m.RunBucketMetricsPoller(ctx, k8sClient, api, BucketMetricsOptions{
			PollTimeout:    time.Second,
			RequestTimeout: time.Second,
			MaxBuckets:     10,
		}, slog.Default())

		if got := gatherMetricValues(t, reg); len(got) != 0 {
			t.Fatalf("unexpected metrics after cancellation: %v", got)
		}
	})
}
