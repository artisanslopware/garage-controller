package controller

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultBucketMetricsInterval is the default cadence for polling bucket usage and quota metrics.
	DefaultBucketMetricsInterval = 2 * time.Minute
	// DefaultBucketMetricsPollTimeout bounds one complete bucket metrics polling pass.
	DefaultBucketMetricsPollTimeout = 30 * time.Second
	// DefaultBucketMetricsRequestTimeout bounds a single Garage GetBucketInfo request during polling.
	DefaultBucketMetricsRequestTimeout = 5 * time.Second
	// DefaultMaxBucketMetrics bounds the number of GarageBucket resources exported to Prometheus.
	DefaultMaxBucketMetrics = 250
)

// BucketInfoReader fetches Garage bucket usage and quota information for metrics collection.
type BucketInfoReader interface {
	GetBucketInfo(context.Context, garage.BucketReference) (garage.Bucket, error)
}

// BucketMetricsOptions configures the periodic bucket usage and quota metrics poller.
type BucketMetricsOptions struct {
	Interval       time.Duration
	PollTimeout    time.Duration
	RequestTimeout time.Duration
	MaxBuckets     int
}

type bucketMetricTarget struct {
	namespace string
	name      string
	bucketID  string
}

type bucketMetricEntry struct {
	namespace                      string
	name                           string
	bytes                          *uint64
	unfinishedMultipartUploadBytes *uint64
	objects                        *uint64
	quotaMaxBytes                  *uint64
	quotaMaxObjects                *uint64
}

type bucketMetricsSnapshot struct {
	observed  bool
	truncated bool
	entries   []bucketMetricEntry
}

type bucketMetricsCollector struct {
	bytesDesc                    *prometheus.Desc
	unfinishedMultipartBytesDesc *prometheus.Desc
	objectsDesc                  *prometheus.Desc
	quotaMaxBytesDesc            *prometheus.Desc
	quotaMaxObjectsDesc          *prometheus.Desc
	truncatedDesc                *prometheus.Desc

	mu       sync.RWMutex
	snapshot bucketMetricsSnapshot
}

func newBucketMetricsCollector() *bucketMetricsCollector {
	// Avoid the Prometheus target label "namespace" so ServiceMonitor discovery does not rewrite it to exported_namespace.
	labels := []string{"bucket_namespace", "bucket_name"}
	return &bucketMetricsCollector{
		bytesDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "bytes"),
			"Current active object bytes stored in the Garage bucket.",
			labels,
			nil,
		),
		unfinishedMultipartBytesDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "unfinished_multipart_upload_bytes"),
			"Current bytes consumed by unfinished multipart uploads in the Garage bucket.",
			labels,
			nil,
		),
		objectsDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "objects"),
			"Current active object count stored in the Garage bucket.",
			labels,
			nil,
		),
		quotaMaxBytesDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "quota_max_bytes"),
			"Configured maximum byte quota (maxSize) for the Garage bucket.",
			labels,
			nil,
		),
		quotaMaxObjectsDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "quota_max_objects"),
			"Configured maximum object count quota (maxObjects) for the Garage bucket.",
			labels,
			nil,
		),
		truncatedDesc: prometheus.NewDesc(
			prometheus.BuildFQName(metricsNamespace, "bucket", "metrics_truncated"),
			"Whether the latest bucket metrics poll omitted eligible bound GarageBucket resources due to the cardinality limit or poll timeout (1) or inspected all of them (0).",
			nil,
			nil,
		),
	}
}

func (c *bucketMetricsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.bytesDesc
	ch <- c.unfinishedMultipartBytesDesc
	ch <- c.objectsDesc
	ch <- c.quotaMaxBytesDesc
	ch <- c.quotaMaxObjectsDesc
	ch <- c.truncatedDesc
}

func (c *bucketMetricsCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	snap := c.snapshot
	c.mu.RUnlock()

	if !snap.observed {
		return
	}

	truncatedValue := 0.0
	if snap.truncated {
		truncatedValue = 1.0
	}
	ch <- prometheus.MustNewConstMetric(c.truncatedDesc, prometheus.GaugeValue, truncatedValue)

	for _, entry := range snap.entries {
		if entry.bytes != nil {
			ch <- prometheus.MustNewConstMetric(c.bytesDesc, prometheus.GaugeValue, float64(*entry.bytes), entry.namespace, entry.name)
		}
		if entry.unfinishedMultipartUploadBytes != nil {
			ch <- prometheus.MustNewConstMetric(c.unfinishedMultipartBytesDesc, prometheus.GaugeValue, float64(*entry.unfinishedMultipartUploadBytes), entry.namespace, entry.name)
		}
		if entry.objects != nil {
			ch <- prometheus.MustNewConstMetric(c.objectsDesc, prometheus.GaugeValue, float64(*entry.objects), entry.namespace, entry.name)
		}
		if entry.quotaMaxBytes != nil {
			ch <- prometheus.MustNewConstMetric(c.quotaMaxBytesDesc, prometheus.GaugeValue, float64(*entry.quotaMaxBytes), entry.namespace, entry.name)
		}
		if entry.quotaMaxObjects != nil {
			ch <- prometheus.MustNewConstMetric(c.quotaMaxObjectsDesc, prometheus.GaugeValue, float64(*entry.quotaMaxObjects), entry.namespace, entry.name)
		}
	}
}

func (c *bucketMetricsCollector) setSnapshot(snap bucketMetricsSnapshot) {
	c.mu.Lock()
	c.snapshot = snap
	c.mu.Unlock()
}

// RunBucketMetricsPoller periodically polls Garage for bound GarageBucket usage and quota metrics.
func (m *Metrics) RunBucketMetricsPoller(
	ctx context.Context,
	reader client.Reader,
	api BucketInfoReader,
	opts BucketMetricsOptions,
	logger *slog.Logger,
) {
	if m == nil || m.buckets == nil || reader == nil || api == nil {
		return
	}
	if opts.PollTimeout <= 0 {
		opts.PollTimeout = DefaultBucketMetricsPollTimeout
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = DefaultBucketMetricsRequestTimeout
	}
	if opts.MaxBuckets <= 0 {
		opts.MaxBuckets = DefaultMaxBucketMetrics
	}
	if logger == nil {
		logger = slog.Default()
	}

	var (
		capTruncated     bool
		timeoutTruncated bool
		listFailed       bool
	)

	poll := func() {
		pollCtx, cancel := context.WithTimeout(ctx, opts.PollTimeout)
		defer cancel()

		var list v1alpha1.GarageBucketList
		if err := reader.List(pollCtx, &list); err != nil {
			if ctx.Err() != nil {
				return
			}
			// Invalidate any previous snapshot so failed observations never leave stale gauges behind.
			m.buckets.setSnapshot(bucketMetricsSnapshot{})
			if !listFailed {
				logger.Warn("bucket metrics poll could not list GarageBucket resources", "error", err)
				listFailed = true
			}
			return
		}
		if listFailed {
			logger.Info("bucket metrics poll resumed listing GarageBucket resources")
			listFailed = false
		}

		targets, capped := selectBucketMetricTargets(list.Items, opts.MaxBuckets)
		if capped != capTruncated {
			if capped {
				logger.Warn("bucket usage metrics truncated to cardinality limit", "maxBuckets", opts.MaxBuckets)
			} else {
				logger.Info("bucket usage metrics within cardinality limit", "maxBuckets", opts.MaxBuckets)
			}
			capTruncated = capped
		}

		entries := make([]bucketMetricEntry, 0, len(targets))
		timedOut := false
		for _, target := range targets {
			if pollCtx.Err() != nil {
				if ctx.Err() != nil {
					return
				}
				timedOut = true
				break
			}
			reqCtx, reqCancel := context.WithTimeout(pollCtx, opts.RequestTimeout)
			info, err := api.GetBucketInfo(reqCtx, garage.BucketReference{ID: target.bucketID})
			reqCancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				if pollCtx.Err() != nil {
					timedOut = true
					break
				}
				continue
			}
			entries = append(entries, bucketMetricEntry{
				namespace:                      target.namespace,
				name:                           target.name,
				bytes:                          nonNegativeUint64(info.Bytes),
				unfinishedMultipartUploadBytes: nonNegativeUint64(info.UnfinishedMultipartUploadBytes),
				objects:                        nonNegativeUint64(info.Objects),
				quotaMaxBytes:                  copyPtr(info.Quotas.MaxSize),
				quotaMaxObjects:                copyPtr(info.Quotas.MaxObjects),
			})
		}

		if timedOut != timeoutTruncated {
			if timedOut {
				logger.Warn("bucket usage metrics poll reached timeout before inspecting all buckets", "successful", len(entries), "eligible", len(targets))
			} else {
				logger.Info("bucket usage metrics poll completed within timeout")
			}
			timeoutTruncated = timedOut
		}

		m.buckets.setSnapshot(bucketMetricsSnapshot{
			observed:  true,
			truncated: capped || timedOut,
			entries:   entries,
		})
	}

	poll()
	if opts.Interval <= 0 {
		return
	}
	ticker := time.NewTicker(opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		}
	}
}

func selectBucketMetricTargets(items []v1alpha1.GarageBucket, maxBuckets int) ([]bucketMetricTarget, bool) {
	targets := make([]bucketMetricTarget, 0, len(items))
	for i := range items {
		b := &items[i]
		if !b.DeletionTimestamp.IsZero() || b.Status.BucketID == "" {
			continue
		}
		targets = append(targets, bucketMetricTarget{
			namespace: b.Namespace,
			name:      b.Name,
			bucketID:  b.Status.BucketID,
		})
	}
	slices.SortFunc(targets, func(a, b bucketMetricTarget) int {
		return cmp.Or(cmp.Compare(a.namespace, b.namespace), cmp.Compare(a.name, b.name))
	})
	if len(targets) > maxBuckets {
		return targets[:maxBuckets], true
	}
	return targets, false
}

func nonNegativeUint64(v *int64) *uint64 {
	if v == nil || *v < 0 {
		return nil
	}
	out := uint64(*v)
	return &out
}
