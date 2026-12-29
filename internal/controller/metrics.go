package controller

import (
	"github.com/artisanslopware/garage-controller/internal/buildinfo"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const metricsNamespace = "garage_controller"

// Metrics records low-cardinality Garage Admin API and connectivity metrics.
type Metrics struct {
	buildInfo               prometheus.Gauge
	adminAPIRequests        *prometheus.CounterVec
	adminAPIRequestDuration *prometheus.HistogramVec
	garageUp                *prometheus.GaugeVec
	buckets                 *bucketMetricsCollector
}

// RegisterMetrics registers the controller's Prometheus metrics with controller-runtime's registry.
func RegisterMetrics() (*Metrics, error) {
	return newMetrics(ctrlmetrics.Registry)
}

func newMetrics(reg prometheus.Registerer) (*Metrics, error) {
	info := buildinfo.Get()
	buildInfo := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: metricsNamespace,
		Name:      "build_info",
		Help:      "Build metadata for garage-controller.",
		ConstLabels: prometheus.Labels{
			"version":    info.Version,
			"commit":     info.Commit,
			"go_version": info.GoVersion,
		},
	})
	buildInfo.Set(1)

	m := &Metrics{
		buildInfo: buildInfo,
		adminAPIRequests: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricsNamespace,
				Name:      "admin_api_requests_total",
				Help:      "Total number of Garage Admin API HTTP requests by operation and outcome.",
			},
			[]string{"operation", "outcome"},
		),
		adminAPIRequestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricsNamespace,
				Name:      "admin_api_request_duration_seconds",
				Help:      "Duration of Garage Admin API HTTP requests in seconds by operation.",
				Buckets:   prometheus.DefBuckets,
			},
			[]string{"operation"},
		),
		// A zero-label GaugeVec keeps the series absent until the first probe completes.
		garageUp: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricsNamespace,
				Name:      "garage_up",
				Help:      "Whether the latest advisory authenticated Garage Admin API probe succeeded (1) or failed (0).",
			},
			nil,
		),
		buckets: newBucketMetricsCollector(),
	}
	for _, collector := range []prometheus.Collector{
		m.buildInfo,
		m.adminAPIRequests,
		m.adminAPIRequestDuration,
		m.garageUp,
		m.buckets,
	} {
		if err := reg.Register(collector); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// ObserveAdminAPIRequest records one completed Garage Admin API HTTP request.
func (m *Metrics) ObserveAdminAPIRequest(obs garage.RequestObservation) {
	operation := obs.Operation
	if operation == "" {
		operation = "unknown"
	}
	outcome := string(obs.Outcome)
	if outcome == "" {
		outcome = "unknown"
	}
	m.adminAPIRequests.WithLabelValues(operation, outcome).Inc()
	m.adminAPIRequestDuration.WithLabelValues(operation).Observe(obs.Duration.Seconds())
}

// SetGarageUp records the result of an advisory authenticated Garage Admin API probe.
func (m *Metrics) SetGarageUp(up bool) {
	if up {
		m.garageUp.WithLabelValues().Set(1)
		return
	}
	m.garageUp.WithLabelValues().Set(0)
}
