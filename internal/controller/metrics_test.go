package controller

import (
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsObserveAdminAPIRequestAndGarageUp(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := newMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}

	// Before any completed probe, garage_up must not report a false outage.
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "garage_controller_garage_up" {
			t.Fatalf("garage_controller_garage_up unexpectedly present before first observation")
		}
	}

	m.SetGarageUp(true)
	if got := testutil.ToFloat64(m.garageUp.WithLabelValues()); got != 1 {
		t.Fatalf("garage_up = %v, want 1", got)
	}
	m.SetGarageUp(false)
	if got := testutil.ToFloat64(m.garageUp.WithLabelValues()); got != 0 {
		t.Fatalf("garage_up = %v, want 0", got)
	}

	cases := []struct {
		obs         garage.RequestObservation
		wantOp      string
		wantOutcome string
	}{
		{obs: garage.RequestObservation{Operation: "GetBucketInfo", Outcome: garage.OutcomeOK, Duration: 10 * time.Millisecond}, wantOp: "GetBucketInfo", wantOutcome: "ok"},
		{obs: garage.RequestObservation{Operation: "GetBucketInfo", Outcome: garage.OutcomeNotFound, Duration: 5 * time.Millisecond}, wantOp: "GetBucketInfo", wantOutcome: "not_found"},
		{obs: garage.RequestObservation{Operation: "GetClusterStatus", Outcome: garage.OutcomeAuthError, Duration: 5 * time.Millisecond}, wantOp: "GetClusterStatus", wantOutcome: "auth_error"},
		{obs: garage.RequestObservation{Operation: "CreateBucket", Outcome: garage.OutcomeClientError, Duration: 5 * time.Millisecond}, wantOp: "CreateBucket", wantOutcome: "client_error"},
		{obs: garage.RequestObservation{Operation: "UpdateBucket", Outcome: garage.OutcomeServerError, Duration: 5 * time.Millisecond}, wantOp: "UpdateBucket", wantOutcome: "server_error"},
		{obs: garage.RequestObservation{Operation: "ListBuckets", Outcome: garage.OutcomeDecodeError, Duration: 5 * time.Millisecond}, wantOp: "ListBuckets", wantOutcome: "decode_error"},
		{obs: garage.RequestObservation{Operation: "DeleteBucket", Outcome: garage.OutcomeTransportError, Duration: 5 * time.Millisecond}, wantOp: "DeleteBucket", wantOutcome: "transport_error"},
		{obs: garage.RequestObservation{Operation: "DeleteBucket", Outcome: garage.OutcomeUnexpectedStatus, Duration: 5 * time.Millisecond}, wantOp: "DeleteBucket", wantOutcome: "unexpected_status"},
		{obs: garage.RequestObservation{Operation: "", Outcome: "", Duration: 5 * time.Millisecond}, wantOp: "unknown", wantOutcome: "unknown"},
	}
	for _, tc := range cases {
		m.ObserveAdminAPIRequest(tc.obs)
		if got := testutil.ToFloat64(m.adminAPIRequests.WithLabelValues(tc.wantOp, tc.wantOutcome)); got != 1 {
			t.Fatalf("counter(%s, %s) = %v, want 1", tc.wantOp, tc.wantOutcome, got)
		}
	}

	families, err = reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[string]bool, len(families))
	for _, family := range families {
		found[family.GetName()] = true
	}
	for _, name := range []string{
		"garage_controller_build_info",
		"garage_controller_admin_api_requests_total",
		"garage_controller_admin_api_request_duration_seconds",
		"garage_controller_garage_up",
	} {
		if !found[name] {
			t.Fatalf("missing metric family %q in %v", name, found)
		}
	}
}

func TestNewMetricsRejectsDuplicateRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	if _, err := newMetrics(reg); err != nil {
		t.Fatal(err)
	}
	if _, err := newMetrics(reg); err == nil {
		t.Fatal("expected duplicate registration error")
	}
}
