package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
)

type scriptedProber struct {
	mu      sync.Mutex
	results []error
	calls   int
	onCall  func(call int)
}

func (p *scriptedProber) GetClusterStatus(ctx context.Context) (garage.ClusterStatus, error) {
	p.mu.Lock()
	idx := p.calls
	p.calls++
	var err error
	if idx < len(p.results) {
		err = p.results[idx]
	} else if len(p.results) > 0 {
		err = p.results[len(p.results)-1]
	}
	onCall := p.onCall
	p.mu.Unlock()
	if onCall != nil {
		onCall(idx + 1)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		<-ctx.Done()
		return garage.ClusterStatus{}, ctx.Err()
	}
	return garage.ClusterStatus{}, err
}

func TestRunGarageHeartbeatTransitions(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))

	var healthHistory []bool
	prober := &scriptedProber{
		results: []error{
			nil,
			nil,
			&garage.APIError{StatusCode: http.StatusBadGateway, Status: "502 Bad Gateway"},
			&garage.APIError{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable"},
			&garage.APIError{StatusCode: http.StatusForbidden, Status: "403 Forbidden", Code: "AccessDenied", Definitive: true},
			&garage.APIError{StatusCode: http.StatusUnauthorized, Status: "401 Unauthorized"},
			nil,
			nil,
		},
		onCall: func(call int) {
			if call == 8 {
				cancel()
			}
		},
	}

	runGarageHeartbeat(ctx, prober, 5*time.Millisecond, time.Second, func(up bool) {
		healthHistory = append(healthHistory, up)
	}, logger)

	wantPrefix := []bool{true, true, false, false, false, false, true}
	if len(healthHistory) < len(wantPrefix) {
		t.Fatalf("healthHistory = %v, want at least %d samples", healthHistory, len(wantPrefix))
	}
	for i, want := range wantPrefix {
		if healthHistory[i] != want {
			t.Fatalf("healthHistory[%d] = %v, want %v (full: %v)", i, healthHistory[i], want, healthHistory)
		}
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("log lines = %d, want 3:\n%s", len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"level":"WARN"`) || !strings.Contains(lines[0], "Garage Admin API health check failed") || !strings.Contains(lines[0], `"status":502`) {
		t.Fatalf("line 0 = %s", lines[0])
	}
	if !strings.Contains(lines[1], `"level":"WARN"`) || !strings.Contains(lines[1], "Garage Admin API health check unauthorized") || !strings.Contains(lines[1], `"status":403`) {
		t.Fatalf("line 1 = %s", lines[1])
	}
	if !strings.Contains(lines[2], `"level":"INFO"`) || !strings.Contains(lines[2], "Garage Admin API reachable") {
		t.Fatalf("line 2 = %s", lines[2])
	}
	for _, leaked := range []string{"secret-body", "secret-token", "proxy-secret"} {
		if strings.Contains(out.String(), leaked) {
			t.Fatalf("log leaked %q: %s", leaked, out.String())
		}
	}
}

func TestRunGarageHeartbeatTimeoutAndCancellation(t *testing.T) {
	t.Run("bounds stalled probe and warns once", func(t *testing.T) {
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))

		var gotHealth []bool
		prober := &scriptedProber{results: []error{context.DeadlineExceeded}}
		runGarageHeartbeat(t.Context(), prober, 0, 20*time.Millisecond, func(up bool) {
			gotHealth = append(gotHealth, up)
		}, logger)

		if len(gotHealth) != 1 || gotHealth[0] {
			t.Fatalf("gotHealth = %v, want [false]", gotHealth)
		}
		if !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), "context deadline exceeded") {
			t.Fatalf("unexpected log: %s", out.String())
		}
	})

	t.Run("skips warning when parent context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))

		called := false
		prober := &scriptedProber{results: []error{errors.New("dial failed")}}
		runGarageHeartbeat(ctx, prober, 0, time.Second, func(bool) {
			called = true
		}, logger)

		if called || out.Len() != 0 {
			t.Fatalf("unexpected activity after cancellation: called=%v log=%s", called, out.String())
		}
	})
}
