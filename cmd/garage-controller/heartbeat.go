package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
)

const (
	defaultHeartbeatInterval = 30 * time.Second
	defaultHeartbeatTimeout  = 5 * time.Second
)

type clusterStatusProber interface {
	GetClusterStatus(context.Context) (garage.ClusterStatus, error)
}

type heartbeatState int

const (
	heartbeatUnknown heartbeatState = iota
	heartbeatUp
	heartbeatAuthError
	heartbeatFailed
)

// runGarageHeartbeat periodically probes Garage Admin API health and logs edge-triggered state transitions.
// Observations remain advisory and never affect controller readiness or reconciliation.
func runGarageHeartbeat(
	ctx context.Context,
	prober clusterStatusProber,
	interval time.Duration,
	timeout time.Duration,
	onHealth func(bool),
	logger *slog.Logger,
) {
	state := heartbeatUnknown
	probe := func() {
		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		_, err := prober.GetClusterStatus(probeCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if onHealth != nil {
			onHealth(err == nil)
		}
		next := classifyHeartbeatState(err)
		if next == state {
			return
		}
		switch next {
		case heartbeatUp:
			if state == heartbeatUnknown {
				logger.Debug("Garage Admin API reachable")
			} else {
				logger.Info("Garage Admin API reachable")
			}
		case heartbeatAuthError:
			var apiErr *garage.APIError
			if errors.As(err, &apiErr) {
				logger.Warn("Garage Admin API health check unauthorized", "status", apiErr.StatusCode)
			}
		case heartbeatFailed:
			var apiErr *garage.APIError
			if errors.As(err, &apiErr) {
				logger.Warn("Garage Admin API health check failed", "status", apiErr.StatusCode)
			} else {
				logger.Warn("Garage Admin API health check failed", "error", err)
			}
		}
		state = next
	}

	probe()
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			probe()
		}
	}
}

func classifyHeartbeatState(err error) heartbeatState {
	if err == nil {
		return heartbeatUp
	}
	var apiErr *garage.APIError
	if errors.As(err, &apiErr) && (apiErr.StatusCode == http.StatusUnauthorized || apiErr.StatusCode == http.StatusForbidden) {
		return heartbeatAuthError
	}
	return heartbeatFailed
}
