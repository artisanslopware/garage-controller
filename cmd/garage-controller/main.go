// Command garage-controller runs the controller process and its probe server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/artisanslopware/garage-controller/internal/bootstrap"
	"github.com/artisanslopware/garage-controller/internal/buildinfo"
	"github.com/artisanslopware/garage-controller/internal/config"
	"github.com/artisanslopware/garage-controller/internal/controller"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/artisanslopware/garage-controller/internal/server"
	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
)

func normalizeLogLevel(groups []string, attr slog.Attr) slog.Attr {
	if len(groups) == 0 && attr.Key == slog.LevelKey {
		if level, ok := attr.Value.Any().(slog.Level); ok && level < slog.LevelInfo {
			return slog.String(slog.LevelKey, slog.LevelDebug.String())
		}
	}
	return attr
}

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "version" || os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Println(buildinfo.Get())
		return
	}

	var level slog.LevelVar
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: &level, ReplaceAttr: normalizeLogLevel})
	logger := slog.New(handler)
	slog.SetDefault(logger)
	runtimeLogger := logr.FromSlogHandler(handler)
	ctrl.SetLogger(runtimeLogger)
	klog.SetLoggerWithOptions(runtimeLogger, klog.ContextualLogger(true))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if len(os.Args) > 1 && os.Args[1] == "cleanup" {
		if err := bootstrap.RunCleanup(ctx, os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			logger.Error("bootstrap cleanup failed", "error", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "bootstrap" {
		if err := bootstrap.RunBootstrap(ctx, os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			logger.Error("bootstrap failed", "error", err)
			os.Exit(1)
		}
		return
	}

	cfg, err := config.Load(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		logger.Error("configuration failed", "error", err)
		os.Exit(2)
	}

	level.Set(cfg.LogLevel)
	info := buildinfo.Get()
	logger.Info("starting garage-controller", "version", info.Version, "commit", info.Commit, "goVersion", info.GoVersion)

	var (
		metrics    *controller.Metrics
		clientOpts []garage.HTTPClientOption
	)
	if cfg.MetricsAddress != "0" {
		metrics, err = controller.RegisterMetrics()
		if err != nil {
			logger.Error("metrics registration failed", "error", err)
			os.Exit(1)
		}
		clientOpts = append(clientOpts, garage.WithRequestObserver(metrics.ObserveAdminAPIRequest))
	}

	bind, err := garage.NewHTTPClientFactory(cfg.GarageAdminEndpoint, nil, clientOpts...)
	if err == nil && cfg.AdminSecretName == "" && cfg.GarageAdminToken == "" {
		err = errors.New("garage Admin API token is required")
	}
	if err != nil {
		logger.Error("Garage configuration failed", "error", err)
		os.Exit(2)
	}

	kubeConfig, err := kubeconfig.GetConfig()
	if err != nil {
		logger.Error("Kubernetes configuration failed", "error", err)
		os.Exit(2)
	}

	if err := runController(ctx, cfg, kubeConfig, bind, metrics, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("controller stopped with an error", "error", err)
		os.Exit(1)
	}
}

func runController(ctx context.Context, cfg config.Config, kubeConfig *rest.Config, bind func(string) (*garage.HTTPClient, error), metrics *controller.Metrics, logger *slog.Logger) error {
	return runControllerWithOptions(ctx, cfg, kubeConfig, bind, metrics, garageMonitoringOptions{
		preflightTimeout:   adminTokenPreflightTimeout,
		verifyInitialDelay: defaultVerifyInitialDelay,
		verifyMaxDelay:     defaultVerifyMaxDelay,
		heartbeatInterval:  defaultHeartbeatInterval,
		heartbeatTimeout:   defaultHeartbeatTimeout,
	}, logger)
}

func runControllerWithOptions(
	ctx context.Context,
	cfg config.Config,
	kubeConfig *rest.Config,
	bind func(string) (*garage.HTTPClient, error),
	metrics *controller.Metrics,
	monitoring garageMonitoringOptions,
	logger *slog.Logger,
) error {
	var ready atomic.Bool
	group, ctx := errgroup.WithContext(ctx)
	web := server.New(cfg.ListenAddress, func() bool { return ready.Load() && ctx.Err() == nil }, logger)
	group.Go(web.ListenAndServe)
	group.Go(func() error {
		<-ctx.Done()
		shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		return web.Shutdown(shutdown)
	})
	group.Go(func() error {
		if err := bootstrap.WaitForCRDs(ctx, kubeConfig, "garageaccesskeys", "garagebucketpermissions", "garagebuckets", "garagelayouts"); err != nil {
			return err
		}
		manager, err := controller.New(ctx, kubeConfig, logger, controller.Options{
			MetricsBindAddress: cfg.MetricsAddress,
			ReconcileInterval:  cfg.ReconcileInterval,
		})
		if err != nil {
			return fmt.Errorf("controller setup: %w", err)
		}
		if metrics != nil {
			monitoring.onHealth = metrics.SetGarageUp
			monitoring.bucketReader = manager.Reader()
			monitoring.bucketMetrics = metrics
			monitoring.bucketMetricsOpts = controller.BucketMetricsOptions{
				Interval:       controller.DefaultBucketMetricsInterval,
				PollTimeout:    controller.DefaultBucketMetricsPollTimeout,
				RequestTimeout: controller.DefaultBucketMetricsRequestTimeout,
				MaxBuckets:     controller.DefaultMaxBucketMetrics,
			}
		}
		observe := observeCredential(ctx, group, &ready, func(token string) (garageMonitor, error) {
			return bind(token)
		}, func(monitor garageMonitor) error {
			api, ok := monitor.(controller.GarageClient)
			if !ok {
				return errors.New("unexpected Garage client type")
			}
			if err := manager.Activate(api, controller.AccessKeyDefaults{
				S3Endpoint: cfg.GarageS3Endpoint,
				S3Region:   cfg.GarageS3Region,
			}); err != nil {
				return fmt.Errorf("activate reconcilers: %w", err)
			}
			return nil
		}, monitoring, logger)
		return manager.Run(ctx, func(ctx context.Context) error {
			return bootstrap.SupplyCredential(ctx, kubeConfig, cfg, observe, logger)
		})
	})
	err := group.Wait()
	if errors.Is(err, bootstrap.ErrCredentialChanged) {
		logger.Info("admin credential changed, stopping controller")
		return nil
	}
	return err
}

const (
	adminTokenPreflightTimeout = 5 * time.Second
	defaultVerifyInitialDelay  = time.Second
	defaultVerifyMaxDelay      = 30 * time.Second
)

type currentAdminTokenInspector interface {
	GetCurrentAdminTokenInfo(context.Context) (garage.AdminTokenInfo, error)
}

type garageMonitor interface {
	currentAdminTokenInspector
	clusterStatusProber
	controller.BucketInfoReader
}

type garageMonitoringOptions struct {
	preflightTimeout   time.Duration
	verifyInitialDelay time.Duration
	verifyMaxDelay     time.Duration
	heartbeatInterval  time.Duration
	heartbeatTimeout   time.Duration
	onHealth           func(bool)
	bucketReader       client.Reader
	bucketMetrics      *controller.Metrics
	bucketMetricsOpts  controller.BucketMetricsOptions
}

func observeCredential(
	ctx context.Context,
	group *errgroup.Group,
	ready *atomic.Bool,
	bindMonitor func(string) (garageMonitor, error),
	activate func(garageMonitor) error,
	monitoring garageMonitoringOptions,
	logger *slog.Logger,
) func(bootstrap.AdminCredential) error {
	return func(credential bootstrap.AdminCredential) error {
		if credential.Token == "" {
			logger.Info("watching for a valid admin credential")
			ready.Store(true)
			return nil
		}
		monitor, err := bindMonitor(credential.Token)
		if err != nil {
			return err
		}
		// Keep readiness decoupled from Garage reachability and token verification.
		ready.Store(true)
		group.Go(func() error {
			if err := waitForVerifiedAdminToken(ctx, monitor, credential, monitoring.preflightTimeout, monitoring.verifyInitialDelay, monitoring.verifyMaxDelay, logger); err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := activate(monitor); err != nil {
				return err
			}
			logger.Info("Garage reconciliation enabled")
			group.Go(func() error {
				runGarageHeartbeat(ctx, monitor, monitoring.heartbeatInterval, monitoring.heartbeatTimeout, monitoring.onHealth, logger)
				return nil
			})
			if monitoring.bucketMetrics != nil && monitoring.bucketReader != nil {
				group.Go(func() error {
					monitoring.bucketMetrics.RunBucketMetricsPoller(ctx, monitoring.bucketReader, monitor, monitoring.bucketMetricsOpts, logger)
					return nil
				})
			}
			return nil
		})
		return nil
	}
}

func waitForVerifiedAdminToken(
	ctx context.Context,
	inspector currentAdminTokenInspector,
	credential bootstrap.AdminCredential,
	timeout, initialDelay, maxDelay time.Duration,
	logger *slog.Logger,
) error {
	if initialDelay <= 0 {
		initialDelay = defaultVerifyInitialDelay
	}
	if maxDelay < initialDelay {
		maxDelay = max(defaultVerifyMaxDelay, initialDelay)
	}
	delay := initialDelay
	var lastFailure string
	for {
		verified, failureKey := verifyAdminTokenForActivation(ctx, inspector, credential, timeout, lastFailure, logger)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if verified {
			return nil
		}
		lastFailure = failureKey
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, maxDelay)
	}
}

func verifyAdminTokenForActivation(ctx context.Context, inspector currentAdminTokenInspector, credential bootstrap.AdminCredential, timeout time.Duration, lastFailure string, logger *slog.Logger) (bool, string) {
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	info, err := inspector.GetCurrentAdminTokenInfo(checkCtx)
	if err != nil {
		if ctx.Err() != nil {
			return false, lastFailure
		}
		if errors.Is(err, garage.ErrAdminTokenRejected) {
			const key = "rejected"
			if lastFailure != key {
				logger.Warn("Garage rejected admin token during startup scope verification; waiting before activating reconciliation")
			}
			return false, key
		}
		var apiErr *garage.APIError
		if errors.As(err, &apiErr) {
			key := fmt.Sprintf("api:%d", apiErr.StatusCode)
			if lastFailure != key {
				logger.Warn("could not verify Garage admin token scopes at startup; retrying", "status", apiErr.StatusCode)
			}
			return false, key
		}
		key := "err:" + err.Error()
		if lastFailure != key {
			logger.Warn("could not verify Garage admin token scopes at startup; retrying", "error", err)
		}
		return false, key
	}
	if info.Expired {
		key := "expired:" + info.Name
		if lastFailure != key {
			logger.Warn("Garage admin token is expired; waiting before activating reconciliation", "tokenName", info.Name)
		}
		return false, key
	}
	if !credential.VerifyGeneratedTokenIdentity(info) {
		key := "identity:" + info.Name
		if lastFailure != key {
			logger.Warn("Garage admin token does not match generated Secret identity; waiting before activating reconciliation", "tokenName", info.Name)
		}
		return false, key
	}
	if missing := bootstrap.MissingAdminTokenScopes(info.Scope); len(missing) > 0 {
		key := fmt.Sprintf("scopes:%s:%v", info.Name, missing)
		if lastFailure != key {
			logger.Warn("Garage admin token is missing required scopes; waiting before activating reconciliation", "tokenName", info.Name, "missingScopes", missing)
		}
		return false, key
	}
	logger.Debug("Garage admin token scopes verified", "tokenName", info.Name)
	return true, ""
}
