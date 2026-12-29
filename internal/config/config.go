// Package config loads process-level configuration.
package config

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
)

const (
	defaultLogLevel            = "info"
	defaultListenAddress       = ":8080"
	defaultMetricsAddress      = ":8081"
	defaultReconcileInterval   = "1h"
	minReconcileInterval       = time.Second
	defaultGarageAdminEndpoint = "http://localhost:3903"
	logLevelEnv                = "GARAGE_CONTROLLER_LOG_LEVEL"
	listenAddressEnv           = "GARAGE_CONTROLLER_LISTEN_ADDRESS"
	metricsAddressEnv          = "GARAGE_CONTROLLER_METRICS_ADDRESS"
	reconcileIntervalEnv       = "GARAGE_CONTROLLER_RECONCILE_INTERVAL"
	garageAdminEndpointEnv     = "GARAGE_CONTROLLER_GARAGE_ADMIN_ENDPOINT"
	garageAdminTokenEnv        = "GARAGE_CONTROLLER_GARAGE_ADMIN_TOKEN"
	garageS3EndpointEnv        = "GARAGE_CONTROLLER_GARAGE_S3_ENDPOINT"
	garageS3RegionEnv          = "GARAGE_CONTROLLER_GARAGE_S3_REGION"
)

var (
	validS3RegionPattern          = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	validReconcileIntervalPattern = regexp.MustCompile(`^([0-9]{1,6}h)?([0-9]{1,6}m)?([0-9]{1,6}s)?$`)
)

// Config contains process-level configuration.
type Config struct {
	LogLevel             slog.Level
	ListenAddress        string
	MetricsAddress       string
	ReconcileInterval    time.Duration
	GarageAdminEndpoint  string
	GarageAdminToken     string
	GarageS3Endpoint     string
	GarageS3Region       string
	AdminSecretName      string
	AdminSecretKey       string
	AdminSecretNamespace string
	BootstrapRelease     string
}

// Load reads process settings with command-line flags taking precedence.
func Load(args []string) (Config, error) {
	level := os.Getenv(logLevelEnv)
	if level == "" {
		level = defaultLogLevel
	}
	listenAddress := os.Getenv(listenAddressEnv)
	if listenAddress == "" {
		listenAddress = defaultListenAddress
	}
	metricsAddress := os.Getenv(metricsAddressEnv)
	if metricsAddress == "" {
		metricsAddress = defaultMetricsAddress
	}
	reconcileIntervalRaw := os.Getenv(reconcileIntervalEnv)
	if reconcileIntervalRaw == "" {
		reconcileIntervalRaw = defaultReconcileInterval
	}
	garageAdminEndpoint := os.Getenv(garageAdminEndpointEnv)
	if garageAdminEndpoint == "" {
		garageAdminEndpoint = defaultGarageAdminEndpoint
	}
	garageAdminToken := os.Getenv(garageAdminTokenEnv)
	garageS3Endpoint := os.Getenv(garageS3EndpointEnv)
	garageS3Region := os.Getenv(garageS3RegionEnv)

	var cfg Config
	flags := flag.NewFlagSet("garage-controller", flag.ContinueOnError)
	flags.StringVar(&level, "log-level", level, "minimum log level (debug, info, warn, error)")
	flags.StringVar(&listenAddress, "listen-address", listenAddress, "address for the HTTP server to listen on")
	flags.StringVar(&metricsAddress, "metrics-address", metricsAddress, `address for the Prometheus metrics server to listen on, or "0" to disable`)
	flags.StringVar(&reconcileIntervalRaw, "reconcile-interval", reconcileIntervalRaw, "periodic reconciliation interval for ready resources in whole hours, minutes, or seconds; also caps blocked retries when shorter than 5m (e.g. 1h, 15m, 30s)")
	flags.StringVar(&cfg.AdminSecretName, "admin-secret-name", "", "watched admin Secret name")
	flags.StringVar(&cfg.AdminSecretKey, "admin-secret-key", "", "watched admin Secret key")
	flags.StringVar(&cfg.AdminSecretNamespace, "admin-secret-namespace", "", "namespace of the watched admin Secret")
	flags.StringVar(&cfg.BootstrapRelease, "bootstrap-release", "", "Helm release owning a bootstrap-generated admin Secret")
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	if flags.NArg() != 0 {
		return Config{}, errors.New("unexpected positional arguments")
	}

	var logLevel slog.Level
	switch strings.ToLower(level) {
	case "info":
		logLevel = slog.LevelInfo
	case "debug":
		logLevel = slog.LevelDebug
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		return Config{}, fmt.Errorf("invalid log level %q", level)
	}
	garageAdminEndpoint, err := NormalizeAdminEndpoint(garageAdminEndpoint)
	if err != nil {
		return Config{}, err
	}
	if garageS3Endpoint != "" {
		garageS3Endpoint, err = NormalizeS3Endpoint(garageS3Endpoint)
		if err != nil {
			return Config{}, err
		}
	}
	if garageS3Region != "" {
		if err := ValidateS3Region(garageS3Region); err != nil {
			return Config{}, err
		}
	}
	if cfg.AdminSecretName != "" || cfg.AdminSecretKey != "" || cfg.AdminSecretNamespace != "" || cfg.BootstrapRelease != "" {
		if cfg.AdminSecretName == "" || cfg.AdminSecretKey == "" || cfg.AdminSecretNamespace == "" || garageAdminToken != "" {
			return Config{}, fmt.Errorf("watched admin Secret credentials require secret name, key, namespace, and no static token")
		}
	}
	if metricsAddress == "" {
		return Config{}, errors.New(`metrics address must be a listen address or "0" to disable`)
	}
	if metricsAddress != "0" && metricsAddress == listenAddress {
		return Config{}, errors.New("metrics address must differ from listen address")
	}
	reconcileInterval, err := parseReconcileInterval(reconcileIntervalRaw)
	if err != nil {
		return Config{}, err
	}
	cfg.LogLevel = logLevel
	cfg.ListenAddress = listenAddress
	cfg.MetricsAddress = metricsAddress
	cfg.ReconcileInterval = reconcileInterval
	cfg.GarageAdminEndpoint = garageAdminEndpoint
	cfg.GarageAdminToken = garageAdminToken
	cfg.GarageS3Endpoint = garageS3Endpoint
	cfg.GarageS3Region = garageS3Region
	return cfg, nil
}

// NormalizeAdminEndpoint validates an HTTP or HTTPS Garage Admin API endpoint URL and trims trailing slashes without echoing raw input in errors.
func NormalizeAdminEndpoint(raw string) (string, error) {
	parsed, err := garage.ParseEndpointURL(raw)
	if err != nil {
		return "", fmt.Errorf("invalid Garage Admin API endpoint: %w", err)
	}
	return parsed.String(), nil
}

// ValidateAdminEndpoint validates an HTTP or HTTPS Garage Admin API endpoint URL without echoing the raw value in errors.
func ValidateAdminEndpoint(raw string) error {
	_, err := NormalizeAdminEndpoint(raw)
	return err
}

// NormalizeS3Endpoint validates an HTTP or HTTPS S3 endpoint URL and trims trailing slashes without echoing raw input in errors.
func NormalizeS3Endpoint(raw string) (string, error) {
	parsed, err := garage.ParseEndpointURL(raw)
	if err != nil {
		return "", fmt.Errorf("invalid Garage S3 endpoint: %w", err)
	}
	return parsed.String(), nil
}

// ValidateS3Endpoint validates an HTTP or HTTPS S3 endpoint URL without echoing the raw value in errors.
func ValidateS3Endpoint(raw string) error {
	_, err := NormalizeS3Endpoint(raw)
	return err
}

// ValidateS3Region validates an S3 region name without echoing the raw value in errors.
func ValidateS3Region(region string) error {
	if !validS3RegionPattern.MatchString(region) {
		return errors.New("invalid Garage S3 region: must start with an alphanumeric character and contain at most 128 letters, digits, dots, underscores, or hyphens")
	}
	return nil
}

func parseReconcileInterval(raw string) (time.Duration, error) {
	if raw == "" || !validReconcileIntervalPattern.MatchString(raw) {
		return 0, fmt.Errorf("invalid reconcile interval %q: must be a positive duration in whole hours, minutes, or seconds (e.g. 1h, 15m, 30s)", raw)
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < minReconcileInterval {
		return 0, fmt.Errorf("invalid reconcile interval %q: must be a positive duration in whole hours, minutes, or seconds (e.g. 1h, 15m, 30s)", raw)
	}
	return d, nil
}
