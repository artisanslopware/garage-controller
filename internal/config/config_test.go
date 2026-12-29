package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestLoadUsesDefaultListenAddress(t *testing.T) {
	t.Setenv(listenAddressEnv, "")

	got, err := Load(nil)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.ListenAddress != defaultListenAddress {
		t.Fatalf("listen address = %q, want %q", got.ListenAddress, defaultListenAddress)
	}
}

func TestLoadUsesConfiguredListenAddress(t *testing.T) {
	want := "127.0.0.1:9090"
	t.Setenv(listenAddressEnv, want)

	got, err := Load(nil)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.ListenAddress != want {
		t.Fatalf("listen address = %q, want %q", got.ListenAddress, want)
	}
}

func TestLoadUsesDefaultMetricsAddress(t *testing.T) {
	t.Setenv(metricsAddressEnv, "")

	got, err := Load(nil)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.MetricsAddress != defaultMetricsAddress {
		t.Fatalf("metrics address = %q, want %q", got.MetricsAddress, defaultMetricsAddress)
	}
}

func TestLoadMetricsAddress(t *testing.T) {
	t.Setenv(metricsAddressEnv, "127.0.0.1:9100")
	got, err := Load(nil)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.MetricsAddress != "127.0.0.1:9100" {
		t.Fatalf("metrics address = %q, want 127.0.0.1:9100", got.MetricsAddress)
	}

	got, err = Load([]string{"--metrics-address=0"})
	if err != nil {
		t.Fatalf("Load(--metrics-address=0) error = %v", err)
	}
	if got.MetricsAddress != "0" {
		t.Fatalf("metrics address = %q, want 0", got.MetricsAddress)
	}
}

func TestLoadRejectsUnexpectedPositionalArgs(t *testing.T) {
	_, err := Load([]string{"boostrap", "super-secret-token"})
	if err == nil {
		t.Fatal("accepted unexpected positional argument")
	}
	for _, leaked := range []string{"boostrap", "super-secret-token"} {
		if strings.Contains(err.Error(), leaked) {
			t.Fatalf("error %q leaked positional argument %q", err.Error(), leaked)
		}
	}
}

func TestLoadRejectsInvalidMetricsAddress(t *testing.T) {
	if _, err := Load([]string{"--metrics-address="}); err == nil {
		t.Fatal("accepted empty metrics address")
	}
	if _, err := Load([]string{"--listen-address=:8080", "--metrics-address=:8080"}); err == nil {
		t.Fatal("accepted colliding listen and metrics addresses")
	}
}

func TestLoadReconcileInterval(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  string
		args []string
		want time.Duration
	}{
		{"default", "", nil, time.Hour},
		{"env", "15m", nil, 15 * time.Minute},
		{"flag overrides env", "15m", []string{"--reconcile-interval=5m"}, 5 * time.Minute},
		{"flag overrides invalid env", "invalid", []string{"--reconcile-interval=1s"}, time.Second},
		{"compound duration", "", []string{"--reconcile-interval=1h30m15s"}, 90*time.Minute + 15*time.Second},
		{"zero leading unit with positive seconds", "", []string{"--reconcile-interval=0m1s"}, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(reconcileIntervalEnv, tc.env)
			got, err := Load(tc.args)
			if err != nil {
				t.Fatalf("Load(%v) error = %v", tc.args, err)
			}
			if got.ReconcileInterval != tc.want {
				t.Fatalf("ReconcileInterval = %v, want %v", got.ReconcileInterval, tc.want)
			}
		})
	}
}

func TestLoadRejectsInvalidReconcileInterval(t *testing.T) {
	for _, raw := range []string{"", "0", "0s", "0h0m0s", "-5m", "500ms", "1500ms", "1s500ms", "0.01m", "0m0.5s", "1.5h", "30m1h", "9999999h", "1d", "invalid"} {
		t.Run("flag/"+raw, func(t *testing.T) {
			t.Setenv(reconcileIntervalEnv, "15m")
			if _, err := Load([]string{"--reconcile-interval=" + raw}); err == nil {
				t.Fatalf("accepted invalid reconcile interval %q", raw)
			}
		})
	}
	for _, raw := range []string{"0s", "0h0m0s", "-1m", "100ms", "1500ms", "0.01m", "0m0.5s", "bogus"} {
		t.Run("env/"+raw, func(t *testing.T) {
			t.Setenv(reconcileIntervalEnv, raw)
			if _, err := Load(nil); err == nil {
				t.Fatalf("accepted invalid env reconcile interval %q", raw)
			}
		})
	}
}

func TestLoadUsesConfiguredGarageSettings(t *testing.T) {
	endpoint := "https://garage.example.test:3903"
	token := "test-token"
	t.Setenv(garageAdminEndpointEnv, endpoint)
	t.Setenv(garageAdminTokenEnv, token)

	got, err := Load(nil)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.GarageAdminEndpoint != endpoint {
		t.Fatalf("GarageAdminEndpoint = %q, want %q", got.GarageAdminEndpoint, endpoint)
	}
	if got.GarageAdminToken != token {
		t.Fatalf("GarageAdminToken = %q, want %q", got.GarageAdminToken, token)
	}
}

func TestLoadGarageAdminEndpoints(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"http://localhost:3903", "http://localhost:3903"},
		{"http://localhost:3903/", "http://localhost:3903"},
		{"https://garage-admin.garage.svc.cluster.local:3903", "https://garage-admin.garage.svc.cluster.local:3903"},
		{"http://127.0.0.1:3903", "http://127.0.0.1:3903"},
		{"http://[::1]:3903", "http://[::1]:3903"},
		{"https://garage.example.test/admin/", "https://garage.example.test/admin"},
		{"https://garage.example.test/@admin///", "https://garage.example.test/@admin"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			t.Setenv(garageAdminEndpointEnv, tc.raw)
			got, err := Load(nil)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if got.GarageAdminEndpoint != tc.want {
				t.Fatalf("GarageAdminEndpoint = %q, want %q", got.GarageAdminEndpoint, tc.want)
			}
		})
	}
}

func TestLoadRejectsInvalidGarageAdminEndpoint(t *testing.T) {
	for _, endpoint := range []string{
		"garage-admin:3903",
		"ftp://garage-admin:3903",
		"http://",
		"http://:3903",
		"https://admin.example.test:",
		"https://admin.example.test:0",
		"https://admin.example.test:03903",
		"https://admin.example.test:99999",
		"http://bad_host:3903",
		"http://secret-user:secret-pass@garage-admin:3903",
		"http://garage-admin:3903?token=secret-query",
		"http://garage-admin:3903?",
		"http://garage-admin:3903#frag",
		"http://garage-admin:3903#",
		"http://garage-admin:3903 ",
	} {
		t.Run(endpoint, func(t *testing.T) {
			t.Setenv(garageAdminEndpointEnv, endpoint)
			_, err := Load(nil)
			if err == nil {
				t.Fatalf("accepted invalid admin endpoint %q", endpoint)
			}
			for _, leaked := range []string{"secret-user", "secret-pass", "secret-query", endpoint} {
				if strings.Contains(err.Error(), leaked) {
					t.Fatalf("error %q leaked sensitive endpoint detail %q", err.Error(), leaked)
				}
			}
		})
	}
}

func TestLoadFlagOverridesEnvironment(t *testing.T) {
	t.Setenv(listenAddressEnv, "127.0.0.1:9090")
	want := "127.0.0.1:8081"

	got, err := Load([]string{"--listen-address", want})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got.ListenAddress != want {
		t.Fatalf("listen address = %q, want %q", got.ListenAddress, want)
	}
}

func TestLoadLogLevel(t *testing.T) {
	for _, tc := range []struct {
		env  string
		args []string
		want slog.Level
	}{
		{"", nil, slog.LevelInfo},
		{"debug", nil, slog.LevelDebug},
		{"warn", nil, slog.LevelWarn},
		{"debug", []string{"--log-level=error"}, slog.LevelError},
	} {
		t.Setenv(logLevelEnv, tc.env)
		cfg, err := Load(tc.args)
		if err != nil || cfg.LogLevel != tc.want {
			t.Errorf("Load(%v) with env %q = %v, %v, want %v", tc.args, tc.env, cfg.LogLevel, err, tc.want)
		}
	}
}

func TestLoadRejectsEmptyLogLevelFlag(t *testing.T) {
	t.Setenv(logLevelEnv, "debug")
	if _, err := Load([]string{"--log-level="}); err == nil {
		t.Fatal("expected invalid log level error")
	}
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Setenv(logLevelEnv, "trace")
	if _, err := Load(nil); err == nil {
		t.Fatal("expected invalid log level error")
	}
}

func TestLoadWatchedAdminSecretCredentials(t *testing.T) {
	t.Setenv(garageAdminTokenEnv, "")
	externalArgs := []string{"--admin-secret-name=garage-admin", "--admin-secret-key=token", "--admin-secret-namespace=operator"}
	generatedArgs := append(append([]string(nil), externalArgs...), "--bootstrap-release=garage")

	if _, err := Load(externalArgs[:2]); err == nil {
		t.Fatal("accepted incomplete watched admin Secret settings")
	}
	if _, err := Load([]string{"--bootstrap-release=garage"}); err == nil {
		t.Fatal("accepted bootstrap-release without admin Secret settings")
	}
	cfg, err := Load(externalArgs)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AdminSecretName != "garage-admin" || cfg.AdminSecretKey != "token" || cfg.AdminSecretNamespace != "operator" || cfg.BootstrapRelease != "" {
		t.Fatalf("external cfg = %+v", cfg)
	}
	cfg, err = Load(generatedArgs)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BootstrapRelease != "garage" {
		t.Fatalf("generated cfg = %+v", cfg)
	}
	t.Setenv(garageAdminTokenEnv, "static")
	if _, err := Load(externalArgs); err == nil {
		t.Fatal("accepted conflicting static token and external Secret watch")
	}
	if _, err := Load(generatedArgs); err == nil {
		t.Fatal("accepted conflicting static token and generated Secret watch")
	}
}

func TestLoadGarageS3Defaults(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"https://s3.example.test:3900", "https://s3.example.test:3900"},
		{"https://s3.example.test:3900/", "https://s3.example.test:3900"},
		{"http://garage-s3.garage.svc.cluster.local:3900", "http://garage-s3.garage.svc.cluster.local:3900"},
		{"http://127.0.0.1:3900", "http://127.0.0.1:3900"},
		{"http://[::1]:3900", "http://[::1]:3900"},
		{"https://s3.example.test/prefix/", "https://s3.example.test/prefix"},
		{"https://s3.example.test/@tenant/s3///", "https://s3.example.test/@tenant/s3"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			region := "garage"
			t.Setenv(garageS3EndpointEnv, tc.raw)
			t.Setenv(garageS3RegionEnv, region)

			got, err := Load(nil)
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if got.GarageS3Endpoint != tc.want {
				t.Fatalf("GarageS3Endpoint = %q, want %q", got.GarageS3Endpoint, tc.want)
			}
			if got.GarageS3Region != region {
				t.Fatalf("GarageS3Region = %q, want %q", got.GarageS3Region, region)
			}
		})
	}
}

func TestLoadRejectsInvalidGarageS3Defaults(t *testing.T) {
	for _, endpoint := range []string{
		"garage-s3:3900",
		"ftp://garage-s3:3900",
		"http://",
		"http://:3900",
		"https://s3.example.test:",
		"https://s3.example.test:0",
		"https://s3.example.test:99999",
		"http://bad_host:3900",
		"http://secret-user:secret-pass@garage-s3:3900",
		"http://garage-s3:3900?token=secret-query",
		"http://garage-s3:3900?",
		"http://garage-s3:3900#frag",
		"http://garage-s3:3900 ",
	} {
		t.Run("endpoint/"+endpoint, func(t *testing.T) {
			t.Setenv(garageS3EndpointEnv, endpoint)
			_, err := Load(nil)
			if err == nil {
				t.Fatalf("accepted invalid S3 endpoint %q", endpoint)
			}
			for _, leaked := range []string{"secret-user", "secret-pass", "secret-query", endpoint} {
				if strings.Contains(err.Error(), leaked) {
					t.Fatalf("error %q leaked sensitive endpoint detail %q", err.Error(), leaked)
				}
			}
		})
	}
	for _, region := range []string{"-garage", "bad region", "bad\nregion"} {
		t.Run("region/"+region, func(t *testing.T) {
			t.Setenv(garageS3RegionEnv, region)
			_, err := Load(nil)
			if err == nil {
				t.Fatalf("accepted invalid S3 region %q", region)
			}
			if strings.Contains(err.Error(), region) {
				t.Fatalf("error %q echoed raw region %q", err.Error(), region)
			}
		})
	}
}
