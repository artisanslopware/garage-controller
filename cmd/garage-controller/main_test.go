package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/bootstrap"
	"github.com/artisanslopware/garage-controller/internal/config"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestLogrDebugLevels(t *testing.T) {
	var out bytes.Buffer
	handler := slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug, ReplaceAttr: normalizeLogLevel})
	logger := logr.FromSlogHandler(handler)
	for v, want := range []string{"INFO", "DEBUG", "DEBUG", "DEBUG", "DEBUG"} {
		out.Reset()
		logger.V(v).Info("test")
		var entry map[string]any
		if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["level"] != want {
			t.Errorf("V(%d) level = %v, want %s", v, entry["level"], want)
		}
	}
	out.Reset()
	logger.V(5).Info("filtered")
	if out.Len() != 0 {
		t.Fatalf("unexpected log: %s", out.String())
	}
}

func TestVersionFlagAndSubcommand(t *testing.T) {
	if arg := os.Getenv("TEST_GARAGE_CONTROLLER_VERSION_ARG"); arg != "" {
		os.Args = []string{"garage-controller", arg}
		main()
		return
	}
	for _, arg := range []string{"version", "--version", "-version"} {
		t.Run(arg, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestVersionFlagAndSubcommand$")
			cmd.Env = append(os.Environ(), "TEST_GARAGE_CONTROLLER_VERSION_ARG="+arg)
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("exit = %v, output = %s", err, output)
			}
			line := strings.TrimSpace(string(output))
			if !strings.HasPrefix(line, "garage-controller ") || !strings.Contains(line, "commit ") {
				t.Fatalf("output = %q", line)
			}
		})
	}
}

func TestSubcommandHelpExitsZeroWithUsage(t *testing.T) {
	if subcmd := os.Getenv("TEST_GARAGE_CONTROLLER_HELP_SUBCMD"); subcmd != "" {
		os.Args = []string{"garage-controller", subcmd, "--help"}
		main()
		return
	}
	for _, subcmd := range []string{"bootstrap", "cleanup"} {
		t.Run(subcmd, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSubcommandHelpExitsZeroWithUsage$")
			cmd.Env = append(os.Environ(), "TEST_GARAGE_CONTROLLER_HELP_SUBCMD="+subcmd)
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("exit = %v, output = %s", err, output)
			}
			if !strings.Contains(string(output), "Usage of "+subcmd+":") {
				t.Fatalf("output = %q", string(output))
			}
		})
	}
}

func TestInvalidGarageConfigFailsBeforeKubernetes(t *testing.T) {
	if os.Getenv("TEST_GARAGE_CONTROLLER_MAIN") == "1" {
		os.Args = []string{"garage-controller"}
		main()
		return
	}
	t.Setenv("TEST_GARAGE_CONTROLLER_MAIN", "1")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "missing"))
	t.Setenv("GARAGE_CONTROLLER_LOG_LEVEL", "info")
	for _, tc := range []struct{ name, endpoint, token, s3Endpoint, want string }{
		{"missing token", "http://garage", "", "", "token is required"},
		{"invalid endpoint", "garage", "token", "", "invalid Garage Admin API endpoint"},
		{"authenticated admin endpoint redacts credentials", "https://secret-user:secret-pass@garage.example.test?token=secret-query", "token", "", "invalid Garage Admin API endpoint"},
		{"authenticated s3 endpoint redacts credentials", "http://garage", "token", "https://secret-user:secret-pass@s3.example.test?token=secret-query", "invalid Garage S3 endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GARAGE_CONTROLLER_GARAGE_ADMIN_ENDPOINT", tc.endpoint)
			t.Setenv("GARAGE_CONTROLLER_GARAGE_ADMIN_TOKEN", tc.token)
			t.Setenv("GARAGE_CONTROLLER_GARAGE_S3_ENDPOINT", tc.s3Endpoint)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestInvalidGarageConfigFailsBeforeKubernetes$")
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 2 || !bytes.Contains(output, []byte(tc.want)) {
				t.Fatalf("exit = %v, output = %s", err, output)
			}
			for _, leaked := range []string{"secret-user", "secret-pass", "secret-query"} {
				if bytes.Contains(output, []byte(leaked)) {
					t.Fatalf("output leaked %q: %s", leaked, output)
				}
			}
		})
	}
}

type stubAdminTokenInspector struct {
	mu          sync.Mutex
	info        garage.AdminTokenInfo
	err         error
	block       bool
	started     chan struct{}
	startedOnce sync.Once
	calls       atomic.Int32
	heartbeats  atomic.Int32
	onCall      func(call int32) (garage.AdminTokenInfo, error)
}

func (s *stubAdminTokenInspector) GetCurrentAdminTokenInfo(ctx context.Context) (garage.AdminTokenInfo, error) {
	n := s.calls.Add(1)
	if s.started != nil {
		s.startedOnce.Do(func() { close(s.started) })
	}
	if s.block {
		<-ctx.Done()
		return garage.AdminTokenInfo{}, ctx.Err()
	}
	if s.onCall != nil {
		return s.onCall(n)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.info, s.err
}

func (s *stubAdminTokenInspector) GetClusterStatus(ctx context.Context) (garage.ClusterStatus, error) {
	s.heartbeats.Add(1)
	if s.block {
		<-ctx.Done()
		return garage.ClusterStatus{}, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return garage.ClusterStatus{}, s.err
}

func (s *stubAdminTokenInspector) GetBucketInfo(ctx context.Context, _ garage.BucketReference) (garage.Bucket, error) {
	if s.block {
		<-ctx.Done()
		return garage.Bucket{}, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return garage.Bucket{}, s.err
}

func TestVerifyAdminTokenForActivation(t *testing.T) {
	t.Run("accepts complete scopes and silent at info level", func(t *testing.T) {
		for _, scopes := range [][]string{{"*"}, bootstrap.RequiredAdminTokenScopes()} {
			var out bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
			ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
				info: garage.AdminTokenInfo{Name: "ok-token", Scope: scopes},
			}, bootstrap.AdminCredential{Token: "ok"}, time.Second, "", logger)
			if !ok {
				t.Fatalf("expected verified for scopes %v", scopes)
			}
			if out.Len() != 0 {
				t.Fatalf("unexpected info log for valid scopes %v: %s", scopes, out.String())
			}
		}
	})

	t.Run("rejects and warns with exact missing scopes", func(t *testing.T) {
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		partial := slices.DeleteFunc(bootstrap.RequiredAdminTokenScopes(), func(s string) bool {
			return s == "UpdateBucket" || s == "DenyBucketKey"
		})
		ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
			info: garage.AdminTokenInfo{Name: "partial-token", Scope: partial},
		}, bootstrap.AdminCredential{Token: "partial"}, time.Second, "", logger)
		if ok {
			t.Fatal("accepted token missing required scopes")
		}

		var entry map[string]any
		if err := json.Unmarshal(out.Bytes(), &entry); err != nil {
			t.Fatalf("decode log %q: %v", out.String(), err)
		}
		if entry["level"] != "WARN" || entry["tokenName"] != "partial-token" {
			t.Fatalf("log = %#v", entry)
		}
		rawMissing, _ := entry["missingScopes"].([]any)
		gotMissing := make([]string, len(rawMissing))
		for i, v := range rawMissing {
			gotMissing[i], _ = v.(string)
		}
		if !slices.Equal(gotMissing, []string{"UpdateBucket", "DenyBucketKey"}) {
			t.Fatalf("missingScopes = %v, want [UpdateBucket DenyBucketKey]", gotMissing)
		}
	})

	t.Run("rejects and warns on expired token", func(t *testing.T) {
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
			info: garage.AdminTokenInfo{Name: "expired-token", Expired: true, Scope: []string{"*"}},
		}, bootstrap.AdminCredential{Token: "expired"}, time.Second, "", logger)
		if ok {
			t.Fatal("accepted expired token")
		}
		if !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), "expired") {
			t.Fatalf("unexpected log: %s", out.String())
		}
	})

	t.Run("enforces generated Secret UID identity and accepts matching identity", func(t *testing.T) {
		id := "tok-id"
		cred := bootstrap.AdminCredential{
			Token:     "tok-id.secret",
			SecretUID: "secret-uid-1",
			TokenID:   id,
		}
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
			info: garage.AdminTokenInfo{
				ID:    &id,
				Name:  "garage-controller-other-uid-1-0123456789abcdef",
				Scope: bootstrap.RequiredAdminTokenScopes(),
			},
		}, cred, time.Second, "", logger)
		if ok {
			t.Fatal("accepted generated token belonging to a different Secret UID")
		}
		if !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), "generated Secret identity") {
			t.Fatalf("unexpected log: %s", out.String())
		}

		out.Reset()
		ok, _ = verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
			info: garage.AdminTokenInfo{
				ID:    &id,
				Name:  "garage-controller-secret-uid-1-1-0123456789abcdef",
				Scope: bootstrap.RequiredAdminTokenScopes(),
			},
		}, cred, time.Second, "", logger)
		if !ok {
			t.Fatal("rejected generated token with matching Secret UID")
		}
	})

	t.Run("rejects and warns on definitive Garage rejection without leaking error body", func(t *testing.T) {
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{
			err: fmt.Errorf("%w: %w", garage.ErrAdminTokenRejected, &garage.APIError{StatusCode: http.StatusForbidden, Status: "403 Forbidden", Code: "AccessDenied", Definitive: true}),
		}, bootstrap.AdminCredential{Token: "rejected"}, time.Second, "", logger)
		if ok {
			t.Fatal("accepted rejected token")
		}
		if !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), "Garage rejected admin token") {
			t.Fatalf("unexpected log: %s", out.String())
		}
		if strings.Contains(out.String(), "secret-bearer-leak") {
			t.Fatalf("log leaked error body: %s", out.String())
		}
	})

	t.Run("does not attribute intermediary 401 or 403 to Garage", func(t *testing.T) {
		for _, apiErr := range []*garage.APIError{
			{StatusCode: http.StatusUnauthorized, Status: "401 Unauthorized"},
			{StatusCode: http.StatusForbidden, Status: "403 Forbidden"},
			{StatusCode: http.StatusForbidden, Status: "403 Forbidden", Code: "IP_NOT_ALLOWED", Definitive: true},
		} {
			var out bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
			ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{err: apiErr}, bootstrap.AdminCredential{Token: "proxy"}, time.Second, "", logger)
			if ok {
				t.Fatalf("accepted intermediary failure %+v", apiErr)
			}
			if !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), "could not verify Garage admin token scopes") {
				t.Fatalf("apiErr %+v log = %s", apiErr, out.String())
			}
			if strings.Contains(out.String(), "Garage rejected admin token") {
				t.Fatalf("apiErr %+v misattributed proxy failure to Garage: %s", apiErr, out.String())
			}
		}
	})

	t.Run("bounds transient outage timeout and warns", func(t *testing.T) {
		var out bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelInfo}))
		ok, _ := verifyAdminTokenForActivation(t.Context(), &stubAdminTokenInspector{block: true}, bootstrap.AdminCredential{Token: "timeout"}, 25*time.Millisecond, "", logger)
		if ok {
			t.Fatal("accepted timed-out verification")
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
		ok, _ := verifyAdminTokenForActivation(ctx, &stubAdminTokenInspector{block: true}, bootstrap.AdminCredential{Token: "canceled"}, time.Second, "", logger)
		if ok {
			t.Fatal("accepted canceled verification")
		}
		if out.Len() != 0 {
			t.Fatalf("unexpected log on canceled parent context: %s", out.String())
		}
	})
}

func TestStalledScopeVerificationDoesNotDelayCredentialRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	cfg := config.Config{
		AdminSecretName:      "garage-admin",
		AdminSecretKey:       "GARAGE_ADMIN_TOKEN",
		AdminSecretNamespace: "operator",
		BootstrapRelease:     "release",
	}
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.AdminSecretName,
			Namespace: cfg.AdminSecretNamespace,
			UID:       "secret-uid",
			Annotations: map[string]string{
				bootstrap.ReleaseNameAnnotation:      cfg.BootstrapRelease,
				bootstrap.ReleaseNamespaceAnnotation: cfg.AdminSecretNamespace,
				bootstrap.TokenIDAnnotation:          "token-id",
			},
		},
		Data: map[string][]byte{cfg.AdminSecretKey: []byte("token-id.secret")},
	})
	started := make(chan struct{})
	var ready atomic.Bool
	var activated atomic.Bool
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelWarn}))

	group, groupCtx := errgroup.WithContext(ctx)
	observe := observeCredential(groupCtx, group, &ready, func(string) (garageMonitor, error) {
		return &stubAdminTokenInspector{block: true, started: started}, nil
	}, func(garageMonitor) error {
		activated.Store(true)
		return nil
	}, garageMonitoringOptions{
		preflightTimeout:   10 * time.Second,
		verifyInitialDelay: 5 * time.Millisecond,
		verifyMaxDelay:     20 * time.Millisecond,
		heartbeatInterval:  time.Minute,
		heartbeatTimeout:   10 * time.Second,
	}, logger)

	group.Go(func() error {
		return bootstrap.WatchCredential(groupCtx, kube, cfg, observe, logger)
	})

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("scope verification did not start")
	}
	if !ready.Load() {
		t.Fatal("controller did not mark ready while scope verification was in flight")
	}
	if activated.Load() {
		t.Fatal("controller activated before token verification succeeded")
	}

	if err := kube.CoreV1().Secrets(cfg.AdminSecretNamespace).Delete(ctx, cfg.AdminSecretName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := group.Wait(); !errors.Is(err, bootstrap.ErrCredentialChanged) {
		t.Fatalf("group.Wait() = %v, want %v", err, bootstrap.ErrCredentialChanged)
	}
	if activated.Load() {
		t.Fatal("controller activated after credential deletion")
	}
	if out.Len() != 0 {
		t.Fatalf("unexpected warning after shutdown cancellation: %s", out.String())
	}
}

func TestActivationGateBlocksUntilVerifiedAndRecoversViaBackoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	var ready atomic.Bool
	activated := make(chan struct{}, 1)
	inspector := &stubAdminTokenInspector{
		onCall: func(call int32) (garage.AdminTokenInfo, error) {
			switch call {
			case 1:
				return garage.AdminTokenInfo{}, garage.ErrAdminTokenRejected
			case 2:
				return garage.AdminTokenInfo{Name: "tok", Expired: true, Scope: []string{"*"}}, nil
			case 3:
				return garage.AdminTokenInfo{Name: "tok", Scope: []string{"GetBucketInfo"}}, nil
			default:
				return garage.AdminTokenInfo{Name: "tok", Scope: bootstrap.RequiredAdminTokenScopes()}, nil
			}
		},
	}

	group, groupCtx := errgroup.WithContext(ctx)
	observe := observeCredential(groupCtx, group, &ready, func(string) (garageMonitor, error) {
		return inspector, nil
	}, func(garageMonitor) error {
		activated <- struct{}{}
		return nil
	}, garageMonitoringOptions{
		preflightTimeout:   time.Second,
		verifyInitialDelay: 5 * time.Millisecond,
		verifyMaxDelay:     10 * time.Millisecond,
		heartbeatInterval:  time.Minute,
		heartbeatTimeout:   time.Second,
	}, slog.New(slog.DiscardHandler))

	if err := observe(bootstrap.AdminCredential{Token: "valid-after-retries"}); err != nil {
		t.Fatal(err)
	}
	if !ready.Load() {
		t.Fatal("ready was not set immediately upon credential observation")
	}
	select {
	case <-activated:
	case <-ctx.Done():
		t.Fatal("activation did not recover after Garage-side repair")
	}
	if inspector.calls.Load() < 4 {
		t.Fatalf("calls = %d, want at least 4 (rejected, expired, under-scoped, verified)", inspector.calls.Load())
	}
	cancel()
	if err := group.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("group.Wait() = %v", err)
	}
}

func TestActivationGateBackoffInterruptedImmediatelyOnExternalSecretRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	cfg := config.Config{
		AdminSecretName:      "external-admin",
		AdminSecretKey:       "TOKEN",
		AdminSecretNamespace: "operator",
	}
	kube := fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.AdminSecretName,
			Namespace: cfg.AdminSecretNamespace,
		},
		Data: map[string][]byte{cfg.AdminSecretKey: []byte("bad-token")},
	})
	firstAttempt := make(chan struct{})
	var ready atomic.Bool
	var activated atomic.Bool
	inspector := &stubAdminTokenInspector{
		err:     garage.ErrAdminTokenRejected,
		started: firstAttempt,
	}

	group, groupCtx := errgroup.WithContext(ctx)
	observe := observeCredential(groupCtx, group, &ready, func(string) (garageMonitor, error) {
		return inspector, nil
	}, func(garageMonitor) error {
		activated.Store(true)
		return nil
	}, garageMonitoringOptions{
		preflightTimeout:   time.Second,
		verifyInitialDelay: 30 * time.Second,
		verifyMaxDelay:     30 * time.Second,
		heartbeatInterval:  time.Minute,
		heartbeatTimeout:   time.Second,
	}, slog.New(slog.DiscardHandler))

	group.Go(func() error {
		return bootstrap.WatchCredential(groupCtx, kube, cfg, observe, slog.New(slog.DiscardHandler))
	})

	select {
	case <-firstAttempt:
	case <-ctx.Done():
		t.Fatal("initial verification attempt did not start")
	}
	if !ready.Load() {
		t.Fatal("expected ready=true while waiting in backoff")
	}
	if activated.Load() || inspector.heartbeats.Load() != 0 {
		t.Fatal("activated reconcilers or heartbeat with rejected credential")
	}

	// Rotating the Secret while sitting in a 30s backoff must exit immediately.
	secret, err := kube.CoreV1().Secrets(cfg.AdminSecretNamespace).Get(ctx, cfg.AdminSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	secret.Data[cfg.AdminSecretKey] = []byte("good-token")
	secret.ResourceVersion = "2"
	if _, err := kube.CoreV1().Secrets(cfg.AdminSecretNamespace).Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := group.Wait(); !errors.Is(err, bootstrap.ErrCredentialChanged) {
		t.Fatalf("group.Wait() = %v, want %v", err, bootstrap.ErrCredentialChanged)
	}
	if activated.Load() || inspector.heartbeats.Load() != 0 {
		t.Fatal("activated reconcilers or heartbeat for rejected credential")
	}
}
