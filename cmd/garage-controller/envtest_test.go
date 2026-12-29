//go:build envtest

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/bootstrap"
	"github.com/artisanslopware/garage-controller/internal/config"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func pickFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitEventually(t *testing.T, timeout time.Duration, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		err := fn()
		if err == nil {
			return
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %v", timeout, lastErr)
}

type envtestAdminAPIServer struct {
	mu          sync.Mutex
	tokens      map[string]garage.AdminTokenInfo
	buckets     map[string]garage.Bucket
	nextBucket  int
	bucketCalls atomic.Int32
	tokenChecks atomic.Int32
	server      *httptest.Server
}

func newEnvtestAdminAPIServer(t *testing.T) *envtestAdminAPIServer {
	t.Helper()
	s := &envtestAdminAPIServer{
		tokens:  make(map[string]garage.AdminTokenInfo),
		buckets: make(map[string]garage.Bucket),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.handle))
	t.Cleanup(s.server.Close)
	return s
}

func (s *envtestAdminAPIServer) setToken(bearer string, info garage.AdminTokenInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens[bearer] = info
}

func writeBucketJSON(w http.ResponseWriter, b garage.Bucket) {
	aliases := b.GlobalAliases
	if aliases == nil {
		aliases = []string{}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":            b.ID,
		"globalAliases": aliases,
		"keys":          []any{},
		"quotas":        map[string]any{},
		"websiteAccess": false,
	})
}

func (s *envtestAdminAPIServer) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	bearer := ""
	if auth := r.Header.Get("Authorization"); len(auth) > len("Bearer ") {
		bearer = auth[len("Bearer "):]
	}

	s.mu.Lock()
	info, ok := s.tokens[bearer]
	s.mu.Unlock()

	if r.URL.Path == "/v2/GetCurrentAdminTokenInfo" {
		s.tokenChecks.Add(1)
		if !ok {
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"AccessDenied","message":"invalid token"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(info)
		return
	}

	if !ok {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"code":"AccessDenied","message":"invalid token"}`)
		return
	}

	switch r.URL.Path {
	case "/v2/GetClusterStatus":
		_, _ = fmt.Fprint(w, `{"layoutVersion":1,"nodes":[]}`)
	case "/v2/GetBucketInfo":
		s.bucketCalls.Add(1)
		s.mu.Lock()
		defer s.mu.Unlock()
		if id := r.URL.Query().Get("id"); id != "" {
			if b, found := s.buckets[id]; found {
				writeBucketJSON(w, b)
				return
			}
		}
		if alias := r.URL.Query().Get("globalAlias"); alias != "" {
			for _, b := range s.buckets {
				for _, a := range b.GlobalAliases {
					if a == alias {
						writeBucketJSON(w, b)
						return
					}
				}
			}
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `{"code":"NoSuchBucket","message":"not found"}`)
	case "/v2/CreateBucket":
		s.bucketCalls.Add(1)
		var req struct {
			GlobalAlias string `json:"globalAlias"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.mu.Lock()
		s.nextBucket++
		id := fmt.Sprintf("bucket-%d", s.nextBucket)
		b := garage.Bucket{ID: id, GlobalAliases: []string{req.GlobalAlias}}
		s.buckets[id] = b
		s.mu.Unlock()
		writeBucketJSON(w, b)
	case "/v2/AddBucketAlias":
		s.bucketCalls.Add(1)
		var req struct {
			BucketID    string `json:"bucketId"`
			GlobalAlias string `json:"globalAlias"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.mu.Lock()
		b := s.buckets[req.BucketID]
		b.GlobalAliases = append(b.GlobalAliases, req.GlobalAlias)
		s.buckets[req.BucketID] = b
		s.mu.Unlock()
		writeBucketJSON(w, b)
	case "/v2/RemoveBucketAlias":
		s.bucketCalls.Add(1)
		var req struct {
			BucketID    string `json:"bucketId"`
			GlobalAlias string `json:"globalAlias"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.mu.Lock()
		b := s.buckets[req.BucketID]
		filtered := b.GlobalAliases[:0]
		for _, a := range b.GlobalAliases {
			if a != req.GlobalAlias {
				filtered = append(filtered, a)
			}
		}
		b.GlobalAliases = filtered
		s.buckets[req.BucketID] = b
		s.mu.Unlock()
		writeBucketJSON(w, b)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestEnvtestExternalCredentialGateBackoffAndRotationRecovery(t *testing.T) {
	testEnv := &envtest.Environment{
		CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "files", "crds")},
	}
	restCfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = testEnv.Stop() })

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "operator"}}
	if err := kubeClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}

	// Pre-create a GarageBucket before the controller starts so any premature activation would mutate Garage.
	bucket := &v1alpha1.GarageBucket{
		ObjectMeta: metav1.ObjectMeta{Name: "gated-bucket", Namespace: "operator"},
		Spec:       v1alpha1.GarageBucketSpec{GlobalAlias: "gated-bucket"},
	}
	if err := kubeClient.Create(ctx, bucket); err != nil {
		t.Fatal(err)
	}

	apiServer := newEnvtestAdminAPIServer(t)
	apiServer.setToken("under-scoped-token", garage.AdminTokenInfo{
		ID:    ptr.To("tok-1"),
		Name:  "external",
		Scope: []string{"GetBucketInfo"},
	})
	apiServer.setToken("rotated-valid-token", garage.AdminTokenInfo{
		ID:    ptr.To("tok-2"),
		Name:  "external-v2",
		Scope: bootstrap.RequiredAdminTokenScopes(),
	})

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "external-admin", Namespace: "operator"},
		Data:       map[string][]byte{"GARAGE_ADMIN_TOKEN": []byte("under-scoped-token")},
	}
	if err := kubeClient.Create(ctx, secret); err != nil {
		t.Fatal(err)
	}

	startInstance := func(parentCtx context.Context, verifyInitial, verifyMax time.Duration) (string, <-chan error) {
		addr := pickFreeAddr(t)
		cfg := config.Config{
			ListenAddress:        addr,
			MetricsAddress:       "0",
			ReconcileInterval:    time.Hour,
			GarageAdminEndpoint:  apiServer.server.URL,
			AdminSecretName:      "external-admin",
			AdminSecretKey:       "GARAGE_ADMIN_TOKEN",
			AdminSecretNamespace: "operator",
		}
		bind, bindErr := garage.NewHTTPClientFactory(cfg.GarageAdminEndpoint, apiServer.server.Client())
		if bindErr != nil {
			t.Fatal(bindErr)
		}
		done := make(chan error, 1)
		go func() {
			done <- runControllerWithOptions(parentCtx, cfg, restCfg, bind, nil, garageMonitoringOptions{
				preflightTimeout:   time.Second,
				verifyInitialDelay: verifyInitial,
				verifyMaxDelay:     verifyMax,
				heartbeatInterval:  time.Minute,
				heartbeatTimeout:   time.Second,
			}, slog.New(slog.DiscardHandler))
		}()
		return addr, done
	}

	// Phase 1: Under-scoped external credential keeps /readyz=200 while preventing Garage mutations,
	// and rotating the Secret interrupts a long backoff immediately with a clean exit.
	run1Ctx, run1Cancel := context.WithCancel(ctx)
	defer run1Cancel()
	addr1, done1 := startInstance(run1Ctx, 30*time.Second, 30*time.Second)

	waitEventually(t, 15*time.Second, func() error {
		resp, reqErr := http.Get("http://" + addr1 + "/readyz")
		if reqErr != nil {
			return reqErr
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("/readyz status = %d", resp.StatusCode)
		}
		if apiServer.tokenChecks.Load() < 1 {
			return fmt.Errorf("waiting for token verification check")
		}
		return nil
	})
	if apiServer.bucketCalls.Load() != 0 {
		t.Fatalf("bucketCalls = %d while token under-scoped, want 0", apiServer.bucketCalls.Load())
	}

	// Rotate external Secret to a valid token; run1 must interrupt its 30s backoff and exit cleanly.
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
		t.Fatal(err)
	}
	secret.Data["GARAGE_ADMIN_TOKEN"] = []byte("rotated-valid-token")
	if err := kubeClient.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	select {
	case runErr := <-done1:
		if runErr != nil {
			t.Fatalf("run1 exited with error %v, want clean nil exit on Secret rotation", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run1 did not exit immediately on external Secret rotation")
	}
	if apiServer.bucketCalls.Load() != 0 {
		t.Fatalf("bucketCalls = %d after rotation exit, want 0", apiServer.bucketCalls.Load())
	}

	// Phase 2: Fresh process with an initially expired token stays /readyz=200 with zero Garage mutations,
	// then recovers automatically via backoff retry once Garage repairs the token (no Secret change).
	apiServer.setToken("rotated-valid-token", garage.AdminTokenInfo{
		ID:      ptr.To("tok-2"),
		Name:    "external-v2",
		Expired: true,
		Scope:   bootstrap.RequiredAdminTokenScopes(),
	})
	run2Ctx, run2Cancel := context.WithCancel(ctx)
	defer run2Cancel()
	checksBefore := apiServer.tokenChecks.Load()
	addr2, done2 := startInstance(run2Ctx, 50*time.Millisecond, 100*time.Millisecond)

	waitEventually(t, 15*time.Second, func() error {
		resp, reqErr := http.Get("http://" + addr2 + "/readyz")
		if reqErr != nil {
			return reqErr
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("/readyz status = %d", resp.StatusCode)
		}
		if apiServer.tokenChecks.Load() < checksBefore+2 {
			return fmt.Errorf("waiting for backoff verification retries")
		}
		return nil
	})
	if apiServer.bucketCalls.Load() != 0 {
		t.Fatalf("bucketCalls = %d while token expired, want 0", apiServer.bucketCalls.Load())
	}

	// Repair the token on Garage's side without modifying the Kubernetes Secret.
	apiServer.setToken("rotated-valid-token", garage.AdminTokenInfo{
		ID:    ptr.To("tok-2"),
		Name:  "external-v2",
		Scope: bootstrap.RequiredAdminTokenScopes(),
	})

	waitEventually(t, 15*time.Second, func() error {
		var cur v1alpha1.GarageBucket
		if getErr := kubeClient.Get(ctx, client.ObjectKeyFromObject(bucket), &cur); getErr != nil {
			return getErr
		}
		if !meta.IsStatusConditionTrue(cur.Status.Conditions, "Ready") {
			return fmt.Errorf("waiting for bucket Ready after Garage-side token repair: %+v", cur.Status)
		}
		return nil
	})

	run2Cancel()
	select {
	case runErr := <-done2:
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatalf("run2 exited with unexpected error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run2 did not stop after cancellation")
	}
}
