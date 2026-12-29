package bootstrap

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
	v1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
)

var cleanupOptions = bootstrapOptions{OperatorNamespace: "ns", ReleaseNamespace: "ns", ReleaseName: "release", SecretName: "token", SecretKey: "key"}

type cleanupFixture struct {
	core.SecretInterface
	secret *v1.Secret
	remove func(metav1.DeleteOptions) error
	patch  func(types.PatchType, []byte) (*v1.Secret, error)
	read   func()
}

func (f *cleanupFixture) Get(_ context.Context, name string, _ metav1.GetOptions) (*v1.Secret, error) {
	if f.read != nil {
		f.read()
	}
	if f.secret == nil {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, name)
	}
	return f.secret.DeepCopy(), nil
}

func (f *cleanupFixture) Patch(_ context.Context, _ string, pt types.PatchType, data []byte, _ metav1.PatchOptions, _ ...string) (*v1.Secret, error) {
	if f.patch != nil {
		return f.patch(pt, data)
	}
	return nil, errors.New("unexpected patch")
}

func (f *cleanupFixture) Delete(_ context.Context, _ string, options metav1.DeleteOptions) error {
	return f.remove(options)
}

func ownedSecret() *v1.Secret {
	return &v1.Secret{ObjectMeta: metav1.ObjectMeta{
		UID: "original", ResourceVersion: "1",
		Annotations: map[string]string{
			"garage.artisanslopware.github.io/bootstrap-release-name":      "release",
			"garage.artisanslopware.github.io/bootstrap-release-namespace": "ns",
		},
	}}
}

func TestCleanupOwnership(t *testing.T) {
	for key := range ownedSecret().Annotations {
		for _, value := range []string{"", "foreign"} {
			t.Run(key+"/"+value, func(t *testing.T) {
				f := &cleanupFixture{secret: ownedSecret()}
				if value == "" {
					delete(f.secret.Annotations, key)
				} else {
					f.secret.Annotations[key] = value
				}
				if err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, nil); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestCleanupConflictingTransfer(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret()}
	deletes := 0
	f.remove = func(options metav1.DeleteOptions) error {
		deletes++
		p := options.Preconditions
		if deletes != 1 || p == nil || p.UID == nil || *p.UID != "original" || p.ResourceVersion == nil || *p.ResourceVersion != "1" {
			t.Fatalf("unexpected delete: %+v", options)
		}
		f.secret.Annotations["garage.artisanslopware.github.io/bootstrap-release-name"] = "foreign"
		return apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, "token", errors.New("conflict"))
	}
	if err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, nil); err != nil || deletes != 1 {
		t.Fatalf("delete count %d, error %v", deletes, err)
	}
}

func TestCleanupWaitsForFinalizer(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{"example.org/hold"}
		reads := 0
		f.remove = func(metav1.DeleteOptions) error {
			if f.secret.DeletionTimestamp != nil {
				t.Fatal("duplicate delete")
			}
			now := metav1.Now()
			f.secret.DeletionTimestamp = &now
			f.read = func() {
				reads++
				if reads == 2 {
					f.secret = nil
					if replacement {
						f.secret = ownedSecret()
						f.secret.UID = "replacement"
					}
				}
			}
			return nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := cleanupSecret(ctx, f, cleanupOptions, time.Millisecond, nil)
		cancel()
		if err != nil || reads != 2 {
			t.Fatalf("read count %d, error %v", reads, err)
		}
	}
}

func TestCleanupDeletionTimeout(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret(), remove: func(metav1.DeleteOptions) error { return nil }}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := cleanupSecret(ctx, f, cleanupOptions, time.Millisecond, nil)
	if err == nil || !strings.Contains(err.Error(), "wait for deletion of Secret ns/token: context deadline exceeded") {
		t.Fatal(err)
	}
}

func TestCleanupRetriesLostRevocationResponse(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret()}
	f.secret.Data = map[string][]byte{"key": []byte("id.secret")}
	f.secret.Annotations[bootstrapTokenIDAnnotation] = "id"
	calls := 0
	revoke := func(_ context.Context, state bootstrapSecretState) error {
		if state.UID != "original" || state.TokenID != "id" || state.PendingAttempt != "" {
			t.Fatal("unexpected token identity")
		}
		calls++
		if calls == 1 {
			return errors.New("lost response for id.secret")
		}
		return nil
	}
	f.remove = func(metav1.DeleteOptions) error {
		if calls != 2 {
			t.Fatal("premature deletion")
		}
		f.secret = nil
		return nil
	}
	err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, revoke)
	if err == nil || strings.Contains(err.Error(), "id.secret") || f.secret == nil {
		t.Fatalf("cleanup error: %v", err)
	}
	if err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, revoke); err != nil || f.secret != nil {
		t.Fatalf("retry error: %v", err)
	}
}

func TestCleanupRefusesUnverifiedToken(t *testing.T) {
	for _, tt := range []struct{ name, id, token, uid string }{
		{"missing binding", "", "id.secret", "original"},
		{"changed binding", "different", "id.secret", "original"},
		{"missing token", "id", "", "original"},
		{"malformed token", "id", "malformed", "original"},
		{"missing UID", "id", "id.secret", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := &cleanupFixture{secret: ownedSecret()}
			f.secret.UID = types.UID(tt.uid)
			f.secret.Data = map[string][]byte{"key": []byte(tt.token)}
			f.secret.Annotations[bootstrapTokenIDAnnotation] = tt.id
			if err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, nil); err == nil {
				t.Fatal("expected identity error")
			}
		})
	}
}

func TestCleanupOptionsExcludeBootstrapSettings(t *testing.T) {
	t.Setenv("GARAGE_BOOTSTRAP_RECOVERY_ONLY", "true")
	t.Setenv("GARAGE_BOOTSTRAP_LAYOUT_ZONE", "ignored")
	t.Setenv("GARAGE_BOOTSTRAP_ADMIN_ENDPOINT", "http://garage-admin.garage.svc:3903")
	t.Setenv("GARAGE_BOOTSTRAP_SECRET_KEY", "")
	args := []string{"-operator-namespace=ns", "-secret-name=token", "-release-name=release", "-release-namespace=ns", "-garage-namespace=garage", "-garage-selector=app=garage"}
	if _, err := parseHookOptions("cleanup", args); err == nil || err.Error() != "cleanup Secret key is required" {
		t.Fatalf("validation: %v", err)
	}
	args = append(args, "-secret-key=key")
	options, err := parseHookOptions("cleanup", args)
	if err != nil || options.RecoveryOnly || options.LayoutZone != "" || options.AdminEndpoint != "" {
		t.Fatalf("options: %+v, %v", options, err)
	}
	for _, flag := range []string{"-recovery-only", "-layout-zone=zone", "-layout-capacity=1Gi", "-admin-endpoint=http://garage-admin.garage.svc:3903"} {
		if _, err := parseHookOptions("cleanup", append(args, flag)); err == nil {
			t.Fatalf("accepted %s", flag)
		}
	}
}

func TestCleanupReportsOnlySafeReasons(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want string
	}{
		{errPendingTokenUnconfirmed, "pending bootstrap token creation is still unresolved"},
		{garage.ErrAdminTokenOwnershipMismatch, "admin token ownership mismatch"},
		{errGaragePodUnavailable, "no running Garage Pod container became available"},
		{errAmbiguousGaragePod, "multiple running Garage Pods matched selector"},
		{&garage.APIError{StatusCode: 503, Code: "private"}, "Garage HTTP 503"},
		{apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "private", errors.New("private")), "HTTP 403"},
		{errors.New("private"), "request failed"},
	} {
		t.Run(tt.want, func(t *testing.T) {
			f := &cleanupFixture{secret: ownedSecret()}
			f.secret.Data = map[string][]byte{"key": []byte("id.secret")}
			f.secret.Annotations[bootstrapTokenIDAnnotation] = "id"
			err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(context.Context, bootstrapSecretState) error {
				return tt.err
			})
			if err == nil || err.Error() != "revoke bootstrap token for Secret ns/token: "+tt.want {
				t.Fatalf("cleanup: %v", err)
			}
		})
	}
}

func TestCleanupRevokesPendingOrphanTokenBeforeDeletingSecret(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret()}
	f.secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	orphanID := "orphan-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			orphanID: {ID: &orphanID, Name: "garage-controller-original-1-0123456789abcdef", Scope: append([]string{}, requiredAdminTokenScopes...)},
		},
	}
	f.remove = func(metav1.DeleteOptions) error {
		if len(operator.tokens) != 0 {
			t.Fatal("deleted Secret before revoking pending orphan token")
		}
		f.secret = nil
		return nil
	}
	err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err != nil {
		t.Fatalf("cleanupSecret() error = %v", err)
	}
	if f.secret != nil || len(operator.tokens) != 0 {
		t.Fatalf("secret=%v tokens=%#v, want both absent", f.secret, operator.tokens)
	}
}

func TestCleanupRefusesAmbiguousPendingToken(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret()}
	f.secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	ambiguousID := "ambiguous-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			ambiguousID: {ID: &ambiguousID, Name: "garage-controller-original-1-0123456789abcdef", Scope: []string{"*"}},
		},
	}
	f.remove = func(metav1.DeleteOptions) error {
		t.Fatal("must not delete Secret when pending token ownership is ambiguous")
		return nil
	}
	err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err == nil || !strings.Contains(err.Error(), garage.ErrAdminTokenOwnershipMismatch.Error()) {
		t.Fatalf("cleanupSecret() error = %v", err)
	}
	if len(operator.tokens) != 1 || f.secret == nil {
		t.Fatalf("unexpected mutation: tokens=%#v secret=%#v", operator.tokens, f.secret)
	}
}

func TestCleanupRefusesConflictingAttemptNonce(t *testing.T) {
	f := &cleanupFixture{secret: ownedSecret()}
	f.secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	conflictingID := "conflicting-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			conflictingID: {
				ID:    &conflictingID,
				Name:  "garage-controller-original-1-1111111111111111",
				Scope: append([]string{}, requiredAdminTokenScopes...),
			},
		},
	}
	f.remove = func(metav1.DeleteOptions) error {
		t.Fatal("must not delete Secret when attempt nonce conflicts")
		return nil
	}
	err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err == nil || !strings.Contains(err.Error(), garage.ErrAdminTokenOwnershipMismatch.Error()) {
		t.Fatalf("cleanupSecret() error = %v", err)
	}
	if len(operator.revokedIDs) != 0 || len(operator.tokens) != 1 || f.secret == nil {
		t.Fatalf("revoked a token with conflicting attempt nonce: revoked=%v tokens=%#v secret=%#v", operator.revokedIDs, operator.tokens, f.secret)
	}
}

func TestCleanupDuringInflightCreate(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("preserves Secret until late creation commits and revokes on retry", func(t *testing.T) {
		origNow := bootstrapNow
		bootstrapNow = func() time.Time { return baseTime }
		t.Cleanup(func() { bootstrapNow = origNow })

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
		secrets := kube.CoreV1().Secrets("operator")
		opts := bootstrapTestOptions()
		operator := &fakeAdminTokenOperator{}

		var delayedName string
		var delayedScope []string
		delayedOp := &delayedCreateOperator{
			fakeAdminTokenOperator: operator,
			onCreate: func(name string, scope []string) (garage.CreatedAdminToken, error) {
				delayedName = name
				delayedScope = append([]string{}, scope...)
				return garage.CreatedAdminToken{}, errors.New("lost response before commit")
			},
		}

		// 1. Bootstrap reserves attempt 1 and dispatches a creation whose response is lost before Garage commits.
		if err := ensureAdminToken(t.Context(), secrets, opts, delayedOp); err == nil {
			t.Fatal("expected delayed creation error")
		}

		// 2. User initiates uninstall while creation is still in flight: cleanup sees 0 tokens and must preserve the Secret.
		err := cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(5*time.Second))
		})
		if err == nil || !strings.Contains(err.Error(), errPendingTokenUnconfirmed.Error()) {
			t.Fatalf("first cleanupSecret() error = %v, want %v", err, errPendingTokenUnconfirmed)
		}
		if _, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{}); getErr != nil {
			t.Fatalf("Secret deleted prematurely while creation was unconfirmed: %v", getErr)
		}

		// 3. Delayed creation commits in Garage after the first cleanup list.
		if _, err := operator.CreateAdminToken(t.Context(), delayedName, delayedScope); err != nil {
			t.Fatal(err)
		}
		if len(operator.tokens) != 1 {
			t.Fatalf("live tokens = %d, want 1", len(operator.tokens))
		}

		// 4. Retry cleanup finds the late-committed token, revokes it, and deletes the Secret.
		err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(10*time.Second))
		})
		if err != nil {
			t.Fatalf("retry cleanupSecret() error = %v", err)
		}
		if len(operator.tokens) != 0 {
			t.Fatalf("successful uninstall and retry left %d live token(s): %#v", len(operator.tokens), operator.tokens)
		}
		if _, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("Secret still exists after cleanup convergence: %v", getErr)
		}
	})

	t.Run("preserves Secret across takeover publication until late creation commits", func(t *testing.T) {
		origNow := bootstrapNow
		bootstrapNow = func() time.Time { return baseTime }
		t.Cleanup(func() { bootstrapNow = origNow })

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
		secrets := kube.CoreV1().Secrets("operator")
		opts := bootstrapTestOptions()
		unrelatedID := "unrelated-admin"
		operator := &fakeAdminTokenOperator{
			tokens: map[string]garage.AdminTokenInfo{
				unrelatedID: {ID: &unrelatedID, Name: "manual-admin", Scope: []string{"*"}},
			},
		}

		var delayedName string
		var delayedScope []string
		delayedOp := &delayedCreateOperator{
			fakeAdminTokenOperator: operator,
			onCreate: func(name string, scope []string) (garage.CreatedAdminToken, error) {
				delayedName = name
				delayedScope = append([]string{}, scope...)
				return garage.CreatedAdminToken{}, errors.New("lost response before commit")
			},
		}

		// 1. Attempt A reserves generation 1 and loses its creation response before commit.
		if err := ensureAdminToken(t.Context(), secrets, opts, delayedOp); err == nil {
			t.Fatal("expected delayed creation error for attempt A")
		}

		// 2. Attempt B takes over (generation 2) and publishes its token while A is still unresolved.
		if err := ensureAdminToken(t.Context(), secrets, opts, operator); err != nil {
			t.Fatalf("attempt B ensureAdminToken() error = %v", err)
		}
		publishedSecret, err := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if publishedSecret.Annotations[bootstrapTokenAttemptsAnnotation] == "" || publishedSecret.Annotations[bootstrapTokenPendingSinceAnnotation] == "" {
			t.Fatalf("published Secret dropped unresolved attempt recovery metadata: %#v", publishedSecret.Annotations)
		}

		// 3. Cleanup runs while A is still in flight: revokes B immediately, preserves Secret, and reports unresolved.
		err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(5*time.Second))
		})
		if err == nil || !strings.Contains(err.Error(), errPendingTokenUnconfirmed.Error()) {
			t.Fatalf("first cleanupSecret() error = %v, want %v", err, errPendingTokenUnconfirmed)
		}
		if len(operator.tokens) != 1 {
			t.Fatalf("expected published token B revoked while keeping unrelated token: %#v", operator.tokens)
		}
		if _, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{}); getErr != nil {
			t.Fatalf("Secret deleted prematurely before delayed attempt A settled: %v", getErr)
		}

		// 4. Attempt A's delayed creation commits in Garage after cleanup's first list.
		if _, err := operator.CreateAdminToken(t.Context(), delayedName, delayedScope); err != nil {
			t.Fatal(err)
		}
		if len(operator.tokens) != 2 {
			t.Fatalf("live tokens after late commit = %d, want 2 (delayed A + unrelated)", len(operator.tokens))
		}

		// 5. Retry cleanup discovers and revokes A's late token, deletes the Secret, and preserves unrelated tokens.
		err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(10*time.Second))
		})
		if err != nil {
			t.Fatalf("retry cleanupSecret() error = %v", err)
		}
		if len(operator.tokens) != 1 {
			t.Fatalf("active tokens after uninstall retry = %d (%#v), want only unrelated", len(operator.tokens), operator.tokens)
		}
		if _, ok := operator.tokens[unrelatedID]; !ok {
			t.Fatalf("unrelated token removed: %#v", operator.tokens)
		}
		if _, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("Secret still exists after cleanup convergence: %v", getErr)
		}
	})

	t.Run("deletes published Secret with never-committed earlier attempt after grace period", func(t *testing.T) {
		origNow := bootstrapNow
		bootstrapNow = func() time.Time { return baseTime }
		t.Cleanup(func() { bootstrapNow = origNow })

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
		secrets := kube.CoreV1().Secrets("operator")
		opts := bootstrapTestOptions()
		operator := &fakeAdminTokenOperator{}
		delayedOp := &delayedCreateOperator{
			fakeAdminTokenOperator: operator,
			onCreate: func(string, []string) (garage.CreatedAdminToken, error) {
				return garage.CreatedAdminToken{}, errors.New("crashed before sending request")
			},
		}
		if err := ensureAdminToken(t.Context(), secrets, opts, delayedOp); err == nil {
			t.Fatal("expected attempt A failure")
		}
		if err := ensureAdminToken(t.Context(), secrets, opts, operator); err != nil {
			t.Fatalf("attempt B error = %v", err)
		}

		// Before grace period: revokes published token B and preserves Secret.
		err := cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(pendingTokenCleanupGracePeriod-time.Second))
		})
		if err == nil || !strings.Contains(err.Error(), errPendingTokenUnconfirmed.Error()) {
			t.Fatalf("early cleanup error = %v, want %v", err, errPendingTokenUnconfirmed)
		}
		if len(operator.tokens) != 0 {
			t.Fatalf("expected published token revoked: %#v", operator.tokens)
		}

		// After grace period: deletes Secret cleanly.
		err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(pendingTokenCleanupGracePeriod))
		})
		if err != nil {
			t.Fatalf("settled cleanup error = %v", err)
		}
		if _, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
			t.Fatalf("Secret still exists after grace period: %v", getErr)
		}
	})

	t.Run("deletes abandoned pending Secret after grace period", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = baseTime.Format(time.RFC3339)
		operator := &fakeAdminTokenOperator{}
		f.remove = func(metav1.DeleteOptions) error {
			f.secret = nil
			return nil
		}

		// Before grace period elapses, cleanup preserves the Secret.
		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(pendingTokenCleanupGracePeriod-time.Second))
		})
		if err == nil || !strings.Contains(err.Error(), errPendingTokenUnconfirmed.Error()) || f.secret == nil {
			t.Fatalf("early cleanup: err=%v secret=%#v", err, f.secret)
		}

		// Once the grace period has elapsed, cleanup removes the Secret cleanly.
		err = cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(pendingTokenCleanupGracePeriod))
		})
		if err != nil || f.secret != nil {
			t.Fatalf("settled cleanup: err=%v secret=%#v", err, f.secret)
		}
	})

	t.Run("multi-attempt pending reservation preserves Secret until grace period even after revoking latest orphan", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Annotations[bootstrapTokenPendingAnnotation] = "2-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-aaaaaaaaaaaaaaaa,2-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = baseTime.Format(time.RFC3339)
		gen2ID := "gen2-id"
		operator := &fakeAdminTokenOperator{
			tokens: map[string]garage.AdminTokenInfo{
				gen2ID: {ID: &gen2ID, Name: "garage-controller-original-2-0123456789abcdef", Scope: append([]string{}, requiredAdminTokenScopes...)},
			},
		}
		f.remove = func(metav1.DeleteOptions) error {
			f.secret = nil
			return nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(time.Minute))
		})
		if err == nil || !strings.Contains(err.Error(), errPendingTokenUnconfirmed.Error()) {
			t.Fatalf("early multi-attempt cleanup error = %v, want %v", err, errPendingTokenUnconfirmed)
		}
		if len(operator.tokens) != 0 || f.secret == nil {
			t.Fatalf("expected gen2 revoked and Secret preserved: tokens=%#v secret=%#v", operator.tokens, f.secret)
		}

		err = cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(pendingTokenCleanupGracePeriod))
		})
		if err != nil || f.secret != nil {
			t.Fatalf("settled multi-attempt cleanup: err=%v secret=%#v", err, f.secret)
		}
	})

	t.Run("cleans up fenced Secret with recorded attempts", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = baseTime.Format(time.RFC3339)
		orphanID := "orphan-1"
		operator := &fakeAdminTokenOperator{
			tokens: map[string]garage.AdminTokenInfo{
				orphanID: {ID: &orphanID, Name: "garage-controller-original-1-0123456789abcdef", Scope: append([]string{}, requiredAdminTokenScopes...)},
			},
		}
		f.remove = func(metav1.DeleteOptions) error {
			f.secret = nil
			return nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(5*time.Second))
		})
		if err != nil || f.secret != nil || len(operator.tokens) != 0 {
			t.Fatalf("fenced cleanup: err=%v secret=%#v tokens=%#v", err, f.secret, operator.tokens)
		}
	})
}

func TestCleanupRemovesBootstrapFinalizerAfterRevocation(t *testing.T) {
	t.Run("active Secret revokes tokens, marks deleting, then removes finalizer", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-id.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-id"

		var order []string
		f.remove = func(opts metav1.DeleteOptions) error {
			if opts.Preconditions == nil || opts.Preconditions.ResourceVersion == nil || *opts.Preconditions.ResourceVersion != "1" {
				t.Fatalf("delete used unexpected preconditions: %+v", opts.Preconditions)
			}
			order = append(order, "delete")
			now := metav1.Now()
			f.secret.DeletionTimestamp = &now
			f.secret.ResourceVersion = "2"
			return nil
		}
		f.patch = func(pt types.PatchType, data []byte) (*v1.Secret, error) {
			if pt != types.JSONPatchType || !strings.Contains(string(data), "/metadata/finalizers/0") {
				t.Fatalf("unexpected patch %s: %s", pt, string(data))
			}
			order = append(order, "patch-finalizer")
			out := f.secret.DeepCopy()
			out.Finalizers = nil
			f.secret = nil
			return out, nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(_ context.Context, state bootstrapSecretState) error {
			if state.TokenID != "tok-id" {
				t.Fatalf("state.TokenID = %q", state.TokenID)
			}
			if len(order) == 0 || order[len(order)-1] != "revoke" {
				order = append(order, "revoke")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("cleanupSecret() error = %v", err)
		}
		if !slices.Equal(order, []string{"revoke", "delete", "patch-finalizer"}) {
			t.Fatalf("operation order = %v, want [revoke delete patch-finalizer]", order)
		}
	})

	t.Run("replacement Secret appearing after delete with bootstrap finalizer is untouched", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-id.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-id"

		replacement := ownedSecret()
		replacement.UID = "replacement"
		replacement.ResourceVersion = "9"
		replacement.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		replacement.Data = map[string][]byte{"key": []byte("new-id.secret")}
		replacement.Annotations[bootstrapTokenIDAnnotation] = "new-id"

		revokedIDs := []string{}
		deletes := 0
		f.remove = func(metav1.DeleteOptions) error {
			deletes++
			// Simulate another process releasing the finalizer and a same-release replacement appearing before the next poll.
			f.secret = replacement.DeepCopy()
			return nil
		}
		f.patch = func(types.PatchType, []byte) (*v1.Secret, error) {
			t.Fatal("patched replacement Secret")
			return nil, nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(_ context.Context, state bootstrapSecretState) error {
			revokedIDs = append(revokedIDs, state.TokenID)
			return nil
		})
		if err != nil {
			t.Fatalf("cleanupSecret() error = %v", err)
		}
		if deletes != 1 || !slices.Equal(revokedIDs, []string{"tok-id"}) || f.secret == nil || f.secret.UID != "replacement" {
			t.Fatalf("deletes=%d revokedIDs=%v secret=%#v", deletes, revokedIDs, f.secret)
		}
	})

	t.Run("pending orphan token on finalizer-protected Secret succeeds without duplicate revocation", func(t *testing.T) {
		baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
		f.secret.Annotations[bootstrapTokenPendingSinceAnnotation] = baseTime.Format(time.RFC3339)

		orphanID := "orphan-1"
		operator := &fakeAdminTokenOperator{
			tokens: map[string]garage.AdminTokenInfo{
				orphanID: {ID: &orphanID, Name: "garage-controller-original-1-0123456789abcdef", Scope: slices.Clone(requiredAdminTokenScopes)},
			},
		}
		f.remove = func(metav1.DeleteOptions) error {
			now := metav1.Now()
			f.secret.DeletionTimestamp = &now
			f.secret.ResourceVersion = "2"
			return nil
		}
		f.patch = func(types.PatchType, []byte) (*v1.Secret, error) {
			out := f.secret.DeepCopy()
			out.Finalizers = nil
			f.secret = nil
			return out, nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
			return revokeBootstrapTokensForCleanup(ctx, operator, state, baseTime.Add(5*time.Second))
		})
		if err != nil {
			t.Fatalf("cleanupSecret() error = %v", err)
		}
		if len(operator.tokens) != 0 || f.secret != nil {
			t.Fatalf("tokens=%#v secret=%#v, want empty", operator.tokens, f.secret)
		}
	})

	t.Run("denied delete preserves bootstrap finalizer", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-id.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-id"

		f.remove = func(metav1.DeleteOptions) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "token", errors.New("denied"))
		}
		f.patch = func(types.PatchType, []byte) (*v1.Secret, error) {
			t.Fatal("patched finalizer despite denied delete")
			return nil, nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(context.Context, bootstrapSecretState) error {
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "delete Secret ns/token: HTTP 403") {
			t.Fatalf("err = %v, want HTTP 403 delete error", err)
		}
		if !slices.Contains(f.secret.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("finalizers = %v, want finalizer preserved", f.secret.Finalizers)
		}
	})

	t.Run("already terminating Secret revokes tokens and releases finalizer without duplicate delete", func(t *testing.T) {
		now := metav1.Now()
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.DeletionTimestamp = &now
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-id.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-id"

		revoked := false
		patched := false
		f.patch = func(_ types.PatchType, _ []byte) (*v1.Secret, error) {
			if !revoked {
				t.Fatal("removed finalizer before revocation")
			}
			patched = true
			// Simulate Kubernetes deleting the terminating Secret once the last finalizer is removed.
			out := f.secret.DeepCopy()
			out.Finalizers = nil
			f.secret = nil
			return out, nil
		}
		f.remove = func(metav1.DeleteOptions) error {
			t.Fatal("unexpected Delete on already-terminating Secret")
			return nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(context.Context, bootstrapSecretState) error {
			revoked = true
			return nil
		})
		if err != nil || !revoked || !patched {
			t.Fatalf("err=%v revoked=%v patched=%v", err, revoked, patched)
		}
	})

	t.Run("replacement Secret appearing after delete conflict is untouched", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.UID = "original-uid"
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-a.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-a"

		var revokedTokens []string
		f.remove = func(metav1.DeleteOptions) error {
			replacement := ownedSecret()
			replacement.UID = "replacement-uid"
			replacement.ResourceVersion = "2"
			replacement.Data = map[string][]byte{"key": []byte("tok-b.secret")}
			replacement.Annotations[bootstrapTokenIDAnnotation] = "tok-b"
			f.secret = replacement
			return apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, "token", errors.New("uid mismatch"))
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(_ context.Context, state bootstrapSecretState) error {
			revokedTokens = append(revokedTokens, state.TokenID)
			return nil
		})
		if err != nil {
			t.Fatalf("cleanupSecret() error = %v", err)
		}
		if !slices.Equal(revokedTokens, []string{"tok-a"}) {
			t.Fatalf("revoked = %v, want [tok-a]", revokedTokens)
		}
		if f.secret == nil || f.secret.UID != "replacement-uid" {
			t.Fatalf("replacement secret = %#v, want untouched", f.secret)
		}
	})

	t.Run("changed token binding during finalization re-revokes before releasing finalizer", func(t *testing.T) {
		now := metav1.Now()
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.DeletionTimestamp = &now
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-1.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-1"

		var revokedTokens []string
		patchAttempts := 0
		f.patch = func(types.PatchType, []byte) (*v1.Secret, error) {
			patchAttempts++
			if patchAttempts == 1 {
				f.secret.ResourceVersion = "2"
				f.secret.Data = map[string][]byte{"key": []byte("tok-2.secret")}
				f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-2"
				return nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, "token", errors.New("stale"))
			}
			out := f.secret.DeepCopy()
			out.Finalizers = nil
			f.secret = nil
			return out, nil
		}

		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(_ context.Context, state bootstrapSecretState) error {
			revokedTokens = append(revokedTokens, state.TokenID)
			return nil
		})
		if err != nil {
			t.Fatalf("cleanupSecret() error = %v", err)
		}
		if !slices.Equal(revokedTokens, []string{"tok-1", "tok-2"}) {
			t.Fatalf("revoked = %v, want [tok-1 tok-2]", revokedTokens)
		}
	})

	t.Run("failed revocation retains bootstrap finalizer", func(t *testing.T) {
		f := &cleanupFixture{secret: ownedSecret()}
		f.secret.Finalizers = []string{BootstrapTokenCleanupFinalizer}
		f.secret.Data = map[string][]byte{"key": []byte("tok-id.secret")}
		f.secret.Annotations[bootstrapTokenIDAnnotation] = "tok-id"

		f.patch = func(types.PatchType, []byte) (*v1.Secret, error) {
			t.Fatal("patched finalizer despite failed revocation")
			return nil, nil
		}
		err := cleanupSecret(t.Context(), f, cleanupOptions, time.Millisecond, func(context.Context, bootstrapSecretState) error {
			return errors.New("garage down")
		})
		if err == nil || !slices.Contains(f.secret.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("err=%v finalizers=%v", err, f.secret.Finalizers)
		}
	})
}

func TestCleanupBootstrapRBAC(t *testing.T) {
	opts := bootstrapOptions{
		OperatorNamespace: "operator",
		ReleaseNamespace:  "operator",
		ReleaseName:       "release",
		GarageNamespace:   "garage",
		BootstrapPrefix:   "garage-operator",
	}
	ownedMeta := func(name, ns string) metav1.ObjectMeta {
		return metav1.ObjectMeta{
			Name:            name,
			Namespace:       ns,
			UID:             types.UID("uid-" + name),
			ResourceVersion: "1",
			Labels: map[string]string{
				"app.kubernetes.io/instance":   "release",
				"app.kubernetes.io/managed-by": "Helm",
			},
			Annotations: map[string]string{
				"helm.sh/hook":             "post-install,post-upgrade",
				ReleaseNameAnnotation:      "release",
				ReleaseNamespaceAnnotation: "operator",
			},
		}
	}
	bootstrapSubject := []rbacv1.Subject{{
		Kind:      "ServiceAccount",
		Name:      "garage-operator-bootstrap",
		Namespace: "operator",
	}}

	t.Run("deletes owned install-hook RBAC in binding-before-role-before-SA order", func(t *testing.T) {
		kube := fake.NewSimpleClientset(
			&rbacv1.RoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-garage", "garage"),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "garage-operator-bootstrap-garage"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.Role{ObjectMeta: ownedMeta("garage-operator-bootstrap-garage", "garage")},
			&rbacv1.ClusterRoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", ""),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "garage-operator-bootstrap-layout"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.ClusterRole{ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", "")},
			&rbacv1.RoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-secret", "operator"),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "garage-operator-bootstrap-secret"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.Role{ObjectMeta: ownedMeta("garage-operator-bootstrap-secret", "operator")},
			&v1.ServiceAccount{ObjectMeta: ownedMeta("garage-operator-bootstrap", "operator")},
		)

		if err := cleanupBootstrapRBAC(t.Context(), kube, opts, time.Millisecond); err != nil {
			t.Fatalf("cleanupBootstrapRBAC() error = %v", err)
		}

		var deleted []string
		for _, action := range kube.Actions() {
			del, ok := action.(clienttesting.DeleteAction)
			if !ok {
				continue
			}
			deleted = append(deleted, del.GetResource().Resource+":"+del.GetNamespace()+"/"+del.GetName())
		}
		want := []string{
			"rolebindings:garage/garage-operator-bootstrap-garage",
			"clusterrolebindings:/garage-operator-bootstrap-layout",
			"rolebindings:operator/garage-operator-bootstrap-secret",
			"roles:garage/garage-operator-bootstrap-garage",
			"clusterroles:/garage-operator-bootstrap-layout",
			"roles:operator/garage-operator-bootstrap-secret",
			"serviceaccounts:operator/garage-operator-bootstrap",
		}
		if !slices.Equal(deleted, want) {
			t.Fatalf("deleted = %v, want %v", deleted, want)
		}
	})

	t.Run("revokes all bindings before failing on a blocked Role deletion", func(t *testing.T) {
		kube := fake.NewSimpleClientset(
			&rbacv1.RoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-garage", "garage"),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "garage-operator-bootstrap-garage"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.Role{ObjectMeta: ownedMeta("garage-operator-bootstrap-garage", "garage")},
			&rbacv1.ClusterRoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", ""),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "garage-operator-bootstrap-layout"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.ClusterRole{ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", "")},
			&rbacv1.RoleBinding{
				ObjectMeta: ownedMeta("garage-operator-bootstrap-secret", "operator"),
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "garage-operator-bootstrap-secret"},
				Subjects:   bootstrapSubject,
			},
			&rbacv1.Role{ObjectMeta: ownedMeta("garage-operator-bootstrap-secret", "operator")},
			&v1.ServiceAccount{ObjectMeta: ownedMeta("garage-operator-bootstrap", "operator")},
		)
		kube.PrependReactor("delete", "roles", func(action clienttesting.Action) (bool, runtime.Object, error) {
			if action.GetNamespace() == "garage" {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: rbacv1.GroupName, Resource: "roles"}, "garage-operator-bootstrap-garage", errors.New("denied"))
			}
			return false, nil, nil
		})

		err := cleanupBootstrapRBAC(t.Context(), kube, opts, time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "delete Role garage/garage-operator-bootstrap-garage: HTTP 403") {
			t.Fatalf("cleanupBootstrapRBAC() error = %v, want Role delete HTTP 403", err)
		}
		var deleted []string
		for _, action := range kube.Actions() {
			del, ok := action.(clienttesting.DeleteAction)
			if !ok {
				continue
			}
			deleted = append(deleted, del.GetResource().Resource+":"+del.GetNamespace()+"/"+del.GetName())
		}
		want := []string{
			"rolebindings:garage/garage-operator-bootstrap-garage",
			"clusterrolebindings:/garage-operator-bootstrap-layout",
			"rolebindings:operator/garage-operator-bootstrap-secret",
			"roles:garage/garage-operator-bootstrap-garage",
		}
		if !slices.Equal(deleted, want) {
			t.Fatalf("deleted = %v, want %v", deleted, want)
		}
	})

	t.Run("leaves foreign, cross-namespace, wrong-roleRef, or non-hook RBAC resources untouched", func(t *testing.T) {
		sameNameOtherNSRole := &rbacv1.Role{ObjectMeta: ownedMeta("garage-operator-bootstrap-garage", "garage")}
		sameNameOtherNSRole.Annotations[ReleaseNamespaceAnnotation] = "other-operator"

		nonHookCR := &rbacv1.ClusterRole{ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", "")}
		delete(nonHookCR.Annotations, "helm.sh/hook")

		wrongRoleRefRB := &rbacv1.RoleBinding{
			ObjectMeta: ownedMeta("garage-operator-bootstrap-secret", "operator"),
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "other-role"},
			Subjects:   bootstrapSubject,
		}

		wrongSubjectCRB := &rbacv1.ClusterRoleBinding{
			ObjectMeta: ownedMeta("garage-operator-bootstrap-layout", ""),
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "garage-operator-bootstrap-layout"},
			Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "other-sa", Namespace: "operator"}},
		}

		kube := fake.NewSimpleClientset(sameNameOtherNSRole, nonHookCR, wrongRoleRefRB, wrongSubjectCRB)
		if err := cleanupBootstrapRBAC(t.Context(), kube, opts, time.Millisecond); err != nil {
			t.Fatalf("cleanupBootstrapRBAC() error = %v", err)
		}
		for _, action := range kube.Actions() {
			if action.GetVerb() == "delete" {
				t.Fatalf("unexpected delete action: %#v", action)
			}
		}
	})

	t.Run("waits for terminating RBAC deletion and never touches replacement UID", func(t *testing.T) {
		now := metav1.Now()
		reads := 0
		deletes := 0
		err := deleteOwnedResource(t.Context(), time.Millisecond, "ClusterRoleBinding", "garage-operator-bootstrap-layout",
			func(context.Context) (metav1.ObjectMeta, bool, error) {
				reads++
				switch reads {
				case 1:
					return metav1.ObjectMeta{Name: "garage-operator-bootstrap-layout", UID: "uid-old", ResourceVersion: "1"}, true, nil
				case 2:
					return metav1.ObjectMeta{Name: "garage-operator-bootstrap-layout", UID: "uid-old", ResourceVersion: "2", DeletionTimestamp: &now}, true, nil
				default:
					// Original disappeared and a replacement with a new UID appeared.
					return metav1.ObjectMeta{Name: "garage-operator-bootstrap-layout", UID: "uid-new", ResourceVersion: "3"}, true, nil
				}
			},
			func(_ context.Context, _ metav1.DeleteOptions) error {
				deletes++
				return nil
			},
		)
		if err != nil {
			t.Fatalf("deleteOwnedResource() error = %v", err)
		}
		if deletes != 1 || reads != 3 {
			t.Fatalf("deletes=%d reads=%d, want deletes=1 reads=3", deletes, reads)
		}
	})

	t.Run("succeeds when all install-hook RBAC resources are already absent", func(t *testing.T) {
		kube := fake.NewSimpleClientset()
		if err := cleanupBootstrapRBAC(t.Context(), kube, opts, time.Millisecond); err != nil {
			t.Fatalf("cleanupBootstrapRBAC() error = %v", err)
		}
	})
}
