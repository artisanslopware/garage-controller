package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	clienttesting "k8s.io/client-go/testing"
)

type fakeAdminTokenOperator struct {
	mu          sync.Mutex
	createName  string
	info        garage.AdminTokenInfo
	tokens      map[string]garage.AdminTokenInfo
	listErr     error
	getErr      error
	getCalls    int
	createErr   error
	createCalls int
	createScope []string
	revokeErr   error
	revokedIDs  []string
	onCreate    func(id string)
	onList      func()
}

func (f *fakeAdminTokenOperator) ListAdminTokens(context.Context) ([]garage.AdminTokenInfo, error) {
	f.mu.Lock()
	onList := f.onList
	f.mu.Unlock()
	if onList != nil {
		onList()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make([]garage.AdminTokenInfo, 0, len(f.tokens))
	for _, info := range f.tokens {
		out = append(out, info)
	}
	return out, nil
}

func (f *fakeAdminTokenOperator) GetAdminTokenInfo(_ context.Context, id string) (garage.AdminTokenInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if f.getErr != nil {
		return garage.AdminTokenInfo{}, f.getErr
	}
	if f.tokens != nil {
		info, ok := f.tokens[id]
		if !ok {
			return garage.AdminTokenInfo{}, garage.ErrNoSuchAdminToken
		}
		return info, nil
	}
	return f.info, nil
}

func (f *fakeAdminTokenOperator) CreateAdminToken(_ context.Context, name string, scope []string) (garage.CreatedAdminToken, error) {
	f.mu.Lock()
	f.createCalls++
	f.createName = name
	f.createScope = append([]string{}, scope...)
	if f.createErr != nil {
		err := f.createErr
		f.mu.Unlock()
		return garage.CreatedAdminToken{}, err
	}
	id := "created-id"
	if f.createCalls > 1 {
		id = fmt.Sprintf("created-id-%d", f.createCalls)
	}
	if f.tokens == nil {
		f.tokens = make(map[string]garage.AdminTokenInfo)
	}
	tokenID := id
	f.tokens[id] = garage.AdminTokenInfo{ID: &tokenID, Name: name, Scope: append([]string{}, scope...)}
	onCreate := f.onCreate
	f.mu.Unlock()
	if onCreate != nil {
		onCreate(id)
	}
	return garage.CreatedAdminToken{SecretToken: id + ".secret"}, nil
}

func (f *fakeAdminTokenOperator) RevokeAdminToken(_ context.Context, id, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.revokeErr != nil {
		return f.revokeErr
	}
	if f.tokens != nil {
		info, ok := f.tokens[id]
		if ok {
			if info.Name != name {
				return garage.ErrAdminTokenOwnershipMismatch
			}
			delete(f.tokens, id)
		}
	}
	f.revokedIDs = append(f.revokedIDs, id)
	return nil
}

func bootstrapTestOptions() bootstrapOptions {
	return bootstrapOptions{
		OperatorNamespace: "operator",
		SecretName:        "garage-admin",
		SecretKey:         "GARAGE_ADMIN_TOKEN",
		ReleaseName:       "release",
		ReleaseNamespace:  "operator",
	}
}

func TestParseBootstrapOptionsRecoveryOnlyDoesNotRequireTokenSettings(t *testing.T) {
	for _, name := range []string{
		"GARAGE_BOOTSTRAP_OPERATOR_NAMESPACE",
		"GARAGE_BOOTSTRAP_SECRET_NAME",
		"GARAGE_BOOTSTRAP_SECRET_KEY",
		"GARAGE_BOOTSTRAP_RELEASE_NAME",
		"GARAGE_BOOTSTRAP_RELEASE_NAMESPACE",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("GARAGE_BOOTSTRAP_GARAGE_NAMESPACE", "garage")
	t.Setenv("GARAGE_BOOTSTRAP_GARAGE_SELECTOR", "app=garage")
	options, err := parseHookOptions("bootstrap", []string{"-recovery-only"})
	if err != nil {
		t.Fatal(err)
	}
	if !options.RecoveryOnly || options.GarageNamespace != "garage" || options.GarageSelector != "app=garage" {
		t.Fatalf("options = %#v", options)
	}
}

func TestParseBootstrapOptionsRequiresValidAdminEndpoint(t *testing.T) {
	t.Setenv("GARAGE_BOOTSTRAP_ADMIN_ENDPOINT", "")
	baseArgs := []string{
		"-operator-namespace=operator",
		"-secret-name=garage-admin",
		"-secret-key=GARAGE_ADMIN_TOKEN",
		"-release-name=release",
		"-release-namespace=operator",
		"-garage-namespace=garage",
		"-garage-selector=app=garage",
	}
	if _, err := parseHookOptions("bootstrap", baseArgs); err == nil || err.Error() != "bootstrap admin endpoint is required" {
		t.Fatalf("missing admin endpoint error = %v", err)
	}
	for _, invalid := range []string{
		"not-a-url",
		"https://secret-user:secret-pass@garage-admin.garage.svc:3903",
		"http://garage-admin.garage.svc:3903?token=secret-query",
		"http://garage-admin.garage.svc:3903#secret-frag",
	} {
		_, err := parseHookOptions("bootstrap", append(slices.Clone(baseArgs), "-admin-endpoint="+invalid))
		if err == nil || !strings.Contains(err.Error(), "bootstrap admin endpoint is invalid") {
			t.Fatalf("invalid admin endpoint %q error = %v", invalid, err)
		}
		for _, leaked := range []string{"secret-user", "secret-pass", "secret-query", "secret-frag"} {
			if strings.Contains(err.Error(), leaked) {
				t.Fatalf("error %q leaked %q", err.Error(), leaked)
			}
		}
	}
	options, err := parseHookOptions("bootstrap", append(baseArgs, "-admin-endpoint=http://garage-admin.garage.svc:3903/admin/"))
	if err != nil {
		t.Fatalf("valid admin endpoint error = %v", err)
	}
	if options.AdminEndpoint != "http://garage-admin.garage.svc:3903/admin" {
		t.Fatalf("AdminEndpoint = %q", options.AdminEndpoint)
	}
}

func TestFindRunningGarageContainerSkipsTerminatingPod(t *testing.T) {
	deletionTimestamp := metav1.Now()
	kube := fake.NewSimpleClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "terminating", Namespace: "garage", Labels: map[string]string{"app": "garage"}, DeletionTimestamp: &deletionTimestamp},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "garage"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "garage", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "ready", Namespace: "garage", Labels: map[string]string{"app": "garage"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "garage"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "garage", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
		},
	)
	podName, containerName, err := findRunningGarageContainer(context.Background(), kube, bootstrapOptions{
		GarageNamespace: "garage",
		GarageSelector:  "app=garage",
		GarageContainer: "garage",
	})
	if err != nil {
		t.Fatal(err)
	}
	if podName != "ready" || containerName != "garage" {
		t.Fatalf("container = %s/%s", podName, containerName)
	}
}

func bootstrapOwnedSecret(token string) *corev1.Secret {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "garage-admin",
			UID:        "test-uid",
			Namespace:  "operator",
			Finalizers: []string{BootstrapTokenCleanupFinalizer},
			Annotations: map[string]string{
				bootstrapReleaseNameAnnotation:      "release",
				bootstrapReleaseNamespaceAnnotation: "operator",
			},
		},
		Data: map[string][]byte{"GARAGE_ADMIN_TOKEN": []byte(token)},
	}
	if token != "" {
		secret.Annotations[bootstrapTokenIDAnnotation] = "token-id"
	}
	return secret
}

func tokenInfo(scopes ...string) garage.AdminTokenInfo {
	id := "token-id"
	return garage.AdminTokenInfo{ID: &id, Scope: scopes, Name: "garage-controller-test-uid-1-0123456789abcdef"}
}

func TestEnsureAdminTokenCreatesMissingSecret(t *testing.T) {
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
		action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "created-uid"
		return false, nil, nil
	})
	operator := &fakeAdminTokenOperator{}
	if err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator); err != nil {
		t.Fatal(err)
	}
	secret, err := kube.CoreV1().Secrets("operator").Get(context.Background(), "garage-admin", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gen, _, ok := parseBootstrapTokenAttempt("created-uid", operator.createName); secret.Annotations[bootstrapTokenIDAnnotation] != "created-id" || !ok || gen != 1 {
		t.Fatalf("missing token binding: annotations=%#v createName=%q", secret.Annotations, operator.createName)
	}
	if string(secret.Data["GARAGE_ADMIN_TOKEN"]) != "created-id.secret" || !reflect.DeepEqual(operator.createScope, requiredAdminTokenScopes) {
		t.Fatalf("secret/operator = %#v, scopes = %#v", secret, operator.createScope)
	}
}

func TestEnsureAdminTokenReportsPersistenceFailure(t *testing.T) {
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
	patches := 0
	kube.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches == 1 {
			return false, nil, nil
		}
		return true, nil, errors.New("persistence denied")
	})
	operator := &fakeAdminTokenOperator{}
	err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
	if err == nil {
		t.Fatal("ensureAdminToken() unexpectedly succeeded")
	}
	t.Log(err)
	if !strings.Contains(err.Error(), "persist the token in Secret garage-admin") {
		t.Fatalf("error = %v", err)
	}
	if strings.Contains(err.Error(), "created-id.secret") {
		t.Fatalf("error exposed the token: %v", err)
	}
	secret, getErr := kube.CoreV1().Secrets("operator").Get(context.Background(), "garage-admin", metav1.GetOptions{})
	if getErr != nil || !isValidBootstrapAttemptID(secret.Annotations[bootstrapTokenPendingAnnotation]) {
		t.Fatalf("pending reservation not preserved after persistence failure: %v %#v", getErr, secret)
	}
}

func TestEnsureAdminTokenPatchesEmptyOwnedSecret(t *testing.T) {
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
	kube.PrependReactor("update", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("update is not permitted")
	})
	operator := &fakeAdminTokenOperator{}
	if err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator); err != nil {
		t.Fatal(err)
	}
	secret, err := kube.CoreV1().Secrets("operator").Get(context.Background(), "garage-admin", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(secret.Data["GARAGE_ADMIN_TOKEN"]) != "created-id.secret" {
		t.Fatalf("token = %q", secret.Data["GARAGE_ADMIN_TOKEN"])
	}
}

func TestEnsureAdminTokenReobservesAfterPatchConflict(t *testing.T) {
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
	patches := 0
	kube.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		patches++
		if patches == 2 {
			return true, nil, apierrors.NewConflict(corev1.Resource("secrets"), "garage-admin", errors.New("stale resourceVersion"))
		}
		return false, nil, nil
	})
	if err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), &fakeAdminTokenOperator{}); err != nil {
		t.Fatal(err)
	}
	if patches != 3 {
		t.Fatalf("patches = %d, want 3 (reserve, conflict, persist)", patches)
	}
}

func TestEnsureAdminTokenReusesValidToken(t *testing.T) {
	for _, scopes := range [][]string{requiredAdminTokenScopes, {"*"}} {
		t.Run(scopes[0], func(t *testing.T) {
			kube := fake.NewSimpleClientset(bootstrapOwnedSecret("token-id.secret"))
			operator := &fakeAdminTokenOperator{info: tokenInfo(scopes...)}
			if err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator); err != nil {
				t.Fatal(err)
			}
			if operator.createScope != nil {
				t.Fatalf("unexpected token creation: %#v", operator)
			}
		})
	}
}

func TestEnsureAdminTokenRejectsUnsafeExistingSecrets(t *testing.T) {
	tests := []struct {
		name     string
		secret   *corev1.Secret
		operator fakeAdminTokenOperator
	}{
		{name: "foreign", secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "garage-admin", Namespace: "operator"}}},
		{name: "malformed", secret: bootstrapOwnedSecret("not-a-token"), operator: fakeAdminTokenOperator{}},
		{name: "expired", secret: bootstrapOwnedSecret("token-id.secret"), operator: fakeAdminTokenOperator{info: tokenInfo("*")}},
		{name: "unknown", secret: bootstrapOwnedSecret("token-id.secret"), operator: fakeAdminTokenOperator{getErr: garage.ErrNoSuchAdminToken}},
		{name: "invalid lookup", secret: bootstrapOwnedSecret("token-id.secret"), operator: fakeAdminTokenOperator{getErr: garage.ErrInvalidAdminToken}},
	}
	for i := range tests {
		test := &tests[i]
		t.Run(test.name, func(t *testing.T) {
			if test.name == "expired" {
				test.operator.info.Expired = true
			}
			kube := fake.NewSimpleClientset(test.secret)
			err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), &test.operator)
			if err == nil {
				t.Fatal("ensureAdminToken() unexpectedly succeeded")
			}
			if test.name != "foreign" && !strings.Contains(err.Error(), "malformed, expired, or unknown") {
				t.Fatalf("error = %v", err)
			}
			if test.name != "foreign" {
				secret, getErr := kube.CoreV1().Secrets("operator").Get(context.Background(), "garage-admin", metav1.GetOptions{})
				if getErr != nil || string(secret.Data["GARAGE_ADMIN_TOKEN"]) != "not-a-token" && test.name == "malformed" {
					t.Fatalf("secret changed: %v %#v", getErr, secret)
				}
			}
		})
	}
}

func TestEnsureAdminTokenPropagatesTransientLookupFailure(t *testing.T) {
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret("token-id.secret"))
	operator := &fakeAdminTokenOperator{getErr: &garage.APIError{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable"}}
	err := ensureAdminToken(context.Background(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
	if err == nil || strings.Contains(err.Error(), "repair or remove") {
		t.Fatalf("ensureAdminToken() error = %v", err)
	}
	secret, getErr := kube.CoreV1().Secrets("operator").Get(context.Background(), "garage-admin", metav1.GetOptions{})
	if getErr != nil || string(secret.Data["GARAGE_ADMIN_TOKEN"]) != "token-id.secret" {
		t.Fatalf("secret changed: %v %#v", getErr, secret)
	}
}

func TestAdminTokenIDRejectsIncompleteOrWhitespaceTokens(t *testing.T) {
	for _, token := range []string{"", ".secret", "token-id.", "token-id.secret.more", " token-id.secret", "token-id.secret ", "token id.secret", "token-id.secret value"} {
		if id, ok := adminTokenID(token); ok || id != "" {
			t.Fatalf("adminTokenID(%q) = %q, %v; want invalid", token, id, ok)
		}
	}
	if id, ok := adminTokenID("token-id.secret"); !ok || id != "token-id" {
		t.Fatalf("adminTokenID(valid) = %q, %v", id, ok)
	}
}

func TestEnsureAdminTokenRejectsInvalidBinding(t *testing.T) {
	for _, tt := range []struct{ name, token, id, owner string }{
		{"missing UID", "", "", ""},
		{"missing ID", "token-id.secret", "", "garage-controller-test-uid-1-0123456789abcdef"},
		{"changed ID", "token-id.secret", "other", "garage-controller-test-uid-1-0123456789abcdef"},
		{"changed owner", "token-id.secret", "token-id", "foreign"},
		{"missing bearer", "", "token-id", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			secret := bootstrapOwnedSecret(tt.token)
			if tt.name == "missing UID" {
				secret.UID = ""
			}
			if tt.id == "" {
				delete(secret.Annotations, bootstrapTokenIDAnnotation)
			} else {
				secret.Annotations[bootstrapTokenIDAnnotation] = tt.id
			}
			operator := &fakeAdminTokenOperator{info: tokenInfo("*")}
			operator.info.Name = tt.owner
			kube := fake.NewSimpleClientset(secret)
			err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
			if err == nil || operator.createScope != nil || len(kube.Actions()) != 1 {
				t.Fatalf("unexpected bootstrap result: %v", err)
			}
		})
	}
}

func TestEnsureAdminTokenRechecksBindingAfterConflict(t *testing.T) {
	for _, tt := range []struct{ name, token, id string }{
		{"missing binding", "created-id.secret", ""},
		{"changed binding", "created-id.secret", "other"},
		{"reserved by another token", "", "other"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			secret := bootstrapOwnedSecret("")
			kube := fake.NewSimpleClientset(secret)
			patches := 0
			kube.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
				patches++
				if patches == 1 {
					return false, nil, nil
				}
				raw, err := kube.Tracker().Get(corev1.SchemeGroupVersion.WithResource("secrets"), "operator", secret.Name)
				if err != nil {
					t.Fatal(err)
				}
				current := raw.(*corev1.Secret).DeepCopy()
				if current.Data == nil {
					current.Data = map[string][]byte{}
				}
				current.Data["GARAGE_ADMIN_TOKEN"] = []byte(tt.token)
				delete(current.Annotations, bootstrapTokenPendingAnnotation)
				if tt.id != "" {
					current.Annotations[bootstrapTokenIDAnnotation] = tt.id
				}
				if err := kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("secrets"), current, "operator"); err != nil {
					t.Fatal(err)
				}
				return true, nil, apierrors.NewConflict(corev1.Resource("secrets"), secret.Name, errors.New("conflict"))
			})
			operator := &fakeAdminTokenOperator{}
			err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
			if err == nil || !strings.Contains(err.Error(), "destination changed") || patches != 2 {
				t.Fatalf("patches = %d, err = %v", patches, err)
			}
			if len(operator.tokens) != 0 {
				t.Fatalf("orphaned tokens after destination change: %#v", operator.tokens)
			}
		})
	}
}

func TestFindRunningGarageContainerPreservesForbidden(t *testing.T) {
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), "", errors.New("denied"))
	})
	_, _, err := findRunningGarageContainer(t.Context(), kube, bootstrapOptions{GarageNamespace: "garage"})
	if !apierrors.IsForbidden(err) {
		t.Fatal(err)
	}
}

func TestEnsureAdminTokenOrphanRecoveryRetryAndUninstallLifecycle(t *testing.T) {
	kube := fake.NewSimpleClientset()
	kube.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
		action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "lifecycle-uid"
		return false, nil, nil
	})
	failPersist := true
	patches := 0
	kube.PrependReactor("patch", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		patches++
		if failPersist && patches >= 2 {
			return true, nil, errors.New("apiserver unavailable")
		}
		return false, nil, nil
	})
	operator := &fakeAdminTokenOperator{}
	secrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()

	// 1. First bootstrap attempt reserves Secret, creates token #1, and fails persistence.
	if err := ensureAdminToken(t.Context(), secrets, opts, operator); err == nil {
		t.Fatal("expected persistence failure on first attempt")
	}
	if len(operator.tokens) != 1 {
		t.Fatalf("active tokens after failed persistence = %d, want 1", len(operator.tokens))
	}

	// 2. Retry revokes unrecorded token #1, creates token #2, persists it, and clears pending reservation.
	failPersist = false
	if err := ensureAdminToken(t.Context(), secrets, opts, operator); err != nil {
		t.Fatalf("retry ensureAdminToken() error = %v", err)
	}
	if len(operator.tokens) != 1 {
		t.Fatalf("active tokens after retry = %d, want 1 (%#v)", len(operator.tokens), operator.tokens)
	}
	secret, err := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if secret.Annotations[bootstrapTokenPendingAnnotation] != "" || secret.Annotations[bootstrapTokenAttemptsAnnotation] != "" || secret.Annotations[bootstrapTokenPendingSinceAnnotation] != "" || secret.Annotations[bootstrapTokenIDAnnotation] != "created-id-2" {
		t.Fatalf("annotations after retry = %#v", secret.Annotations)
	}

	// 3. Uninstall revokes token #2 and deletes the Secret, leaving zero active tokens.
	err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err != nil {
		t.Fatalf("cleanupSecret() error = %v", err)
	}
	if len(operator.tokens) != 0 {
		t.Fatalf("active tokens after uninstall = %d, want 0 (%#v)", len(operator.tokens), operator.tokens)
	}
}

func TestEnsureAdminTokenRefusesPreexistingTokenBeforeReservation(t *testing.T) {
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
	foreignID := "foreign-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			foreignID: {ID: &foreignID, Name: "garage-controller-test-uid-1-0123456789abcdef", Scope: append([]string{}, requiredAdminTokenScopes...)},
		},
	}
	err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
	if !errors.Is(err, garage.ErrAdminTokenOwnershipMismatch) {
		t.Fatalf("ensureAdminToken() error = %v, want ErrAdminTokenOwnershipMismatch", err)
	}
	if len(operator.revokedIDs) != 0 || operator.createCalls != 0 || len(operator.tokens) != 1 {
		t.Fatalf("operator mutated unrelated pre-existing token: revoked=%v creates=%d tokens=%#v", operator.revokedIDs, operator.createCalls, operator.tokens)
	}
}

func TestEnsureAdminTokenRefusesAmbiguousPendingToken(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	ambiguousID := "ambiguous-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			ambiguousID: {ID: &ambiguousID, Name: "garage-controller-test-uid-1-0123456789abcdef", Scope: []string{"*"}},
		},
	}
	err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
	if !errors.Is(err, garage.ErrAdminTokenOwnershipMismatch) {
		t.Fatalf("ensureAdminToken() error = %v, want ErrAdminTokenOwnershipMismatch", err)
	}
	if len(operator.revokedIDs) != 0 || operator.createCalls != 0 || len(operator.tokens) != 1 {
		t.Fatalf("operator mutated ambiguous token: revoked=%v creates=%d tokens=%#v", operator.revokedIDs, operator.createCalls, operator.tokens)
	}
}

type interceptSecretInterface struct {
	core.SecretInterface
	beforePatch func(patch []byte)
	afterGet    func(*corev1.Secret)
}

func (i interceptSecretInterface) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.Secret, error) {
	sec, err := i.SecretInterface.Get(ctx, name, opts)
	if err == nil && i.afterGet != nil {
		i.afterGet(sec)
	}
	return sec, err
}

func (i interceptSecretInterface) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*corev1.Secret, error) {
	if i.beforePatch != nil {
		i.beforePatch(data)
	}
	return i.SecretInterface.Patch(ctx, name, pt, data, opts, subresources...)
}

func TestBootstrapOverlapPreservesPublishedToken(t *testing.T) {
	t.Run("attempt A publishes while attempt B observed stale pending reservation", func(t *testing.T) {
		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
		operator := &fakeAdminTokenOperator{}
		baseSecrets := kube.CoreV1().Secrets("operator")
		opts := bootstrapTestOptions()

		aCreated := make(chan struct{})
		bObservedPending := make(chan struct{})
		aPublished := make(chan struct{})

		operator.onCreate = func(id string) {
			if id == "created-id" {
				close(aCreated)
				<-bObservedPending
			}
		}

		bSecrets := interceptSecretInterface{
			SecretInterface: baseSecrets,
			afterGet: func(sec *corev1.Secret) {
				if sec.Annotations[bootstrapTokenPendingAnnotation] != "" {
					select {
					case <-bObservedPending:
					default:
						close(bObservedPending)
					}
				}
			},
			beforePatch: func(data []byte) {
				if strings.Contains(string(data), `"op":"remove"`) {
					<-aPublished
				}
			},
		}

		errA := make(chan error, 1)
		errB := make(chan error, 1)
		go func() {
			err := ensureAdminToken(t.Context(), baseSecrets, opts, operator)
			close(aPublished)
			errA <- err
		}()
		<-aCreated
		go func() {
			errB <- ensureAdminToken(t.Context(), bSecrets, opts, operator)
		}()

		if err := <-errA; err != nil {
			t.Fatalf("attempt A error = %v, want nil", err)
		}
		if err := <-errB; err == nil {
			t.Fatal("attempt B unexpectedly succeeded after stale takeover")
		}
		if err := ensureAdminToken(t.Context(), baseSecrets, opts, operator); err != nil {
			t.Fatalf("retry after overlap failed: %v (revoked %v)", err, operator.revokedIDs)
		}
		if len(operator.tokens) != 1 {
			t.Fatalf("active tokens = %d (%#v), want 1", len(operator.tokens), operator.tokens)
		}
	})

	t.Run("attempt B fences attempt A before A publishes", func(t *testing.T) {
		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
		operator := &fakeAdminTokenOperator{}
		secrets := kube.CoreV1().Secrets("operator")
		opts := bootstrapTestOptions()

		aCreated := make(chan struct{})
		bFinished := make(chan struct{})
		operator.onCreate = func(id string) {
			if id == "created-id" {
				close(aCreated)
				<-bFinished
			}
		}

		errA := make(chan error, 1)
		errB := make(chan error, 1)
		go func() {
			errA <- ensureAdminToken(t.Context(), secrets, opts, operator)
		}()
		<-aCreated
		go func() {
			err := ensureAdminToken(t.Context(), secrets, opts, operator)
			close(bFinished)
			errB <- err
		}()

		if err := <-errB; err != nil {
			t.Fatalf("attempt B error = %v, want nil", err)
		}
		if err := <-errA; err == nil || !strings.Contains(err.Error(), "destination changed") {
			t.Fatalf("attempt A error = %v, want destination changed", err)
		}
		if err := ensureAdminToken(t.Context(), secrets, opts, operator); err != nil {
			t.Fatalf("retry after B fence failed: %v (revoked %v)", err, operator.revokedIDs)
		}
		if len(operator.tokens) != 1 {
			t.Fatalf("active tokens = %d (%#v), want 1", len(operator.tokens), operator.tokens)
		}
		secret, err := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if secret.Annotations[bootstrapTokenIDAnnotation] != "created-id-2" || string(secret.Data[opts.SecretKey]) != "created-id-2.secret" {
			t.Fatalf("published secret = %#v, want created-id-2", secret)
		}
	})
}

func TestOverlappingBootstrapRecoveries(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	baseSecrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()

	orphanID := "orphan-1"
	unrelatedID := "unrelated-admin"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			orphanID:    {ID: &orphanID, Name: "garage-controller-test-uid-1-0123456789abcdef", Scope: append([]string{}, requiredAdminTokenScopes...)},
			unrelatedID: {ID: &unrelatedID, Name: "manual-admin", Scope: []string{"*"}},
		},
	}

	aClaimed := make(chan struct{})
	bPublished := make(chan struct{})
	var listMu sync.Mutex
	listCalls := 0
	operator.onList = func() {
		listMu.Lock()
		listCalls++
		// Pause on Recovery A's post-reservation orphan list (2nd ListAdminTokens call, after its read-only pre-check).
		if listCalls == 2 {
			listMu.Unlock()
			close(aClaimed)
			<-bPublished
			return
		}
		listMu.Unlock()
	}

	errA := make(chan error, 1)
	errB := make(chan error, 1)
	go func() {
		errA <- ensureAdminToken(t.Context(), baseSecrets, opts, operator)
	}()
	<-aClaimed
	go func() {
		err := ensureAdminToken(t.Context(), baseSecrets, opts, operator)
		close(bPublished)
		errB <- err
	}()

	if err := <-errB; err != nil {
		t.Fatalf("recovery B error = %v, want nil", err)
	}
	if err := <-errA; !errors.Is(err, errBootstrapAttemptSuperseded) {
		t.Fatalf("recovery A error = %v, want errBootstrapAttemptSuperseded", err)
	}
	if err := ensureAdminToken(t.Context(), baseSecrets, opts, operator); err != nil {
		t.Fatalf("retry after overlapping recovery failed: %v (tokens=%#v)", err, operator.tokens)
	}
	if len(operator.tokens) != 2 {
		t.Fatalf("active tokens = %d (%#v), want 2 (published + unrelated)", len(operator.tokens), operator.tokens)
	}
	if _, ok := operator.tokens[unrelatedID]; !ok {
		t.Fatalf("unrelated token was modified: %#v", operator.tokens)
	}

	// Recovery A fenced without adding a ghost attempt, so uninstall succeeds immediately once Recovery B publishes.
	err := cleanupSecret(t.Context(), baseSecrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err != nil {
		t.Fatalf("cleanupSecret() error = %v", err)
	}
	if len(operator.tokens) != 1 {
		t.Fatalf("active tokens after uninstall = %d (%#v), want only unrelated", len(operator.tokens), operator.tokens)
	}
	if _, ok := operator.tokens[unrelatedID]; !ok {
		t.Fatalf("unrelated token was removed during uninstall: %#v", operator.tokens)
	}
}

func TestLateBootstrapCommitAfterTakeover(t *testing.T) {
	for _, tc := range []struct {
		name               string
		runBootstrapBefore bool
	}{
		{name: "converges on subsequent bootstrap then uninstall", runBootstrapBefore: true},
		{name: "reconciles directly on uninstall", runBootstrapBefore: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(bootstrapOwnedSecret(""))
			baseSecrets := kube.CoreV1().Secrets("operator")
			opts := bootstrapTestOptions()

			unrelatedID := "unrelated-admin"
			operator := &fakeAdminTokenOperator{
				tokens: map[string]garage.AdminTokenInfo{
					unrelatedID: {ID: &unrelatedID, Name: "manual-admin", Scope: []string{"*"}},
				},
			}

			// 1. Attempt A reserves generation 1 and dispatches a CreateAdminToken request whose response will be lost after takeover.
			aReserved := make(chan struct{})
			bPublished := make(chan struct{})
			var delayedName string
			var delayedScope []string

			aOp := &delayedCreateOperator{
				fakeAdminTokenOperator: operator,
				onCreate: func(name string, scope []string) (garage.CreatedAdminToken, error) {
					delayedName = name
					delayedScope = append([]string{}, scope...)
					close(aReserved)
					<-bPublished
					// Commit A's delayed request in Garage after B has published, then lose the response.
					_, _ = operator.CreateAdminToken(t.Context(), delayedName, delayedScope)
					return garage.CreatedAdminToken{}, errors.New("lost response")
				},
			}

			errA := make(chan error, 1)
			go func() {
				errA <- ensureAdminToken(t.Context(), baseSecrets, opts, aOp)
			}()
			<-aReserved

			// 2. Attempt B takes over (generation 2), creates token B, and publishes it.
			if err := ensureAdminToken(t.Context(), baseSecrets, opts, operator); err != nil {
				t.Fatalf("attempt B error = %v", err)
			}
			close(bPublished)
			if err := <-errA; err == nil {
				t.Fatal("expected delayed attempt A to fail with lost response")
			}

			// Garage now has B's published token, A's delayed orphan, and the unrelated token.
			if len(operator.tokens) != 3 {
				t.Fatalf("tokens after delayed commit = %d (%#v), want 3", len(operator.tokens), operator.tokens)
			}

			if tc.runBootstrapBefore {
				// Subsequent bootstrap must reconcile the delayed orphan while keeping B's published token and unrelated token.
				if err := ensureAdminToken(t.Context(), baseSecrets, opts, operator); err != nil {
					t.Fatalf("post-publication ensureAdminToken() error = %v", err)
				}
				if len(operator.tokens) != 2 {
					t.Fatalf("tokens after post-publication bootstrap = %d (%#v), want 2 (published + unrelated)", len(operator.tokens), operator.tokens)
				}
			}

			// Uninstall must revoke all controller-owned tokens (including any delayed orphan) and preserve unrelated tokens.
			err := cleanupSecret(t.Context(), baseSecrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
				return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
			})
			if err != nil {
				t.Fatalf("cleanupSecret() error = %v", err)
			}
			if len(operator.tokens) != 1 {
				t.Fatalf("tokens after uninstall = %d (%#v), want 1 (unrelated only)", len(operator.tokens), operator.tokens)
			}
			if _, ok := operator.tokens[unrelatedID]; !ok {
				t.Fatalf("unrelated token lost after uninstall: %#v", operator.tokens)
			}
		})
	}
}

func TestEnsureAdminTokenRefusesConflictingAttemptNonce(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	secrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()
	conflictingID := "conflicting-id"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			conflictingID: {
				ID:    &conflictingID,
				Name:  "garage-controller-test-uid-1-1111111111111111",
				Scope: append([]string{}, requiredAdminTokenScopes...),
			},
		},
	}
	for attempt := 1; attempt <= 5; attempt++ {
		err := ensureAdminToken(t.Context(), secrets, opts, operator)
		if !errors.Is(err, garage.ErrAdminTokenOwnershipMismatch) {
			t.Fatalf("attempt %d: ensureAdminToken() error = %v, want ErrAdminTokenOwnershipMismatch", attempt, err)
		}
		if len(operator.revokedIDs) != 0 || operator.createCalls != 0 || len(operator.tokens) != 1 {
			t.Fatalf("attempt %d: operator mutated conflicting token: revoked=%v creates=%d tokens=%#v", attempt, operator.revokedIDs, operator.createCalls, operator.tokens)
		}
	}
	after, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if after.Annotations[bootstrapTokenPendingAnnotation] != "1-0123456789abcdef" || after.Annotations[bootstrapTokenAttemptsAnnotation] != "1-0123456789abcdef" {
		t.Fatalf("repeated ownership conflicts grew attempt history: %#v", after.Annotations)
	}
	err := cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow().Add(pendingTokenCleanupGracePeriod+time.Second))
	})
	if err == nil || !strings.Contains(err.Error(), garage.ErrAdminTokenOwnershipMismatch.Error()) {
		t.Fatalf("cleanupSecret() after retries error = %v, want ErrAdminTokenOwnershipMismatch", err)
	}
	if len(operator.revokedIDs) != 0 || len(operator.tokens) != 1 {
		t.Fatalf("cleanup mutated conflicting token after retries: revoked=%v tokens=%#v", operator.revokedIDs, operator.tokens)
	}
}

func TestEnsureAdminTokenRevocationFailureDoesNotGrowAttempts(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	secrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()
	orphanID := "orphan-1"
	operator := &fakeAdminTokenOperator{
		tokens: map[string]garage.AdminTokenInfo{
			orphanID: {
				ID:    &orphanID,
				Name:  "garage-controller-test-uid-1-0123456789abcdef",
				Scope: append([]string{}, requiredAdminTokenScopes...),
			},
		},
		revokeErr: errors.New("revocation failed"),
	}

	for attempt := 1; attempt <= 5; attempt++ {
		if err := ensureAdminToken(t.Context(), secrets, opts, operator); err == nil {
			t.Fatalf("attempt %d: expected revocation failure", attempt)
		}
		if operator.createCalls != 0 {
			t.Fatalf("attempt %d: created token despite revocation failure", attempt)
		}
		current, err := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if current.Annotations[bootstrapTokenPendingAnnotation] != "" || current.Annotations[bootstrapTokenAttemptsAnnotation] != "1-0123456789abcdef" {
			t.Fatalf("attempt %d: unexpected annotations after revocation failure: %#v", attempt, current.Annotations)
		}
	}

	// Once revocation succeeds, recovery publishes cleanly with no leftover unresolved attempts and immediate cleanup works.
	operator.revokeErr = nil
	if err := ensureAdminToken(t.Context(), secrets, opts, operator); err != nil {
		t.Fatalf("recovery ensureAdminToken() error = %v", err)
	}
	published, err := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if published.Annotations[bootstrapTokenAttemptsAnnotation] != "" || published.Annotations[bootstrapTokenPendingSinceAnnotation] != "" {
		t.Fatalf("leftover unresolved annotations after clean recovery: %#v", published.Annotations)
	}
	err = cleanupSecret(t.Context(), secrets, opts, time.Millisecond, func(ctx context.Context, state bootstrapSecretState) error {
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	})
	if err != nil {
		t.Fatalf("immediate cleanupSecret() error = %v", err)
	}
	if len(operator.tokens) != 0 {
		t.Fatalf("live tokens after uninstall = %#v, want empty", operator.tokens)
	}
}

func TestEnsureAdminTokenVerifiesGeneratedBearerCredential(t *testing.T) {
	const (
		validToken   = "token-id.goodsecret"
		damagedToken = "token-id.badsecret"
	)

	t.Run("damaged bearer rejected by Garage", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v2/GetCurrentAdminTokenInfo" {
				t.Errorf("unexpected path %q", r.URL.Path)
			}
			if r.Header.Get("Authorization") != "Bearer "+validToken {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"AccessDenied","message":"invalid token"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(tokenInfo(requiredAdminTokenScopes...))
		}))
		defer srv.Close()

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(damagedToken))
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = srv.URL

		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator)
		if err == nil || !strings.Contains(err.Error(), "malformed, expired, or unknown") {
			t.Fatalf("ensureAdminToken() error = %v, want repair error", err)
		}
		if strings.Contains(err.Error(), damagedToken) {
			t.Fatalf("error leaked bearer token: %v", err)
		}
		secret, getErr := kube.CoreV1().Secrets("operator").Get(t.Context(), opts.SecretName, metav1.GetOptions{})
		if getErr != nil || string(secret.Data[opts.SecretKey]) != damagedToken {
			t.Fatalf("secret mutated on rejection: err=%v secret=%#v", getErr, secret)
		}
		if operator.createCalls != 0 || len(operator.revokedIDs) != 0 {
			t.Fatalf("unexpected mutations: creates=%d revoked=%v", operator.createCalls, operator.revokedIDs)
		}
	})

	t.Run("valid bearer accepted", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+validToken {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(tokenInfo(requiredAdminTokenScopes...))
		}))
		defer srv.Close()

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(validToken))
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = srv.URL

		if err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator); err != nil {
			t.Fatalf("ensureAdminToken() error = %v", err)
		}
		if operator.createCalls != 0 {
			t.Fatalf("unexpected creation: %d", operator.createCalls)
		}
	})

	t.Run("transient bearer verification error stays retryable", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(validToken))
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = srv.URL

		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator)
		if err == nil || strings.Contains(err.Error(), "repair or remove") {
			t.Fatalf("ensureAdminToken() error = %v, want retryable error", err)
		}
		if strings.Contains(err.Error(), validToken) {
			t.Fatalf("error leaked bearer token: %v", err)
		}
		secret, getErr := kube.CoreV1().Secrets("operator").Get(t.Context(), opts.SecretName, metav1.GetOptions{})
		if getErr != nil || string(secret.Data[opts.SecretKey]) != validToken {
			t.Fatalf("secret mutated on transient failure: err=%v secret=%#v", getErr, secret)
		}
	})

	t.Run("mismatched bearer token identity rejected", func(t *testing.T) {
		otherID := "other-id"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(garage.AdminTokenInfo{
				ID:    &otherID,
				Name:  "garage-controller-test-uid-1-0123456789abcdef",
				Scope: requiredAdminTokenScopes,
			})
		}))
		defer srv.Close()

		kube := fake.NewSimpleClientset(bootstrapOwnedSecret(validToken))
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = srv.URL

		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator)
		if err == nil || !strings.Contains(err.Error(), "malformed, expired, or unknown") {
			t.Fatalf("ensureAdminToken() error = %v, want repair error", err)
		}
	})
}

func TestEnsureAdminTokenRejectsCorruptedPendingSinceBeforePublish(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	secrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()

	operator := &fakeAdminTokenOperator{}
	operator.onCreate = func(string) {
		// Simulate a concurrent Secret mutation removing pending-since before publication.
		raw, err := kube.Tracker().Get(corev1.SchemeGroupVersion.WithResource("secrets"), "operator", secret.Name)
		if err != nil {
			t.Fatal(err)
		}
		current := raw.(*corev1.Secret).DeepCopy()
		delete(current.Annotations, bootstrapTokenPendingSinceAnnotation)
		if err := kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("secrets"), current, "operator"); err != nil {
			t.Fatal(err)
		}
	}

	err := ensureAdminToken(t.Context(), secrets, opts, operator)
	if err == nil || !strings.Contains(err.Error(), "token destination changed") {
		t.Fatalf("ensureAdminToken() error = %v, want token destination changed", err)
	}
	if len(operator.tokens) != 0 {
		t.Fatalf("newly created token was not revoked after corrupted publish target: %#v", operator.tokens)
	}
	after, getErr := secrets.Get(t.Context(), opts.SecretName, metav1.GetOptions{})
	if getErr != nil {
		t.Fatal(getErr)
	}
	if len(after.Data[opts.SecretKey]) != 0 || after.Annotations[TokenIDAnnotation] != "" {
		t.Fatalf("published an unobservable Secret: data=%v annotations=%#v", after.Data, after.Annotations)
	}
}

func TestEnsureAdminTokenPreservesPublishedCredentialOnLostResponseWithCorruptedMetadata(t *testing.T) {
	secret := bootstrapOwnedSecret("")
	secret.Annotations[bootstrapTokenPendingAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
	secret.Annotations[bootstrapTokenPendingSinceAnnotation] = time.Now().UTC().Format(time.RFC3339)
	kube := fake.NewSimpleClientset(secret)
	secrets := kube.CoreV1().Secrets("operator")
	opts := bootstrapTestOptions()
	operator := &fakeAdminTokenOperator{}

	patches := 0
	kube.PrependReactor("patch", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patches++
		// Patch 1 = fence, Patch 2 = reserve attempt 2, Patch 3 = publish.
		if patches != 3 {
			return false, nil, nil
		}
		// Commit the publish patch, then simulate concurrent removal of pending-since and a lost response.
		patchAction := action.(clienttesting.PatchAction)
		raw, err := kube.Tracker().Get(corev1.SchemeGroupVersion.WithResource("secrets"), "operator", patchAction.GetName())
		if err != nil {
			t.Fatal(err)
		}
		// Let the fake apply the patch first by invoking tracker update manually with published token + corrupted metadata.
		current := raw.(*corev1.Secret).DeepCopy()
		current.Data = map[string][]byte{opts.SecretKey: []byte("created-id.secret")}
		delete(current.Annotations, bootstrapTokenPendingAnnotation)
		delete(current.Annotations, bootstrapTokenPendingSinceAnnotation)
		current.Annotations[bootstrapTokenAttemptsAnnotation] = "1-0123456789abcdef"
		current.Annotations[TokenIDAnnotation] = "created-id"
		if err := kube.Tracker().Update(corev1.SchemeGroupVersion.WithResource("secrets"), current, "operator"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewTimeoutError("lost publish response", 1)
	})

	err := ensureAdminToken(t.Context(), secrets, opts, operator)
	if err == nil || !strings.Contains(err.Error(), "invalid coordination metadata") {
		t.Fatalf("ensureAdminToken() error = %v, want invalid coordination metadata", err)
	}
	if _, ok := operator.tokens["created-id"]; !ok || len(operator.revokedIDs) != 0 {
		t.Fatalf("published token was revoked despite matching Secret: tokens=%#v revoked=%v", operator.tokens, operator.revokedIDs)
	}
}

type delayedCreateOperator struct {
	*fakeAdminTokenOperator
	onCreate func(name string, scope []string) (garage.CreatedAdminToken, error)
}

func (d *delayedCreateOperator) CreateAdminToken(_ context.Context, name string, scope []string) (garage.CreatedAdminToken, error) {
	return d.onCreate(name, scope)
}

func TestEnsureAdminTokenVerifiesCreatedBearerAfterPersistence(t *testing.T) {
	t.Run("fails when Admin API rejects newly created token after persisting it", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v2/GetCurrentAdminTokenInfo" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"code":"AccessDenied","message":"rejected"}`)
		}))
		defer server.Close()

		kube := fake.NewSimpleClientset()
		kube.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
			action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "created-uid"
			return false, nil, nil
		})
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = server.URL
		operator := &fakeAdminTokenOperator{}

		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator)
		if err == nil || !strings.Contains(err.Error(), "malformed, expired, or unknown") {
			t.Fatalf("ensureAdminToken() error = %v, want token repair error", err)
		}
		// One-time created credential must still be persisted in the Secret before verification ran.
		secret, getErr := kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if getErr != nil || string(secret.Data[opts.SecretKey]) != "created-id.secret" {
			t.Fatalf("secret = %#v, err = %v", secret, getErr)
		}
	})

	t.Run("transient verification failure recovers on retry without minting replacement token", func(t *testing.T) {
		attempts := 0
		var createdName string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts++
			if attempts == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			id := "created-id"
			_ = json.NewEncoder(w).Encode(garage.AdminTokenInfo{
				ID:    &id,
				Name:  createdName,
				Scope: requiredAdminTokenScopes,
			})
		}))
		defer server.Close()

		kube := fake.NewSimpleClientset()
		kube.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
			action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "created-uid"
			return false, nil, nil
		})
		opts := bootstrapTestOptions()
		opts.AdminEndpoint = server.URL
		operator := &fakeAdminTokenOperator{}

		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator)
		if err == nil || strings.Contains(err.Error(), "repair or remove") {
			t.Fatalf("first pass error = %v, want transient verification error", err)
		}
		createdName = operator.createName
		if operator.createCalls != 1 {
			t.Fatalf("createCalls after pass 1 = %d, want 1", operator.createCalls)
		}

		// Retry must reuse the already-persisted token and verify cleanly without creating a second token.
		if err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), opts, operator); err != nil {
			t.Fatalf("retry error = %v", err)
		}
		if operator.createCalls != 1 {
			t.Fatalf("createCalls after retry = %d, want 1", operator.createCalls)
		}
	})
}

func TestFindRunningGarageContainerUnambiguousSelection(t *testing.T) {
	runningPod := func(name string, terminating bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "garage", Labels: map[string]string{"app": "garage"}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "garage", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		if terminating {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		return p
	}
	opts := bootstrapOptions{GarageNamespace: "garage", GarageSelector: "app=garage", GarageContainer: "garage"}

	t.Run("ignores terminating pod and selects single active pod", func(t *testing.T) {
		kube := fake.NewSimpleClientset(runningPod("garage-old", true), runningPod("garage-new", false))
		pod, container, err := findRunningGarageContainerWithTimeout(t.Context(), kube, opts, time.Millisecond, 50*time.Millisecond)
		if err != nil || pod != "garage-new" || container != "garage" {
			t.Fatalf("got (%q, %q, %v), want (garage-new, garage, nil)", pod, container, err)
		}
	})

	t.Run("polls across temporary rollout overlap until one pod remains", func(t *testing.T) {
		kube := fake.NewSimpleClientset(runningPod("garage-0", false), runningPod("garage-1", false))
		lists := 0
		kube.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
			lists++
			if lists >= 3 {
				return true, &corev1.PodList{Items: []corev1.Pod{*runningPod("garage-1", false)}}, nil
			}
			return false, nil, nil
		})
		pod, container, err := findRunningGarageContainerWithTimeout(t.Context(), kube, opts, 2*time.Millisecond, time.Second)
		if err != nil || pod != "garage-1" || container != "garage" || lists < 3 {
			t.Fatalf("got (%q, %q, %v) after %d lists", pod, container, err, lists)
		}
	})

	t.Run("returns errAmbiguousGaragePod when multiple running pods persist until timeout", func(t *testing.T) {
		kube := fake.NewSimpleClientset(runningPod("garage-0", false), runningPod("garage-1", false))
		_, _, err := findRunningGarageContainerWithTimeout(t.Context(), kube, opts, 5*time.Millisecond, 25*time.Millisecond)
		if !errors.Is(err, errAmbiguousGaragePod) {
			t.Fatalf("error = %v, want %v", err, errAmbiguousGaragePod)
		}
	})

	t.Run("returns errGaragePodUnavailable when no running pod becomes available", func(t *testing.T) {
		kube := fake.NewSimpleClientset(runningPod("garage-0", true))
		_, _, err := findRunningGarageContainerWithTimeout(t.Context(), kube, opts, 5*time.Millisecond, 25*time.Millisecond)
		if !errors.Is(err, errGaragePodUnavailable) {
			t.Fatalf("error = %v, want %v", err, errGaragePodUnavailable)
		}
	})
}

func TestEnsureAdminTokenFinalizerAndTerminatingSecretRecovery(t *testing.T) {
	t.Run("attaches cleanup finalizer when creating new Secret", func(t *testing.T) {
		kube := fake.NewSimpleClientset()
		kube.PrependReactor("create", "secrets", func(action clienttesting.Action) (bool, runtime.Object, error) {
			action.(clienttesting.CreateAction).GetObject().(*corev1.Secret).UID = "created-uid"
			return false, nil, nil
		})
		if err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), &fakeAdminTokenOperator{}); err != nil {
			t.Fatal(err)
		}
		secret, err := kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("Finalizers = %v, want %q", secret.Finalizers, BootstrapTokenCleanupFinalizer)
		}
	})

	t.Run("attaches missing cleanup finalizer to verified published Secret", func(t *testing.T) {
		secret := bootstrapOwnedSecret("token-id.secret")
		secret.Finalizers = nil
		kube := fake.NewSimpleClientset(secret)
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		if err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator); err != nil {
			t.Fatal(err)
		}
		got, err := kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(got.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("Finalizers = %v, want %q", got.Finalizers, BootstrapTokenCleanupFinalizer)
		}
	})

	t.Run("attaches missing cleanup finalizer to verified immutable Secret", func(t *testing.T) {
		immutable := true
		secret := bootstrapOwnedSecret("token-id.secret")
		secret.Immutable = &immutable
		secret.Finalizers = nil
		kube := fake.NewSimpleClientset(secret)
		operator := &fakeAdminTokenOperator{info: tokenInfo(requiredAdminTokenScopes...)}
		if err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator); err != nil {
			t.Fatal(err)
		}
		got, err := kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(got.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("Finalizers = %v, want %q", got.Finalizers, BootstrapTokenCleanupFinalizer)
		}
	})

	t.Run("terminating release-owned Secret revokes Garage tokens before removing finalizer", func(t *testing.T) {
		now := metav1.Now()
		secret := bootstrapOwnedSecret("token-id.secret")
		secret.DeletionTimestamp = &now
		kube := fake.NewSimpleClientset(secret)
		id := "token-id"
		operator := &fakeAdminTokenOperator{
			tokens: map[string]garage.AdminTokenInfo{
				id: {ID: &id, Name: "garage-controller-test-uid-1-0123456789abcdef", Scope: slices.Clone(requiredAdminTokenScopes)},
			},
			revokeErr: errors.New("garage unavailable"),
		}

		// Failed revocation must keep the cleanup finalizer intact.
		err := ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
		if err == nil || !strings.Contains(err.Error(), "revoke Garage admin tokens") {
			t.Fatalf("failed revocation error = %v", err)
		}
		got, getErr := kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if getErr != nil || !slices.Contains(got.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("finalizer removed despite failed revocation: %v %#v", getErr, got)
		}

		// Once Garage revocation succeeds, bootstrap revokes the token and removes the finalizer.
		operator.revokeErr = nil
		err = ensureAdminToken(t.Context(), kube.CoreV1().Secrets("operator"), bootstrapTestOptions(), operator)
		if err == nil || !strings.Contains(err.Error(), "is being deleted") {
			t.Fatalf("terminating Secret error = %v", err)
		}
		if len(operator.tokens) != 0 || !slices.Equal(operator.revokedIDs, []string{id}) {
			t.Fatalf("tokens=%#v revoked=%v, want revoked %q", operator.tokens, operator.revokedIDs, id)
		}
		got, getErr = kube.CoreV1().Secrets("operator").Get(t.Context(), "garage-admin", metav1.GetOptions{})
		if getErr != nil || slices.Contains(got.Finalizers, BootstrapTokenCleanupFinalizer) {
			t.Fatalf("finalizer not removed after revocation: %v %#v", getErr, got)
		}
	})
}
