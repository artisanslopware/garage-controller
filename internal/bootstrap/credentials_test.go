package bootstrap

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/artisanslopware/garage-controller/internal/config"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func credentialConfig() config.Config {
	return config.Config{
		AdminSecretName: "garage-admin", AdminSecretKey: "GARAGE_ADMIN_TOKEN",
		AdminSecretNamespace: "operator", BootstrapRelease: "release",
	}
}

func externalCredentialConfig() config.Config {
	return config.Config{
		AdminSecretName: "external-admin", AdminSecretKey: "ADMIN_TOKEN",
		AdminSecretNamespace: "operator",
	}
}

func TestControllerTokenUsesStaticCredentialWithoutKubernetes(t *testing.T) {
	cfg := config.Config{GarageAdminToken: "static"}
	var available string
	if err := SupplyCredential(t.Context(), nil, cfg, func(cred AdminCredential) error { available = cred.Token; return nil }, nil); err != nil {
		t.Fatal(err)
	}
	if available != cfg.GarageAdminToken {
		t.Fatal("wrong static credential")
	}
}

func TestGeneratedToken(t *testing.T) {
	cfg := credentialConfig()
	for _, tc := range []struct {
		name    string
		change  func(*corev1.Secret)
		want    string
		wantErr bool
	}{
		{"bound", func(*corev1.Secret) {}, "token-id.secret", false},
		{"reserved", func(s *corev1.Secret) {
			delete(s.Annotations, bootstrapTokenIDAnnotation)
			s.Data = nil
		}, "", false},
		{"deleting", func(s *corev1.Secret) { now := metav1.Now(); s.DeletionTimestamp = &now }, "", false},
		{"wrong namespace", func(s *corev1.Secret) { s.Annotations[bootstrapReleaseNamespaceAnnotation] = "other" }, "", true},
		{"wrong release", func(s *corev1.Secret) { s.Annotations[bootstrapReleaseNameAnnotation] = "other" }, "", true},
		{"broken binding", func(s *corev1.Secret) { s.Annotations[bootstrapTokenIDAnnotation] = "wrong" }, "", true},
		{"missing token", func(s *corev1.Secret) { s.Data = nil }, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret := bootstrapOwnedSecret("token-id.secret")
			tc.change(secret)
			got, err := generatedToken(secret, cfg)
			if got.Token != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("unexpected credential result, err = %v", err)
			}
		})
	}
}

func TestWatchCredentialActivatesOnPublicationAndStopsOnTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := credentialConfig()
	kube := fake.NewSimpleClientset()
	token := make(chan string, 2)
	done := make(chan error, 1)
	go func() {
		done <- WatchCredential(ctx, kube, cfg, func(value AdminCredential) error {
			select {
			case token <- value.Token:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, nil)
	}()
	select {
	case got := <-token:
		if got != "" {
			t.Fatal("unexpected initial credential")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	secrets := kube.CoreV1().Secrets(cfg.AdminSecretNamespace)
	secret, err := secrets.Create(ctx, bootstrapOwnedSecret(""), metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	secret.Data[cfg.AdminSecretKey] = []byte("token-id.secret")
	secret.Annotations[bootstrapTokenIDAnnotation] = "token-id"
	secret.ResourceVersion = "2"
	secret, err = secrets.Update(ctx, secret, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-token:
		if got != "token-id.secret" {
			t.Fatal("wrong credential")
		}
	case err := <-done:
		t.Fatalf("watch exited: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	secret.Annotations[bootstrapReleaseNameAnnotation] = "other"
	secret.ResourceVersion = "3"
	if _, err := secrets.Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrCredentialChanged) {
		t.Fatalf("watch result = %v", err)
	}
	for _, action := range kube.Actions() {
		var selector string
		switch a := action.(type) {
		case clienttesting.ListAction:
			selector = a.GetListRestrictions().Fields.String()
		case clienttesting.WatchAction:
			selector = a.GetWatchRestrictions().Fields.String()
		default:
			continue
		}
		if action.GetNamespace() != cfg.AdminSecretNamespace || selector != "metadata.name="+cfg.AdminSecretName {
			t.Fatalf("unexpected scope: %s %s", action.GetNamespace(), selector)
		}
	}
}

func TestWatchCredentialPropagatesReadFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret("token-id.secret"))
	kube.PrependReactor("get", "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("secrets"), "garage-admin", errors.New("denied"))
	})
	err := WatchCredential(ctx, kube, credentialConfig(), func(AdminCredential) error { return errors.New("unexpected observation") }, nil)
	if !apierrors.IsForbidden(err) {
		t.Fatalf("watch result = %v", err)
	}
}

func TestWatchCredentialReobservesDeletionAfterExpiredWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg := credentialConfig()
	kube := fake.NewSimpleClientset(bootstrapOwnedSecret("token-id.secret"))
	stream := watch.NewRaceFreeFake()
	kube.PrependWatchReactor("secrets", func(clienttesting.Action) (bool, watch.Interface, error) {
		if stream.IsStopped() {
			return false, nil, nil
		}
		return true, stream, nil
	})
	available := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- WatchCredential(ctx, kube, cfg, func(cred AdminCredential) error {
			if cred.Token != "" {
				available <- cred.Token
			}
			return nil
		}, nil)
	}()
	select {
	case <-available:
	case err := <-done:
		t.Fatalf("watch exited: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The API commits the deletion without delivering its event on this stream.
	if err := kube.CoreV1().Secrets(cfg.AdminSecretNamespace).Delete(ctx, cfg.AdminSecretName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	stream.Action(watch.Bookmark, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "2"}})
	stream.Error(&metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired})
	stream.Stop()
	if err := <-done; !errors.Is(err, ErrCredentialChanged) {
		t.Fatalf("watch result = %v", err)
	}
}

func TestWatchCredentialInitialObservation(t *testing.T) {
	cfg := credentialConfig()
	foreign := bootstrapOwnedSecret("token-id.secret")
	foreign.Annotations[bootstrapReleaseNameAnnotation] = "other"
	for _, tc := range []struct {
		name   string
		secret *corev1.Secret
		want   string
	}{
		{"foreign", foreign, ""},
		{"reserved", bootstrapOwnedSecret(""), ""},
		{"invalid binding", bootstrapOwnedSecret("other-id.secret"), ""},
		{"published", bootstrapOwnedSecret("token-id.secret"), "token-id.secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			kube := fake.NewSimpleClientset(tc.secret)
			stop := errors.New("stop observation")
			err := WatchCredential(ctx, kube, cfg, func(cred AdminCredential) error {
				if cred.Token != tc.want {
					t.Error("unexpected initial credential")
				}
				return stop
			}, nil)
			if !errors.Is(err, stop) {
				t.Fatal(err)
			}
		})
	}
}

func TestExternalToken(t *testing.T) {
	now := metav1.Now()
	for _, tc := range []struct {
		name    string
		secret  *corev1.Secret
		want    string
		wantErr bool
	}{
		{
			name:   "plain secret without bootstrap annotations",
			secret: &corev1.Secret{Data: map[string][]byte{"ADMIN_TOKEN": []byte("ext-secret")}},
			want:   "ext-secret",
		},
		{
			name:    "missing key",
			secret:  &corev1.Secret{Data: map[string][]byte{"OTHER": []byte("ext-secret")}},
			wantErr: true,
		},
		{
			name:    "whitespace only key",
			secret:  &corev1.Secret{Data: map[string][]byte{"ADMIN_TOKEN": []byte("  \n")}},
			wantErr: true,
		},
		{
			name:   "deleting secret",
			secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}, Data: map[string][]byte{"ADMIN_TOKEN": []byte("ext-secret")}},
			want:   "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := externalToken(tc.secret, "ADMIN_TOKEN")
			if got != tc.want || (err != nil) != tc.wantErr {
				t.Fatalf("externalToken() = (%q, %v), want (%q, wantErr=%v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestWatchExternalCredentialActivatesAndRotatesReadOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := externalCredentialConfig()
	kube := fake.NewSimpleClientset()
	token := make(chan string, 2)
	done := make(chan error, 1)
	go func() {
		done <- WatchCredential(ctx, kube, cfg, func(value AdminCredential) error {
			select {
			case token <- value.Token:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, nil)
	}()

	// Initial observation sees absent Secret and yields "".
	select {
	case got := <-token:
		if got != "" {
			t.Fatalf("initial token = %q, want empty", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	secrets := kube.CoreV1().Secrets(cfg.AdminSecretNamespace)
	secret, err := secrets.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.AdminSecretName,
			Namespace: cfg.AdminSecretNamespace,
		},
		Data: map[string][]byte{cfg.AdminSecretKey: []byte("external-v1")},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-token:
		if got != "external-v1" {
			t.Fatalf("observed token = %q, want external-v1", got)
		}
	case err := <-done:
		t.Fatalf("watch exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Rotating the external Secret triggers ErrCredentialChanged.
	secret.Data[cfg.AdminSecretKey] = []byte("external-v2")
	secret.ResourceVersion = "2"
	if _, err := secrets.Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrCredentialChanged) {
		t.Fatalf("watch result = %v, want %v", err, ErrCredentialChanged)
	}

	// Verify strictly read-only, metadata.name-scoped access (ignoring the test's own create/update).
	for _, action := range kube.Actions() {
		switch a := action.(type) {
		case clienttesting.ListAction:
			if action.GetNamespace() != cfg.AdminSecretNamespace || a.GetListRestrictions().Fields.String() != "metadata.name="+cfg.AdminSecretName {
				t.Fatalf("unexpected list scope: %s %s", action.GetNamespace(), a.GetListRestrictions().Fields.String())
			}
		case clienttesting.WatchAction:
			if action.GetNamespace() != cfg.AdminSecretNamespace || a.GetWatchRestrictions().Fields.String() != "metadata.name="+cfg.AdminSecretName {
				t.Fatalf("unexpected watch scope: %s %s", action.GetNamespace(), a.GetWatchRestrictions().Fields.String())
			}
		case clienttesting.PatchAction, clienttesting.DeleteAction:
			t.Fatalf("unexpected write action %s", action.GetVerb())
		}
	}
}

func TestWatchCredentialDetectsReplacementWithIdenticalToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	cfg := config.Config{
		AdminSecretName:      "external-admin",
		AdminSecretKey:       "ADMIN_TOKEN",
		AdminSecretNamespace: "operator",
	}
	original := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.AdminSecretName,
			Namespace: cfg.AdminSecretNamespace,
			UID:       "uid-1",
		},
		Data: map[string][]byte{cfg.AdminSecretKey: []byte("same-token")},
	}
	kube := fake.NewSimpleClientset(original)

	available := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- WatchCredential(ctx, kube, cfg, func(cred AdminCredential) error {
			if cred.Token != "" {
				available <- cred.Token
			}
			return nil
		}, nil)
	}()

	select {
	case got := <-available:
		if got != "same-token" {
			t.Fatalf("observed token = %q, want same-token", got)
		}
	case err := <-done:
		t.Fatalf("watch exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	secrets := kube.CoreV1().Secrets(cfg.AdminSecretNamespace)
	if err := secrets.Delete(ctx, cfg.AdminSecretName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := original.DeepCopy()
	replacement.UID = "uid-2"
	if _, err := secrets.Create(ctx, replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrCredentialChanged) {
		t.Fatalf("watch result = %v, want %v", err, ErrCredentialChanged)
	}
}
