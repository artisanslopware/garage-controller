package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/artisanslopware/garage-controller/internal/config"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// ErrCredentialChanged indicates that the active admin credential changed or disappeared.
var ErrCredentialChanged = errors.New("admin credential changed")

// AdminCredential is a verified admin bearer token observed from config or a Kubernetes Secret.
type AdminCredential struct {
	Token     string
	SecretUID types.UID
	TokenID   string
}

// VerifyGeneratedTokenIdentity verifies that Garage's token metadata belongs to this generated Secret.
// For static or external credentials (where SecretUID is empty), it returns true.
func (c AdminCredential) VerifyGeneratedTokenIdentity(info garage.AdminTokenInfo) bool {
	if c.SecretUID == "" {
		return true
	}
	_, _, validName := parseBootstrapTokenAttempt(c.SecretUID, info.Name)
	return info.ID != nil && *info.ID == c.TokenID && validName
}

// SupplyCredential delivers either a static admin token or a live-watched admin Secret (generated or external).
func SupplyCredential(ctx context.Context, kubeConfig *rest.Config, cfg config.Config, observe func(AdminCredential) error, logger *slog.Logger) error {
	if cfg.AdminSecretName == "" {
		return observe(AdminCredential{Token: cfg.GarageAdminToken})
	}
	kube, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		return err
	}
	return WatchCredential(ctx, kube, cfg, observe, logger)
}

func generatedToken(secret *corev1.Secret, cfg config.Config) (AdminCredential, error) {
	state, err := observeBootstrapSecret(secret, cfg.BootstrapRelease, cfg.AdminSecretNamespace, cfg.AdminSecretKey)
	if !state.Owned {
		return AdminCredential{}, errors.New("admin Secret belongs to another release")
	}
	if state.Deleting {
		return AdminCredential{}, nil
	}
	if err != nil {
		return AdminCredential{}, errors.New("admin Secret has an invalid token binding")
	}
	if state.Phase == tokenPhasePublished {
		return AdminCredential{
			Token:     state.Token,
			SecretUID: state.UID,
			TokenID:   state.TokenID,
		}, nil
	}
	return AdminCredential{}, nil
}

func externalToken(secret *corev1.Secret, key string) (string, error) {
	if !secret.DeletionTimestamp.IsZero() {
		return "", nil
	}
	token := string(secret.Data[key])
	if strings.TrimSpace(token) == "" {
		return "", errors.New("external admin Secret is missing a non-empty token")
	}
	return token, nil
}

func extractAdminToken(secret *corev1.Secret, cfg config.Config) (AdminCredential, error) {
	if cfg.BootstrapRelease != "" {
		return generatedToken(secret, cfg)
	}
	token, err := externalToken(secret, cfg.AdminSecretKey)
	if err != nil {
		return AdminCredential{}, err
	}
	return AdminCredential{Token: token}, nil
}

// WatchCredential watches the configured admin Secret and observes live reads.
// The informer signals changes. Only a live read can authorize using the credential.
func WatchCredential(ctx context.Context, kube kubernetes.Interface, cfg config.Config, observe func(AdminCredential) error, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	selector := fields.OneTermEqualSelector("metadata.name", cfg.AdminSecretName).String()
	informer := coreinformers.NewFilteredSecretInformer(kube, cfg.AdminSecretNamespace, 0, nil, func(opts *metav1.ListOptions) {
		opts.FieldSelector = selector
	})
	changed := make(chan struct{}, 1)
	notify := func(any) {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    notify,
		UpdateFunc: func(_, obj any) { notify(obj) },
		DeleteFunc: notify,
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		informer.RunWithContext(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return ctx.Err()
	}
	// An initially absent Secret produces no add event.
	notify(nil)

	secrets := kube.CoreV1().Secrets(cfg.AdminSecretNamespace)
	var active AdminCredential
	var activeUID types.UID
	var initialized bool
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
		secret, err := secrets.Get(ctx, cfg.AdminSecretName, metav1.GetOptions{})
		var credential AdminCredential
		var uid types.UID
		switch {
		case err == nil:
			credential, err = extractAdminToken(secret, cfg)
			if err != nil && active.Token == "" {
				logger.Warn("waiting for a valid admin Secret", "error", err)
			} else if err == nil {
				uid = secret.UID
			}
		case !apierrors.IsNotFound(err):
			return fmt.Errorf("read admin Secret: %w", err)
		}
		if initialized && active == credential && activeUID == uid {
			continue
		}
		if active.Token != "" {
			// A controller manager cannot be restarted. Let Kubernetes start a fresh process.
			return ErrCredentialChanged
		}
		if err := observe(credential); err != nil {
			return err
		}
		active = credential
		activeUID = uid
		initialized = true
	}
}
