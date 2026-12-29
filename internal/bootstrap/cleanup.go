package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/internal/garage"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
)

var errTokenIdentity = errors.New("bootstrap token identity mismatch")

type cleanupTokenRevoker func(ctx context.Context, state bootstrapSecretState) error

// RunCleanup executes the cleanup subcommand to revoke bootstrap tokens and delete the generated Secret.
func RunCleanup(ctx context.Context, args []string) error {
	options, err := parseHookOptions("cleanup", args)
	if err != nil {
		return err
	}
	namespace, name := options.OperatorNamespace, options.SecretName
	cfg, err := kubeconfig.GetConfig()
	if err != nil {
		return fmt.Errorf("configure client for Secret %s/%s: Kubernetes configuration unavailable", namespace, name)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("configure client for Secret %s/%s: invalid configuration", namespace, name)
	}
	ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	if err := cleanupSecret(ctx, client.CoreV1().Secrets(namespace), options, time.Second, func(ctx context.Context, state bootstrapSecretState) error {
		operator, err := bootstrapOperator(ctx, client, cfg, options)
		if err != nil {
			return err
		}
		return revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow())
	}); err != nil {
		return err
	}
	if options.BootstrapPrefix != "" {
		return cleanupBootstrapRBAC(ctx, client, options, time.Second)
	}
	return nil
}

type cleanupRevocationState struct {
	uid            types.UID
	phase          tokenPhase
	tokenID        string
	pendingAttempt string
	attempts       string
	pendingSince   time.Time
}

func revocationState(state bootstrapSecretState) cleanupRevocationState {
	return cleanupRevocationState{
		uid:            state.UID,
		phase:          state.Phase,
		tokenID:        state.TokenID,
		pendingAttempt: state.PendingAttempt,
		attempts:       strings.Join(state.Attempts, ","),
		pendingSince:   state.PendingSince.UTC(),
	}
}

func cleanupSecret(ctx context.Context, secrets core.SecretInterface, options bootstrapOptions, interval time.Duration, revoke cleanupTokenRevoker) error {
	namespace, name := options.OperatorNamespace, options.SecretName
	var targetUID types.UID
	var revoked cleanupRevocationState
	var finalized bool
	operation := "get"
	err := wait.PollUntilContextCancel(ctx, interval, true, func(ctx context.Context) (bool, error) {
		secret, err := secrets.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if targetUID != "" && secret.UID != targetUID {
			return true, nil
		}
		if finalized {
			return false, nil
		}
		state, stateErr := observeBootstrapSecret(secret, options.ReleaseName, options.ReleaseNamespace, options.SecretKey)
		if !state.Owned {
			return true, nil
		}
		if stateErr != nil {
			operation = "revoke bootstrap token for"
			return false, stateErr
		}
		targetUID = secret.UID
		currentRevocation := revocationState(state)
		if state.Phase != tokenPhaseEmpty && revoked != currentRevocation {
			operation = "revoke bootstrap token for"
			if err := revoke(ctx, state); err != nil {
				return false, err
			}
			revoked = currentRevocation
		}
		if secret.DeletionTimestamp.IsZero() {
			operation = "delete"
			err = secrets.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{
				UID: &secret.UID, ResourceVersion: &secret.ResourceVersion,
			}})
			switch {
			case apierrors.IsNotFound(err):
				return true, nil
			case apierrors.IsConflict(err):
				operation = "retry get"
			case err != nil:
				return false, err
			default:
				if !slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
					finalized = true
					operation = "wait for deletion of"
				}
			}
			return false, nil
		}
		if slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
			operation = "release finalizer on"
			_, err := removeBootstrapSecretFinalizer(ctx, secrets, secret)
			switch {
			case apierrors.IsNotFound(err):
				return true, nil
			case apierrors.IsConflict(err) || isJSONPatchTestFailure(err):
				operation = "retry get"
				return false, nil
			case err != nil:
				return false, err
			}
		}
		finalized = true
		operation = "wait for deletion of"
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("%s Secret %s/%s: %s", operation, namespace, name, hookFailureReason(ctx, err))
	}
	return nil
}

func bootstrapHookOwned(meta metav1.ObjectMeta, releaseName, releaseNamespace string) bool {
	if meta.Labels["app.kubernetes.io/instance"] != releaseName || meta.Labels["app.kubernetes.io/managed-by"] != "Helm" {
		return false
	}
	if meta.Annotations[ReleaseNameAnnotation] != releaseName || meta.Annotations[ReleaseNamespaceAnnotation] != releaseNamespace {
		return false
	}
	return slices.Contains(strings.Split(meta.Annotations["helm.sh/hook"], ","), "post-install")
}

func bindingTargetsBootstrapSA(subjects []rbacv1.Subject, saName, releaseNamespace string) bool {
	return len(subjects) == 1 &&
		subjects[0].Kind == "ServiceAccount" &&
		subjects[0].Name == saName &&
		subjects[0].Namespace == releaseNamespace
}

func bindingTargetsRole(ref rbacv1.RoleRef, kind, name string) bool {
	return ref.APIGroup == rbacv1.GroupName && ref.Kind == kind && ref.Name == name
}

func deleteOwnedResource(
	ctx context.Context,
	interval time.Duration,
	kind, target string,
	get func(context.Context) (metav1.ObjectMeta, bool, error),
	del func(context.Context, metav1.DeleteOptions) error,
) error {
	var targetUID types.UID
	var deleting bool
	operation := "get"
	err := wait.PollUntilContextCancel(ctx, interval, true, func(ctx context.Context) (bool, error) {
		meta, owned, err := get(ctx)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if targetUID != "" && meta.UID != targetUID {
			return true, nil
		}
		if deleting {
			return false, nil
		}
		if !owned {
			return true, nil
		}
		targetUID = meta.UID
		if !meta.DeletionTimestamp.IsZero() {
			deleting = true
			operation = "wait for deletion of"
			return false, nil
		}
		operation = "delete"
		err = del(ctx, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{
			UID: &meta.UID, ResourceVersion: &meta.ResourceVersion,
		}})
		switch {
		case apierrors.IsNotFound(err):
			return true, nil
		case apierrors.IsConflict(err):
			operation = "retry get"
			return false, nil
		case err != nil:
			return false, err
		default:
			deleting = true
			operation = "wait for deletion of"
			return false, nil
		}
	})
	if err != nil {
		return fmt.Errorf("%s %s %s: %s", operation, kind, target, hookFailureReason(ctx, err))
	}
	return nil
}

// cleanupBootstrapRBAC removes residual post-install bootstrap RBAC resources
// that can survive partial hook creation failures (such as ResourceQuota rejection).
// Bindings are deleted before their roles and ServiceAccount.
func cleanupBootstrapRBAC(ctx context.Context, client kubernetes.Interface, options bootstrapOptions, interval time.Duration) error {
	prefix := options.BootstrapPrefix
	saName := prefix + "-bootstrap"
	garageRoleName := prefix + "-bootstrap-garage"
	secretRoleName := prefix + "-bootstrap-secret"
	layoutRoleName := prefix + "-bootstrap-layout"

	garageRB := client.RbacV1().RoleBindings(options.GarageNamespace)
	if err := deleteOwnedResource(ctx, interval, "RoleBinding", options.GarageNamespace+"/"+garageRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := garageRB.Get(ctx, garageRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			owned := bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace) &&
				bindingTargetsBootstrapSA(obj.Subjects, saName, options.ReleaseNamespace) &&
				bindingTargetsRole(obj.RoleRef, "Role", garageRoleName)
			return obj.ObjectMeta, owned, nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return garageRB.Delete(ctx, garageRoleName, opts)
		},
	); err != nil {
		return err
	}

	clusterRBs := client.RbacV1().ClusterRoleBindings()
	if err := deleteOwnedResource(ctx, interval, "ClusterRoleBinding", layoutRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := clusterRBs.Get(ctx, layoutRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			owned := bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace) &&
				bindingTargetsBootstrapSA(obj.Subjects, saName, options.ReleaseNamespace) &&
				bindingTargetsRole(obj.RoleRef, "ClusterRole", layoutRoleName)
			return obj.ObjectMeta, owned, nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return clusterRBs.Delete(ctx, layoutRoleName, opts)
		},
	); err != nil {
		return err
	}

	secretRB := client.RbacV1().RoleBindings(options.OperatorNamespace)
	if err := deleteOwnedResource(ctx, interval, "RoleBinding", options.OperatorNamespace+"/"+secretRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := secretRB.Get(ctx, secretRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			owned := bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace) &&
				bindingTargetsBootstrapSA(obj.Subjects, saName, options.ReleaseNamespace) &&
				bindingTargetsRole(obj.RoleRef, "Role", secretRoleName)
			return obj.ObjectMeta, owned, nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return secretRB.Delete(ctx, secretRoleName, opts)
		},
	); err != nil {
		return err
	}

	garageRoles := client.RbacV1().Roles(options.GarageNamespace)
	if err := deleteOwnedResource(ctx, interval, "Role", options.GarageNamespace+"/"+garageRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := garageRoles.Get(ctx, garageRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			return obj.ObjectMeta, bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace), nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return garageRoles.Delete(ctx, garageRoleName, opts)
		},
	); err != nil {
		return err
	}

	clusterRoles := client.RbacV1().ClusterRoles()
	if err := deleteOwnedResource(ctx, interval, "ClusterRole", layoutRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := clusterRoles.Get(ctx, layoutRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			return obj.ObjectMeta, bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace), nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return clusterRoles.Delete(ctx, layoutRoleName, opts)
		},
	); err != nil {
		return err
	}

	secretRoles := client.RbacV1().Roles(options.OperatorNamespace)
	if err := deleteOwnedResource(ctx, interval, "Role", options.OperatorNamespace+"/"+secretRoleName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := secretRoles.Get(ctx, secretRoleName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			return obj.ObjectMeta, bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace), nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return secretRoles.Delete(ctx, secretRoleName, opts)
		},
	); err != nil {
		return err
	}

	serviceAccounts := client.CoreV1().ServiceAccounts(options.OperatorNamespace)
	return deleteOwnedResource(ctx, interval, "ServiceAccount", options.OperatorNamespace+"/"+saName,
		func(ctx context.Context) (metav1.ObjectMeta, bool, error) {
			obj, err := serviceAccounts.Get(ctx, saName, metav1.GetOptions{})
			if err != nil {
				return metav1.ObjectMeta{}, false, err
			}
			return obj.ObjectMeta, bootstrapHookOwned(obj.ObjectMeta, options.ReleaseName, options.ReleaseNamespace), nil
		},
		func(ctx context.Context, opts metav1.DeleteOptions) error {
			return serviceAccounts.Delete(ctx, saName, opts)
		},
	)
}

func hookFailureReason(ctx context.Context, err error) string {
	var status apierrors.APIStatus
	var apiErr *garage.APIError
	switch {
	case ctx.Err() != nil:
		return ctx.Err().Error()
	case errors.Is(err, errTokenIdentity):
		return errTokenIdentity.Error()
	case errors.Is(err, errPendingTokenUnconfirmed):
		return errPendingTokenUnconfirmed.Error()
	case errors.Is(err, garage.ErrAdminTokenOwnershipMismatch):
		return garage.ErrAdminTokenOwnershipMismatch.Error()
	case errors.Is(err, errGaragePodUnavailable):
		return errGaragePodUnavailable.Error()
	case errors.Is(err, errAmbiguousGaragePod):
		return errAmbiguousGaragePod.Error()
	case errors.As(err, &status):
		return fmt.Sprintf("HTTP %d", status.Status().Code)
	case errors.As(err, &apiErr) && apiErr.StatusCode != 0:
		return fmt.Sprintf("Garage HTTP %d", apiErr.StatusCode)
	}
	return "request failed"
}
