package bootstrap

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
	"github.com/artisanslopware/garage-controller/internal/persistence"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
)

var requiredAdminTokenScopes = []string{
	"GetBucketInfo",
	"CreateBucket",
	"UpdateBucket",
	"AddBucketAlias",
	"RemoveBucketAlias",
	"DeleteBucket",
	"GetKeyInfo",
	"ImportKey",
	"UpdateKey",
	"DeleteKey",
	"AllowBucketKey",
	"DenyBucketKey",
	"GetClusterStatus",
	"PreviewClusterLayoutChanges",
	"GetClusterLayout",
	"UpdateClusterLayout",
	"ApplyClusterLayout",
}

// RequiredAdminTokenScopes returns the Garage Admin API scopes required by the controller.
func RequiredAdminTokenScopes() []string {
	return slices.Clone(requiredAdminTokenScopes)
}

// MissingAdminTokenScopes returns any required Garage Admin API scopes absent from existing.
func MissingAdminTokenScopes(existing []string) []string {
	return missingAdminTokenScopes(existing, requiredAdminTokenScopes)
}

const (
	// TokenIDAnnotation records the published Garage admin token ID bound to a generated Secret.
	TokenIDAnnotation = "garage.artisanslopware.github.io/bootstrap-token-id"
	// ReleaseNameAnnotation records the Helm release owning a generated admin Secret.
	ReleaseNameAnnotation = "garage.artisanslopware.github.io/bootstrap-release-name"
	// ReleaseNamespaceAnnotation records the Helm release namespace owning a generated admin Secret.
	ReleaseNamespaceAnnotation = "garage.artisanslopware.github.io/bootstrap-release-namespace"
	// BootstrapTokenCleanupFinalizer retains a generated admin Secret until its Garage tokens are revoked.
	BootstrapTokenCleanupFinalizer       = "garage.artisanslopware.github.io/bootstrap-token-cleanup"
	bootstrapTokenIDAnnotation           = TokenIDAnnotation
	bootstrapTokenPendingAnnotation      = "garage.artisanslopware.github.io/bootstrap-token-pending"
	bootstrapTokenAttemptsAnnotation     = "garage.artisanslopware.github.io/bootstrap-token-attempts"
	bootstrapTokenPendingSinceAnnotation = "garage.artisanslopware.github.io/bootstrap-token-pending-since"
	bootstrapReleaseNameAnnotation       = ReleaseNameAnnotation
	bootstrapReleaseNamespaceAnnotation  = ReleaseNamespaceAnnotation
	// Matches the bootstrap Job activeDeadlineSeconds (180s) so cleanup preserves Secret identity while a creation may still commit.
	pendingTokenCleanupGracePeriod = 3 * time.Minute
)

var (
	bootstrapNow               = time.Now
	errPendingTokenUnconfirmed = errors.New("pending bootstrap token creation is still unresolved")
)

type bootstrapOptions struct {
	OperatorNamespace string
	SecretName        string
	SecretKey         string
	GarageNamespace   string
	GarageSelector    string
	GarageContainer   string
	AdminEndpoint     string
	ReleaseName       string
	ReleaseNamespace  string
	BootstrapPrefix   string
	LayoutZone        string
	LayoutCapacity    string
	RecoveryOnly      bool
}

type adminTokenOperator interface {
	ListAdminTokens(context.Context) ([]garage.AdminTokenInfo, error)
	GetAdminTokenInfo(context.Context, string) (garage.AdminTokenInfo, error)
	CreateAdminToken(context.Context, string, []string) (garage.CreatedAdminToken, error)
	RevokeAdminToken(context.Context, string, string) error
}

type adminTokenBearerVerifier interface {
	VerifyAdminToken(context.Context, string) (garage.AdminTokenInfo, error)
}

// RunBootstrap executes the bootstrap subcommand to initialize the first layout and provision the admin Secret.
func RunBootstrap(ctx context.Context, args []string) error {
	options, err := parseHookOptions("bootstrap", args)
	if err != nil {
		return err
	}
	config, err := kubeconfig.GetConfig()
	if err != nil {
		return errors.New("bootstrap requires Kubernetes configuration")
	}
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		return errors.New("bootstrap could not configure the Kubernetes client")
	}
	if err := WaitForCRDs(ctx, config, "garagelayouts"); err != nil {
		return err
	}
	operator, err := bootstrapOperator(ctx, kube, config, options)
	if err != nil {
		return fmt.Errorf("locate Garage Pod: %s", hookFailureReason(ctx, err))
	}
	apiScheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(apiScheme); err != nil {
		return fmt.Errorf("configure GarageLayout API scheme: %w", err)
	}
	apiClient, err := client.New(config, client.Options{Scheme: apiScheme})
	if err != nil {
		return fmt.Errorf("configure Kubernetes API client: %w", err)
	}
	provisionToken, err := runBootstrapLayout(ctx, apiClient, operator, options)
	if err != nil {
		return err
	}
	if !provisionToken {
		return nil
	}
	return ensureAdminToken(ctx, kube.CoreV1().Secrets(options.OperatorNamespace), options, operator)
}

func parseHookOptions(command string, args []string) (bootstrapOptions, error) {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	options := bootstrapOptions{
		OperatorNamespace: os.Getenv("GARAGE_BOOTSTRAP_OPERATOR_NAMESPACE"),
		SecretName:        os.Getenv("GARAGE_BOOTSTRAP_SECRET_NAME"),
		SecretKey:         os.Getenv("GARAGE_BOOTSTRAP_SECRET_KEY"),
		GarageNamespace:   os.Getenv("GARAGE_BOOTSTRAP_GARAGE_NAMESPACE"),
		GarageSelector:    os.Getenv("GARAGE_BOOTSTRAP_GARAGE_SELECTOR"),
		GarageContainer:   envOrDefault("GARAGE_BOOTSTRAP_GARAGE_CONTAINER", "garage"),
		ReleaseName:       os.Getenv("GARAGE_BOOTSTRAP_RELEASE_NAME"),
		ReleaseNamespace:  os.Getenv("GARAGE_BOOTSTRAP_RELEASE_NAMESPACE"),
	}
	flags.StringVar(&options.OperatorNamespace, "operator-namespace", options.OperatorNamespace, "operator namespace")
	flags.StringVar(&options.SecretName, "secret-name", options.SecretName, "admin token Secret name")
	flags.StringVar(&options.SecretKey, "secret-key", options.SecretKey, "admin token Secret key")
	flags.StringVar(&options.GarageNamespace, "garage-namespace", options.GarageNamespace, "Garage namespace")
	flags.StringVar(&options.GarageSelector, "garage-selector", options.GarageSelector, "Garage Pod selector")
	flags.StringVar(&options.GarageContainer, "garage-container", options.GarageContainer, "Garage container name")
	flags.StringVar(&options.ReleaseName, "release-name", options.ReleaseName, "Helm release name")
	flags.StringVar(&options.ReleaseNamespace, "release-namespace", options.ReleaseNamespace, "Helm release namespace")
	if command == "bootstrap" {
		flags.StringVar(&options.AdminEndpoint, "admin-endpoint", os.Getenv("GARAGE_BOOTSTRAP_ADMIN_ENDPOINT"), "Garage Admin API endpoint")
		flags.StringVar(&options.LayoutZone, "layout-zone", os.Getenv("GARAGE_BOOTSTRAP_LAYOUT_ZONE"), "first-layout zone")
		flags.StringVar(&options.LayoutCapacity, "layout-capacity", os.Getenv("GARAGE_BOOTSTRAP_LAYOUT_CAPACITY"), "first-layout storage capacity")
		flags.BoolVar(&options.RecoveryOnly, "recovery-only", envBool("GARAGE_BOOTSTRAP_RECOVERY_ONLY"), "recover a pending bootstrap layout intent")
	}
	if command == "cleanup" {
		flags.StringVar(&options.BootstrapPrefix, "bootstrap-prefix", os.Getenv("GARAGE_BOOTSTRAP_PREFIX"), "bootstrap RBAC resource name prefix")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			flags.SetOutput(os.Stderr)
			flags.Usage()
		}
		return bootstrapOptions{}, err
	}
	if flags.NArg() != 0 {
		return bootstrapOptions{}, fmt.Errorf("%s does not accept positional arguments", command)
	}
	required := map[string]string{
		"Garage namespace": options.GarageNamespace,
		"Garage selector":  options.GarageSelector,
	}
	if !options.RecoveryOnly {
		for name, value := range map[string]string{
			"operator namespace": options.OperatorNamespace,
			"Secret name":        options.SecretName,
			"Secret key":         options.SecretKey,
			"release name":       options.ReleaseName,
			"release namespace":  options.ReleaseNamespace,
		} {
			required[name] = value
		}
		if command == "bootstrap" {
			required["admin endpoint"] = options.AdminEndpoint
		}
	}
	for name, value := range required {
		if value == "" {
			return bootstrapOptions{}, fmt.Errorf("%s %s is required", command, name)
		}
	}
	if _, err := labels.Parse(options.GarageSelector); err != nil {
		return bootstrapOptions{}, fmt.Errorf("%s Garage selector is invalid", command)
	}
	if options.AdminEndpoint != "" {
		parsed, err := garage.ParseEndpointURL(options.AdminEndpoint)
		if err != nil {
			return bootstrapOptions{}, fmt.Errorf("bootstrap admin endpoint is invalid: %w", err)
		}
		options.AdminEndpoint = parsed.String()
	}
	if (options.LayoutZone == "") != (options.LayoutCapacity == "") {
		return bootstrapOptions{}, errors.New("bootstrap layout zone and capacity must be supplied together")
	}
	if options.LayoutCapacity != "" {
		quantity, err := resource.ParseQuantity(options.LayoutCapacity)
		if err != nil {
			return bootstrapOptions{}, fmt.Errorf("bootstrap layout capacity is invalid")
		}
		if _, err := layoutdomain.QuantityBytes(&quantity); err != nil {
			return bootstrapOptions{}, fmt.Errorf("bootstrap layout capacity is invalid: %w", err)
		}
	}
	return options, nil
}

func envBool(name string) bool {
	value, err := strconv.ParseBool(os.Getenv(name))
	return err == nil && value
}

func envOrDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func bootstrapOperator(ctx context.Context, kube kubernetes.Interface, config *rest.Config, options bootstrapOptions) (*garage.ExecLayoutClient, error) {
	pod, container, err := findRunningGarageContainer(ctx, kube, options)
	if err != nil {
		return nil, err
	}
	runner := &PodExecRunner{
		Client:    kube,
		Config:    config,
		Namespace: options.GarageNamespace,
		Pod:       pod,
		Container: container,
	}
	return garage.NewExecLayoutClient(runner, "/garage"), nil
}

var (
	errGaragePodUnavailable = errors.New("no running Garage Pod container became available")
	errAmbiguousGaragePod   = errors.New("multiple running Garage Pods matched selector")
)

func findRunningGarageContainer(ctx context.Context, kube kubernetes.Interface, options bootstrapOptions) (string, string, error) {
	return findRunningGarageContainerWithTimeout(ctx, kube, options, time.Second, 120*time.Second)
}

func findRunningGarageContainerWithTimeout(ctx context.Context, kube kubernetes.Interface, options bootstrapOptions, interval, timeout time.Duration) (string, string, error) {
	var podName, containerName string
	lastMatchCount := 0
	err := wait.PollUntilContextTimeout(ctx, interval, timeout, true, func(ctx context.Context) (bool, error) {
		pods, err := kube.CoreV1().Pods(options.GarageNamespace).List(ctx, metav1.ListOptions{LabelSelector: options.GarageSelector})
		if err != nil {
			return false, err
		}
		matches := 0
		matchedPod := ""
		for _, pod := range pods.Items {
			if pod.Status.Phase != corev1.PodRunning || !pod.DeletionTimestamp.IsZero() {
				continue
			}
			for _, container := range pod.Status.ContainerStatuses {
				if container.Name == options.GarageContainer && container.State.Running != nil {
					matches++
					matchedPod = pod.Name
					break
				}
			}
		}
		lastMatchCount = matches
		if matches == 1 {
			podName, containerName = matchedPod, options.GarageContainer
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			if lastMatchCount > 1 {
				return "", "", errAmbiguousGaragePod
			}
			return "", "", errGaragePodUnavailable
		}
		return "", "", err
	}
	return podName, containerName, nil
}

func ensureBootstrapSecretFinalizer(ctx context.Context, secrets core.SecretInterface, secret *corev1.Secret) (*corev1.Secret, error) {
	if slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
		return secret, nil
	}
	patch, err := newSecretPatch(secret).addFinalizer(BootstrapTokenCleanupFinalizer).marshal()
	if err != nil {
		return nil, err
	}
	return secrets.Patch(ctx, secret.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
}

func removeBootstrapSecretFinalizer(ctx context.Context, secrets core.SecretInterface, secret *corev1.Secret) (*corev1.Secret, error) {
	if !slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
		return secret, nil
	}
	patch, err := newSecretPatch(secret).removeFinalizer(BootstrapTokenCleanupFinalizer).marshal()
	if err != nil {
		return nil, err
	}
	return secrets.Patch(ctx, secret.Name, types.JSONPatchType, patch, metav1.PatchOptions{})
}

func ensureAdminToken(ctx context.Context, secrets core.SecretInterface, options bootstrapOptions, operator adminTokenOperator) error {
	secret, err := secrets.Get(ctx, options.SecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Reserve the destination with a cleanup finalizer before asking Garage for a one-time bearer secret.
		secret, err = secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:       options.SecretName,
				Finalizers: []string{BootstrapTokenCleanupFinalizer},
				Annotations: map[string]string{
					bootstrapReleaseNameAnnotation:      options.ReleaseName,
					bootstrapReleaseNamespaceAnnotation: options.ReleaseNamespace,
				},
			},
			Type: corev1.SecretTypeOpaque,
		}, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("open Secret %s: %w", options.SecretName, err)
	}
	state, stateErr := observeBootstrapSecret(secret, options.ReleaseName, options.ReleaseNamespace, options.SecretKey)
	if !state.Owned {
		return fmt.Errorf("secret %s already exists and is not owned by this release", options.SecretName)
	}
	if state.UID == "" {
		return fmt.Errorf("secret %s has no UID", options.SecretName)
	}
	if state.Deleting {
		if stateErr != nil {
			return tokenRepairError(options.SecretName)
		}
		if state.Phase != tokenPhaseEmpty {
			if err := revokeBootstrapTokensForCleanup(ctx, operator, state, bootstrapNow()); err != nil {
				return fmt.Errorf("revoke Garage admin tokens for terminating Secret %s: %w", options.SecretName, err)
			}
		}
		if _, err := removeBootstrapSecretFinalizer(ctx, secrets, secret); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("release cleanup finalizer on terminating Secret %s: %w", options.SecretName, err)
		}
		return fmt.Errorf("secret %s is being deleted", options.SecretName)
	}
	if stateErr != nil {
		return tokenRepairError(options.SecretName)
	}

	if state.Phase == tokenPhasePublished {
		return verifyAndReconcilePublishedToken(ctx, secrets, secret, state, options, operator)
	}

	if state.Immutable {
		return fmt.Errorf("empty Secret %s is immutable", secret.Name)
	}
	if !slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
		secret, err = ensureBootstrapSecretFinalizer(ctx, secrets, secret)
		if err != nil {
			return fmt.Errorf("attach cleanup finalizer to Secret %s: %w", options.SecretName, err)
		}
		state.ResourceVersion = secret.ResourceVersion
	}
	plan, err := decideSlotReservation(state)
	if err != nil {
		return tokenRepairError(options.SecretName)
	}
	var unresolvedPrior []string
	if plan.checkCollision {
		tokens, err := operator.ListAdminTokens(ctx)
		if err != nil {
			return fmt.Errorf("list Garage admin tokens: %w", err)
		}
		for _, existing := range tokens {
			if isSecretTokenNameCollision(state.UID, existing.Name) {
				return fmt.Errorf("reserve Garage admin token for Secret %s: %w", options.SecretName, garage.ErrAdminTokenOwnershipMismatch)
			}
		}
	}
	if plan.fencePending {
		// Reject known ownership conflicts or newer generations before fencing the Secret.
		tokens, err := operator.ListAdminTokens(ctx)
		if err != nil {
			return fmt.Errorf("list Garage admin tokens: %w", err)
		}
		if _, err := classifySupersededAdminTokens(tokens, state.UID, plan.maxPriorGen, state.Attempts, "", plan.maxPriorGen); err != nil {
			return fmt.Errorf("reserve Garage admin token for Secret %s: %w", options.SecretName, err)
		}
		// Fence the prior pending attempt so it cannot publish while its orphans are revoked, without adding a new attempt yet.
		fencePatch, err := newSecretPatch(secret).
			testAnnotation(bootstrapTokenPendingAnnotation, state.PendingAttempt).
			removeAnnotation(bootstrapTokenPendingAnnotation).
			marshal()
		if err != nil {
			return err
		}
		secret, err = secrets.Patch(ctx, secret.Name, types.JSONPatchType, fencePatch, metav1.PatchOptions{})
		if err != nil {
			return fmt.Errorf("fence pending token slot in Secret %s: %w", options.SecretName, err)
		}
	}
	if plan.revokePriorOrphan {
		revoked, err := revokeSupersededAdminTokens(ctx, operator, state.UID, plan.maxPriorGen, state.Attempts, "", plan.maxPriorGen)
		if err != nil {
			return fmt.Errorf("revoke unrecorded Garage admin token for Secret %s: %w", options.SecretName, err)
		}
		unresolvedPrior = remainingAttempts(state.Attempts, revoked)
	}
	attemptID, err := newBootstrapAttemptID(plan.nextGen)
	if err != nil {
		return err
	}
	reservedAttempts := append(slices.Clone(unresolvedPrior), attemptID)
	now := bootstrapNow()
	// Atomically record the new attempt only right before creating a one-time Garage token.
	reservePatch, err := newSecretPatch(secret).
		testAnnotationsMap().
		setAnnotation(bootstrapTokenPendingAnnotation, attemptID).
		setAnnotation(bootstrapTokenAttemptsAnnotation, strings.Join(reservedAttempts, ",")).
		setAnnotation(bootstrapTokenPendingSinceAnnotation, now.UTC().Format(time.RFC3339)).
		marshal()
	if err != nil {
		return err
	}
	if _, err := secrets.Patch(ctx, secret.Name, types.JSONPatchType, reservePatch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("reserve token slot in Secret %s: %w", options.SecretName, err)
	}
	tokenName := bootstrapAttemptTokenName(state.UID, attemptID)
	created, err := operator.CreateAdminToken(ctx, tokenName, requiredAdminTokenScopes)
	if err != nil {
		return fmt.Errorf("create Garage admin token: %w", err)
	}
	id, ok := adminTokenID(created.SecretToken)
	if !ok {
		return errors.New("garage returned an invalid admin token")
	}
	if err := persistCreatedAdminToken(ctx, secrets, state.UID, secret.Name, options, operator, attemptID, tokenName, id, created.SecretToken, unresolvedPrior); err != nil {
		return err
	}
	return verifyPublishedBearer(ctx, options, operator, id, tokenName, created.SecretToken)
}

func verifyPublishedBearer(ctx context.Context, options bootstrapOptions, operator adminTokenOperator, tokenID, tokenName, secretToken string) error {
	verified, checked, err := verifyAdminTokenBearer(ctx, options, operator, secretToken)
	if err != nil {
		if errors.Is(err, garage.ErrAdminTokenRejected) {
			return tokenRepairError(options.SecretName)
		}
		return fmt.Errorf("verify Garage admin token bearer credential: %w", err)
	}
	if checked {
		if err := verifyPublishedTokenBearer(tokenID, tokenName, verified); err != nil {
			if errors.Is(err, errTokenMissingScopes) {
				return fmt.Errorf("secret %s contains a Garage token without the required scopes", options.SecretName)
			}
			return tokenRepairError(options.SecretName)
		}
	}
	return nil
}

func verifyAndReconcilePublishedToken(
	ctx context.Context,
	secrets core.SecretInterface,
	secret *corev1.Secret,
	state bootstrapSecretState,
	options bootstrapOptions,
	operator adminTokenOperator,
) error {
	info, err := operator.GetAdminTokenInfo(ctx, state.TokenID)
	if err != nil {
		if errors.Is(err, garage.ErrNoSuchAdminToken) || errors.Is(err, garage.ErrInvalidAdminToken) {
			return tokenRepairError(options.SecretName)
		}
		return fmt.Errorf("read Garage admin token metadata: %w", err)
	}
	publishedGen, err := verifyPublishedTokenMetadata(state.UID, state.TokenID, info)
	if err != nil {
		if errors.Is(err, errTokenMissingScopes) {
			return fmt.Errorf("secret %s contains a Garage token without the required scopes", options.SecretName)
		}
		return tokenRepairError(options.SecretName)
	}
	if err := verifyPublishedBearer(ctx, options, operator, state.TokenID, info.Name, state.Token); err != nil {
		return err
	}
	if !slices.Contains(secret.Finalizers, BootstrapTokenCleanupFinalizer) {
		secret, err = ensureBootstrapSecretFinalizer(ctx, secrets, secret)
		if err != nil {
			return fmt.Errorf("attach cleanup finalizer to Secret %s: %w", options.SecretName, err)
		}
		state.ResourceVersion = secret.ResourceVersion
	}
	revoked, err := revokeSupersededAdminTokens(ctx, operator, state.UID, publishedGen-1, state.Attempts, state.TokenID, 0)
	if err != nil {
		return fmt.Errorf("reconcile superseded Garage admin tokens for Secret %s: %w", options.SecretName, err)
	}
	action, remaining := decideUnresolvedAttemptsUpdate(state.Attempts, revoked, state.PendingSince, bootstrapNow())
	switch action {
	case attemptsActionClear:
		patch, err := newSecretPatch(secret).
			testAnnotation(bootstrapTokenAttemptsAnnotation, secret.Annotations[bootstrapTokenAttemptsAnnotation]).
			removeAnnotation(bootstrapTokenAttemptsAnnotation).
			removeAnnotation(bootstrapTokenPendingSinceAnnotation).
			marshal()
		if err != nil {
			return err
		}
		if _, err := secrets.Patch(ctx, secret.Name, types.JSONPatchType, patch, metav1.PatchOptions{}); err != nil {
			return fmt.Errorf("clear resolved bootstrap attempts in Secret %s: %w", options.SecretName, err)
		}
	case attemptsActionUpdate:
		patch, err := newSecretPatch(secret).
			testAnnotation(bootstrapTokenAttemptsAnnotation, secret.Annotations[bootstrapTokenAttemptsAnnotation]).
			setAnnotation(bootstrapTokenAttemptsAnnotation, strings.Join(remaining, ",")).
			marshal()
		if err != nil {
			return err
		}
		if _, err := secrets.Patch(ctx, secret.Name, types.JSONPatchType, patch, metav1.PatchOptions{}); err != nil {
			return fmt.Errorf("update unresolved bootstrap attempts in Secret %s: %w", options.SecretName, err)
		}
	}
	return nil
}

func persistCreatedAdminToken(
	ctx context.Context,
	secrets core.SecretInterface,
	expectedUID types.UID,
	secretName string,
	options bootstrapOptions,
	operator adminTokenOperator,
	attemptID, tokenName, tokenID, secretToken string,
	unresolvedPrior []string,
) error {
	destinationChanged := errors.New("token destination changed")
	corruptedCommitted := errors.New("published Secret has invalid coordination metadata")
	err := persistence.RetryIrreplaceableWrite(ctx, func() error {
		current, err := secrets.Get(ctx, secretName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		switch decidePublishCheck(current, expectedUID, options, attemptID, tokenID, secretToken) {
		case publishAlreadyCommitted:
			return nil
		case publishCorruptedCommitted:
			return corruptedCommitted
		case publishDestinationChanged:
			return destinationChanged
		}
		p := newSecretPatch(current).
			testAnnotation(bootstrapTokenPendingAnnotation, attemptID).
			removeAnnotation(bootstrapTokenPendingAnnotation)
		if len(unresolvedPrior) == 0 {
			p.removeAnnotation(bootstrapTokenAttemptsAnnotation).
				removeAnnotation(bootstrapTokenPendingSinceAnnotation)
		} else {
			// Guard pending-since against concurrent removal so published Secrets with unresolved attempts stay valid.
			p.testAnnotation(bootstrapTokenPendingSinceAnnotation, current.Annotations[bootstrapTokenPendingSinceAnnotation]).
				setAnnotation(bootstrapTokenAttemptsAnnotation, strings.Join(unresolvedPrior, ","))
		}
		patch, err := p.setAnnotation(TokenIDAnnotation, tokenID).
			setDataKey(options.SecretKey, []byte(secretToken)).
			marshal()
		if err != nil {
			return err
		}
		if _, err = secrets.Patch(ctx, current.Name, types.JSONPatchType, patch, metav1.PatchOptions{}); err != nil {
			if isJSONPatchTestFailure(err) {
				recheck, getErr := secrets.Get(ctx, secretName, metav1.GetOptions{})
				if getErr != nil {
					return getErr
				}
				switch decidePublishCheck(recheck, expectedUID, options, attemptID, tokenID, secretToken) {
				case publishAlreadyCommitted:
					return nil
				case publishCorruptedCommitted:
					return corruptedCommitted
				case publishDestinationChanged:
					return destinationChanged
				}
				if recheck.ResourceVersion != current.ResourceVersion {
					return apierrors.NewConflict(corev1.Resource("secrets"), secretName, err)
				}
			}
			return err
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, destinationChanged) || apierrors.IsNotFound(err) {
			_ = operator.RevokeAdminToken(ctx, tokenID, tokenName)
		}
		reason := string(apierrors.ReasonForError(err))
		switch {
		case errors.Is(err, destinationChanged):
			reason = destinationChanged.Error()
		case errors.Is(err, corruptedCommitted):
			reason = corruptedCommitted.Error()
		case reason == "":
			reason = "Kubernetes request failed"
		}
		return fmt.Errorf("persist the token in Secret %s: %s", options.SecretName, reason)
	}
	return nil
}

var errBootstrapAttemptSuperseded = errors.New("bootstrap attempt was superseded")

func verifyAdminTokenBearer(ctx context.Context, options bootstrapOptions, operator adminTokenOperator, token string) (garage.AdminTokenInfo, bool, error) {
	if verifier, ok := operator.(adminTokenBearerVerifier); ok {
		info, err := verifier.VerifyAdminToken(ctx, token)
		return info, true, err
	}
	if options.AdminEndpoint == "" {
		return garage.AdminTokenInfo{}, false, nil
	}
	httpClient, err := garage.NewHTTPClient(options.AdminEndpoint, token, nil)
	if err != nil {
		return garage.AdminTokenInfo{}, true, err
	}
	info, err := httpClient.GetCurrentAdminTokenInfo(ctx)
	return info, true, err
}

type supersededAdminToken struct {
	id        string
	name      string
	attemptID string
}

func classifySupersededAdminTokens(
	tokens []garage.AdminTokenInfo,
	uid types.UID,
	maxGen uint64,
	allowedAttempts []string,
	keepID string,
	supersededAboveGen uint64,
) ([]supersededAdminToken, error) {
	allowed := make(map[string]struct{}, len(allowedAttempts))
	for _, attempt := range allowedAttempts {
		if !isValidBootstrapAttemptID(attempt) {
			return nil, errTokenIdentity
		}
		allowed[attempt] = struct{}{}
	}
	var matching []supersededAdminToken
	for _, info := range tokens {
		if !isSecretTokenNameCollision(uid, info.Name) {
			continue
		}
		if info.ID == nil || *info.ID == "" {
			return nil, garage.ErrAdminTokenOwnershipMismatch
		}
		if keepID != "" && *info.ID == keepID {
			continue
		}
		gen, attemptID, ok := parseBootstrapTokenAttempt(uid, info.Name)
		if !ok {
			return nil, garage.ErrAdminTokenOwnershipMismatch
		}
		if supersededAboveGen != 0 && gen > supersededAboveGen {
			return nil, errBootstrapAttemptSuperseded
		}
		if gen > maxGen {
			return nil, garage.ErrAdminTokenOwnershipMismatch
		}
		if _, ok := allowed[attemptID]; !ok {
			return nil, garage.ErrAdminTokenOwnershipMismatch
		}
		if !sameAdminTokenScopes(info.Scope, requiredAdminTokenScopes) {
			return nil, garage.ErrAdminTokenOwnershipMismatch
		}
		matching = append(matching, supersededAdminToken{id: *info.ID, name: info.Name, attemptID: attemptID})
	}
	return matching, nil
}

func revokeSupersededAdminTokens(
	ctx context.Context,
	operator adminTokenOperator,
	uid types.UID,
	maxGen uint64,
	allowedAttempts []string,
	keepID string,
	supersededAboveGen uint64,
) (map[string]struct{}, error) {
	tokens, err := operator.ListAdminTokens(ctx)
	if err != nil {
		return nil, err
	}
	matching, err := classifySupersededAdminTokens(tokens, uid, maxGen, allowedAttempts, keepID, supersededAboveGen)
	if err != nil {
		return nil, err
	}
	revoked := make(map[string]struct{}, len(matching))
	for _, c := range matching {
		if err := operator.RevokeAdminToken(ctx, c.id, c.name); err != nil {
			return nil, err
		}
		revoked[c.attemptID] = struct{}{}
	}
	return revoked, nil
}

func revokeBootstrapTokensForCleanup(
	ctx context.Context,
	operator adminTokenOperator,
	state bootstrapSecretState,
	now time.Time,
) error {
	switch state.Phase {
	case tokenPhasePublished:
		var publishedGen uint64 = math.MaxUint64
		var publishedName string
		info, err := operator.GetAdminTokenInfo(ctx, state.TokenID)
		switch {
		case err == nil:
			var validName bool
			publishedGen, _, validName = parseBootstrapTokenAttempt(state.UID, info.Name)
			if info.ID == nil || *info.ID != state.TokenID || !validName {
				return garage.ErrAdminTokenOwnershipMismatch
			}
			publishedName = info.Name
		case errors.Is(err, garage.ErrNoSuchAdminToken):
			// Published token was already revoked; still sweep any recorded unresolved orphans for this Secret.
		default:
			return err
		}
		maxGen := publishedGen
		if publishedName != "" {
			maxGen = publishedGen - 1
		}
		revoked, err := revokeSupersededAdminTokens(ctx, operator, state.UID, maxGen, state.Attempts, state.TokenID, 0)
		if err != nil {
			return err
		}
		if publishedName != "" {
			if err := operator.RevokeAdminToken(ctx, state.TokenID, publishedName); err != nil {
				return err
			}
		}
		return decideCleanupSettle(state.Attempts, revoked, state.PendingSince, now)

	case tokenPhasePending, tokenPhaseFenced:
		revoked, err := revokeSupersededAdminTokens(ctx, operator, state.UID, state.MaxAttemptGen, state.Attempts, "", 0)
		if err != nil {
			return err
		}
		return decideCleanupSettle(state.Attempts, revoked, state.PendingSince, now)

	default:
		return nil
	}
}

func sameAdminTokenScopes(existing, required []string) bool {
	if len(existing) == 0 || slices.Contains(existing, "*") {
		return false
	}
	left := slices.Clone(existing)
	right := slices.Clone(required)
	slices.Sort(left)
	slices.Sort(right)
	return slices.Equal(slices.Compact(left), slices.Compact(right))
}

func missingAdminTokenScopes(existing, required []string) []string {
	if slices.Contains(existing, "*") {
		return nil
	}
	var missing []string
	for _, scope := range required {
		if !slices.Contains(existing, scope) {
			missing = append(missing, scope)
		}
	}
	return missing
}

func hasAllAdminTokenScopes(existing, required []string) bool {
	return len(missingAdminTokenScopes(existing, required)) == 0
}

func tokenRepairError(secretName string) error {
	return fmt.Errorf("secret %s contains a malformed, expired, or unknown Garage token; repair or remove it and rerun bootstrap", secretName)
}
