package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/config"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

const (
	garageBucketFinalizer          = "garage.artisanslopware.github.io/bucket-cleanup"
	garageBucketLifecycleFinalizer = "garage.artisanslopware.github.io/bucket-lifecycle-cleanup"
	localAliasAccessKeyRefIndex    = "spec.localAliases.accessKeyRef"
	bucketUnboundAdoptIndex        = "spec.adopt.unbound"
	bucketUnboundGlobalAliasIndex  = "spec.globalAlias.unbound"
	adoptionClaimWaitInterval      = 250 * time.Millisecond
)

// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebuckets,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebuckets/status,verbs=get;patch;update
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebuckets/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// GarageBucketReconciler is the Kubernetes reconciliation boundary for GarageBucket.
type GarageBucketReconciler struct {
	client.Client
	Garage              garage.Client
	APIReader           client.Reader
	Recorder            recorder.EventRecorder
	S3Endpoint          string
	ReconcileInterval   time.Duration
	FinalizerRPCTimeout time.Duration
}

type garageStepKind int

const (
	garageStepDone garageStepKind = iota
	garageStepVerified
	garageStepCollect
	garageStepBlocked
)

type garageStep struct {
	kind        garageStepKind
	bucketID    string
	globalAlias string
	status      v1alpha1.GarageBucketStatus
	report      readyReport
	schedule    reconcileSchedule
}

// Reconcile advances a GarageBucket by one logical transition from authoritative state.
func (r *GarageBucketReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.APIReader == nil {
		return ctrl.Result{}, errors.New("bucket API reader is required")
	}
	var bucket v1alpha1.GarageBucket
	if err := r.APIReader.Get(ctx, req.NamespacedName, &bucket); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !bucket.DeletionTimestamp.IsZero() &&
		!controllerutil.ContainsFinalizer(&bucket, garageBucketFinalizer) &&
		!controllerutil.ContainsFinalizer(&bucket, garageBucketLifecycleFinalizer) {
		return ctrl.Result{}, nil
	}
	if err := validateGarageBucketStatus(&bucket.Status); err != nil {
		if writeErr := r.writeStatus(ctx, &bucket, *bucket.Status.DeepCopy(), readyReport{
			status:    metav1.ConditionFalse,
			reason:    "InvalidStatus",
			message:   fmt.Sprintf("GarageBucket status is inconsistent: %s.", err.Error()),
			emitEvent: true,
		}); writeErr != nil {
			return ctrl.Result{}, writeErr
		}
		return scheduleBlocked().result(r.ReconcileInterval)
	}

	state, err := stateFromBucket(&bucket)
	if err != nil {
		return ctrl.Result{}, err
	}
	if r.S3Endpoint != "" {
		endpoint, err := config.NormalizeS3Endpoint(r.S3Endpoint)
		if err != nil {
			return ctrl.Result{}, err
		}
		state.S3Endpoint = endpoint
	}

	rpcCtx := ctx
	if state.Deleting {
		var cancel context.CancelFunc
		rpcCtx, cancel = finalizerRPCContext(ctx, r.FinalizerRPCTimeout)
		defer cancel()
	}

	step := r.reconcileGarage(ctx, rpcCtx, &bucket, state)
	if step.kind == garageStepDone {
		return step.schedule.result(r.ReconcileInterval)
	}

	if step.kind == garageStepBlocked {
		var cmErr error
		if state.canReconcileConfigMaps() && state.ConfigMapName == "" {
			cmErr = r.cleanupObsoleteConfigMap(ctx, state)
		}
		if err := r.writeStatus(ctx, &bucket, step.status, step.report); err != nil {
			return ctrl.Result{}, err
		}
		if err := errors.Join(step.schedule.err, cmErr); err != nil {
			return ctrl.Result{}, err
		}
		return step.schedule.result(r.ReconcileInterval)
	}

	// Publish and verify any configured ConfigMap before collecting an obsolete owned global alias or marking Ready.
	if state.canReconcileConfigMaps() {
		if cmSched, handled := r.reconcileBucketConfigMap(ctx, &bucket, state, step.kind == garageStepCollect); handled {
			return cmSched.result(r.ReconcileInterval)
		}
	}

	if step.kind == garageStepCollect {
		return r.removeGlobalAlias(ctx, &bucket, step.bucketID, step.globalAlias).result(r.ReconcileInterval)
	}

	if err := r.writeStatus(ctx, &bucket, step.status, step.report); err != nil {
		return ctrl.Result{}, err
	}
	return step.schedule.result(r.ReconcileInterval)
}

type kubeObserveError struct {
	err error
}

func (e kubeObserveError) Error() string { return e.err.Error() }
func (e kubeObserveError) Unwrap() error { return e.err }

func (r *GarageBucketReconciler) reconcileGarage(
	ctx context.Context,
	rpcCtx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
) garageStep {
	obs, err := r.observeBucket(rpcCtx, state)
	if err != nil {
		var kubeErr kubeObserveError
		if errors.As(err, &kubeErr) {
			return garageDone(scheduleError(kubeErr.err))
		}
		if state.Deleting {
			message := fmt.Sprintf("failed to observe Garage bucket during deletion: %s", garageAPIErrorDetail(err))
			return garageFailure(bucket, "BucketDeleteFailed", message, err)
		}
		return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
	}

	decision := decideGarageBucket(state, obs)
	return r.executeGarageDecision(ctx, rpcCtx, bucket, state, obs, decision)
}

func (r *GarageBucketReconciler) observeBucket(ctx context.Context, state bucketState) (bucketObservation, error) {
	var obs bucketObservation
	kind := requiredObservation(state)
	if kind == observeNone {
		return obs, nil
	}
	if r.Garage == nil {
		return obs, errors.New("garage client is required")
	}

	switch kind {
	case observeBoundByID:
		found, absent, err := r.lookupByID(ctx, state.BucketID)
		if err != nil {
			return obs, err
		}
		obs.Bound, obs.BoundAbsent = found, absent
		if !state.Deleting && state.Provisioning != nil &&
			state.Provisioning.Phase == v1alpha1.GarageBucketProvisioningPhaseAbandoning &&
			absent &&
			state.InvalidGlobalAlias == "" {
			byGlobal, lookupErr := r.lookupByAlias(ctx, state.GlobalAlias)
			if lookupErr != nil {
				return obs, lookupErr
			}
			obs.ByGlobal = byGlobal
		}
		if !state.Deleting && state.Provisioning == nil && found != nil &&
			!hasAbsentObsoleteOwnedGlobalAlias(found.GlobalAliases, state.OwnedGlobalAliases, state.GlobalAlias) {
			needsGlobalLookup := !slices.Contains(found.GlobalAliases, state.GlobalAlias) &&
				!slices.Contains(state.OwnedGlobalAliases, state.GlobalAlias) &&
				!state.isKnownInvalidGlobalAlias()
			needsLocalLookup := len(state.LocalAliases) > 0 && validateLocalAliasSpecs(state.LocalAliases) == nil
			if needsGlobalLookup || needsLocalLookup {
				if _, pendingOwnedLifecycle := decideOwnedLifecycle(state, obs); !pendingOwnedLifecycle {
					if needsGlobalLookup {
						byGlobal, lookupErr := r.lookupByAlias(ctx, state.GlobalAlias)
						if lookupErr != nil {
							return obs, lookupErr
						}
						obs.ByGlobal = byGlobal
					}
					if needsLocalLookup {
						desired, unresolved, resolveErr := r.resolveLocalAliases(ctx, state.Namespace, state.LocalAliases)
						if resolveErr != nil {
							return obs, resolveErr
						}
						obs.DesiredLocalAliases = desired
						obs.UnresolvedKeyRef = unresolved
					}
				}
			}
		}
	case observeUnboundPrecheck:
		byGlobal, err := r.lookupByAlias(ctx, state.GlobalAlias)
		if err != nil {
			return obs, err
		}
		if byGlobal != nil {
			obs.ByGlobal = byGlobal
			matchesClaim := state.AdoptingBucketID == "" || byGlobal.ID == state.AdoptingBucketID
			if state.Adopt && byGlobal.ID != "" && matchesClaim && !hasReservationGlobalAlias(byGlobal.GlobalAliases) {
				claims, listErr := r.observeCompetingBucketOwners(ctx, state, byGlobal.ID)
				if listErr != nil {
					return obs, kubeObserveError{err: listErr}
				}
				obs.CompetingOwner = claims.Owner
				obs.CompetingProvisioning = claims.Provisioning
				obs.CompetingClaimWins = claims.ClaimWins
				obs.CompetingClaimPending = claims.ClaimPending
			}
			return obs, nil
		}
		if state.AdoptingBucketID != "" {
			return obs, nil
		}
		byReservation, err := r.lookupByAlias(ctx, state.ExpectedReservation)
		if err != nil {
			return obs, err
		}
		obs.ByReservation = byReservation
	case observeReservedLookup:
		byReservation, err := r.lookupByAlias(ctx, state.ExpectedReservation)
		if err != nil || byReservation != nil {
			obs.ByReservation = byReservation
			return obs, err
		}
		byGlobal, err := r.lookupByAlias(ctx, state.GlobalAlias)
		if err != nil {
			return obs, err
		}
		obs.ByGlobal = byGlobal
	case observeReservedOnly:
		byReservation, err := r.lookupByAlias(ctx, state.ExpectedReservation)
		if err != nil {
			return obs, err
		}
		obs.ByReservation = byReservation
	}
	return obs, nil
}

func (r *GarageBucketReconciler) resolveLocalAliases(
	ctx context.Context,
	namespace string,
	specs []v1alpha1.GarageBucketLocalAlias,
) ([]garage.LocalAlias, string, error) {
	resolvedKeys := make(map[string]string, len(specs))
	desired := make([]garage.LocalAlias, 0, len(specs))
	for _, entry := range specs {
		keyID, cached := resolvedKeys[entry.AccessKeyRef]
		if !cached {
			var key v1alpha1.GarageAccessKey
			err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: entry.AccessKeyRef}, &key)
			if err != nil {
				if apierrors.IsNotFound(err) {
					return nil, entry.AccessKeyRef, nil
				}
				return nil, "", err
			}
			keyID = readyDependencyID(&key)
			if keyID == "" {
				return nil, entry.AccessKeyRef, nil
			}
			resolvedKeys[entry.AccessKeyRef] = keyID
		}
		alias := garage.LocalAlias{AccessKeyID: keyID, Alias: entry.Alias}
		if !slices.Contains(desired, alias) {
			desired = append(desired, alias)
		}
	}
	return desired, "", nil
}

func (d bucketDecision) requiresGarageClient() bool {
	switch d.kind {
	case bucketActionCreateBucket,
		bucketActionAddGlobalAlias,
		bucketActionRemoveGlobalAlias,
		bucketActionRemoveReservationAlias,
		bucketActionUpdateBucket,
		bucketActionAddLocalAlias,
		bucketActionRemoveLocalAlias,
		bucketActionDeleteBucket:
		return true
	default:
		return false
	}
}

func (r *GarageBucketReconciler) executeGarageDecision(
	ctx context.Context,
	rpcCtx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	obs bucketObservation,
	decision bucketDecision,
) garageStep {
	if decision.requiresGarageClient() && r.Garage == nil {
		return garageDone(scheduleError(errors.New("garage client is required")))
	}

	switch decision.kind {
	case bucketActionNone:
		return garageDone(scheduleNone())

	case bucketActionAddFinalizer:
		if _, err := addFinalizer(ctx, r.Client, bucket, garageBucketFinalizer); err != nil {
			return garageDone(scheduleError(err))
		}
		return garageDone(scheduleImmediate())

	case bucketActionReleaseFinalizer:
		if err := releaseFinalizer(ctx, r.Client, bucket, garageBucketFinalizer); err != nil {
			return garageDone(scheduleError(err))
		}
		if state.Deleting && !state.HasLifecycleFinalizer {
			return garageDone(scheduleNone())
		}
		return garageDone(scheduleImmediate())

	case bucketActionAddLifecycleFinalizer:
		if _, err := addFinalizer(ctx, r.Client, bucket, garageBucketLifecycleFinalizer); err != nil {
			return garageDone(scheduleError(err))
		}
		return garageDone(scheduleImmediate())

	case bucketActionReleaseLifecycleFinalizer:
		if err := releaseFinalizer(ctx, r.Client, bucket, garageBucketLifecycleFinalizer); err != nil {
			return garageDone(scheduleError(err))
		}
		if state.Deleting && !state.HasFinalizer {
			return garageDone(scheduleNone())
		}
		return garageDone(scheduleImmediate())

	case bucketActionClaimLifecycleOwnership:
		status := *bucket.Status.DeepCopy()
		status.OwnedLifecycle = true
		return r.writeTransitionStatus(ctx, bucket, status, "BucketConfiguring", "Claiming Garage bucket lifecycle ownership.", false)

	case bucketActionReleaseLifecycleOwnership:
		status := *bucket.Status.DeepCopy()
		status.OwnedLifecycle = false
		reason := "BucketConfiguring"
		if state.Deleting {
			reason = "BucketDeleting"
		}
		return r.writeTransitionStatus(ctx, bucket, status, reason, "Releasing Garage bucket lifecycle ownership.", false)

	case bucketActionReserve:
		status := *bucket.Status.DeepCopy()
		status.Provisioning = &v1alpha1.GarageBucketProvisioning{
			ReservationAlias: state.ExpectedReservation,
			Phase:            v1alpha1.GarageBucketProvisioningPhaseReserved,
		}
		status.InvalidGlobalAlias = ""
		return r.writeTransitionStatus(ctx, bucket, status, "BucketCreating", "Reserving Garage bucket creation.", false)

	case bucketActionCreateBucket:
		return r.createBucket(ctx, bucket, state)

	case bucketActionClaimAdoption:
		if decision.bucketID == "" {
			return garageDone(scheduleError(errors.New("garage API returned an empty bucket ID")))
		}
		status := *bucket.Status.DeepCopy()
		status.AdoptingBucketID = decision.bucketID
		status.InvalidGlobalAlias = ""
		return r.writeTransitionStatus(ctx, bucket, status, "BucketAdopting", "Claiming existing Garage bucket for adoption.", false)

	case bucketActionClearAdoptionClaim:
		status := *bucket.Status.DeepCopy()
		status.AdoptingBucketID = ""
		return r.writeTransitionStatus(ctx, bucket, status, "BucketAdopting", "Clearing stale Garage bucket adoption claim.", false)

	case bucketActionWaitAdoptionClaim:
		return garageStep{
			kind:   garageStepBlocked,
			status: *bucket.Status.DeepCopy(),
			report: readyReport{
				status:  metav1.ConditionFalse,
				reason:  "BucketAdopting",
				message: fmt.Sprintf("Waiting for competing adoption claims on Garage bucket %q to clear.", decision.bucketID),
			},
			schedule: scheduleAfter(adoptionClaimWaitInterval),
		}

	case bucketActionAdoptBucket:
		if decision.bucketID == "" {
			return garageDone(scheduleError(errors.New("garage API returned an empty bucket ID")))
		}
		status := *bucket.Status.DeepCopy()
		status.BucketID = decision.bucketID
		status.AdoptingBucketID = ""
		status.OwnedGlobalAliases = []string{state.GlobalAlias}
		status.InvalidGlobalAlias = ""
		return r.writeTransitionStatus(ctx, bucket, status, "BucketAdopting", "Adopting existing Garage bucket.", false)

	case bucketActionBindBucket:
		status := *bucket.Status.DeepCopy()
		status.BucketID = decision.bucketID
		status.OwnedGlobalAliases = []string{state.GlobalAlias}
		status.InvalidGlobalAlias = ""
		return r.writeTransitionStatus(ctx, bucket, status, "BucketCreating", "Binding Garage bucket global alias.", false)

	case bucketActionStageAbandon:
		status := *bucket.Status.DeepCopy()
		status.BucketID = decision.bucketID
		status.OwnedGlobalAliases = nil
		status.Provisioning.Phase = v1alpha1.GarageBucketProvisioningPhaseAbandoning
		return r.writeTransitionStatus(ctx, bucket, status, "BucketDeleting", "Cleaning up unbound Garage staging bucket.", false)

	case bucketActionClaimOwnedGlobalAlias:
		status := *bucket.Status.DeepCopy()
		if !slices.Contains(status.OwnedGlobalAliases, decision.globalAlias) {
			status.OwnedGlobalAliases = append(status.OwnedGlobalAliases, decision.globalAlias)
			slices.Sort(status.OwnedGlobalAliases)
		}
		status.InvalidGlobalAlias = ""
		reason := "BucketConfiguring"
		message := "Claiming Garage bucket global alias ownership."
		if state.Provisioning != nil {
			reason = "BucketCreating"
			message = "Binding Garage bucket global alias."
		}
		return r.writeTransitionStatus(ctx, bucket, status, reason, message, false)

	case bucketActionAddGlobalAlias:
		return r.addGlobalAlias(ctx, bucket, state, obs, decision.bucketID, decision.globalAlias)

	case bucketActionRemoveGlobalAlias:
		return garageStep{
			kind:        garageStepCollect,
			bucketID:    decision.bucketID,
			globalAlias: decision.globalAlias,
		}

	case bucketActionPruneOwnedGlobalAlias:
		status := *bucket.Status.DeepCopy()
		status.OwnedGlobalAliases = removeOwnedGlobalAlias(status.OwnedGlobalAliases, decision.globalAlias)
		reason := "BucketConfiguring"
		message := "Releasing removed Garage bucket global alias ownership."
		if state.Provisioning != nil {
			reason = "BucketCreating"
			message = "Releasing unused Garage bucket global alias ownership."
		}
		return r.writeTransitionStatus(ctx, bucket, status, reason, message, false)

	case bucketActionRemoveReservationAlias:
		if _, err := r.Garage.RemoveBucketAlias(rpcCtx, decision.bucketID, state.ExpectedReservation); err != nil && !errors.Is(err, garage.ErrNoSuchBucket) {
			if state.Deleting {
				message := fmt.Sprintf("failed to remove Garage reservation alias %q: %s", state.ExpectedReservation, garageAPIErrorDetail(err))
				return garageFailure(bucket, "BucketDeleteFailed", message, err)
			}
			return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
		}
		return garageDone(scheduleImmediate())

	case bucketActionFinishProvisioning:
		status := *bucket.Status.DeepCopy()
		status.Provisioning = nil
		reason := "BucketCreating"
		message := "Applying Garage bucket configuration."
		if state.BucketID == "" && state.Adopt {
			reason = "BucketAdopting"
			message = "Checking existing Garage bucket for adoption."
		}
		return r.writeTransitionStatus(ctx, bucket, status, reason, message, false)

	case bucketActionUpdateBucket:
		return r.updateBucket(ctx, rpcCtx, bucket, state, decision.bucketID, decision.update)

	case bucketActionClaimOwnedLocalAlias:
		status := *bucket.Status.DeepCopy()
		owned := v1alpha1.GarageBucketOwnedLocalAlias{
			AccessKeyID: decision.localAlias.AccessKeyID,
			Alias:       decision.localAlias.Alias,
		}
		if !slices.Contains(status.OwnedLocalAliases, owned) {
			status.OwnedLocalAliases = append(status.OwnedLocalAliases, owned)
			sortOwnedLocalAliases(status.OwnedLocalAliases)
		}
		return r.writeTransitionStatus(ctx, bucket, status, "BucketConfiguring", "Claiming Garage bucket local alias ownership.", false)

	case bucketActionAddLocalAlias:
		return r.addLocalAlias(ctx, bucket, decision.bucketID, decision.localAlias)

	case bucketActionRemoveLocalAlias:
		if _, err := r.Garage.RemoveBucketLocalAlias(ctx, decision.bucketID, decision.localAlias.AccessKeyID, decision.localAlias.Alias); err != nil && !errors.Is(err, garage.ErrNoSuchBucket) && !errors.Is(err, garage.ErrNoSuchAccessKey) {
			return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
		}
		return garageDone(scheduleImmediate())

	case bucketActionPruneOwnedLocalAlias:
		status := *bucket.Status.DeepCopy()
		status.OwnedLocalAliases = removeOwnedLocalAlias(status.OwnedLocalAliases, decision.localAlias)
		return r.writeTransitionStatus(ctx, bucket, status, "BucketConfiguring", "Releasing removed Garage bucket local alias ownership.", false)

	case bucketActionDeleteBucket:
		return r.deleteBucket(ctx, rpcCtx, bucket, state, decision.bucketID)

	case bucketActionFinishAbandon:
		return r.finishAbandon(ctx, bucket, state, decision)

	case bucketActionFinalizeReady:
		return r.finalizeReadyStep(bucket, state, decision.bucketID)

	case bucketActionReportStatus:
		return r.reportStatusStep(bucket, state, decision)

	default:
		return garageDone(scheduleError(fmt.Errorf("unknown bucket reconciliation action %d", decision.kind)))
	}
}

func (r *GarageBucketReconciler) updateBucket(
	ctx context.Context,
	rpcCtx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	bucketID string,
	update garage.BucketUpdate,
) garageStep {
	callCtx := ctx
	if state.Deleting {
		callCtx = rpcCtx
	}
	updated, err := r.Garage.UpdateBucket(callCtx, bucketID, update)
	if err != nil {
		if state.Deleting && errors.Is(err, garage.ErrNoSuchBucket) {
			return garageDone(scheduleImmediate())
		}
		if state.Deleting {
			message := fmt.Sprintf("failed to clear Garage bucket lifecycle rules: %s", garageAPIErrorDetail(err))
			return garageFailure(bucket, "BucketDeleteFailed", message, err)
		}
		if errors.Is(err, garage.ErrInvalidBucketConfig) {
			message := fmt.Sprintf("Garage rejected bucket configuration: %s", garageAPIErrorDetail(err))
			return garageBlocked(*bucket.Status.DeepCopy(), "InvalidBucketConfig", message, scheduleBlocked())
		}
		return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
	}
	if update.LifecycleRules != nil {
		if !bucketLifecycleRulesEqual(updated.LifecycleRules, *update.LifecycleRules) {
			return r.lifecycleReadbackMismatch(bucket, state)
		}
		// Perform an explicit post-write readback so an echoed response that did not persist never causes an unbounded write loop.
		readback, absent, err := r.lookupByID(callCtx, bucketID)
		if err != nil {
			if state.Deleting {
				message := fmt.Sprintf("failed to verify cleared Garage bucket lifecycle rules: %s", garageAPIErrorDetail(err))
				return garageFailure(bucket, "BucketDeleteFailed", message, err)
			}
			return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
		}
		if absent || readback == nil {
			if state.Deleting {
				return garageDone(scheduleImmediate())
			}
			return garageBlocked(
				*bucket.Status.DeepCopy(),
				"BucketNotFound",
				fmt.Sprintf("Garage bucket %q was not found.", bucketID),
				scheduleBlocked(),
			)
		}
		if !bucketLifecycleRulesEqual(readback.LifecycleRules, *update.LifecycleRules) {
			return r.lifecycleReadbackMismatch(bucket, state)
		}
	}
	return garageDone(scheduleImmediate())
}

func (r *GarageBucketReconciler) lifecycleReadbackMismatch(bucket *v1alpha1.GarageBucket, state bucketState) garageStep {
	if state.Deleting {
		return garageBlocked(
			*bucket.Status.DeepCopy(),
			"BucketDeleteFailed",
			"Garage did not persist cleared lifecycleRules on readback.",
			scheduleBlocked(),
		)
	}
	return garageBlocked(
		*bucket.Status.DeepCopy(),
		"LifecycleRulesNotVerified",
		"Garage did not persist lifecycleRules on readback.",
		scheduleBlocked(),
	)
}

func (r *GarageBucketReconciler) finalizeReadyStep(bucket *v1alpha1.GarageBucket, state bucketState, bucketID string) garageStep {
	status := *bucket.Status.DeepCopy()
	status.BucketID = bucketID
	status.Provisioning = nil
	status.AdoptingBucketID = ""
	status.InvalidGlobalAlias = ""
	sched := scheduleDriftCheck()
	if !state.DeleteOnRemoval && state.HasFinalizer {
		sched = scheduleImmediate()
	}
	return garageStep{
		kind:   garageStepVerified,
		status: status,
		report: readyReport{
			status:    metav1.ConditionTrue,
			reason:    "BucketReady",
			message:   "Garage bucket is ready.",
			emitEvent: true,
		},
		schedule: sched,
	}
}

func (r *GarageBucketReconciler) reportStatusStep(bucket *v1alpha1.GarageBucket, state bucketState, decision bucketDecision) garageStep {
	status := *bucket.Status.DeepCopy()
	if decision.clearProvisioning {
		status.Provisioning = nil
	}
	if decision.clearAdoptionClaim {
		status.AdoptingBucketID = ""
	}
	if decision.markInvalidAlias {
		status.InvalidGlobalAlias = state.GlobalAlias
	}
	message := decision.message
	if decision.markInvalidAlias && state.isKnownInvalidGlobalAlias() {
		if prev := meta.FindStatusCondition(bucket.Status.Conditions, readyConditionType); prev != nil && prev.Reason == decision.reason && prev.Message != "" {
			message = prev.Message
		}
	}
	sched := scheduleBlocked()
	if !state.Deleting &&
		((status.BucketID == "" && status.Provisioning == nil && status.AdoptingBucketID == "" && state.HasFinalizer) ||
			(status.BucketID != "" && status.Provisioning == nil && !state.DeleteOnRemoval && state.HasFinalizer)) {
		sched = scheduleImmediate()
	}
	return garageBlocked(status, decision.reason, message, sched)
}

func (r *GarageBucketReconciler) writeTransitionStatus(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	status v1alpha1.GarageBucketStatus,
	reason, message string,
	emitEvent bool,
) garageStep {
	err := r.writeStatus(ctx, bucket, status, readyReport{
		status:    metav1.ConditionFalse,
		reason:    reason,
		message:   message,
		emitEvent: emitEvent,
	})
	if err != nil {
		return garageDone(scheduleError(err))
	}
	return garageDone(scheduleImmediate())
}

func garageDone(sched reconcileSchedule) garageStep {
	return garageStep{kind: garageStepDone, schedule: sched}
}

func garageFailure(bucket *v1alpha1.GarageBucket, reason, message string, err error) garageStep {
	return garageStep{
		kind:   garageStepBlocked,
		status: *bucket.Status.DeepCopy(),
		report: readyReport{
			status:    metav1.ConditionUnknown,
			reason:    reason,
			message:   message,
			emitEvent: true,
		},
		schedule: scheduleError(err),
	}
}

func garageBlocked(status v1alpha1.GarageBucketStatus, reason, message string, sched reconcileSchedule) garageStep {
	return garageStep{
		kind:   garageStepBlocked,
		status: status,
		report: readyReport{
			status:    metav1.ConditionFalse,
			reason:    reason,
			message:   message,
			emitEvent: true,
		},
		schedule: sched,
	}
}

func (r *GarageBucketReconciler) writeStatus(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	desired v1alpha1.GarageBucketStatus,
	report readyReport,
) error {
	desired.ObservedGeneration = bucket.Generation
	desired.Conditions = slices.Clone(desired.Conditions)
	transitioned := setReadyCondition(&desired.Conditions, bucket.Generation, report.status, report.reason, report.message)

	if equality.Semantic.DeepEqual(bucket.Status, desired) {
		return nil
	}
	previousConditions := bucket.Status.Conditions
	bucket.Status = desired
	return commitStatusUpdate(ctx, r.Status(), r.Recorder, bucket, previousConditions, bucket.Status.Conditions, report, transitioned)
}

func bucketUpdate(e event.UpdateEvent) bool {
	old, current := e.ObjectOld, e.ObjectNew
	return old.GetGeneration() != current.GetGeneration() ||
		old.GetDeletionTimestamp().IsZero() != current.GetDeletionTimestamp().IsZero() ||
		!slices.Equal(old.GetFinalizers(), current.GetFinalizers())
}

func bucketLocalAliasAccessKeyRefs(obj client.Object) []string {
	bucket := obj.(*v1alpha1.GarageBucket)
	refs := make([]string, 0, len(bucket.Spec.LocalAliases))
	for _, entry := range bucket.Spec.LocalAliases {
		if entry.AccessKeyRef != "" && !slices.Contains(refs, entry.AccessKeyRef) {
			refs = append(refs, entry.AccessKeyRef)
		}
	}
	return refs
}

func (r *GarageBucketReconciler) bucketsForAccessKey(ctx context.Context, obj client.Object) []ctrl.Request {
	var buckets v1alpha1.GarageBucketList
	if err := r.List(ctx, &buckets, client.InNamespace(obj.GetNamespace()), client.MatchingFields{localAliasAccessKeyRefIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list dependent buckets", "accessKey", client.ObjectKeyFromObject(obj))
		return nil
	}
	requests := make([]ctrl.Request, len(buckets.Items))
	for i := range buckets.Items {
		requests[i].NamespacedName = client.ObjectKeyFromObject(&buckets.Items[i])
	}
	return requests
}

// SetupWithManager registers the GarageBucket watch and serializes adoption claims within the single controller instance.
func (r *GarageBucketReconciler) SetupWithManager(mgr ctrl.Manager) error {
	bucket := &v1alpha1.GarageBucket{}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), bucket, localAliasAccessKeyRefIndex, bucketLocalAliasAccessKeyRefs); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), bucket, bucketConfigMapNameIndex, bucketConfigMapName); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), bucket, bucketUnboundAdoptIndex, bucketUnboundAdopt); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), bucket, bucketUnboundGlobalAliasIndex, bucketUnboundGlobalAlias); err != nil {
		return err
	}
	configMapMetadata := &metav1.PartialObjectMetadata{}
	configMapMetadata.SetGroupVersionKind(configMapGVK)
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), configMapMetadata, configMapControllerUIDIndex, configMapControllerUID); err != nil {
		return err
	}
	dependencies := builder.WithPredicates(predicate.Funcs{UpdateFunc: permissionDependencyUpdate})
	configMapDeletions := builder.WithPredicates(predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(bucket, builder.WithPredicates(predicate.Funcs{UpdateFunc: bucketUpdate})).
		Owns(&corev1.ConfigMap{}, builder.OnlyMetadata).
		Watches(&corev1.ConfigMap{}, handler.EnqueueRequestsFromMapFunc(r.bucketsForDeletedConfigMap), builder.OnlyMetadata, configMapDeletions).
		Watches(&v1alpha1.GarageBucket{}, r.bucketOwnershipReleaseHandler()).
		Watches(&v1alpha1.GarageAccessKey{}, handler.EnqueueRequestsFromMapFunc(r.bucketsForAccessKey), dependencies).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r)
}
