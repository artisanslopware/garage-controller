package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const reservationAliasPrefix = "gc-uid-"

func decideUnboundBucket(state bucketState, obs bucketObservation) bucketDecision {
	if state.Provisioning == nil {
		if state.AdoptingBucketID != "" && (!state.Adopt || obs.ByGlobal == nil || obs.ByGlobal.ID != state.AdoptingBucketID) {
			return bucketDecision{kind: bucketActionClearAdoptionClaim}
		}
		if obs.ByGlobal != nil {
			return decideUnboundExistingBucket(state, obs)
		}
		if obs.ByReservation != nil {
			return decideUnboundBlocked(
				state,
				"OwnershipConflict",
				fmt.Sprintf("Garage reservation alias %q is already assigned to bucket %q.", state.ExpectedReservation, obs.ByReservation.ID),
			)
		}
		if !state.HasFinalizer {
			return bucketDecision{kind: bucketActionAddFinalizer}
		}
		return bucketDecision{kind: bucketActionReserve}
	}

	if obs.ByReservation != nil {
		if !isPureReservationBucket(*obs.ByReservation, state.ExpectedReservation) {
			return bucketDecision{
				kind:              bucketActionReportStatus,
				reason:            "OwnershipConflict",
				message:           fmt.Sprintf("Garage bucket %q holding reservation alias %q has unexpected aliases.", obs.ByReservation.ID, state.ExpectedReservation),
				clearProvisioning: true,
			}
		}
		return bucketDecision{kind: bucketActionBindBucket, bucketID: obs.ByReservation.ID}
	}
	if obs.ByGlobal != nil {
		if state.Adopt {
			return bucketDecision{kind: bucketActionFinishProvisioning}
		}
		return bucketDecision{
			kind:              bucketActionReportStatus,
			reason:            "BucketAlreadyExists",
			message:           fmt.Sprintf("Garage bucket with global alias %q already exists.", state.GlobalAlias),
			clearProvisioning: true,
		}
	}
	if !state.HasFinalizer {
		return bucketDecision{kind: bucketActionAddFinalizer}
	}
	return bucketDecision{kind: bucketActionCreateBucket}
}

func decideUnboundBlocked(state bucketState, reason, message string) bucketDecision {
	if state.AdoptingBucketID == "" && state.HasFinalizer {
		return bucketDecision{kind: bucketActionReleaseFinalizer}
	}
	return bucketDecision{
		kind:               bucketActionReportStatus,
		reason:             reason,
		message:            message,
		clearAdoptionClaim: state.AdoptingBucketID != "",
	}
}

func decideProvisioningBoundBucket(state bucketState, obs bucketObservation) bucketDecision {
	if state.Provisioning.Phase == v1alpha1.GarageBucketProvisioningPhaseAbandoning {
		if obs.BoundAbsent {
			return decideFinishAbandon(state, obs)
		}
		if obs.Bound != nil && isPureReservationBucket(*obs.Bound, state.ExpectedReservation) {
			return bucketDecision{kind: bucketActionDeleteBucket, bucketID: state.BucketID}
		}
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "OwnershipConflict",
			message: fmt.Sprintf("Garage staging bucket %q has unexpected aliases and cannot be abandoned.", state.BucketID),
		}
	}

	if obs.BoundAbsent || obs.Bound == nil {
		return bucketDecision{
			kind:              bucketActionReportStatus,
			reason:            "BucketNotFound",
			message:           fmt.Sprintf("Garage bucket %q was not found.", state.BucketID),
			clearProvisioning: true,
		}
	}
	if decision, pending := pruneAbsentOwnedGlobalAlias(obs.Bound.GlobalAliases, state.OwnedGlobalAliases, state.GlobalAlias); pending {
		return decision
	}
	hasReservation := slices.Contains(obs.Bound.GlobalAliases, state.ExpectedReservation)
	hasGlobal := slices.Contains(obs.Bound.GlobalAliases, state.GlobalAlias)
	ownsGlobal := slices.Contains(state.OwnedGlobalAliases, state.GlobalAlias)
	if hasReservation {
		if hasAnyOwnedGlobalAlias(obs.Bound.GlobalAliases, state.OwnedGlobalAliases) {
			return bucketDecision{kind: bucketActionRemoveReservationAlias, bucketID: state.BucketID}
		}
		if !isPureReservationBucket(*obs.Bound, state.ExpectedReservation) {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "OwnershipConflict",
				message: fmt.Sprintf("Garage staging bucket %q has unexpected aliases.", state.BucketID),
			}
		}
		if !ownsGlobal {
			return bucketDecision{kind: bucketActionClaimOwnedGlobalAlias, globalAlias: state.GlobalAlias}
		}
		return bucketDecision{kind: bucketActionAddGlobalAlias, bucketID: state.BucketID, globalAlias: state.GlobalAlias}
	}
	if hasGlobal && ownsGlobal &&
		!hasObsoleteOwnedGlobalAlias(state.OwnedGlobalAliases, state.GlobalAlias) &&
		state.Quotas == nil && state.WebsiteAccess == nil && state.CORSRules == nil && state.LifecycleRules == nil &&
		len(state.LocalAliases) == 0 && len(state.OwnedLocalAliases) == 0 && state.ConfigMapName == "" {
		return bucketDecision{kind: bucketActionFinalizeReady, bucketID: state.BucketID}
	}
	return bucketDecision{kind: bucketActionFinishProvisioning}
}

func decideFinishAbandon(state bucketState, obs bucketObservation) bucketDecision {
	invalidAlias := state.InvalidGlobalAlias
	if invalidAlias != "" {
		if invalidAlias != state.GlobalAlias {
			return bucketDecision{
				kind:    bucketActionFinishAbandon,
				reason:  "BucketCreating",
				message: "Retrying Garage bucket creation with updated global alias.",
				resume:  true,
			}
		}
		return bucketDecision{
			kind:             bucketActionFinishAbandon,
			reason:           "InvalidGlobalAlias",
			message:          fmt.Sprintf("Garage rejected global alias %q.", state.GlobalAlias),
			markInvalidAlias: true,
		}
	}
	if obs.ByGlobal == nil {
		return bucketDecision{
			kind:    bucketActionFinishAbandon,
			reason:  "BucketCreating",
			message: "Retrying Garage bucket creation.",
			resume:  true,
		}
	}
	if state.Adopt {
		return bucketDecision{
			kind:    bucketActionFinishAbandon,
			reason:  "BucketAdopting",
			message: "Checking existing Garage bucket for adoption.",
			resume:  true,
		}
	}
	return bucketDecision{
		kind:    bucketActionFinishAbandon,
		reason:  "BucketAlreadyExists",
		message: fmt.Sprintf("Garage bucket with global alias %q already exists.", state.GlobalAlias),
	}
}

func bucketReservationAlias(uid types.UID) string {
	sum := sha256.Sum256([]byte("garage-bucket-reservation:" + string(uid)))
	return reservationAliasPrefix + hex.EncodeToString(sum[:20])
}

func isPureReservationBucket(bucket garage.Bucket, reservationAlias string) bool {
	return bucket.ID != "" &&
		len(bucket.GlobalAliases) == 1 &&
		bucket.GlobalAliases[0] == reservationAlias &&
		len(bucket.LocalAliases) == 0
}

func hasReservationGlobalAlias(aliases []string) bool {
	return slices.ContainsFunc(aliases, func(alias string) bool {
		return strings.HasPrefix(alias, reservationAliasPrefix)
	})
}

func classifyAliasError(globalAlias string, err error) (reason, message string, terminal bool) {
	if errors.Is(err, garage.ErrBucketAlreadyExists) {
		return "BucketAlreadyExists", fmt.Sprintf("Garage bucket with global alias %q already exists.", globalAlias), true
	}
	if errors.Is(err, garage.ErrInvalidBucketAlias) {
		return "InvalidGlobalAlias", fmt.Sprintf("Garage rejected global alias %q: %s", globalAlias, garageAPIErrorDetail(err)), true
	}
	return "GarageAPIError", garageAPIErrorMessage(err), false
}

func (r *GarageBucketReconciler) createBucket(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
) garageStep {
	created, err := r.Garage.CreateBucket(ctx, state.ExpectedReservation)
	if errors.Is(err, garage.ErrBucketAlreadyExists) {
		return garageDone(scheduleImmediate())
	}
	if err != nil {
		return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
	}
	if created.ID == "" {
		return garageDone(scheduleError(errors.New("garage API returned an empty bucket ID")))
	}
	status := *bucket.Status.DeepCopy()
	status.BucketID = created.ID
	status.OwnedGlobalAliases = []string{state.GlobalAlias}
	status.InvalidGlobalAlias = ""
	return r.writeTransitionStatus(ctx, bucket, status, "BucketCreating", "Binding Garage bucket global alias.", false)
}

func (r *GarageBucketReconciler) deleteBucket(
	ctx context.Context,
	rpcCtx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	bucketID string,
) garageStep {
	if err := r.Garage.DeleteBucket(rpcCtx, bucketID); err != nil && !errors.Is(err, garage.ErrNoSuchBucket) {
		if state.Deleting {
			message := fmt.Sprintf("failed to delete Garage bucket %q: %s", bucketID, garageAPIErrorDetail(err))
			return garageFailure(bucket, "BucketDeleteFailed", message, err)
		}
		return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
	}
	if state.Deleting {
		return garageDone(scheduleError(releaseFinalizers(ctx, r.Client, bucket, garageBucketFinalizer, garageBucketLifecycleFinalizer)))
	}
	return garageDone(scheduleImmediate())
}

func (r *GarageBucketReconciler) addGlobalAlias(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	obs bucketObservation,
	bucketID string,
	globalAlias string,
) garageStep {
	_, err := r.Garage.AddBucketAlias(ctx, bucketID, globalAlias)
	if err == nil {
		return garageDone(scheduleImmediate())
	}
	reason, message, terminal := classifyAliasError(globalAlias, err)
	if !terminal {
		return garageFailure(bucket, reason, message, err)
	}
	status := *bucket.Status.DeepCopy()
	status.OwnedGlobalAliases = removeOwnedGlobalAlias(status.OwnedGlobalAliases, globalAlias)
	if reason == "InvalidGlobalAlias" {
		status.InvalidGlobalAlias = globalAlias
	} else {
		status.InvalidGlobalAlias = ""
	}
	if state.Provisioning != nil && obs.Bound != nil && isPureReservationBucket(*obs.Bound, state.ExpectedReservation) {
		status.Provisioning.Phase = v1alpha1.GarageBucketProvisioningPhaseAbandoning
		return r.writeTransitionStatus(ctx, bucket, status, reason, message, true)
	}
	return garageBlocked(status, reason, message, scheduleBlocked())
}

func (r *GarageBucketReconciler) addLocalAlias(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	bucketID string,
	localAlias garage.LocalAlias,
) garageStep {
	_, err := r.Garage.AddBucketLocalAlias(ctx, bucketID, localAlias.AccessKeyID, localAlias.Alias)
	if err == nil {
		return garageDone(scheduleImmediate())
	}
	var reason, message string
	switch {
	case errors.Is(err, garage.ErrInvalidBucketAlias):
		reason = "InvalidLocalAlias"
		message = fmt.Sprintf("Garage rejected local alias %q: %s", localAlias.Alias, garageAPIErrorDetail(err))
	case errors.Is(err, garage.ErrBucketAlreadyExists):
		reason = "LocalAliasConflict"
		message = fmt.Sprintf("Local alias %q for access key %q is already assigned to another bucket.", localAlias.Alias, localAlias.AccessKeyID)
	case errors.Is(err, garage.ErrNoSuchAccessKey):
		reason = "LocalAliasKeyUnavailable"
		message = fmt.Sprintf("Garage access key %q was not found for local alias %q.", localAlias.AccessKeyID, localAlias.Alias)
	default:
		return garageFailure(bucket, "GarageAPIError", garageAPIErrorMessage(err), err)
	}
	status := *bucket.Status.DeepCopy()
	status.OwnedLocalAliases = removeOwnedLocalAlias(status.OwnedLocalAliases, localAlias)
	return garageBlocked(status, reason, message, scheduleBlocked())
}

func (r *GarageBucketReconciler) removeGlobalAlias(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	bucketID string,
	globalAlias string,
) reconcileSchedule {
	if _, err := r.Garage.RemoveBucketAlias(ctx, bucketID, globalAlias); err != nil && !errors.Is(err, garage.ErrNoSuchBucket) {
		if statusErr := r.writeStatus(ctx, bucket, *bucket.Status.DeepCopy(), readyReport{
			status:    metav1.ConditionUnknown,
			reason:    "GarageAPIError",
			message:   garageAPIErrorMessage(err),
			emitEvent: true,
		}); statusErr != nil {
			return scheduleError(statusErr)
		}
		return scheduleError(err)
	}
	return scheduleImmediate()
}

func (r *GarageBucketReconciler) finishAbandon(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	decision bucketDecision,
) garageStep {
	status := *bucket.Status.DeepCopy()
	status.BucketID = ""
	status.Provisioning = nil
	status.OwnedGlobalAliases = nil
	status.InvalidGlobalAlias = ""
	if decision.resume {
		return r.writeTransitionStatus(ctx, bucket, status, decision.reason, decision.message, false)
	}
	message := decision.message
	if decision.markInvalidAlias {
		status.InvalidGlobalAlias = state.GlobalAlias
		if prev := meta.FindStatusCondition(bucket.Status.Conditions, readyConditionType); prev != nil && prev.Reason == decision.reason && prev.Message != "" {
			message = prev.Message
		}
	}
	sched := scheduleBlocked()
	if state.HasFinalizer {
		sched = scheduleImmediate()
	}
	return garageBlocked(status, decision.reason, message, sched)
}

func (r *GarageBucketReconciler) lookupByAlias(ctx context.Context, alias string) (*garage.Bucket, error) {
	found, err := r.Garage.GetBucketInfo(ctx, garage.BucketReference{GlobalAlias: alias})
	if errors.Is(err, garage.ErrNoSuchBucket) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &found, nil
}

func (r *GarageBucketReconciler) lookupByID(ctx context.Context, bucketID string) (*garage.Bucket, bool, error) {
	found, err := r.Garage.GetBucketInfo(ctx, garage.BucketReference{ID: bucketID})
	if errors.Is(err, garage.ErrNoSuchBucket) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	return &found, false, nil
}
