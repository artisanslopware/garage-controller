package controller

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type bucketState struct {
	Namespace             string
	Name                  string
	UID                   types.UID
	S3Endpoint            string
	Deleting              bool
	HasFinalizer          bool
	HasLifecycleFinalizer bool
	Adopt                 bool
	DeleteOnRemoval       bool
	GlobalAlias           string
	ExpectedReservation   string
	Quotas                *v1alpha1.GarageBucketQuotas
	WebsiteAccess         *v1alpha1.GarageBucketWebsiteAccess
	CORSRules             *[]v1alpha1.GarageBucketCORSRule
	LifecycleRules        *[]v1alpha1.GarageBucketLifecycleRule
	LocalAliases          []v1alpha1.GarageBucketLocalAlias
	ConfigMapName         string
	BucketID              string
	Provisioning          *v1alpha1.GarageBucketProvisioning
	AdoptingBucketID      string
	OwnedGlobalAliases    []string
	InvalidGlobalAlias    string
	OwnedLocalAliases     []garage.LocalAlias
	OwnedLifecycle        bool
}

type observationKind int

const (
	observeNone observationKind = iota
	observeBoundByID
	observeUnboundPrecheck
	observeReservedLookup
	observeReservedOnly
)

type bucketObservation struct {
	Bound                 *garage.Bucket
	BoundAbsent           bool
	ByReservation         *garage.Bucket
	ByGlobal              *garage.Bucket
	CompetingOwner        bool
	CompetingProvisioning bool
	CompetingClaimWins    bool
	CompetingClaimPending bool
	DesiredLocalAliases   []garage.LocalAlias
	UnresolvedKeyRef      string
}

type bucketActionKind int

const (
	bucketActionNone bucketActionKind = iota
	bucketActionAddFinalizer
	bucketActionReleaseFinalizer
	bucketActionAddLifecycleFinalizer
	bucketActionReleaseLifecycleFinalizer
	bucketActionClaimLifecycleOwnership
	bucketActionReleaseLifecycleOwnership
	bucketActionReserve
	bucketActionCreateBucket
	bucketActionClaimAdoption
	bucketActionClearAdoptionClaim
	bucketActionWaitAdoptionClaim
	bucketActionAdoptBucket
	bucketActionBindBucket
	bucketActionStageAbandon
	bucketActionClaimOwnedGlobalAlias
	bucketActionAddGlobalAlias
	bucketActionRemoveGlobalAlias
	bucketActionPruneOwnedGlobalAlias
	bucketActionRemoveReservationAlias
	bucketActionFinishProvisioning
	bucketActionUpdateBucket
	bucketActionClaimOwnedLocalAlias
	bucketActionAddLocalAlias
	bucketActionRemoveLocalAlias
	bucketActionPruneOwnedLocalAlias
	bucketActionDeleteBucket
	bucketActionFinishAbandon
	bucketActionFinalizeReady
	bucketActionReportStatus
)

type bucketDecision struct {
	kind               bucketActionKind
	bucketID           string
	globalAlias        string
	update             garage.BucketUpdate
	localAlias         garage.LocalAlias
	reason             string
	message            string
	markInvalidAlias   bool
	clearProvisioning  bool
	clearAdoptionClaim bool
	resume             bool
}

func stateFromBucket(bucket *v1alpha1.GarageBucket) (bucketState, error) {
	owned := make([]garage.LocalAlias, len(bucket.Status.OwnedLocalAliases))
	for i, a := range bucket.Status.OwnedLocalAliases {
		owned[i] = garage.LocalAlias{AccessKeyID: a.AccessKeyID, Alias: a.Alias}
	}
	state := bucketState{
		Namespace:             bucket.Namespace,
		Name:                  bucket.Name,
		UID:                   bucket.UID,
		Deleting:              !bucket.DeletionTimestamp.IsZero(),
		HasFinalizer:          controllerutil.ContainsFinalizer(bucket, garageBucketFinalizer),
		HasLifecycleFinalizer: controllerutil.ContainsFinalizer(bucket, garageBucketLifecycleFinalizer),
		Adopt:                 bucket.Spec.Adopt,
		DeleteOnRemoval:       bucket.Spec.DeletionPolicy == v1alpha1.GarageBucketDeletionPolicyDelete,
		GlobalAlias:           bucket.Spec.GlobalAlias,
		Quotas:                bucket.Spec.Quotas,
		WebsiteAccess:         bucket.Spec.WebsiteAccess,
		CORSRules:             bucket.Spec.CORSRules,
		LifecycleRules:        bucket.Spec.LifecycleRules,
		LocalAliases:          bucket.Spec.LocalAliases,
		ConfigMapName:         bucket.Spec.ConfigMapName,
		BucketID:              bucket.Status.BucketID,
		Provisioning:          bucket.Status.Provisioning,
		AdoptingBucketID:      bucket.Status.AdoptingBucketID,
		OwnedGlobalAliases:    slices.Clone(bucket.Status.OwnedGlobalAliases),
		InvalidGlobalAlias:    bucket.Status.InvalidGlobalAlias,
		OwnedLocalAliases:     owned,
		OwnedLifecycle:        bucket.Status.OwnedLifecycle,
	}
	if bucket.UID != "" {
		state.ExpectedReservation = bucketReservationAlias(bucket.UID)
	} else if !state.Deleting && state.BucketID == "" && !state.isKnownInvalidGlobalAlias() {
		return bucketState{}, errors.New("GarageBucket UID is required")
	}
	return state, nil
}

func (s bucketState) hasReservedPrefix() bool {
	return strings.HasPrefix(s.GlobalAlias, reservationAliasPrefix)
}

func (s bucketState) isKnownInvalidGlobalAlias() bool {
	return s.InvalidGlobalAlias != "" && s.InvalidGlobalAlias == s.GlobalAlias
}

func (s bucketState) ownsProvisioningReservation() bool {
	return s.Provisioning != nil &&
		s.ExpectedReservation != "" &&
		s.Provisioning.ReservationAlias == s.ExpectedReservation
}

func (s bucketState) hasValidProvisioning() bool {
	return s.ownsProvisioningReservation() && !s.hasReservedPrefix()
}

func (s bucketState) needsFinalizerSync() bool {
	return !s.Deleting && s.BucketID != "" && s.Provisioning == nil && s.DeleteOnRemoval != s.HasFinalizer
}

func (s bucketState) needsLifecycleFinalizerRelease() bool {
	return !s.Deleting && !s.OwnedLifecycle && s.HasLifecycleFinalizer && (s.BucketID == "" || (s.Provisioning == nil && s.LifecycleRules == nil))
}

func (s bucketState) canReconcileConfigMaps() bool {
	return !s.Deleting &&
		s.Provisioning == nil &&
		s.AdoptingBucketID == "" &&
		s.UID != "" &&
		!s.hasReservedPrefix() &&
		(s.BucketID != "" || !s.isKnownInvalidGlobalAlias()) &&
		!s.needsFinalizerSync() &&
		!s.needsLifecycleFinalizerRelease()
}

func requiredObservation(state bucketState) observationKind {
	if state.Deleting {
		if !state.HasFinalizer && !state.HasLifecycleFinalizer {
			return observeNone
		}
		if state.Provisioning != nil {
			if !state.ownsProvisioningReservation() {
				return observeNone
			}
			if state.BucketID == "" && state.Provisioning.Phase == v1alpha1.GarageBucketProvisioningPhaseReserved {
				return observeReservedOnly
			}
			if state.BucketID != "" && !state.DeleteOnRemoval {
				return observeBoundByID
			}
			return observeNone
		}
		if state.BucketID != "" && !state.DeleteOnRemoval && state.HasLifecycleFinalizer && state.OwnedLifecycle {
			return observeBoundByID
		}
		return observeNone
	}

	if state.needsLifecycleFinalizerRelease() ||
		state.hasReservedPrefix() ||
		(state.Provisioning != nil && !state.hasValidProvisioning()) ||
		(state.BucketID == "" && state.Provisioning == nil && state.isKnownInvalidGlobalAlias()) ||
		(state.BucketID == "" && state.Provisioning == nil && state.AdoptingBucketID != "" && !state.Adopt) ||
		state.needsFinalizerSync() {
		return observeNone
	}
	if state.BucketID != "" {
		return observeBoundByID
	}
	if state.Provisioning == nil {
		return observeUnboundPrecheck
	}
	return observeReservedLookup
}

func decideGarageBucket(state bucketState, obs bucketObservation) bucketDecision {
	if state.Deleting {
		return decideDeletingBucket(state, obs)
	}
	if state.needsLifecycleFinalizerRelease() {
		return bucketDecision{kind: bucketActionReleaseLifecycleFinalizer}
	}
	if state.hasReservedPrefix() {
		if state.HasFinalizer && state.BucketID == "" && state.Provisioning == nil && state.AdoptingBucketID == "" {
			return bucketDecision{kind: bucketActionReleaseFinalizer}
		}
		return bucketDecision{
			kind:               bucketActionReportStatus,
			reason:             "InvalidGlobalAlias",
			message:            fmt.Sprintf("Garage bucket global alias %q uses the reserved %q prefix.", state.GlobalAlias, reservationAliasPrefix),
			markInvalidAlias:   true,
			clearAdoptionClaim: state.AdoptingBucketID != "",
		}
	}
	if state.Provisioning != nil && !state.hasValidProvisioning() {
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "OwnershipConflict",
			message: fmt.Sprintf("Garage reservation alias %q does not belong to this resource.", state.Provisioning.ReservationAlias),
		}
	}
	if state.BucketID == "" && state.Provisioning == nil && state.isKnownInvalidGlobalAlias() {
		if state.HasFinalizer && state.AdoptingBucketID == "" {
			return bucketDecision{kind: bucketActionReleaseFinalizer}
		}
		return bucketDecision{
			kind:               bucketActionReportStatus,
			reason:             "InvalidGlobalAlias",
			message:            fmt.Sprintf("Garage rejected global alias %q.", state.GlobalAlias),
			markInvalidAlias:   true,
			clearAdoptionClaim: state.AdoptingBucketID != "",
		}
	}
	if state.BucketID == "" {
		return decideUnboundBucket(state, obs)
	}
	if state.Provisioning != nil {
		return decideProvisioningBoundBucket(state, obs)
	}
	return decideSteadyBoundBucket(state, obs)
}

func decideDeletingBucket(state bucketState, obs bucketObservation) bucketDecision {
	if !state.HasFinalizer && !state.HasLifecycleFinalizer {
		return bucketDecision{kind: bucketActionNone}
	}
	if state.Provisioning != nil {
		if !state.ownsProvisioningReservation() {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "OwnershipConflict",
				message: fmt.Sprintf("Garage reservation alias %q does not belong to this resource.", state.Provisioning.ReservationAlias),
			}
		}
		if state.BucketID == "" {
			if state.Provisioning.Phase == v1alpha1.GarageBucketProvisioningPhaseReserved &&
				obs.ByReservation != nil &&
				isPureReservationBucket(*obs.ByReservation, state.ExpectedReservation) {
				// Pin the bucket ID before deleting so retries never re-resolve the reservation alias.
				return bucketDecision{kind: bucketActionStageAbandon, bucketID: obs.ByReservation.ID}
			}
			return releaseDeletingFinalizer(state)
		}
		if state.DeleteOnRemoval {
			return bucketDecision{kind: bucketActionDeleteBucket, bucketID: state.BucketID}
		}
		if obs.BoundAbsent || obs.Bound == nil {
			return releaseDeletingFinalizer(state)
		}
		if isPureReservationBucket(*obs.Bound, state.ExpectedReservation) {
			return bucketDecision{kind: bucketActionDeleteBucket, bucketID: state.BucketID}
		}
		if state.Provisioning.Phase == v1alpha1.GarageBucketProvisioningPhaseReserved &&
			slices.Contains(obs.Bound.GlobalAliases, state.ExpectedReservation) {
			return bucketDecision{kind: bucketActionRemoveReservationAlias, bucketID: state.BucketID}
		}
		return releaseDeletingFinalizer(state)
	}
	if state.BucketID != "" && state.DeleteOnRemoval {
		return bucketDecision{kind: bucketActionDeleteBucket, bucketID: state.BucketID}
	}
	if state.BucketID != "" && !state.DeleteOnRemoval && state.HasLifecycleFinalizer && state.OwnedLifecycle {
		if obs.BoundAbsent || obs.Bound == nil || len(obs.Bound.LifecycleRules) == 0 {
			return bucketDecision{kind: bucketActionReleaseLifecycleOwnership}
		}
		empty := []garage.BucketLifecycleRule{}
		return bucketDecision{
			kind:     bucketActionUpdateBucket,
			bucketID: state.BucketID,
			update:   garage.BucketUpdate{LifecycleRules: &empty},
		}
	}
	return releaseDeletingFinalizer(state)
}

func releaseDeletingFinalizer(state bucketState) bucketDecision {
	if state.HasLifecycleFinalizer {
		return bucketDecision{kind: bucketActionReleaseLifecycleFinalizer}
	}
	return bucketDecision{kind: bucketActionReleaseFinalizer}
}

func decideSteadyBoundBucket(state bucketState, obs bucketObservation) bucketDecision {
	if state.DeleteOnRemoval && !state.HasFinalizer {
		return bucketDecision{kind: bucketActionAddFinalizer}
	}
	if !state.DeleteOnRemoval && state.HasFinalizer {
		return bucketDecision{kind: bucketActionReleaseFinalizer}
	}
	if obs.BoundAbsent || obs.Bound == nil {
		if obs.BoundAbsent && state.LifecycleRules == nil {
			if state.OwnedLifecycle {
				return bucketDecision{kind: bucketActionReleaseLifecycleOwnership}
			}
			if state.HasLifecycleFinalizer {
				return bucketDecision{kind: bucketActionReleaseLifecycleFinalizer}
			}
		}
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "BucketNotFound",
			message: fmt.Sprintf("Garage bucket %q was not found.", state.BucketID),
		}
	}
	// Reconcile already-owned lifecycle rules independently of unrelated alias or config conflicts.
	if decision, pending := decideOwnedLifecycle(state, obs); pending {
		return decision
	}
	if decision, pending := decideGlobalAliasPrepare(state, obs); pending {
		return decision
	}
	var update garage.BucketUpdate
	if state.Quotas != nil {
		desiredQuotas, err := normalizeBucketQuotas(state.Quotas)
		if err != nil {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "InvalidQuotas",
				message: err.Error(),
			}
		}
		if !bucketQuotasEqual(obs.Bound.Quotas, desiredQuotas) {
			update.Quotas = &desiredQuotas
		}
	}
	if state.WebsiteAccess != nil {
		desiredWebsite, err := normalizeBucketWebsiteAccess(state.WebsiteAccess)
		if err != nil {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "InvalidWebsiteAccess",
				message: err.Error(),
			}
		}
		if !bucketWebsiteEqual(*obs.Bound, desiredWebsite) {
			update.WebsiteAccess = &desiredWebsite
		}
	}
	if state.CORSRules != nil {
		desiredCORS, err := normalizeBucketCORSRules(*state.CORSRules)
		if err != nil {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "InvalidCORSRules",
				message: err.Error(),
			}
		}
		if !bucketCORSRulesEqual(obs.Bound.CORSRules, desiredCORS) {
			update.CORSRules = &desiredCORS
		}
	}
	if state.LifecycleRules != nil && !state.OwnedLifecycle {
		if _, err := normalizeBucketLifecycleRules(*state.LifecycleRules); err != nil {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "InvalidLifecycleRules",
				message: err.Error(),
			}
		}
		if len(obs.Bound.LifecycleRules) > 0 {
			if state.HasLifecycleFinalizer {
				return bucketDecision{kind: bucketActionReleaseLifecycleFinalizer}
			}
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "OwnershipConflict",
				message: fmt.Sprintf("Garage bucket %q already has externally managed lifecycle rules.", state.BucketID),
			}
		}
		if !state.HasLifecycleFinalizer {
			return bucketDecision{kind: bucketActionAddLifecycleFinalizer}
		}
		return bucketDecision{kind: bucketActionClaimLifecycleOwnership}
	}
	if update.Quotas != nil || update.WebsiteAccess != nil || update.CORSRules != nil {
		return bucketDecision{kind: bucketActionUpdateBucket, bucketID: state.BucketID, update: update}
	}
	if err := validateLocalAliasSpecs(state.LocalAliases); err != nil {
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "InvalidLocalAlias",
			message: err.Error(),
		}
	}
	if decision, pending := decideLocalAliases(state.BucketID, obs.DesiredLocalAliases, obs.Bound.LocalAliases, state.OwnedLocalAliases, obs.UnresolvedKeyRef); pending {
		return decision
	}
	if decision, pending := decideGlobalAliasCollect(state, obs); pending {
		return decision
	}
	return bucketDecision{kind: bucketActionFinalizeReady, bucketID: state.BucketID}
}

func decideOwnedLifecycle(state bucketState, obs bucketObservation) (bucketDecision, bool) {
	if !state.OwnedLifecycle {
		return bucketDecision{}, false
	}
	if state.LifecycleRules == nil {
		if len(obs.Bound.LifecycleRules) > 0 {
			empty := []garage.BucketLifecycleRule{}
			return bucketDecision{
				kind:     bucketActionUpdateBucket,
				bucketID: state.BucketID,
				update:   garage.BucketUpdate{LifecycleRules: &empty},
			}, true
		}
		return bucketDecision{kind: bucketActionReleaseLifecycleOwnership}, true
	}
	if !state.HasLifecycleFinalizer {
		return bucketDecision{kind: bucketActionAddLifecycleFinalizer}, true
	}
	desiredLifecycle, err := normalizeBucketLifecycleRules(*state.LifecycleRules)
	if err != nil {
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "InvalidLifecycleRules",
			message: err.Error(),
		}, true
	}
	if !bucketLifecycleRulesEqual(obs.Bound.LifecycleRules, desiredLifecycle) {
		return bucketDecision{
			kind:     bucketActionUpdateBucket,
			bucketID: state.BucketID,
			update:   garage.BucketUpdate{LifecycleRules: &desiredLifecycle},
		}, true
	}
	return bucketDecision{}, false
}

func decideGlobalAliasPrepare(state bucketState, obs bucketObservation) (bucketDecision, bool) {
	desired := state.GlobalAlias
	observed := obs.Bound.GlobalAliases
	owned := state.OwnedGlobalAliases

	if decision, pending := pruneAbsentOwnedGlobalAlias(observed, owned, desired); pending {
		return decision, true
	}

	hasDesired := slices.Contains(observed, desired)
	ownsDesired := slices.Contains(owned, desired)

	if hasDesired && !ownsDesired {
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "OwnershipConflict",
			message: fmt.Sprintf("Global alias %q already exists on bucket %q outside this resource.", desired, state.BucketID),
		}, true
	}
	if !hasDesired && !ownsDesired {
		if state.isKnownInvalidGlobalAlias() {
			return bucketDecision{
				kind:             bucketActionReportStatus,
				reason:           "InvalidGlobalAlias",
				message:          fmt.Sprintf("Garage rejected global alias %q.", desired),
				markInvalidAlias: true,
			}, true
		}
		if obs.ByGlobal != nil {
			if obs.ByGlobal.ID != state.BucketID {
				return bucketDecision{
					kind:    bucketActionReportStatus,
					reason:  "BucketAlreadyExists",
					message: fmt.Sprintf("Garage bucket with global alias %q already exists.", desired),
				}, true
			}
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "OwnershipConflict",
				message: fmt.Sprintf("Global alias %q already exists on bucket %q outside this resource.", desired, state.BucketID),
			}, true
		}
		return bucketDecision{kind: bucketActionClaimOwnedGlobalAlias, globalAlias: desired}, true
	}
	if !hasDesired {
		return bucketDecision{kind: bucketActionAddGlobalAlias, bucketID: state.BucketID, globalAlias: desired}, true
	}
	return bucketDecision{}, false
}

func decideGlobalAliasCollect(state bucketState, obs bucketObservation) (bucketDecision, bool) {
	sortedOwned := slices.Clone(state.OwnedGlobalAliases)
	slices.Sort(sortedOwned)
	for _, own := range sortedOwned {
		if own != state.GlobalAlias && slices.Contains(obs.Bound.GlobalAliases, own) {
			return bucketDecision{kind: bucketActionRemoveGlobalAlias, bucketID: state.BucketID, globalAlias: own}, true
		}
	}
	return bucketDecision{}, false
}

// Release obsolete ownership claims confirmed absent in Garage before evaluating
// other transitions so blocked or interrupted paths never retain stale claims.
func pruneAbsentOwnedGlobalAlias(observed, owned []string, desired string) (bucketDecision, bool) {
	sortedOwned := slices.Clone(owned)
	slices.Sort(sortedOwned)
	for _, own := range sortedOwned {
		if own != desired && !slices.Contains(observed, own) {
			return bucketDecision{kind: bucketActionPruneOwnedGlobalAlias, globalAlias: own}, true
		}
	}
	return bucketDecision{}, false
}

func hasAbsentObsoleteOwnedGlobalAlias(observed, owned []string, desired string) bool {
	_, pending := pruneAbsentOwnedGlobalAlias(observed, owned, desired)
	return pending
}

func hasAnyOwnedGlobalAlias(observed, owned []string) bool {
	for _, alias := range owned {
		if slices.Contains(observed, alias) {
			return true
		}
	}
	return false
}

func hasObsoleteOwnedGlobalAlias(owned []string, desired string) bool {
	for _, alias := range owned {
		if alias != desired {
			return true
		}
	}
	return false
}

func removeOwnedGlobalAlias(aliases []string, target string) []string {
	return slices.DeleteFunc(slices.Clone(aliases), func(item string) bool {
		return item == target
	})
}

func decideLocalAliases(bucketID string, desired, observed, owned []garage.LocalAlias, unresolvedKeyRef string) (bucketDecision, bool) {
	if unresolvedKeyRef != "" {
		return bucketDecision{
			kind:    bucketActionReportStatus,
			reason:  "LocalAliasKeyUnavailable",
			message: fmt.Sprintf("Waiting for GarageAccessKey %q to be ready.", unresolvedKeyRef),
		}, true
	}
	sortedDesired := sortedLocalAliases(desired)
	for _, want := range sortedDesired {
		if slices.Contains(observed, want) && !slices.Contains(owned, want) {
			return bucketDecision{
				kind:    bucketActionReportStatus,
				reason:  "OwnershipConflict",
				message: fmt.Sprintf("Local alias %q for access key %q already exists outside this resource.", want.Alias, want.AccessKeyID),
			}, true
		}
	}
	for _, want := range sortedDesired {
		if !slices.Contains(owned, want) {
			return bucketDecision{kind: bucketActionClaimOwnedLocalAlias, localAlias: want}, true
		}
	}
	for _, want := range sortedDesired {
		if !slices.Contains(observed, want) {
			return bucketDecision{kind: bucketActionAddLocalAlias, bucketID: bucketID, localAlias: want}, true
		}
	}
	for _, own := range sortedLocalAliases(owned) {
		if slices.Contains(desired, own) {
			continue
		}
		if slices.Contains(observed, own) {
			return bucketDecision{kind: bucketActionRemoveLocalAlias, bucketID: bucketID, localAlias: own}, true
		}
		return bucketDecision{kind: bucketActionPruneOwnedLocalAlias, localAlias: own}, true
	}
	return bucketDecision{}, false
}

func validateLocalAliasSpecs(specs []v1alpha1.GarageBucketLocalAlias) error {
	seen := make(map[v1alpha1.GarageBucketLocalAlias]struct{}, len(specs))
	for _, entry := range specs {
		if entry.AccessKeyRef == "" || entry.Alias == "" {
			return errors.New("localAliases entries require accessKeyRef and alias")
		}
		if _, dup := seen[entry]; dup {
			return fmt.Errorf("duplicate localAlias %q for accessKeyRef %q", entry.Alias, entry.AccessKeyRef)
		}
		seen[entry] = struct{}{}
	}
	return nil
}

func sortedLocalAliases(aliases []garage.LocalAlias) []garage.LocalAlias {
	out := slices.Clone(aliases)
	slices.SortFunc(out, func(a, b garage.LocalAlias) int {
		if c := cmp.Compare(a.AccessKeyID, b.AccessKeyID); c != 0 {
			return c
		}
		return cmp.Compare(a.Alias, b.Alias)
	})
	return out
}

func sortOwnedLocalAliases(aliases []v1alpha1.GarageBucketOwnedLocalAlias) {
	slices.SortFunc(aliases, func(a, b v1alpha1.GarageBucketOwnedLocalAlias) int {
		if c := cmp.Compare(a.AccessKeyID, b.AccessKeyID); c != 0 {
			return c
		}
		return cmp.Compare(a.Alias, b.Alias)
	})
}

func removeOwnedLocalAlias(aliases []v1alpha1.GarageBucketOwnedLocalAlias, target garage.LocalAlias) []v1alpha1.GarageBucketOwnedLocalAlias {
	entry := v1alpha1.GarageBucketOwnedLocalAlias{
		AccessKeyID: target.AccessKeyID,
		Alias:       target.Alias,
	}
	return slices.DeleteFunc(slices.Clone(aliases), func(item v1alpha1.GarageBucketOwnedLocalAlias) bool {
		return item == entry
	})
}
