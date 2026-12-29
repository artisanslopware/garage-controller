package controller

import (
	"context"
	"fmt"
	"slices"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type competingBucketClaims struct {
	Owner        bool
	Provisioning bool
	ClaimWins    bool
	ClaimPending bool
}

func decideUnboundExistingBucket(state bucketState, obs bucketObservation) bucketDecision {
	if !state.Adopt {
		return decideUnboundBlocked(state, "BucketAlreadyExists", fmt.Sprintf("Garage bucket with global alias %q already exists.", state.GlobalAlias))
	}
	if hasReservationGlobalAlias(obs.ByGlobal.GlobalAliases) || obs.CompetingProvisioning {
		return decideUnboundBlocked(state, "OwnershipConflict", fmt.Sprintf("Garage bucket %q is still being provisioned and cannot be adopted.", obs.ByGlobal.ID))
	}
	if obs.CompetingOwner {
		return decideUnboundBlocked(state, "OwnershipConflict", fmt.Sprintf("Garage bucket %q is already owned by another resource.", obs.ByGlobal.ID))
	}
	if state.AdoptingBucketID == "" {
		if obs.CompetingClaimWins || obs.CompetingClaimPending {
			return decideUnboundBlocked(state, "OwnershipConflict", fmt.Sprintf("Garage bucket %q is already being adopted by another resource.", obs.ByGlobal.ID))
		}
		if state.DeleteOnRemoval && !state.HasFinalizer {
			return bucketDecision{kind: bucketActionAddFinalizer}
		}
		return bucketDecision{kind: bucketActionClaimAdoption, bucketID: obs.ByGlobal.ID}
	}
	if obs.CompetingClaimWins {
		return decideUnboundBlocked(state, "OwnershipConflict", fmt.Sprintf("Garage bucket %q is already being adopted by another resource.", obs.ByGlobal.ID))
	}
	if obs.CompetingClaimPending {
		return bucketDecision{kind: bucketActionWaitAdoptionClaim, bucketID: obs.ByGlobal.ID}
	}
	if state.DeleteOnRemoval && !state.HasFinalizer {
		return bucketDecision{kind: bucketActionAddFinalizer}
	}
	return bucketDecision{kind: bucketActionAdoptBucket, bucketID: obs.ByGlobal.ID}
}

func isSameBucketObject(namespace, name string, uid types.UID, other *v1alpha1.GarageBucket) bool {
	if uid != "" && other.UID != "" {
		return other.UID == uid
	}
	return other.Namespace == namespace && other.Name == name
}

func bucketClaimPrecedes(aNamespace, aName string, aUID types.UID, bNamespace, bName string, bUID types.UID) bool {
	if aUID != "" && bUID != "" && aUID != bUID {
		return aUID < bUID
	}
	if aNamespace != bNamespace {
		return aNamespace < bNamespace
	}
	return aName < bName
}

func classifyCompetingBucketOwners(state bucketState, bucketID string, peers []v1alpha1.GarageBucket) competingBucketClaims {
	var claims competingBucketClaims
	for i := range peers {
		other := &peers[i]
		if isSameBucketObject(state.Namespace, state.Name, state.UID, other) {
			continue
		}
		if other.Status.BucketID == bucketID {
			if other.Status.Provisioning != nil {
				claims.Provisioning = true
			} else {
				claims.Owner = true
			}
			continue
		}
		if other.Status.AdoptingBucketID == bucketID {
			if bucketClaimPrecedes(other.Namespace, other.Name, other.UID, state.Namespace, state.Name, state.UID) {
				claims.ClaimWins = true
			} else {
				claims.ClaimPending = true
			}
		}
	}
	return claims
}

func (r *GarageBucketReconciler) observeCompetingBucketOwners(ctx context.Context, state bucketState, bucketID string) (competingBucketClaims, error) {
	var peers v1alpha1.GarageBucketList
	if err := r.APIReader.List(ctx, &peers); err != nil {
		return competingBucketClaims{}, err
	}
	return classifyCompetingBucketOwners(state, bucketID, peers.Items), nil
}

func bucketUnboundAdopt(obj client.Object) []string {
	bucket := obj.(*v1alpha1.GarageBucket)
	if bucket.Spec.Adopt && bucket.Status.BucketID == "" {
		return []string{"true"}
	}
	return nil
}

func bucketUnboundGlobalAlias(obj client.Object) []string {
	bucket := obj.(*v1alpha1.GarageBucket)
	if bucket.Status.BucketID == "" && bucket.Spec.GlobalAlias != "" {
		return []string{bucket.Spec.GlobalAlias}
	}
	return nil
}

func bucketClaimOrOwnerReleased(oldBucket, newBucket *v1alpha1.GarageBucket) bool {
	if oldBucket == nil || newBucket == nil {
		return false
	}
	// Promoting adoptingBucketID into bucketID retains exclusive ownership on the same bucket ID.
	claimReleased := oldBucket.Status.AdoptingBucketID != "" &&
		oldBucket.Status.AdoptingBucketID != newBucket.Status.AdoptingBucketID &&
		oldBucket.Status.AdoptingBucketID != newBucket.Status.BucketID
	bucketReleased := oldBucket.Status.BucketID != "" &&
		oldBucket.Status.BucketID != newBucket.Status.BucketID
	return claimReleased || bucketReleased
}

func removedOwnedGlobalAliases(oldBucket, newBucket *v1alpha1.GarageBucket) []string {
	if oldBucket == nil || newBucket == nil || oldBucket.Status.BucketID == "" || oldBucket.Status.Provisioning != nil {
		return nil
	}
	var removed []string
	for _, alias := range oldBucket.Status.OwnedGlobalAliases {
		if !slices.Contains(newBucket.Status.OwnedGlobalAliases, alias) {
			removed = append(removed, alias)
		}
	}
	return removed
}

func (r *GarageBucketReconciler) enqueueMatchingUnboundBuckets(
	ctx context.Context,
	peer *v1alpha1.GarageBucket,
	indexField string,
	indexValue string,
	q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	var buckets v1alpha1.GarageBucketList
	if err := r.List(ctx, &buckets, client.MatchingFields{indexField: indexValue}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list unbound buckets", "index", indexField, "value", indexValue, "peer", client.ObjectKeyFromObject(peer))
		return
	}
	for i := range buckets.Items {
		item := &buckets.Items[i]
		if isSameBucketObject(peer.Namespace, peer.Name, peer.UID, item) {
			continue
		}
		q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(item)})
	}
}

func (r *GarageBucketReconciler) bucketOwnershipReleaseHandler() handler.Funcs {
	return handler.Funcs{
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldBucket, okOld := e.ObjectOld.(*v1alpha1.GarageBucket)
			newBucket, okNew := e.ObjectNew.(*v1alpha1.GarageBucket)
			if !okOld || !okNew {
				return
			}
			if bucketClaimOrOwnerReleased(oldBucket, newBucket) {
				r.enqueueMatchingUnboundBuckets(ctx, newBucket, bucketUnboundAdoptIndex, "true", q)
			}
			for _, alias := range removedOwnedGlobalAliases(oldBucket, newBucket) {
				r.enqueueMatchingUnboundBuckets(ctx, newBucket, bucketUnboundGlobalAliasIndex, alias, q)
			}
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			deleted, ok := e.Object.(*v1alpha1.GarageBucket)
			if !ok || (deleted.Status.BucketID == "" && deleted.Status.AdoptingBucketID == "") {
				return
			}
			r.enqueueMatchingUnboundBuckets(ctx, deleted, bucketUnboundAdoptIndex, "true", q)
		},
	}
}
