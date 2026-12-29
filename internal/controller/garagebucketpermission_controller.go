package controller

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

const (
	permissionFinalizer   = "garage.artisanslopware.github.io/bucket-permission-cleanup"
	bucketRefIndex        = "spec.bucketRef"
	accessKeyRefIndex     = "spec.accessKeyRef"
	permissionTargetIndex = "status.target"
)

// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebucketpermissions,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebucketpermissions/status,verbs=get;patch;update
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagebucketpermissions/finalizers,verbs=update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// GarageBucketPermissionReconciler manages grants between namespaced resources.
type GarageBucketPermissionReconciler struct {
	client.Client
	APIReader           client.Reader
	Garage              garage.BucketPermissionClient
	Recorder            recorder.EventRecorder
	ReconcileInterval   time.Duration
	FinalizerRPCTimeout time.Duration
}

// SetupWithManager serializes claims for the same Garage pair within the single controller instance.
func (r *GarageBucketPermissionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	indexer := mgr.GetFieldIndexer()
	permission := &v1alpha1.GarageBucketPermission{}
	if err := indexer.IndexField(context.Background(), permission, bucketRefIndex, permissionBucketRef); err != nil {
		return err
	}
	if err := indexer.IndexField(context.Background(), permission, accessKeyRefIndex, permissionAccessKeyRef); err != nil {
		return err
	}
	if err := indexer.IndexField(context.Background(), permission, permissionTargetIndex, permissionTarget); err != nil {
		return err
	}

	dependencies := builder.WithPredicates(predicate.Funcs{UpdateFunc: permissionDependencyUpdate})
	return ctrl.NewControllerManagedBy(mgr).
		For(permission, builder.WithPredicates(predicate.Funcs{UpdateFunc: permissionUpdate})).
		Watches(&v1alpha1.GarageBucketPermission{}, r.permissionOwnershipReleaseHandler()).
		Watches(&v1alpha1.GarageBucket{}, handler.EnqueueRequestsFromMapFunc(r.permissionsFor(bucketRefIndex)), dependencies).
		Watches(&v1alpha1.GarageAccessKey{}, handler.EnqueueRequestsFromMapFunc(r.permissionsFor(accessKeyRefIndex)), dependencies).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).Complete(r)
}

func permissionBucketRef(obj client.Object) []string {
	return []string{obj.(*v1alpha1.GarageBucketPermission).Spec.BucketRef}
}

func permissionAccessKeyRef(obj client.Object) []string {
	return []string{obj.(*v1alpha1.GarageBucketPermission).Spec.AccessKeyRef}
}

func permissionTargetKey(bucketID, keyID string) string {
	if bucketID == "" || keyID == "" {
		return ""
	}
	return bucketID + "/" + keyID
}

func permissionTarget(obj client.Object) []string {
	p := obj.(*v1alpha1.GarageBucketPermission)
	if target := permissionTargetKey(p.Status.BucketID, p.Status.AccessKeyID); target != "" {
		return []string{target}
	}
	return nil
}

func (r *GarageBucketPermissionReconciler) enqueueMatchingPeerPermissions(
	ctx context.Context,
	peer *v1alpha1.GarageBucketPermission,
	target string,
	released grants,
	q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	if target == "" || released == (grants{}) {
		return
	}
	var peers v1alpha1.GarageBucketPermissionList
	if err := r.List(ctx, &peers, client.InNamespace(peer.Namespace), client.MatchingFields{permissionTargetIndex: target}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list peer permissions", "target", target, "peer", client.ObjectKeyFromObject(peer))
		return
	}
	for i := range peers.Items {
		candidate := &peers.Items[i]
		if candidate.Namespace == peer.Namespace && candidate.Name == peer.Name && (peer.UID == "" || candidate.UID == peer.UID) {
			continue
		}
		if !candidate.DeletionTimestamp.IsZero() {
			continue
		}
		if !hasReadyCondition(candidate.Status.Conditions, metav1.ConditionFalse, "OwnershipConflict", candidate.Generation) {
			continue
		}
		if both(released, without(candidate.Spec.Permissions, candidate.Status.Owned)) == (grants{}) {
			continue
		}
		q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(candidate)})
	}
}

func (r *GarageBucketPermissionReconciler) permissionOwnershipReleaseHandler() handler.Funcs {
	return handler.Funcs{
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldPerm, okOld := e.ObjectOld.(*v1alpha1.GarageBucketPermission)
			newPerm, okNew := e.ObjectNew.(*v1alpha1.GarageBucketPermission)
			if !okOld || !okNew {
				return
			}
			oldTarget := permissionTargetKey(oldPerm.Status.BucketID, oldPerm.Status.AccessKeyID)
			newTarget := permissionTargetKey(newPerm.Status.BucketID, newPerm.Status.AccessKeyID)
			var released grants
			if oldTarget != newTarget || (oldPerm.UID != "" && newPerm.UID != "" && oldPerm.UID != newPerm.UID) {
				released = oldPerm.Status.Owned
			} else {
				released = without(oldPerm.Status.Owned, newPerm.Status.Owned)
			}
			r.enqueueMatchingPeerPermissions(ctx, oldPerm, oldTarget, released, q)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			deleted, ok := e.Object.(*v1alpha1.GarageBucketPermission)
			if !ok {
				return
			}
			target := permissionTargetKey(deleted.Status.BucketID, deleted.Status.AccessKeyID)
			r.enqueueMatchingPeerPermissions(ctx, deleted, target, deleted.Status.Owned, q)
		},
	}
}

func (r *GarageBucketPermissionReconciler) permissionsFor(field string) handler.MapFunc {
	return func(ctx context.Context, obj client.Object) []ctrl.Request {
		var permissions v1alpha1.GarageBucketPermissionList
		if err := r.List(ctx, &permissions, client.InNamespace(obj.GetNamespace()), client.MatchingFields{field: obj.GetName()}); err != nil {
			log.FromContext(ctx).Error(err, "Failed to list dependent permissions", "field", field, "dependency", client.ObjectKeyFromObject(obj))
			return nil
		}
		requests := make([]ctrl.Request, len(permissions.Items))
		for i := range permissions.Items {
			requests[i].NamespacedName = client.ObjectKeyFromObject(&permissions.Items[i])
		}
		return requests
	}
}

// Status writes must not bypass the delay before verifying Garage mutations.
func permissionUpdate(e event.UpdateEvent) bool {
	old, current := e.ObjectOld, e.ObjectNew
	return old.GetGeneration() != current.GetGeneration() ||
		old.GetDeletionTimestamp().IsZero() != current.GetDeletionTimestamp().IsZero() ||
		!slices.Equal(old.GetFinalizers(), current.GetFinalizers())
}

type grants = v1alpha1.GarageBucketPermissions

func without(a, b grants) grants {
	return grants{Read: a.Read && !b.Read, Write: a.Write && !b.Write, Owner: a.Owner && !b.Owner}
}

func both(a, b grants) grants {
	return grants{Read: a.Read && b.Read, Write: a.Write && b.Write, Owner: a.Owner && b.Owner}
}

func unionGrants(a, b grants) grants {
	return grants{Read: a.Read || b.Read, Write: a.Write || b.Write, Owner: a.Owner || b.Owner}
}

type permissionDecision struct {
	deny, allow grants
	conflict    bool
}

func decidePermissions(desired, actual, owned grants) permissionDecision {
	if revoke := both(actual, without(owned, desired)); revoke != (grants{}) {
		return permissionDecision{deny: revoke}
	}
	if both(actual, without(desired, owned)) != (grants{}) {
		return permissionDecision{conflict: true}
	}
	return permissionDecision{allow: without(desired, actual)}
}

func resolvePinnedTarget(pinnedBucketID, pinnedKeyID, readyBucketID, readyKeyID string) (bucketID, keyID string, ready bool) {
	if readyBucketID == "" || readyKeyID == "" {
		return pinnedBucketID, pinnedKeyID, false
	}
	if pinnedBucketID != "" || pinnedKeyID != "" {
		return pinnedBucketID, pinnedKeyID, pinnedBucketID == readyBucketID && pinnedKeyID == readyKeyID
	}
	return readyBucketID, readyKeyID, true
}

func canRevokePinned(bucketID, keyID string, owned, desired grants) bool {
	return bucketID != "" && keyID != "" && without(owned, desired) != (grants{})
}

func hasCompetingGrantClaim(selfName, bucketID, keyID string, allow grants, peers []v1alpha1.GarageBucketPermission) bool {
	for i := range peers {
		other := &peers[i]
		if other.Name == selfName || other.Status.BucketID != bucketID || other.Status.AccessKeyID != keyID {
			continue
		}
		if both(allow, other.Status.Owned) != (grants{}) {
			return true
		}
	}
	return false
}

// Reconcile pins Garage IDs so a recreated reference cannot redirect a grant.
func (r *GarageBucketPermissionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.APIReader == nil {
		return ctrl.Result{}, errors.New("bucket permission API reader is required")
	}
	var p v1alpha1.GarageBucketPermission
	if err := r.APIReader.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !p.DeletionTimestamp.IsZero()
	if deleting && !controllerutil.ContainsFinalizer(&p, permissionFinalizer) {
		return ctrl.Result{}, nil
	}
	if err := validateGarageBucketPermissionStatus(&p.Status); err != nil {
		return r.reportPermission(ctx, &p, p.Status.DeepCopy(), readyReport{
			status:    metav1.ConditionFalse,
			reason:    "InvalidStatus",
			message:   "GarageBucketPermission status is inconsistent: " + err.Error() + ".",
			emitEvent: true,
		}, scheduleBlocked())
	}
	if !deleting {
		added, err := addFinalizer(ctx, r.Client, &p, permissionFinalizer)
		if err != nil || added {
			return ctrl.Result{}, err
		}
	}
	status := p.Status.DeepCopy()
	if deleting && status.Owned == (grants{}) {
		return r.release(ctx, &p)
	}
	ready := false
	if !deleting {
		var err error
		ready, err = r.resolve(ctx, &p, status)
		if err != nil {
			return ctrl.Result{}, err
		}
		// Revocations use already-pinned Garage IDs so an unavailable or drifted dependency cannot block reducing privileges.
		if !ready && !canRevokePinned(status.BucketID, status.AccessKeyID, status.Owned, p.Spec.Permissions) {
			return r.reportPermission(ctx, &p, status, readyReport{
				status:    metav1.ConditionFalse,
				reason:    "ReferencesUnavailable",
				message:   "Waiting for the original bucket and access key to be ready.",
				emitEvent: true,
			}, scheduleBlocked())
		}
	}
	if r.Garage == nil {
		return ctrl.Result{}, errors.New("garage bucket permission client is required")
	}
	rpcCtx := ctx
	if deleting {
		var cancel context.CancelFunc
		rpcCtx, cancel = finalizerRPCContext(ctx, r.FinalizerRPCTimeout)
		defer cancel()
	}
	actual, err := r.Garage.GetBucketKeyPermissions(rpcCtx, status.BucketID, status.AccessKeyID)
	if err != nil {
		if permissionTargetMissing(err) {
			return r.missingPermissionTarget(ctx, &p, status)
		}
		return r.reportPermission(ctx, &p, status, readyReport{
			status:    metav1.ConditionUnknown,
			reason:    "GarageAPIError",
			message:   "Garage could not confirm the permission state.",
			emitEvent: true,
		}, scheduleError(err))
	}
	desired := p.Spec.Permissions
	if deleting {
		desired = grants{}
	}
	decision := decidePermissions(desired, grants(actual), status.Owned)
	switch {
	case decision.deny != (grants{}):
		if !hasReadyCondition(status.Conditions, metav1.ConditionUnknown, "RevokeFailed", p.Generation) {
			if _, err := r.reportPermission(ctx, &p, status, readyReport{
				status:  metav1.ConditionFalse,
				reason:  "Revoking",
				message: "Revoking removed permissions.",
			}, scheduleNone()); err != nil {
				return ctrl.Result{}, err
			}
		}
		if err := r.Garage.DenyBucketKey(rpcCtx, status.BucketID, status.AccessKeyID, garage.BucketPermissions(decision.deny)); err != nil {
			return r.permissionMutationError(ctx, &p, status, "RevokeFailed", "Garage could not confirm the permission revocation.", err)
		}
		return scheduleAfter(time.Second).result(r.ReconcileInterval)
	case deleting:
		return r.release(ctx, &p)
	}
	status.Owned = both(status.Owned, desired)
	if !ready {
		return r.reportPermission(ctx, &p, status, readyReport{
			status:    metav1.ConditionFalse,
			reason:    "ReferencesUnavailable",
			message:   "Waiting for the original bucket and access key to be ready.",
			emitEvent: true,
		}, scheduleBlocked())
	}
	if decision.conflict {
		return r.reportPermission(ctx, &p, status, readyReport{
			status:    metav1.ConditionFalse,
			reason:    "OwnershipConflict",
			message:   "A requested permission already exists outside this resource.",
			emitEvent: true,
		}, scheduleBlocked())
	}
	if decision.allow == (grants{}) {
		return r.reportPermission(ctx, &p, status, readyReport{
			status:    metav1.ConditionTrue,
			reason:    "PermissionsReady",
			message:   "Requested permissions verified.",
			emitEvent: true,
		}, scheduleDriftCheck())
	}
	return r.grant(ctx, &p, status, decision.allow)
}

func (r *GarageBucketPermissionReconciler) resolve(ctx context.Context, p *v1alpha1.GarageBucketPermission, status *v1alpha1.GarageBucketPermissionStatus) (bool, error) {
	var bucket v1alpha1.GarageBucket
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.BucketRef}, &bucket); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	bucketID := readyDependencyID(&bucket)
	if bucketID == "" {
		return false, nil
	}
	var key v1alpha1.GarageAccessKey
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Spec.AccessKeyRef}, &key); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	bucketID, keyID, ready := resolvePinnedTarget(status.BucketID, status.AccessKeyID, readyDependencyID(&bucket), readyDependencyID(&key))
	status.BucketID = bucketID
	status.AccessKeyID = keyID
	return ready, nil
}

func (r *GarageBucketPermissionReconciler) grant(ctx context.Context, p *v1alpha1.GarageBucketPermission, status *v1alpha1.GarageBucketPermissionStatus, allow grants) (ctrl.Result, error) {
	var peers v1alpha1.GarageBucketPermissionList
	if err := r.APIReader.List(ctx, &peers, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if hasCompetingGrantClaim(p.Name, status.BucketID, status.AccessKeyID, allow, peers.Items) {
		return r.reportPermission(ctx, p, status, readyReport{
			status:    metav1.ConditionFalse,
			reason:    "OwnershipConflict",
			message:   "Another resource manages a requested permission.",
			emitEvent: true,
		}, scheduleBlocked())
	}
	priorOwned := status.Owned
	status.Owned = unionGrants(status.Owned, allow)
	if status.Owned != priorOwned || status.BucketID != p.Status.BucketID || status.AccessKeyID != p.Status.AccessKeyID ||
		!hasReadyCondition(status.Conditions, metav1.ConditionUnknown, "GrantFailed", p.Generation) {
		if _, err := r.reportPermission(ctx, p, status, readyReport{
			status:  metav1.ConditionFalse,
			reason:  "GrantPending",
			message: "Waiting for Garage to confirm the requested permissions.",
		}, scheduleNone()); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.Garage.AllowBucketKey(ctx, status.BucketID, status.AccessKeyID, garage.BucketPermissions(allow)); err != nil {
		return r.permissionMutationError(ctx, p, status, "GrantFailed", "Garage could not confirm the permission grant.", err)
	}
	return scheduleAfter(time.Second).result(r.ReconcileInterval)
}

func permissionTargetMissing(err error) bool {
	return errors.Is(err, garage.ErrNoSuchBucket) || errors.Is(err, garage.ErrNoSuchAccessKey)
}

func hasReadyCondition(conditions []metav1.Condition, status metav1.ConditionStatus, reason string, generation int64) bool {
	cond := meta.FindStatusCondition(conditions, readyConditionType)
	return cond != nil && cond.Status == status && cond.Reason == reason && cond.ObservedGeneration == generation
}

func (r *GarageBucketPermissionReconciler) permissionMutationError(ctx context.Context, p *v1alpha1.GarageBucketPermission, status *v1alpha1.GarageBucketPermissionStatus, reason, message string, err error) (ctrl.Result, error) {
	if permissionTargetMissing(err) {
		return r.missingPermissionTarget(ctx, p, status)
	}
	return r.reportPermission(ctx, p, status, readyReport{
		status:    metav1.ConditionUnknown,
		reason:    reason,
		message:   message,
		emitEvent: true,
	}, scheduleError(err))
}

func (r *GarageBucketPermissionReconciler) missingPermissionTarget(ctx context.Context, p *v1alpha1.GarageBucketPermission, status *v1alpha1.GarageBucketPermissionStatus) (ctrl.Result, error) {
	if !p.DeletionTimestamp.IsZero() {
		return r.release(ctx, p)
	}

	return r.reportPermission(ctx, p, status, readyReport{
		status:    metav1.ConditionFalse,
		reason:    "GarageResourceMissing",
		message:   "Garage could not find the bucket or access key.",
		emitEvent: true,
	}, scheduleBlocked())
}

func (r *GarageBucketPermissionReconciler) release(ctx context.Context, p *v1alpha1.GarageBucketPermission) (ctrl.Result, error) {
	return ctrl.Result{}, releaseFinalizer(ctx, r.Client, p, permissionFinalizer)
}

func (r *GarageBucketPermissionReconciler) reportPermission(ctx context.Context, p *v1alpha1.GarageBucketPermission, status *v1alpha1.GarageBucketPermissionStatus, report readyReport, sched reconcileSchedule) (ctrl.Result, error) {
	status.ObservedGeneration = p.Generation
	transitioned := setReadyCondition(&status.Conditions, p.Generation, report.status, report.reason, report.message)
	if !equality.Semantic.DeepEqual(&p.Status, status) {
		previousConditions := p.Status.Conditions
		p.Status = *status.DeepCopy()
		if err := commitStatusUpdate(ctx, r.Status(), r.Recorder, p, previousConditions, p.Status.Conditions, report, transitioned); err != nil {
			if sched.kind == scheduleKindError {
				return ctrl.Result{}, errors.Join(sched.err, err)
			}
			return ctrl.Result{}, err
		}
	}
	return sched.result(r.ReconcileInterval)
}
