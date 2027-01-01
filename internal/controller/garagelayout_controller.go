package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

const garageLayoutFinalizer = "garage.artisanslopware.github.io/layout-cleanup"

// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagelayouts,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagelayouts/status,verbs=get;patch;update
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garagelayouts/finalizers,verbs=update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// GarageLayoutReconciler owns the single-node Garage layout state machine.
type GarageLayoutReconciler struct {
	client.Client
	Layout              garage.LayoutClient
	APIReader           client.Reader
	Recorder            recorder.EventRecorder
	ReconcileInterval   time.Duration
	FinalizerRPCTimeout time.Duration
}

func (r *GarageLayoutReconciler) schedule(s reconcileSchedule) (ctrl.Result, error) {
	return s.result(r.ReconcileInterval)
}

// Reconcile observes and advances Garage's single-node layout assignment.
func (r *GarageLayoutReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.APIReader == nil {
		return ctrl.Result{}, errors.New("layout API reader is required")
	}

	layout := &v1alpha1.GarageLayout{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: req.Name}, layout); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !layout.DeletionTimestamp.IsZero()
	if deleting {
		if !controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
			return ctrl.Result{}, nil
		}
	}
	if err := validateGarageLayoutStatus(layout.Generation, &layout.Status); err != nil {
		message := fmt.Sprintf("GarageLayout status is inconsistent: %s.", err.Error())
		if layout.Status.PendingIntent != nil && (layout.Status.PendingIntent.Generation < 0 || layout.Status.PendingIntent.Generation > layout.Generation) {
			return r.retireInvalidLayoutIntent(ctx, layout, message)
		}
		return r.reportLayoutBlocked(ctx, layout, "InvalidStatus", message, layout.Status.Version)
	}
	if deleting && layout.Status.PendingIntent == nil {
		return ctrl.Result{}, releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer)
	}
	if r.Layout == nil {
		return ctrl.Result{}, errors.New("garage layout client is required")
	}
	rpcCtx := ctx
	if deleting {
		var cancel context.CancelFunc
		rpcCtx, cancel = finalizerRPCContext(ctx, r.FinalizerRPCTimeout)
		defer cancel()
	}

	status, err := r.Layout.GetClusterStatus(rpcCtx)
	if err != nil {
		return r.returnLayoutObservationError(ctx, layout, metav1.ConditionUnknown, "GarageUnavailable", garageAPIErrorDetail(err), layout.Status.Version, err)
	}

	version, err := layoutVersion(status.LayoutVersion)
	if err != nil {
		_, statusErr := r.updateLayoutCondition(ctx, layout, metav1.ConditionUnknown, "InvalidGarageVersion", err.Error(), layout.Status.Version)
		if statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return r.schedule(scheduleBlocked())
	}
	var intentNodeID string
	if layout.Status.PendingIntent != nil {
		intentNodeID = layout.Status.PendingIntent.Assignment.ID
	}
	node, err := layoutdomain.ValidateSingleNode(status, layout.Status.NodeID, intentNodeID)
	if err != nil {
		var violation *layoutdomain.SingleNodeViolation
		if errors.As(err, &violation) {
			return r.reportLayoutBlocked(ctx, layout, violation.Reason, violation.Message, layout.Status.Version)
		}
		return ctrl.Result{}, err
	}
	waitingBootstrap := !deleting && status.LayoutVersion == 0
	waitingBootstrapRecovery := !deleting && !waitingBootstrap && layout.Status.PendingIntent != nil && layout.Status.PendingIntent.Writer == v1alpha1.GarageLayoutIntentWriterBootstrap
	waiting := waitingBootstrap || waitingBootstrapRecovery

	var observed garage.ClusterLayout
	if !waiting || layout.Status.Owned {
		observed, err = r.Layout.GetClusterLayout(rpcCtx)
		if err != nil {
			return r.returnLayoutObservationError(ctx, layout, metav1.ConditionUnknown, "GarageUnavailable", garageAPIErrorDetail(err), layout.Status.Version, err)
		}
		if err := layoutdomain.ValidateObservation(status, node, observed); err != nil {
			return r.returnLayoutObservationError(ctx, layout, metav1.ConditionUnknown, "GarageObservationConflict", err.Error(), layout.Status.Version, err)
		}
		if layoutdomain.ShouldInvalidateOwnership(layout.Status.Owned, layout.Status.NodeID, status, observed) {
			return r.invalidateLayoutOwnership(ctx, layout, observed.Version)
		}
	}
	if waitingBootstrap {
		statusErr := r.updateBootstrapWaitingCondition(ctx, layout, "WaitingForBootstrap", "Garage has no committed layout.", &version)
		if statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return r.schedule(scheduleBlocked())
	}
	if waitingBootstrapRecovery {
		statusErr := r.updateBootstrapWaitingCondition(ctx, layout, "WaitingForBootstrapRecovery", "Bootstrap owns the pending Garage layout intent.", &version)
		if statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return r.schedule(scheduleBlocked())
	}

	if layout.Status.PendingIntent != nil {
		return r.reconcileLayoutIntent(ctx, rpcCtx, layout, node, observed)
	}
	return r.reconcileLayoutSpec(ctx, layout, node, observed)
}

func (r *GarageLayoutReconciler) invalidateLayoutOwnership(ctx context.Context, layout *v1alpha1.GarageLayout, version uint64) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.Owned = false
	statusCopy.Version = int64PointerFromVersion(version)
	statusCopy.ObservedGeneration = layout.Generation
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutOwnershipLost", "The previously owned Garage layout role is no longer present.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) reportLayoutBlocked(ctx context.Context, layout *v1alpha1.GarageLayout, reason, message string, version *int64) (ctrl.Result, error) {
	updated, statusErr := r.updateLayoutCondition(ctx, layout, metav1.ConditionFalse, reason, message, version)
	if statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	if updated {
		r.emitLayoutEvent(layout, corev1.EventTypeWarning, reason, message)
	}
	return r.schedule(scheduleBlocked())
}

func (r *GarageLayoutReconciler) reconcileLayoutSpec(ctx context.Context, layout *v1alpha1.GarageLayout, node garage.Node, observed garage.ClusterLayout) (ctrl.Result, error) {
	decision, err := decideLayoutSpec(stateFromLayoutSpec(layout), node, observed)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch decision.kind {
	case layoutSpecActionReportCondition:
		_, statusErr := r.updateLayoutCondition(ctx, layout, decision.conditionStatus, decision.reason, decision.message, int64PointerFromVersion(observed.Version))
		if statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		sched := scheduleBlocked()
		if decision.conditionStatus == metav1.ConditionTrue {
			sched = scheduleDriftCheck()
		}
		return r.schedule(sched)
	case layoutSpecActionAdopt:
		return r.adoptLayout(ctx, layout, node.ID, observed.Version)
	case layoutSpecActionClearRejectionAndReady:
		statusCopy := layout.Status.DeepCopy()
		statusCopy.Rejection = nil
		statusCopy.Version = int64PointerFromVersion(observed.Version)
		statusCopy.ObservedGeneration = layout.Generation
		setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionTrue, "LayoutReady", "Garage layout matches the declaration.")
		if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
			return ctrl.Result{}, err
		}
		return r.schedule(scheduleImmediate())
	case layoutSpecActionReleaseFinalizer:
		return ctrl.Result{}, releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer)
	case layoutSpecActionSuppressRejection:
		if decision.updateCondition {
			_, statusErr := r.updateLayoutCondition(ctx, layout, metav1.ConditionFalse, decision.reason, decision.message, int64PointerFromVersion(observed.Version))
			if statusErr != nil {
				return ctrl.Result{}, statusErr
			}
		}
		if decision.releaseFinalizer {
			return ctrl.Result{}, releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer)
		}
		return r.schedule(scheduleBlocked())
	case layoutSpecActionPrepareStage:
		if err := r.ensureLayoutFinalizer(ctx, layout); err != nil {
			return ctrl.Result{}, err
		}
		return r.prepareLayoutStage(ctx, layout, observed.Version, decision.assignment)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown layout spec action %d", decision.kind)
	}
}

func (r *GarageLayoutReconciler) adoptLayout(ctx context.Context, layout *v1alpha1.GarageLayout, nodeID string, version uint64) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.NodeID = nodeID
	statusCopy.Owned = true
	statusCopy.Version = int64PointerFromVersion(version)
	statusCopy.Rejection = nil
	statusCopy.ObservedGeneration = layout.Generation
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutAdopting", "Adopting existing Garage layout.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) prepareLayoutStage(ctx context.Context, layout *v1alpha1.GarageLayout, version uint64, assignment v1alpha1.GarageLayoutAssignment) (ctrl.Result, error) {
	intent := &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		BaseVersion: int64(version),
		Assignment:  assignment,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = intent
	statusCopy.Rejection = nil
	statusCopy.Version = int64PointerFromVersion(version)
	statusCopy.ObservedGeneration = layout.Generation
	if statusCopy.NodeID == "" {
		statusCopy.NodeID = assignment.ID
	}
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWritePending", "A Garage layout assignment is ready to be dispatched.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) reconcileLayoutIntent(ctx, rpcCtx context.Context, layout *v1alpha1.GarageLayout, node garage.Node, observed garage.ClusterLayout) (ctrl.Result, error) {
	intent := layout.Status.PendingIntent
	if intent.ResourceUID == string(layout.UID) && intent.Generation == layout.Generation {
		if err := layoutdomain.AssignmentMatchesSpec(node.ID, layout.Spec, intent.Assignment); err != nil {
			return r.retireInvalidLayoutIntent(ctx, layout, fmt.Sprintf("GarageLayout status is inconsistent: %s.", err.Error()))
		}
	}
	decision := layoutdomain.DecideIntent(layoutdomain.IntentContext{
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		Deleting:    !layout.DeletionTimestamp.IsZero(),
		NodeID:      node.ID,
		Owned:       layout.Status.Owned && layout.Status.NodeID == node.ID,
	}, intent, observed)

	switch decision.Action {
	case layoutdomain.IntentConflict, layoutdomain.IntentCommittedUnattributable, layoutdomain.IntentVersionChanged:
		return r.layoutIntentConflict(ctx, layout, decision.Message)
	case layoutdomain.IntentCommittedAttributable:
		return r.finalizeLayoutIntent(ctx, layout, observed)
	case layoutdomain.IntentClearObsolete:
		return r.clearObsoleteLayoutIntent(ctx, layout)
	case layoutdomain.IntentDispatchStage, layoutdomain.IntentPrepareApply, layoutdomain.IntentDispatchApply:
		if layout.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
			if err := r.ensureLayoutFinalizer(ctx, layout); err != nil {
				return ctrl.Result{}, err
			}
			return r.schedule(scheduleImmediate())
		}
		switch decision.Action {
		case layoutdomain.IntentDispatchStage:
			return r.dispatchLayoutStage(ctx, layout, decision.Change)
		case layoutdomain.IntentPrepareApply:
			return r.prepareLayoutApply(ctx, layout)
		default:
			return r.dispatchLayoutApply(ctx, layout)
		}
	case layoutdomain.IntentBeginCompensation, layoutdomain.IntentDispatchCompensation:
		if layout.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
			if err := r.ensureLayoutFinalizer(ctx, layout); err != nil {
				return ctrl.Result{}, err
			}
			return r.schedule(scheduleImmediate())
		}
		if decision.Action == layoutdomain.IntentBeginCompensation {
			return r.beginLayoutCompensation(ctx, layout)
		}
		return r.dispatchLayoutCompensation(ctx, rpcCtx, layout, node, decision.RestoreChange)
	case layoutdomain.IntentCompensationComplete:
		return r.completeLayoutCompensation(ctx, layout, node, observed)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown layout intent action %d", decision.Action)
	}
}

func (r *GarageLayoutReconciler) clearObsoleteLayoutIntent(ctx context.Context, layout *v1alpha1.GarageLayout) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = nil
	statusCopy.ObservedGeneration = layout.Generation
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutGenerationChanged", "The previous layout assignment is no longer needed and no staging remains.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !layout.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) dispatchLayoutStage(ctx context.Context, layout *v1alpha1.GarageLayout, change garage.LayoutRoleChange) (ctrl.Result, error) {
	if err := r.claimLayoutDispatch(ctx, layout, v1alpha1.GarageLayoutIntentActionStage); err != nil {
		return ctrl.Result{}, err
	}
	_, err := r.Layout.UpdateClusterLayout(ctx, garage.LayoutUpdateRequest{Roles: []garage.LayoutRoleChange{change}})
	if err != nil {
		if errors.Is(err, garage.ErrInvalidLayout) {
			return r.resolveLayoutRejection(ctx, layout, err)
		}
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	observed, err := r.Layout.GetClusterLayout(ctx)
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	if observed.Version != uint64(layout.Status.PendingIntent.BaseVersion) || !observed.StagedExactly(change) {
		return r.layoutIntentConflict(ctx, layout, "Garage did not expose the exact staged assignment after staging.")
	}
	return r.prepareLayoutApply(ctx, layout)
}

func (r *GarageLayoutReconciler) dispatchLayoutApply(ctx context.Context, layout *v1alpha1.GarageLayout) (ctrl.Result, error) {
	if err := r.claimLayoutDispatch(ctx, layout, v1alpha1.GarageLayoutIntentActionApply); err != nil {
		return ctrl.Result{}, err
	}
	baseVersion := layout.Status.PendingIntent.BaseVersion
	_, err := r.Layout.ApplyClusterLayout(ctx, baseVersion+1)
	if err != nil {
		return r.recoverLayoutApplyError(ctx, layout, err)
	}
	confirmed, err := r.Layout.GetClusterLayout(ctx)
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	change, changeErr := layoutdomain.RoleChange(layout.Status.PendingIntent.Assignment)
	if changeErr != nil {
		return r.layoutIntentConflict(ctx, layout, changeErr.Error())
	}
	if confirmed.Version != uint64(baseVersion+1) || !confirmed.Applied(change) {
		return r.layoutIntentConflict(ctx, layout, "Garage did not confirm the expected layout after apply.")
	}
	return r.finalizeLayoutIntent(ctx, layout, confirmed)
}

func (r *GarageLayoutReconciler) recoverLayoutApplyError(ctx context.Context, layout *v1alpha1.GarageLayout, applyErr error) (ctrl.Result, error) {
	if !errors.Is(applyErr, garage.ErrLayoutApplyRejected) {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(applyErr), applyErr)
	}
	observed, err := r.Layout.GetClusterLayout(ctx)
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	decision := layoutdomain.DecideApplyError(layout.Status.PendingIntent, observed)
	switch decision.Action {
	case layoutdomain.ApplyErrorConflict:
		return r.layoutIntentConflict(ctx, layout, decision.Message)
	case layoutdomain.ApplyErrorFinalize:
		return r.finalizeLayoutIntent(ctx, layout, observed)
	case layoutdomain.ApplyErrorUncertain:
		return r.layoutWriteUncertain(ctx, layout, decision.Message)
	case layoutdomain.ApplyErrorPreview:
		preview, err := r.Layout.PreviewClusterLayoutChanges(ctx)
		if err != nil {
			return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
		}
		baseVersion := layout.Status.PendingIntent.BaseVersion
		previewDecision := layoutdomain.DecidePreview(preview, nil, baseVersion, decision.Change)
		if previewDecision.Action == layoutdomain.PreviewNeedsReobserve {
			latest, err := r.Layout.GetClusterLayout(ctx)
			if err != nil {
				return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
			}
			previewDecision = layoutdomain.DecidePreview(preview, &latest, baseVersion, decision.Change)
		}
		switch previewDecision.Action {
		case layoutdomain.PreviewCompensate:
			return r.beginLayoutCompensation(ctx, layout)
		case layoutdomain.PreviewUncertain:
			return r.layoutWriteUncertain(ctx, layout, previewDecision.Message)
		default:
			return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(applyErr), applyErr)
		}
	default:
		return ctrl.Result{}, fmt.Errorf("unknown apply error decision %d", decision.Action)
	}
}

func (r *GarageLayoutReconciler) prepareLayoutApply(ctx context.Context, layout *v1alpha1.GarageLayout) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent.Phase = v1alpha1.GarageLayoutIntentPhasePrepared
	statusCopy.PendingIntent.Action = v1alpha1.GarageLayoutIntentActionApply
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWritePending", "Garage accepted the staged layout assignment; apply is pending.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) claimLayoutDispatch(ctx context.Context, layout *v1alpha1.GarageLayout, action v1alpha1.GarageLayoutIntentAction) error {
	intent := layout.Status.PendingIntent
	if intent.Action == action && intent.Phase == v1alpha1.GarageLayoutIntentPhaseDispatched {
		return nil
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent.Phase = v1alpha1.GarageLayoutIntentPhaseDispatched
	statusCopy.PendingIntent.Action = action
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWriteDispatched", "A worker claimed the Garage layout write.")
	return r.updateLayoutStatus(ctx, layout, *statusCopy)
}

func (r *GarageLayoutReconciler) resolveLayoutRejection(ctx context.Context, layout *v1alpha1.GarageLayout, writeErr error) (ctrl.Result, error) {
	observed, err := r.Layout.GetClusterLayout(ctx)
	if err != nil || observed.Version != uint64(layout.Status.PendingIntent.BaseVersion) || observed.HasStaging() {
		if err != nil {
			return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
		}
		return r.layoutIntentConflict(ctx, layout, "Garage state was not empty at the pending base version after a rejected write.")
	}
	status, err := r.Layout.GetClusterStatus(ctx)
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	if len(status.Nodes) != 1 || status.Nodes[0].ID != layout.Status.PendingIntent.Assignment.ID {
		return r.layoutIntentConflict(ctx, layout, "Garage topology changed while resolving a rejected layout write.")
	}
	digest, err := layoutRejectionDigest(layout.Status.PendingIntent.Assignment, layoutRejectionInputKind, layout.Annotations[layoutRetryPlacementAnnotation], status.Nodes[0], observed)
	if err != nil {
		return ctrl.Result{}, err
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = &v1alpha1.GarageLayoutRejection{
		Generation:  layout.Generation,
		BaseVersion: layout.Status.PendingIntent.BaseVersion,
		Digest:      digest,
		Reason:      "LayoutRejected",
	}
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutRejected", garageAPIErrorDetail(writeErr))
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.emitLayoutEvent(layout, corev1.EventTypeWarning, "LayoutRejected", garageAPIErrorDetail(writeErr))
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) beginLayoutCompensation(ctx context.Context, layout *v1alpha1.GarageLayout) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent.Phase = v1alpha1.GarageLayoutIntentPhasePrepared
	statusCopy.PendingIntent.Action = v1alpha1.GarageLayoutIntentActionCompensate
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutCleanupPending", "Neutralizing the staged Garage layout assignment.")
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) dispatchLayoutCompensation(ctx, rpcCtx context.Context, layout *v1alpha1.GarageLayout, node garage.Node, restore garage.LayoutRoleChange) (ctrl.Result, error) {
	if err := r.claimLayoutDispatch(ctx, layout, v1alpha1.GarageLayoutIntentActionCompensate); err != nil {
		return ctrl.Result{}, err
	}
	_, err := r.Layout.UpdateClusterLayout(rpcCtx, garage.LayoutUpdateRequest{Roles: []garage.LayoutRoleChange{restore}})
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	confirmed, err := r.Layout.GetClusterLayout(rpcCtx)
	if err != nil {
		return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
	}
	if confirmed.Version != uint64(layout.Status.PendingIntent.BaseVersion) || confirmed.HasStaging() {
		return r.layoutWriteUncertain(ctx, layout, "Garage did not confirm empty staging after compensation.")
	}
	return r.completeLayoutCompensation(ctx, layout, node, confirmed)
}

func (r *GarageLayoutReconciler) completeLayoutCompensation(ctx context.Context, layout *v1alpha1.GarageLayout, node garage.Node, observed garage.ClusterLayout) (ctrl.Result, error) {
	staleGeneration := layout.Status.PendingIntent != nil && layout.Status.PendingIntent.Generation != layout.Generation
	var rejectionDigest string
	if !staleGeneration && layout.DeletionTimestamp.IsZero() {
		status, err := r.Layout.GetClusterStatus(ctx)
		if err != nil {
			return r.layoutWriteUncertainError(ctx, layout, garageAPIErrorMessage(err), err)
		}
		if len(status.Nodes) != 1 || status.Nodes[0].ID != node.ID {
			return r.layoutIntentConflict(ctx, layout, "Garage topology changed while completing layout compensation.")
		}
		rejectionDigest, err = layoutRejectionDigest(layout.Status.PendingIntent.Assignment, layoutRejectionPlacementKind, layout.Annotations[layoutRetryPlacementAnnotation], status.Nodes[0], observed)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.Version = int64PointerFromVersion(observed.Version)
	statusCopy.ObservedGeneration = layout.Generation
	if !layout.DeletionTimestamp.IsZero() {
		if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer)
	}
	if staleGeneration {
		statusCopy.Rejection = nil
	} else {
		statusCopy.Rejection = &v1alpha1.GarageLayoutRejection{Generation: layout.Generation, BaseVersion: int64(observed.Version), Digest: rejectionDigest, Reason: "PlacementRejected"}
		setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "PlacementRejected", "Garage rejected the placement computation; staging was neutralized.")
	}
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) finalizeLayoutIntent(ctx context.Context, layout *v1alpha1.GarageLayout, observed garage.ClusterLayout) (ctrl.Result, error) {
	intent := layout.Status.PendingIntent
	if intent.ResourceUID != string(layout.UID) {
		return r.layoutIntentConflict(ctx, layout, "The pending layout intent no longer belongs to the evaluated resource version.")
	}
	if intent.Action != v1alpha1.GarageLayoutIntentActionApply || intent.Phase != v1alpha1.GarageLayoutIntentPhaseDispatched {
		return r.layoutIntentConflict(ctx, layout, "Garage committed a layout version without an attributable apply dispatch; ownership was not recorded.")
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.NodeID = intent.Assignment.ID
	statusCopy.Owned = true
	statusCopy.Version = int64PointerFromVersion(observed.Version)
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = nil
	pending := !layout.DeletionTimestamp.IsZero() || intent.Generation != layout.Generation
	if pending {
		setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWritePending", "The previous assignment committed. The current declaration is pending evaluation.")
	} else {
		statusCopy.ObservedGeneration = layout.Generation
		setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionTrue, "LayoutReady", "Garage layout matches the declaration.")
	}
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	log.FromContext(ctx).Info("Garage layout committed", "version", observed.Version)
	if !layout.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if pending {
		return r.schedule(scheduleImmediate())
	}
	r.emitLayoutEvent(layout, corev1.EventTypeNormal, "LayoutReady", "Garage layout assignment applied.")
	return r.schedule(scheduleDriftCheck())
}

func (r *GarageLayoutReconciler) layoutWriteUncertain(ctx context.Context, layout *v1alpha1.GarageLayout, message string) (ctrl.Result, error) {
	_, err := r.updateLayoutCondition(ctx, layout, metav1.ConditionFalse, "LayoutWriteUncertain", message, layout.Status.Version)
	if err != nil {
		return ctrl.Result{}, err
	}
	return r.schedule(scheduleBlocked())
}

func (r *GarageLayoutReconciler) layoutWriteUncertainError(ctx context.Context, layout *v1alpha1.GarageLayout, message string, observationErr error) (ctrl.Result, error) {
	return r.returnLayoutObservationError(ctx, layout, metav1.ConditionFalse, "LayoutWriteUncertain", message, layout.Status.Version, observationErr)
}

func (r *GarageLayoutReconciler) returnLayoutObservationError(ctx context.Context, layout *v1alpha1.GarageLayout, conditionStatus metav1.ConditionStatus, reason, message string, version *int64, observationErr error) (ctrl.Result, error) {
	updated, statusErr := r.updateLayoutCondition(ctx, layout, conditionStatus, reason, message, version)
	if statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	if updated {
		r.emitLayoutEvent(layout, corev1.EventTypeWarning, reason, message)
	}
	return ctrl.Result{}, observationErr
}

func (r *GarageLayoutReconciler) retireInvalidLayoutIntent(ctx context.Context, layout *v1alpha1.GarageLayout, message string) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.ObservedGeneration = layout.Generation
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "InvalidStatus", message)
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.emitLayoutEvent(layout, corev1.EventTypeWarning, "InvalidStatus", message)
	if !layout.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	return r.schedule(scheduleBlocked())
}

func (r *GarageLayoutReconciler) layoutIntentConflict(ctx context.Context, layout *v1alpha1.GarageLayout, message string) (ctrl.Result, error) {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = nil
	statusCopy.ObservedGeneration = layout.Generation
	setLayoutCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutConflict", message)
	if err := r.updateLayoutStatus(ctx, layout, *statusCopy); err != nil {
		return ctrl.Result{}, err
	}
	if controllerutil.ContainsFinalizer(layout, garageLayoutFinalizer) {
		if err := releaseFinalizer(ctx, r.Client, layout, garageLayoutFinalizer); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.emitLayoutEvent(layout, corev1.EventTypeWarning, "LayoutConflict", message)
	if !layout.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	return r.schedule(scheduleImmediate())
}

func (r *GarageLayoutReconciler) ensureLayoutFinalizer(ctx context.Context, layout *v1alpha1.GarageLayout) error {
	_, err := addFinalizer(ctx, r.Client, layout, garageLayoutFinalizer)
	return err
}

func (r *GarageLayoutReconciler) updateLayoutStatus(ctx context.Context, layout *v1alpha1.GarageLayout, status v1alpha1.GarageLayoutStatus) error {
	if equality.Semantic.DeepEqual(layout.Status, status) {
		return nil
	}
	previousConditions := layout.Status.Conditions
	layout.Status = status
	if err := commitStatusUpdate(ctx, r.Status(), nil, layout, previousConditions, layout.Status.Conditions, readyReport{}, false); err != nil {
		return err
	}
	return nil
}

func (r *GarageLayoutReconciler) updateLayoutCondition(ctx context.Context, layout *v1alpha1.GarageLayout, conditionStatus metav1.ConditionStatus, reason, message string, version *int64) (bool, error) {
	status := layout.Status.DeepCopy()
	if version != nil {
		value := *version
		status.Version = &value
	}
	status.ObservedGeneration = layout.Generation
	changed := setReadyCondition(&status.Conditions, layout.Generation, conditionStatus, reason, message)
	if err := r.updateLayoutStatus(ctx, layout, *status); err != nil {
		return false, err
	}
	return changed, nil
}

func (r *GarageLayoutReconciler) updateBootstrapWaitingCondition(ctx context.Context, layout *v1alpha1.GarageLayout, reason, message string, version *int64) error {
	status := layout.Status.DeepCopy()
	if version != nil {
		value := *version
		status.Version = &value
	}
	status.ObservedGeneration = layout.Generation
	condition := meta.FindStatusCondition(status.Conditions, readyConditionType)
	if condition == nil || condition.Status == metav1.ConditionTrue || condition.ObservedGeneration != layout.Generation || !isBootstrapConditionReason(condition.Reason) {
		setLayoutCondition(status, layout.Generation, metav1.ConditionFalse, reason, message)
	}
	return r.updateLayoutStatus(ctx, layout, *status)
}

func setLayoutCondition(status *v1alpha1.GarageLayoutStatus, generation int64, conditionStatus metav1.ConditionStatus, reason, message string) {
	setReadyCondition(&status.Conditions, generation, conditionStatus, reason, message)
}

func (r *GarageLayoutReconciler) emitLayoutEvent(layout *v1alpha1.GarageLayout, eventType, reason, message string) {
	emitReconcileEvent(r.Recorder, layout, eventType, reason, message)
}

// SetupWithManager registers the GarageLayout watch.
func (r *GarageLayoutReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.GarageLayout{}).
		Complete(r)
}

var _ reconcile.Reconciler = (*GarageLayoutReconciler)(nil)
