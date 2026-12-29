package bootstrap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const bootstrapLayoutFinalizer = "garage.artisanslopware.github.io/layout-cleanup"

func runBootstrapLayout(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, options bootstrapOptions) (bool, error) {
	layout, found, err := readBootstrapLayout(ctx, kube)
	if err != nil {
		return false, err
	}
	if found {
		if err := layoutdomain.ValidateStatus(layout.Generation, &layout.Status); err != nil {
			if layout.Status.PendingIntent != nil && (layout.Status.PendingIntent.Generation < 0 || layout.Status.PendingIntent.Generation > layout.Generation) {
				return false, retireBootstrapInvalidIntent(ctx, kube, layout, err.Error())
			}
			return false, fmt.Errorf("GarageLayout/cluster status is inconsistent: %w", err)
		}
	}
	if found && layout.DeletionTimestamp.IsZero() {
		released, releaseErr := finishBootstrapRejectionRelease(ctx, kube, layout)
		if releaseErr != nil {
			return false, releaseErr
		}
		if released && options.RecoveryOnly {
			return false, nil
		}
	}
	status, err := layoutClient.GetClusterStatus(ctx)
	if err != nil {
		return false, fmt.Errorf("observe Garage cluster status: %w", err)
	}
	if found && layout.Status.PendingIntent != nil && layout.Status.PendingIntent.Writer == v1alpha1.GarageLayoutIntentWriterBootstrap {
		observed, err := layoutClient.GetClusterLayout(ctx)
		if err != nil {
			return false, fmt.Errorf("recover bootstrap layout: %w", err)
		}
		if err := recoverBootstrapIntent(ctx, kube, layoutClient, layout, status, observed); err != nil {
			return false, err
		}
		status, err = layoutClient.GetClusterStatus(ctx)
		if err != nil {
			return false, fmt.Errorf("reobserve Garage after bootstrap recovery: %w", err)
		}
	}
	if status.LayoutVersion > 0 {
		if !options.RecoveryOnly {
			var pinnedNodeID string
			if found {
				pinnedNodeID = layout.Status.NodeID
			}
			if _, err := layoutdomain.ValidateSingleNode(status, pinnedNodeID, ""); err != nil {
				return false, err
			}
		}
		// Keep token provisioning enabled even when GarageLayout is terminating so the controller can finalize it.
		return !options.RecoveryOnly, nil
	}
	if found && layout.Status.Owned {
		if err := invalidateBootstrapOwnershipIfConfirmedAbsent(ctx, kube, layoutClient, layout, status); err != nil {
			return false, err
		}
	}
	if found && layout.Status.PendingIntent != nil {
		return false, errors.New("GarageLayout has a pending controller intent while Garage is uninitialized")
	}
	if found && !layout.DeletionTimestamp.IsZero() {
		return false, finishBootstrapDeletion(ctx, kube, layout)
	}
	if options.RecoveryOnly {
		return false, nil
	}
	if !found {
		if err := verifyBootstrapSeedEligibility(ctx, layoutClient, status); err != nil {
			return false, err
		}
		layout, err = seedBootstrapLayout(ctx, kube, options)
		if err != nil {
			return false, err
		}
	}
	return true, startBootstrapLayout(ctx, kube, layoutClient, layout, status)
}

func verifyBootstrapSeedEligibility(ctx context.Context, layoutClient garage.LayoutClient, status garage.ClusterStatus) error {
	if status.LayoutVersion != 0 {
		return fmt.Errorf("bootstrap seed requires Garage layout version zero, found %d", status.LayoutVersion)
	}
	if _, err := layoutdomain.ValidateSingleNode(status, "", ""); err != nil {
		return err
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return fmt.Errorf("observe Garage layout before seeding: %w", err)
	}
	if observed.Version != 0 {
		return fmt.Errorf("bootstrap seed requires Garage layout version zero, found %d", observed.Version)
	}
	if len(observed.Roles) != 0 || observed.HasStaging() {
		return errors.New("bootstrap seed requires an empty Garage layout")
	}
	return nil
}

func readBootstrapLayout(ctx context.Context, kube client.Client) (*v1alpha1.GarageLayout, bool, error) {
	layout := &v1alpha1.GarageLayout{}
	err := kube.Get(ctx, types.NamespacedName{Name: "cluster"}, layout)
	if err == nil {
		return layout, true, nil
	}
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if meta.IsNoMatchError(err) {
		return nil, false, errors.New("GarageLayout CRD is not installed; install the CRD before bootstrap")
	}
	return nil, false, fmt.Errorf("read GarageLayout/cluster: %w", err)
}

func seedBootstrapLayout(ctx context.Context, kube client.Client, options bootstrapOptions) (*v1alpha1.GarageLayout, error) {
	if options.LayoutZone == "" || options.LayoutCapacity == "" {
		return nil, errors.New("garage layout is uninitialized and no authoritative declaration exists; supply layout zone and capacity or create GarageLayout/cluster")
	}
	capacity, err := resource.ParseQuantity(options.LayoutCapacity)
	if err != nil {
		return nil, fmt.Errorf("parse bootstrap layout capacity: %w", err)
	}
	if _, err := layoutdomain.QuantityBytes(&capacity); err != nil {
		return nil, fmt.Errorf("validate bootstrap layout capacity: %w", err)
	}
	layout := &v1alpha1.GarageLayout{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec:       v1alpha1.GarageLayoutSpec{Zone: options.LayoutZone, Capacity: &capacity},
	}
	if err := kube.Create(ctx, layout); err != nil {
		if meta.IsNoMatchError(err) {
			return nil, errors.New("GarageLayout CRD is not installed; install the CRD before bootstrap")
		}
		return nil, fmt.Errorf("seed GarageLayout/cluster: %w", err)
	}
	return layout, nil
}

func startBootstrapLayout(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, status garage.ClusterStatus) error {
	node, err := layoutdomain.ValidateSingleNode(status, layout.Status.NodeID, "")
	if err != nil {
		return err
	}
	role, err := layoutdomain.NormalizeSpec(node.ID, layout.Spec)
	if err != nil {
		return err
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return fmt.Errorf("observe uninitialized Garage layout: %w", err)
	}
	if observed.Version != 0 {
		return fmt.Errorf("garage layout changed to version %d while bootstrap was starting", observed.Version)
	}
	if len(observed.Roles) != 0 || observed.HasStaging() {
		return errors.New("garage has layout state that is not attributable to this bootstrap declaration")
	}
	assignment, err := layoutdomain.Assignment(role)
	if err != nil {
		return err
	}
	if err := ensureBootstrapFinalizer(ctx, kube, layout); err != nil {
		return err
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.Version = bootstrapVersion(0)
	statusCopy.ObservedGeneration = layout.Generation
	if statusCopy.NodeID == "" {
		statusCopy.NodeID = node.ID
	}
	statusCopy.PendingIntent = &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterBootstrap,
		ResourceUID: string(layout.UID),
		Generation:  layout.Generation,
		BaseVersion: 0,
		Assignment:  assignment,
		Phase:       v1alpha1.GarageLayoutIntentPhasePrepared,
		Action:      v1alpha1.GarageLayoutIntentActionStage,
	}
	statusCopy.Rejection = nil
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "BootstrapLayoutPending", "The first Garage layout assignment is ready to be dispatched.")
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	return recoverBootstrapIntent(ctx, kube, layoutClient, layout, status, observed)
}

func recoverBootstrapIntent(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, status garage.ClusterStatus, observed garage.ClusterLayout) error {
	intent := layout.Status.PendingIntent
	if intent == nil || intent.Writer != v1alpha1.GarageLayoutIntentWriterBootstrap {
		return nil
	}
	if intent.ResourceUID != string(layout.UID) {
		return errors.New("bootstrap intent belongs to a different GarageLayout UID")
	}
	if intent.BaseVersion != 0 || observed.Version != status.LayoutVersion {
		return errors.New("inconsistent bootstrap layout versions")
	}
	node, err := layoutdomain.ValidateSingleNode(status, layout.Status.NodeID, intent.Assignment.ID)
	if err != nil {
		return err
	}
	if intent.Generation == layout.Generation {
		if err := layoutdomain.AssignmentMatchesSpec(node.ID, layout.Spec, intent.Assignment); err != nil {
			return retireBootstrapInvalidIntent(ctx, kube, layout, err.Error())
		}
	}
	if err := clearBootstrapOwnershipIfConfirmedAbsent(ctx, kube, layout, status, observed); err != nil {
		return err
	}

	decision := layoutdomain.DecideIntent(layoutdomain.IntentContext{
		ResourceUID:   string(layout.UID),
		Generation:    layout.Generation,
		Deleting:      !layout.DeletionTimestamp.IsZero(),
		NodeID:        node.ID,
		Owned:         layout.Status.Owned && layout.Status.NodeID == node.ID,
		BootstrapOnly: true,
	}, intent, observed)

	switch decision.Action {
	case layoutdomain.IntentCommittedAttributable:
		return finalizeBootstrapIntent(ctx, kube, layout, observed)
	case layoutdomain.IntentCommittedUnattributable:
		return retireBootstrapAmbiguousIntent(ctx, kube, layout, decision.Message)
	case layoutdomain.IntentVersionChanged, layoutdomain.IntentClearObsolete:
		return clearBootstrapIntent(ctx, kube, layout)
	case layoutdomain.IntentCompensationComplete:
		message := "Garage rejected the bootstrap placement; provisional staging was neutralized."
		if decision.Obsolete {
			message = ""
		}
		if message == "" {
			return clearBootstrapIntent(ctx, kube, layout)
		}
		return rejectBootstrapIntent(ctx, kube, layout, message)
	case layoutdomain.IntentDispatchCompensation:
		if err := ensureBootstrapRecoveryFinalizer(ctx, kube, layout); err != nil {
			return err
		}
		message := "Garage rejected the bootstrap placement; provisional staging was neutralized."
		if decision.Obsolete {
			message = ""
		}
		return dispatchBootstrapCompensation(ctx, kube, layoutClient, layout, decision.RestoreChange, message)
	case layoutdomain.IntentBeginCompensation:
		if err := ensureBootstrapRecoveryFinalizer(ctx, kube, layout); err != nil {
			return err
		}
		return beginBootstrapCompensation(ctx, kube, layoutClient, layout, observed, "")
	case layoutdomain.IntentDispatchStage:
		if err := bootstrapRecoveryEligible(layout, status, intent); err != nil {
			return err
		}
		if err := ensureBootstrapRecoveryFinalizer(ctx, kube, layout); err != nil {
			return err
		}
		return dispatchBootstrapStage(ctx, kube, layoutClient, layout, decision.Change)
	case layoutdomain.IntentPrepareApply, layoutdomain.IntentDispatchApply:
		if err := bootstrapRecoveryEligible(layout, status, intent); err != nil {
			return err
		}
		if err := ensureBootstrapRecoveryFinalizer(ctx, kube, layout); err != nil {
			return err
		}
		return resumeBootstrapStaged(ctx, kube, layoutClient, layout, decision.Change)
	default:
		return errors.New(decision.Message)
	}
}

func ensureBootstrapRecoveryFinalizer(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) error {
	if controllerutil.ContainsFinalizer(layout, bootstrapLayoutFinalizer) {
		return nil
	}
	if !layout.DeletionTimestamp.IsZero() {
		return errors.New("terminating GarageLayout lacks bootstrap cleanup finalizer")
	}
	return ensureBootstrapFinalizer(ctx, kube, layout)
}

func clearBootstrapIntent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) error {
	status := layout.Status.DeepCopy()
	status.PendingIntent = nil
	if err := updateBootstrapStatus(ctx, kube, layout, *status); err != nil {
		return err
	}
	return removeBootstrapFinalizer(ctx, kube, layout)
}

func bootstrapRecoveryEligible(layout *v1alpha1.GarageLayout, status garage.ClusterStatus, intent *v1alpha1.GarageLayoutPendingIntent) error {
	if len(status.Nodes) != 1 || !status.Nodes[0].IsUp {
		return errors.New("bootstrap topology is no longer eligible for the pending first assignment")
	}
	if err := layoutdomain.AssignmentMatchesSpec(status.Nodes[0].ID, layout.Spec, intent.Assignment); err != nil {
		return fmt.Errorf("bootstrap declaration no longer matches the pending first assignment: %w", err)
	}
	return nil
}

func dispatchBootstrapStage(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, change garage.LayoutRoleChange) error {
	if err := claimBootstrapDispatch(ctx, kube, layout, v1alpha1.GarageLayoutIntentActionStage); err != nil {
		return err
	}
	_, err := layoutClient.UpdateClusterLayout(ctx, garage.LayoutUpdateRequest{Roles: []garage.LayoutRoleChange{change}})
	if err != nil {
		if errors.Is(err, garage.ErrInvalidLayout) {
			return verifyBootstrapStageRejection(ctx, kube, layoutClient, layout, err)
		}
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	if observed.Version != uint64(layout.Status.PendingIntent.BaseVersion) || !observed.StagedExactly(change) {
		return errors.New("garage did not expose the exact bootstrap staging result")
	}
	return resumeBootstrapStaged(ctx, kube, layoutClient, layout, change)
}

func verifyBootstrapStageRejection(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, writeErr error) error {
	intent := layout.Status.PendingIntent
	status, err := layoutClient.GetClusterStatus(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	if status.LayoutVersion != uint64(intent.BaseVersion) {
		return markBootstrapConflict(ctx, kube, layout, "Garage changed version or serving node after rejecting the bootstrap staging request.")
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	if observed.Version != uint64(intent.BaseVersion) || observed.HasStaging() {
		return markBootstrapConflict(ctx, kube, layout, "Garage retained unexpected layout state after rejecting the bootstrap staging request.")
	}
	return rejectBootstrapIntent(ctx, kube, layout, writeErr.Error())
}

func resumeBootstrapStaged(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, change garage.LayoutRoleChange) error {
	preview, err := layoutClient.PreviewClusterLayoutChanges(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	baseVersion := layout.Status.PendingIntent.BaseVersion
	decision := layoutdomain.DecidePreview(preview, nil, baseVersion, change)
	var observed garage.ClusterLayout
	if decision.Action == layoutdomain.PreviewNeedsReobserve {
		observed, err = layoutClient.GetClusterLayout(ctx)
		if err != nil {
			return markBootstrapUncertain(ctx, kube, layout, err.Error())
		}
		decision = layoutdomain.DecidePreview(preview, &observed, baseVersion, change)
	}
	switch decision.Action {
	case layoutdomain.PreviewCompensate:
		return beginBootstrapCompensation(ctx, kube, layoutClient, layout, observed, decision.Message)
	case layoutdomain.PreviewUncertain:
		return markBootstrapUncertain(ctx, kube, layout, decision.Message)
	}
	if err := reverifyBootstrapBeforeApply(ctx, layoutClient, layout, change); err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	return dispatchBootstrapApply(ctx, kube, layoutClient, layout)
}

func reverifyBootstrapBeforeApply(ctx context.Context, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, change garage.LayoutRoleChange) error {
	status, err := layoutClient.GetClusterStatus(ctx)
	if err != nil {
		return fmt.Errorf("reverify Garage bootstrap topology: %w", err)
	}
	if len(status.Nodes) != 1 || !status.Nodes[0].IsUp || status.Nodes[0].ID != change.ID {
		return errors.New("garage bootstrap topology changed after placement preview")
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return fmt.Errorf("reverify Garage bootstrap staging: %w", err)
	}
	if observed.Version != uint64(layout.Status.PendingIntent.BaseVersion) || !observed.StagedExactly(change) {
		return errors.New("garage bootstrap staging changed after placement preview")
	}
	return nil
}

func beginBootstrapCompensation(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, observed garage.ClusterLayout, message string) error {
	status := layout.Status.DeepCopy()
	status.PendingIntent.Action = v1alpha1.GarageLayoutIntentActionCompensate
	status.PendingIntent.Phase = v1alpha1.GarageLayoutIntentPhasePrepared
	setBootstrapCondition(status, layout.Generation, metav1.ConditionFalse, "BootstrapLayoutCompensating", "Neutralizing the provisional layout assignment.")
	if err := updateBootstrapStatus(ctx, kube, layout, *status); err != nil {
		return err
	}
	if !observed.HasStaging() {
		if message == "" {
			return clearBootstrapIntent(ctx, kube, layout)
		}
		return rejectBootstrapIntent(ctx, kube, layout, message)
	}
	intent := layout.Status.PendingIntent
	original, err := layoutdomain.RoleChange(intent.Assignment)
	if err != nil {
		return err
	}
	restore, err := observed.RestoreStaging(intent.BaseVersion, original)
	if err != nil {
		return err
	}
	return dispatchBootstrapCompensation(ctx, kube, layoutClient, layout, restore, message)
}

func dispatchBootstrapCompensation(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, restore garage.LayoutRoleChange, message string) error {
	intent := layout.Status.PendingIntent
	if err := claimBootstrapDispatch(ctx, kube, layout, v1alpha1.GarageLayoutIntentActionCompensate); err != nil {
		return err
	}
	if _, err := layoutClient.UpdateClusterLayout(ctx, garage.LayoutUpdateRequest{Roles: []garage.LayoutRoleChange{restore}}); err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	confirmed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	if confirmed.Version != uint64(intent.BaseVersion) || confirmed.HasStaging() {
		return markBootstrapUncertain(ctx, kube, layout, "Garage did not confirm empty staging after compensation.")
	}
	if message == "" {
		return clearBootstrapIntent(ctx, kube, layout)
	}
	return rejectBootstrapIntent(ctx, kube, layout, message)
}

func dispatchBootstrapApply(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout) error {
	if err := claimBootstrapDispatch(ctx, kube, layout, v1alpha1.GarageLayoutIntentActionApply); err != nil {
		return err
	}
	baseVersion := layout.Status.PendingIntent.BaseVersion
	_, err := layoutClient.ApplyClusterLayout(ctx, baseVersion+1)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return markBootstrapUncertain(ctx, kube, layout, err.Error())
	}
	change, err := layoutdomain.RoleChange(layout.Status.PendingIntent.Assignment)
	if err != nil {
		return err
	}
	if observed.Version != uint64(baseVersion+1) || !observed.Applied(change) {
		return errors.New("garage did not confirm the bootstrap layout assignment")
	}
	return finalizeBootstrapIntent(ctx, kube, layout, observed)
}

func claimBootstrapDispatch(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, action v1alpha1.GarageLayoutIntentAction) error {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent.Phase = v1alpha1.GarageLayoutIntentPhaseDispatched
	statusCopy.PendingIntent.Action = action
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "BootstrapLayoutDispatched", "A worker claimed the bootstrap layout write.")
	return updateBootstrapStatus(ctx, kube, layout, *statusCopy)
}

func finalizeBootstrapIntent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, observed garage.ClusterLayout) error {
	intent := layout.Status.PendingIntent
	statusCopy := layout.Status.DeepCopy()
	statusCopy.NodeID = intent.Assignment.ID
	statusCopy.Owned = true
	statusCopy.Version = bootstrapVersion(observed.Version)
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = nil
	pending := !layout.DeletionTimestamp.IsZero() || intent.Generation != layout.Generation
	if pending {
		setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWritePending", "The previous assignment committed. The current declaration is pending evaluation.")
	} else {
		statusCopy.ObservedGeneration = layout.Generation
		setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionTrue, "BootstrapLayoutReady", "Garage committed the first layout assignment.")
	}
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	return removeBootstrapFinalizer(ctx, kube, layout)
}

func rejectBootstrapIntent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, message string) error {
	statusCopy := layout.Status.DeepCopy()
	assignment := statusCopy.PendingIntent.Assignment
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = &v1alpha1.GarageLayoutRejection{Generation: layout.Generation, BaseVersion: 0, Digest: bootstrapIntentDigest(assignment), Reason: "LayoutRejected"}
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutRejected", message)
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	if err := removeBootstrapFinalizer(ctx, kube, layout); err != nil {
		return err
	}
	return errors.New("garage rejected the bootstrap layout assignment")
}

func finishBootstrapRejectionRelease(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) (bool, error) {
	rejection := layout.Status.Rejection
	if rejection == nil || rejection.Reason != "LayoutRejected" || rejection.Generation != layout.Generation || layout.Status.PendingIntent != nil || !controllerutil.ContainsFinalizer(layout, bootstrapLayoutFinalizer) {
		return false, nil
	}
	if err := removeBootstrapFinalizer(ctx, kube, layout); err != nil {
		return false, err
	}
	return true, nil
}

func markBootstrapUncertain(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, message string) error {
	statusCopy := layout.Status.DeepCopy()
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutWriteUncertain", message)
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	return errors.New("bootstrap layout write is uncertain")
}

func markBootstrapConflict(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, message string) error {
	statusCopy := layout.Status.DeepCopy()
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutConflict", message)
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	return errors.New(message)
}

func retireBootstrapInvalidIntent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, message string) error {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "InvalidStatus", message)
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	if err := removeBootstrapFinalizer(ctx, kube, layout); err != nil {
		return err
	}
	return fmt.Errorf("GarageLayout/cluster status is inconsistent: %s", message)
}

func retireBootstrapAmbiguousIntent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, message string) error {
	statusCopy := layout.Status.DeepCopy()
	statusCopy.PendingIntent = nil
	statusCopy.Rejection = nil
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutConflict", message)
	if err := updateBootstrapStatus(ctx, kube, layout, *statusCopy); err != nil {
		return err
	}
	if err := removeBootstrapFinalizer(ctx, kube, layout); err != nil {
		return err
	}
	return errors.New("bootstrap layout commit attribution is ambiguous; ownership was not recorded")
}

func finishBootstrapDeletion(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) error {
	if err := removeBootstrapFinalizer(ctx, kube, layout); err != nil {
		return err
	}
	return errors.New("GarageLayout is deleting; bootstrap cannot hand off a token")
}

func ensureBootstrapFinalizer(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) error {
	if !controllerutil.AddFinalizer(layout, bootstrapLayoutFinalizer) {
		return nil
	}
	return kube.Update(ctx, layout)
}

func removeBootstrapFinalizer(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout) error {
	if !controllerutil.RemoveFinalizer(layout, bootstrapLayoutFinalizer) {
		return nil
	}
	return kube.Update(ctx, layout)
}

func updateBootstrapStatus(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, status v1alpha1.GarageLayoutStatus) error {
	if equality.Semantic.DeepEqual(layout.Status, status) {
		return nil
	}
	layout.Status = status
	return kube.Status().Update(ctx, layout)
}

func invalidateBootstrapOwnershipIfConfirmedAbsent(ctx context.Context, kube client.Client, layoutClient garage.LayoutClient, layout *v1alpha1.GarageLayout, status garage.ClusterStatus) error {
	if _, err := layoutdomain.ValidateSingleNode(status, layout.Status.NodeID, ""); err != nil {
		return err
	}
	observed, err := layoutClient.GetClusterLayout(ctx)
	if err != nil {
		return fmt.Errorf("observe Garage layout before invalidating ownership: %w", err)
	}
	if observed.Version != status.LayoutVersion {
		return fmt.Errorf("garage status reported layout version %d but layout read returned %d", status.LayoutVersion, observed.Version)
	}
	return clearBootstrapOwnershipIfConfirmedAbsent(ctx, kube, layout, status, observed)
}

func clearBootstrapOwnershipIfConfirmedAbsent(ctx context.Context, kube client.Client, layout *v1alpha1.GarageLayout, status garage.ClusterStatus, observed garage.ClusterLayout) error {
	if !layoutdomain.ShouldInvalidateOwnership(layout.Status.Owned, layout.Status.NodeID, status, observed) {
		return nil
	}
	statusCopy := layout.Status.DeepCopy()
	statusCopy.Owned = false
	statusCopy.Version = bootstrapVersion(observed.Version)
	statusCopy.ObservedGeneration = layout.Generation
	setBootstrapCondition(statusCopy, layout.Generation, metav1.ConditionFalse, "LayoutOwnershipLost", "The previously owned Garage layout role is no longer present.")
	return updateBootstrapStatus(ctx, kube, layout, *statusCopy)
}

func setBootstrapCondition(status *v1alpha1.GarageLayoutStatus, generation int64, conditionStatus metav1.ConditionStatus, reason, message string) {
	condition := metav1.Condition{Type: "Ready", Status: conditionStatus, ObservedGeneration: generation, Reason: reason, Message: message}
	meta.SetStatusCondition(&status.Conditions, condition)
}

func bootstrapVersion(value uint64) *int64 {
	version := int64(value)
	return &version
}

func bootstrapIntentDigest(assignment v1alpha1.GarageLayoutAssignment) string {
	data, _ := json.Marshal(assignment)
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
