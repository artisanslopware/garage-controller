package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	bucketConfigMapManagedByLabel = "app.kubernetes.io/managed-by"
	bucketConfigMapManagedByValue = "garage-controller"
	bucketConfigMapNameKey        = "BUCKET_NAME"
	bucketConfigMapEndpointKey    = "S3_ENDPOINT"
	bucketConfigMapNameIndex      = "spec.configMapName"
	configMapControllerUIDIndex   = "metadata.ownerReferences.controllerUID"
)

var (
	configMapGVK     = corev1.SchemeGroupVersion.WithKind("ConfigMap")
	configMapListGVK = corev1.SchemeGroupVersion.WithKind("ConfigMapList")
)

type bucketConfigMapObservation struct {
	Target       *corev1.ConfigMap
	TargetAbsent bool
	Obsolete     *corev1.ConfigMap
}

type configMapActionKind int

const (
	configMapActionUnknown configMapActionKind = iota
	configMapActionNone
	configMapActionCreate
	configMapActionUpdate
	configMapActionDelete
	configMapActionReportStatus
)

type configMapDecision struct {
	kind     configMapActionKind
	name     string
	reason   string
	message  string
	schedule reconcileSchedule
}

func decideBucketConfigMap(state bucketState, obs bucketConfigMapObservation) configMapDecision {
	if !state.canReconcileConfigMaps() {
		return configMapDecision{kind: configMapActionNone}
	}
	if state.ConfigMapName != "" {
		if obs.Target != nil && obs.TargetAbsent {
			return configMapDecision{kind: configMapActionUnknown}
		}
		if obs.Target != nil {
			if !ownsBucketConfigMap(state.UID, obs.Target) {
				return configMapDecision{
					kind:     configMapActionReportStatus,
					reason:   "ConfigMapConflict",
					message:  fmt.Sprintf("ConfigMap %q already exists outside this resource.", state.ConfigMapName),
					schedule: scheduleBlocked(),
				}
			}
			if !obs.Target.DeletionTimestamp.IsZero() {
				return configMapDecision{
					kind:     configMapActionReportStatus,
					reason:   "ConfigMapUnavailable",
					message:  fmt.Sprintf("Waiting for ConfigMap %q deletion to complete.", state.ConfigMapName),
					schedule: scheduleAfter(time.Second),
				}
			}
			desiredData := desiredBucketConfigMapData(state.GlobalAlias, state.S3Endpoint)
			dataDrift := !bucketConfigMapDataMatches(obs.Target, desiredData)
			labelDrift := obs.Target.Labels[bucketConfigMapManagedByLabel] != bucketConfigMapManagedByValue
			if dataDrift || labelDrift {
				if dataDrift && ptr.Deref(obs.Target.Immutable, false) {
					return configMapDecision{
						kind:     configMapActionReportStatus,
						reason:   "ConfigMapConflict",
						message:  fmt.Sprintf("ConfigMap %q is immutable and does not match desired bucket metadata.", state.ConfigMapName),
						schedule: scheduleBlocked(),
					}
				}
				return configMapDecision{kind: configMapActionUpdate, name: state.ConfigMapName}
			}
		} else if obs.TargetAbsent {
			// Create and verify the replacement before collecting any obsolete ConfigMap.
			return configMapDecision{kind: configMapActionCreate, name: state.ConfigMapName}
		} else {
			return configMapDecision{kind: configMapActionUnknown}
		}
	}

	return decideObsoleteConfigMap(state, obs)
}

func decideObsoleteConfigMap(state bucketState, obs bucketConfigMapObservation) configMapDecision {
	if obs.Obsolete == nil || obs.Obsolete.Name == state.ConfigMapName || !ownsBucketConfigMap(state.UID, obs.Obsolete) {
		return configMapDecision{kind: configMapActionNone}
	}
	if !obs.Obsolete.DeletionTimestamp.IsZero() {
		return configMapDecision{
			kind:     configMapActionReportStatus,
			reason:   "ConfigMapUnavailable",
			message:  fmt.Sprintf("Waiting for ConfigMap %q deletion to complete.", obs.Obsolete.Name),
			schedule: scheduleAfter(time.Second),
		}
	}
	return configMapDecision{kind: configMapActionDelete, name: obs.Obsolete.Name}
}

func (r *GarageBucketReconciler) cleanupObsoleteConfigMap(ctx context.Context, state bucketState) error {
	var obs bucketConfigMapObservation
	if err := r.observeObsoleteConfigMap(ctx, state, false, &obs); err != nil {
		return err
	}
	decision := decideObsoleteConfigMap(state, obs)
	if decision.kind == configMapActionDelete {
		return r.deleteBucketConfigMap(ctx, obs.Obsolete)
	}
	return nil
}

func (r *GarageBucketReconciler) reconcileBucketConfigMap(
	ctx context.Context,
	bucket *v1alpha1.GarageBucket,
	state bucketState,
	authoritativeObsolete bool,
) (reconcileSchedule, bool) {
	var obs bucketConfigMapObservation
	if err := r.observeBucketConfigMaps(ctx, state, authoritativeObsolete, &obs); err != nil {
		return r.reportConfigMap(ctx, bucket, "ConfigMapError", fmt.Sprintf("Failed to observe bucket ConfigMap: %s", err.Error()), scheduleError(err)), true
	}

	decision := decideBucketConfigMap(state, obs)
	switch decision.kind {
	case configMapActionNone:
		return reconcileSchedule{}, false

	case configMapActionCreate:
		cm, err := renderBucketConfigMap(bucket, desiredBucketConfigMapData(state.GlobalAlias, state.S3Endpoint), r.Scheme())
		if err != nil {
			return scheduleError(err), true
		}
		if err := r.Create(ctx, cm); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return scheduleImmediate(), true
			}
			if apierrors.IsInvalid(err) {
				return r.reportConfigMap(ctx, bucket, "InvalidConfigMapConfig", "Kubernetes rejected the bucket ConfigMap specification.", scheduleBlocked()), true
			}
			return r.reportConfigMap(ctx, bucket, "ConfigMapError", fmt.Sprintf("Failed to create bucket ConfigMap %q: %s", decision.name, err.Error()), scheduleError(err)), true
		}
		return scheduleImmediate(), true

	case configMapActionUpdate:
		updated := obs.Target.DeepCopy()
		if updated.Labels == nil {
			updated.Labels = make(map[string]string, 1)
		}
		updated.Labels[bucketConfigMapManagedByLabel] = bucketConfigMapManagedByValue
		if !ptr.Deref(updated.Immutable, false) {
			updated.Data = desiredBucketConfigMapData(state.GlobalAlias, state.S3Endpoint)
			updated.BinaryData = nil
		}
		if err := r.Update(ctx, updated); err != nil {
			if apierrors.IsInvalid(err) {
				return r.reportConfigMap(ctx, bucket, "InvalidConfigMapConfig", "Kubernetes rejected the bucket ConfigMap update.", scheduleBlocked()), true
			}
			return r.reportConfigMap(ctx, bucket, "ConfigMapError", fmt.Sprintf("Failed to update bucket ConfigMap %q: %s", decision.name, err.Error()), scheduleError(err)), true
		}
		return scheduleImmediate(), true

	case configMapActionDelete:
		if err := r.deleteBucketConfigMap(ctx, obs.Obsolete); err != nil {
			return r.reportConfigMap(ctx, bucket, "ConfigMapError", fmt.Sprintf("Failed to delete bucket ConfigMap %q: %s", decision.name, err.Error()), scheduleError(err)), true
		}
		return scheduleImmediate(), true

	case configMapActionReportStatus:
		return r.reportConfigMap(ctx, bucket, decision.reason, decision.message, decision.schedule), true

	default:
		return scheduleError(fmt.Errorf("unknown bucket ConfigMap action %d", decision.kind)), true
	}
}

func (r *GarageBucketReconciler) reportConfigMap(ctx context.Context, bucket *v1alpha1.GarageBucket, reason, message string, sched reconcileSchedule) reconcileSchedule {
	if err := r.writeStatus(ctx, bucket, *bucket.Status.DeepCopy(), readyReport{
		status:    metav1.ConditionFalse,
		reason:    reason,
		message:   message,
		emitEvent: true,
	}); err != nil {
		return scheduleError(err)
	}
	return sched
}

func (r *GarageBucketReconciler) observeBucketConfigMaps(
	ctx context.Context,
	state bucketState,
	authoritativeObsolete bool,
	obs *bucketConfigMapObservation,
) error {
	if state.ConfigMapName != "" {
		var cm corev1.ConfigMap
		err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: state.Namespace, Name: state.ConfigMapName}, &cm)
		switch {
		case err == nil:
			obs.Target = &cm
		case apierrors.IsNotFound(err):
			obs.TargetAbsent = true
			return nil
		default:
			return err
		}
	}
	return r.observeObsoleteConfigMap(ctx, state, authoritativeObsolete, obs)
}

func (r *GarageBucketReconciler) observeObsoleteConfigMap(
	ctx context.Context,
	state bucketState,
	authoritative bool,
	obs *bucketConfigMapObservation,
) error {
	candidates, err := r.listControlledConfigMaps(ctx, state, authoritative)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(candidates))
	for i := range candidates {
		cm := &candidates[i]
		if cm.Name == state.ConfigMapName || !ownsBucketConfigMap(state.UID, cm) {
			continue
		}
		names = append(names, cm.Name)
	}
	slices.Sort(names)
	var terminating *corev1.ConfigMap
	for _, name := range names {
		var live corev1.ConfigMap
		err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: state.Namespace, Name: name}, &live)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !ownsBucketConfigMap(state.UID, &live) {
			continue
		}
		if !live.DeletionTimestamp.IsZero() {
			if terminating == nil {
				copied := live
				terminating = &copied
			}
			continue
		}
		obs.Obsolete = &live
		return nil
	}
	obs.Obsolete = terminating
	return nil
}

func (r *GarageBucketReconciler) listControlledConfigMaps(ctx context.Context, state bucketState, authoritative bool) ([]metav1.PartialObjectMetadata, error) {
	list := &metav1.PartialObjectMetadataList{}
	list.SetGroupVersionKind(configMapListGVK)
	if authoritative {
		// Before releasing an obsolete global alias, bypass the informer cache so an
		// uncached owned ConfigMap still referencing that alias cannot be missed.
		if err := r.APIReader.List(ctx, list, client.InNamespace(state.Namespace)); err != nil {
			return nil, err
		}
		return list.Items, nil
	}
	if err := r.List(ctx, list, client.InNamespace(state.Namespace), client.MatchingFields{configMapControllerUIDIndex: string(state.UID)}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *GarageBucketReconciler) deleteBucketConfigMap(ctx context.Context, cm *corev1.ConfigMap) error {
	preconditions := client.Preconditions{ResourceVersion: &cm.ResourceVersion}
	if cm.UID != "" {
		preconditions.UID = &cm.UID
	}
	return client.IgnoreNotFound(r.Delete(ctx, cm, preconditions))
}

func ownsBucketConfigMap(uid types.UID, obj metav1.Object) bool {
	return uid != "" && obj != nil && metav1.IsControlledBy(obj, &v1alpha1.GarageBucket{ObjectMeta: metav1.ObjectMeta{UID: uid}})
}

func desiredBucketConfigMapData(globalAlias, s3Endpoint string) map[string]string {
	data := map[string]string{
		bucketConfigMapNameKey: globalAlias,
	}
	if s3Endpoint != "" {
		data[bucketConfigMapEndpointKey] = s3Endpoint
	}
	return data
}

func bucketConfigMapDataMatches(cm *corev1.ConfigMap, desiredData map[string]string) bool {
	return maps.Equal(cm.Data, desiredData) && len(cm.BinaryData) == 0
}

func renderBucketConfigMap(bucket *v1alpha1.GarageBucket, data map[string]string, scheme *runtime.Scheme) (*corev1.ConfigMap, error) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: bucket.Namespace,
			Name:      bucket.Spec.ConfigMapName,
			Labels: map[string]string{
				bucketConfigMapManagedByLabel: bucketConfigMapManagedByValue,
			},
		},
		Data: maps.Clone(data),
	}
	if err := controllerutil.SetControllerReference(bucket, cm, scheme); err != nil {
		return nil, err
	}
	return cm, nil
}

func bucketConfigMapName(obj client.Object) []string {
	bucket := obj.(*v1alpha1.GarageBucket)
	if bucket.Spec.ConfigMapName == "" {
		return nil
	}
	return []string{bucket.Spec.ConfigMapName}
}

func (r *GarageBucketReconciler) bucketsForDeletedConfigMap(ctx context.Context, obj client.Object) []ctrl.Request {
	var buckets v1alpha1.GarageBucketList
	if err := r.List(ctx, &buckets, client.InNamespace(obj.GetNamespace()), client.MatchingFields{bucketConfigMapNameIndex: obj.GetName()}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list buckets for ConfigMap", "configMap", client.ObjectKeyFromObject(obj))
		return nil
	}
	requests := make([]ctrl.Request, len(buckets.Items))
	for i := range buckets.Items {
		requests[i].NamespacedName = client.ObjectKeyFromObject(&buckets.Items[i])
	}
	return requests
}

func configMapControllerUID(obj client.Object) []string {
	controller := metav1.GetControllerOfNoCopy(obj)
	if controller == nil || controller.APIVersion != v1alpha1.GroupVersion.String() || controller.Kind != "GarageBucket" || controller.UID == "" {
		return nil
	}
	return []string{string(controller.UID)}
}
