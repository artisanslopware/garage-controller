package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
)

const (
	keyFinalizer             = "garage.artisanslopware.github.io/access-key-cleanup"
	pendingImportGracePeriod = time.Minute
)

// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garageaccesskeys,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garageaccesskeys/status,verbs=get;patch;update
// +kubebuilder:rbac:groups=garage.artisanslopware.github.io,resources=garageaccesskeys/finalizers,verbs=update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// GarageAccessKeyReconciler provisions namespaced S3 credentials.
type GarageAccessKeyReconciler struct {
	client.Client
	APIReader           client.Reader
	Garage              garage.AccessKeyClient
	Recorder            recorder.EventRecorder
	Defaults            AccessKeyDefaults
	ReconcileInterval   time.Duration
	FinalizerRPCTimeout time.Duration
	Now                 func() time.Time
}

func (r *GarageAccessKeyReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// SetupWithManager registers the GarageAccessKey watch.
func (r *GarageAccessKeyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.GarageAccessKey{}).Complete(r)
}

type accessKeyEntryAction int

const (
	accessKeyEntryReport accessKeyEntryAction = iota
	accessKeyEntryCreateSecret
	accessKeyEntryReconcileBound
	accessKeyEntryResolvePendingImport
	accessKeyEntryRecordPendingImport
	accessKeyEntryRecoverUnbound
	accessKeyEntryImportOrRecover
)

type secretIssue struct {
	state   metav1.ConditionStatus
	reason  string
	message string
}

type accessKeyEntryDecision struct {
	action      accessKeyEntryAction
	reason      string
	message     string
	format      secretFormat
	id          string
	password    string
	secretUID   types.UID
	secretOwned bool
	secretErr   error
	secretIssue *secretIssue
}

func secretDigestForVerification(password string) string {
	if password == "" {
		return ""
	}
	return garage.SecretDigest(password)
}

func decideAccessKeyEntry(key *v1alpha1.GarageAccessKey, secret *corev1.Secret, missing, secretForbidden bool, defaults AccessKeyDefaults) accessKeyEntryDecision {
	if key.Spec.ExpiresAt != nil && key.Spec.NeverExpires {
		return accessKeyEntryDecision{
			action:  accessKeyEntryReport,
			reason:  "InvalidSpec",
			message: "expiresAt and neverExpires cannot both be set.",
		}
	}
	if secretForbidden {
		issue := &secretIssue{
			state:   metav1.ConditionUnknown,
			reason:  "SecretForbidden",
			message: secretForbiddenMessage(secretOpRead, key.Spec.SecretName, key.Namespace),
		}
		if key.Status.AccessKeyID != "" {
			return accessKeyEntryDecision{
				action:      accessKeyEntryReconcileBound,
				id:          key.Status.AccessKeyID,
				secretIssue: issue,
			}
		}
		return accessKeyEntryDecision{
			action:      accessKeyEntryReport,
			reason:      issue.reason,
			message:     issue.message,
			secretIssue: issue,
		}
	}
	spec, err := resolveSecretTemplate(key)
	if err != nil {
		return accessKeyEntryDecision{
			action:  accessKeyEntryReport,
			reason:  "InvalidSpec",
			message: err.Error(),
		}
	}
	owned := !missing && ownsCredentials(key, secret)
	if key.Status.AccessKeyID != "" {
		if !owned || !secret.DeletionTimestamp.IsZero() {
			return accessKeyEntryDecision{
				action: accessKeyEntryReconcileBound,
				id:     key.Status.AccessKeyID,
				secretIssue: &secretIssue{
					state:   metav1.ConditionFalse,
					reason:  "SecretUnavailable",
					message: "Credential Secret is missing, invalid or owned by another resource.",
				},
			}
		}
		id := string(secret.Data[spec.idKey])
		password := string(secret.Data[spec.secretKey])
		return accessKeyEntryDecision{
			action:    accessKeyEntryReconcileBound,
			id:        id,
			password:  password,
			secretErr: verifySecretOutput(spec, secret, id, password),
		}
	}

	if pending := key.Status.PendingImport; pending != nil {
		if owned && secret.DeletionTimestamp.IsZero() {
			id := string(secret.Data[spec.idKey])
			password := string(secret.Data[spec.secretKey])
			if secret.UID == pending.SecretUID && id == pending.AccessKeyID && garage.SecretDigest(password) == pending.SecretDigest {
				secretErr := verifySecretOutput(spec, secret, id, password)
				if secretErr != nil {
					return accessKeyEntryDecision{action: accessKeyEntryRecoverUnbound, id: id, password: password, secretErr: secretErr}
				}
				return accessKeyEntryDecision{action: accessKeyEntryImportOrRecover, id: id, password: password}
			}
			return accessKeyEntryDecision{action: accessKeyEntryResolvePendingImport, secretOwned: true}
		}
		return accessKeyEntryDecision{action: accessKeyEntryResolvePendingImport}
	}

	if missing {
		format, err := prepareSecretFormat(spec, defaults)
		if err != nil {
			return accessKeyEntryDecision{
				action:  accessKeyEntryReport,
				reason:  "InvalidSpec",
				message: err.Error(),
			}
		}
		return accessKeyEntryDecision{action: accessKeyEntryCreateSecret, format: format}
	}
	if !owned || !secret.DeletionTimestamp.IsZero() {
		return accessKeyEntryDecision{
			action:  accessKeyEntryReport,
			reason:  "SecretUnavailable",
			message: "Credential Secret is missing, invalid or owned by another resource.",
		}
	}
	id := string(secret.Data[spec.idKey])
	password := string(secret.Data[spec.secretKey])
	secretErr := verifySecretOutput(spec, secret, id, password)
	if secretErr != nil {
		return accessKeyEntryDecision{action: accessKeyEntryRecoverUnbound, id: id, password: password, secretErr: secretErr}
	}
	return accessKeyEntryDecision{action: accessKeyEntryRecordPendingImport, id: id, password: password, secretUID: secret.UID}
}

type keyLookupObservation struct {
	key     garage.AccessKey
	matches bool
	err     error
}

type accessKeyOutcomeKind int

const (
	accessKeyOutcomeReport accessKeyOutcomeKind = iota
	accessKeyOutcomeRecordUnconfirmed
	accessKeyOutcomeClearPendingImport
	accessKeyOutcomeObservationFailed
	accessKeyOutcomeDeleteSecret
	accessKeyOutcomeBindBeforeUpdate
	accessKeyOutcomeUpdateKey
	accessKeyOutcomeSaveStatus
)

type accessKeyOutcome struct {
	kind            accessKeyOutcomeKind
	id              string
	conditionStatus metav1.ConditionStatus
	reason          string
	message         string
	expiration      *time.Time
	pendingImport   *v1alpha1.GarageAccessKeyPendingImport
	updateReq       garage.UpdateKeyRequest
	err             error
}

func decideBoundKey(key *v1alpha1.GarageAccessKey, id string, obs keyLookupObservation, secretErr error, issue *secretIssue, now time.Time) accessKeyOutcome {
	if errors.Is(obs.err, garage.ErrNoSuchAccessKey) {
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "KeyMissing", message: "The bound Garage key is absent."}
	}
	if obs.err != nil {
		return accessKeyOutcome{kind: accessKeyOutcomeObservationFailed, err: obs.err}
	}
	if issue != nil || !obs.matches {
		updateReq, err := decideKeyPrivilegeReduction(key, obs.key)
		if err != nil {
			return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "InvalidSpec", message: err.Error()}
		}
		if updateReq != nil {
			return accessKeyOutcome{kind: accessKeyOutcomeUpdateKey, id: id, updateReq: *updateReq}
		}
		if issue != nil {
			return accessKeyOutcome{
				kind:            accessKeyOutcomeReport,
				conditionStatus: issue.state,
				reason:          issue.reason,
				message:         issue.message,
			}
		}
		return accessKeyOutcome{
			kind:    accessKeyOutcomeReport,
			reason:  "SecretMismatch",
			message: "Credential Secret does not match the bound Garage access key.",
		}
	}
	return decideObservedKey(key, id, obs.key, secretErr, now)
}

func decideUnboundRecovery(key *v1alpha1.GarageAccessKey, id string, obs keyLookupObservation, secretErr error, now time.Time) accessKeyOutcome {
	switch {
	case errors.Is(obs.err, garage.ErrNoSuchAccessKey):
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "SecretMismatch", message: secretErr.Error()}
	case obs.err != nil:
		return accessKeyOutcome{kind: accessKeyOutcomeObservationFailed, err: obs.err}
	case !obs.matches:
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "OwnershipConflict", message: "Garage credential ownership could not be verified."}
	}
	return decideObservedKey(key, id, obs.key, secretErr, now)
}

func decidePendingImportRecovery(key *v1alpha1.GarageAccessKey, obs keyLookupObservation, secretOwned bool, now time.Time) accessKeyOutcome {
	pending := key.Status.PendingImport
	switch {
	case errors.Is(obs.err, garage.ErrNoSuchAccessKey):
		if pending.ObservedAt != nil && now.Sub(pending.ObservedAt.Time) >= pendingImportGracePeriod {
			return accessKeyOutcome{kind: accessKeyOutcomeClearPendingImport}
		}
		updated := pending.DeepCopy()
		if updated.ObservedAt == nil {
			observedAt := metav1.NewTime(now.UTC().Truncate(time.Second))
			updated.ObservedAt = &observedAt
		}
		return accessKeyOutcome{
			kind:          accessKeyOutcomeRecordUnconfirmed,
			pendingImport: updated,
			reason:        "ImportUnconfirmed",
			message:       "Garage cannot yet confirm whether the pending key import completed.",
		}
	case obs.err != nil:
		return accessKeyOutcome{kind: accessKeyOutcomeObservationFailed, err: obs.err}
	case !obs.matches:
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "OwnershipConflict", message: "Garage credential ownership could not be verified."}
	}
	if secretOwned {
		return accessKeyOutcome{kind: accessKeyOutcomeBindBeforeUpdate, id: pending.AccessKeyID}
	}
	updateReq, err := decideKeyPrivilegeReduction(key, obs.key)
	if err != nil {
		return accessKeyOutcome{
			kind:            accessKeyOutcomeSaveStatus,
			id:              pending.AccessKeyID,
			conditionStatus: metav1.ConditionFalse,
			reason:          "InvalidSpec",
			message:         err.Error(),
		}
	}
	if updateReq != nil {
		return accessKeyOutcome{kind: accessKeyOutcomeBindBeforeUpdate, id: pending.AccessKeyID}
	}
	return accessKeyOutcome{
		kind:            accessKeyOutcomeSaveStatus,
		id:              pending.AccessKeyID,
		conditionStatus: metav1.ConditionFalse,
		reason:          "SecretUnavailable",
		message:         "Credential Secret is missing, invalid or owned by another resource.",
	}
}

func decideImportCollision(key *v1alpha1.GarageAccessKey, id, secretDigest string, secretUID types.UID, obs keyLookupObservation, secretCreated, now time.Time) accessKeyOutcome {
	switch {
	case errors.Is(obs.err, garage.ErrNoSuchAccessKey):
		// A partial import can look like a tombstone until replicas converge.
		if !shouldDiscardPendingImport(key.Status.PendingImport, secretUID, secretCreated, now) {
			var pending *v1alpha1.GarageAccessKeyPendingImport
			if key.Status.PendingImport != nil && key.Status.PendingImport.SecretUID == secretUID {
				pending = key.Status.PendingImport.DeepCopy()
			} else {
				pending = &v1alpha1.GarageAccessKeyPendingImport{
					SecretUID:    secretUID,
					AccessKeyID:  id,
					SecretDigest: secretDigest,
				}
			}
			if pending.ObservedAt == nil {
				observedAt := metav1.NewTime(now.UTC().Truncate(time.Second))
				pending.ObservedAt = &observedAt
			}
			return accessKeyOutcome{
				kind:          accessKeyOutcomeRecordUnconfirmed,
				pendingImport: pending,
				reason:        "ImportUnconfirmed",
				message:       "Garage reserved the key ID but cannot yet confirm the credential.",
			}
		}
		return accessKeyOutcome{kind: accessKeyOutcomeDeleteSecret}
	case obs.err != nil:
		return accessKeyOutcome{kind: accessKeyOutcomeObservationFailed, err: obs.err}
	case !obs.matches:
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "OwnershipConflict", message: "Garage credential ownership could not be verified."}
	}
	return decideObservedKey(key, id, obs.key, nil, now)
}

func isKeyExpired(observed garage.AccessKey, now time.Time) bool {
	return observed.Expired || (observed.Expiration != nil && !now.Before(observed.Expiration.UTC()))
}

func decideObservedKey(key *v1alpha1.GarageAccessKey, id string, observed garage.AccessKey, secretErr error, now time.Time) accessKeyOutcome {
	updateReq, err := decideKeyUpdate(key, observed)
	if err != nil {
		return accessKeyOutcome{kind: accessKeyOutcomeReport, reason: "InvalidSpec", message: err.Error()}
	}
	if updateReq != nil {
		if key.Status.AccessKeyID == "" {
			return accessKeyOutcome{kind: accessKeyOutcomeBindBeforeUpdate, id: id}
		}
		return accessKeyOutcome{kind: accessKeyOutcomeUpdateKey, id: id, updateReq: *updateReq}
	}
	if secretErr != nil {
		return accessKeyOutcome{kind: accessKeyOutcomeSaveStatus, id: id, conditionStatus: metav1.ConditionFalse, reason: "SecretMismatch", message: secretErr.Error()}
	}
	if isKeyExpired(observed, now) {
		return accessKeyOutcome{kind: accessKeyOutcomeSaveStatus, id: id, conditionStatus: metav1.ConditionFalse, reason: "KeyExpired", message: "Garage access key is expired."}
	}
	return accessKeyOutcome{kind: accessKeyOutcomeSaveStatus, id: id, conditionStatus: metav1.ConditionTrue, reason: "KeyVerified", message: "Garage credentials verified.", expiration: observed.Expiration}
}

type accessKeyDeletionAction int

const (
	accessKeyDeletionReleaseFinalizer accessKeyDeletionAction = iota
	accessKeyDeletionClearPendingImport
	accessKeyDeletionDeleteSecret
	accessKeyDeletionDeleteGarageKey
	accessKeyDeletionSecretForbidden
)

func decideAccessKeyDeletionTarget(key *v1alpha1.GarageAccessKey, secret *corev1.Secret, owned bool) (id, expectedDigest string, needLookup bool) {
	if key.Status.AccessKeyID != "" {
		return key.Status.AccessKeyID, "", true
	}
	if key.Status.PendingImport != nil {
		return key.Status.PendingImport.AccessKeyID, key.Status.PendingImport.SecretDigest, true
	}
	if owned {
		idKey, secretKey := credentialDataKeys(key)
		id = string(secret.Data[idKey])
		password := string(secret.Data[secretKey])
		return id, secretDigestForVerification(password), id != ""
	}
	return "", "", false
}

type accessKeyDeletionObservation struct {
	bound            bool
	hasPendingImport bool
	secretOwned      bool
	secretForbidden  bool
	lookupFound      bool
	secretMatches    bool
}

func decideAccessKeyDeletion(obs accessKeyDeletionObservation) accessKeyDeletionAction {
	if obs.lookupFound && (obs.bound || obs.secretMatches) {
		return accessKeyDeletionDeleteGarageKey
	}
	if obs.hasPendingImport {
		return accessKeyDeletionClearPendingImport
	}
	if obs.secretForbidden {
		return accessKeyDeletionSecretForbidden
	}
	if obs.secretOwned {
		return accessKeyDeletionDeleteSecret
	}
	return accessKeyDeletionReleaseFinalizer
}

// Reconcile reads both resources directly to avoid dispatching from stale credentials.
func (r *GarageAccessKeyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.APIReader == nil {
		return ctrl.Result{}, errors.New("access key API reader is required")
	}
	var key v1alpha1.GarageAccessKey
	if err := r.APIReader.Get(ctx, req.NamespacedName, &key); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := !key.DeletionTimestamp.IsZero()
	if deleting && !controllerutil.ContainsFinalizer(&key, keyFinalizer) {
		return ctrl.Result{}, nil
	}
	if err := validateGarageAccessKeyStatus(&key.Status); err != nil {
		return r.reportBlocked(ctx, &key, "InvalidStatus", fmt.Sprintf("GarageAccessKey status is inconsistent: %s.", err.Error()))
	}
	if r.Garage == nil {
		return ctrl.Result{}, errors.New("garage access key client is required")
	}

	var secret corev1.Secret
	name := client.ObjectKey{Namespace: key.Namespace, Name: key.Spec.SecretName}
	err := r.APIReader.Get(ctx, name, &secret)
	secretForbidden := apierrors.IsForbidden(err)
	if err != nil && !apierrors.IsNotFound(err) && !secretForbidden {
		return ctrl.Result{}, err
	}
	missing := apierrors.IsNotFound(err)
	if deleting {
		return r.deleteKey(ctx, &key, &secret, !missing && !secretForbidden && ownsCredentials(&key, &secret), secretForbidden)
	}
	if secretForbidden && key.Status.AccessKeyID == "" {
		return r.reportSecretForbidden(ctx, &key, metav1.ConditionUnknown, secretOpRead)
	}
	// Observe Secret access before adding the finalizer so a CR created in an unauthorized namespace can be deleted cleanly.
	if added, err := addFinalizer(ctx, r.Client, &key, keyFinalizer); err != nil || added {
		return ctrl.Result{}, err
	}

	decision := decideAccessKeyEntry(&key, &secret, missing, secretForbidden, r.Defaults)
	switch decision.action {
	case accessKeyEntryReport:
		if decision.secretIssue != nil {
			return r.writeStatus(ctx, &key, key.Status.DeepCopy(), readyReport{
				status:    decision.secretIssue.state,
				reason:    decision.secretIssue.reason,
				message:   decision.secretIssue.message,
				emitEvent: true,
			}, scheduleBlocked())
		}
		return r.reportBlocked(ctx, &key, decision.reason, decision.message)
	case accessKeyEntryCreateSecret:
		return r.createSecret(ctx, &key, decision.format)
	case accessKeyEntryReconcileBound:
		found, matches, lookupErr := r.Garage.GetKeyInfo(ctx, decision.id, secretDigestForVerification(decision.password))
		return r.executeKeyOutcome(ctx, &key, &secret, decideBoundKey(&key, decision.id, keyLookupObservation{key: found, matches: matches, err: lookupErr}, decision.secretErr, decision.secretIssue, r.now()))
	case accessKeyEntryResolvePendingImport:
		pending := key.Status.PendingImport
		found, matches, lookupErr := r.Garage.GetKeyInfo(ctx, pending.AccessKeyID, pending.SecretDigest)
		return r.executeKeyOutcome(ctx, &key, &secret, decidePendingImportRecovery(&key, keyLookupObservation{key: found, matches: matches, err: lookupErr}, decision.secretOwned, r.now()))
	case accessKeyEntryRecordPendingImport:
		status := key.Status.DeepCopy()
		status.PendingImport = &v1alpha1.GarageAccessKeyPendingImport{
			SecretUID:    decision.secretUID,
			AccessKeyID:  decision.id,
			SecretDigest: garage.SecretDigest(decision.password),
		}
		return r.writeStatus(ctx, &key, status, readyReport{
			status:  metav1.ConditionFalse,
			reason:  "KeyImporting",
			message: "Recording Garage access key import claim.",
		}, scheduleImmediate())
	case accessKeyEntryRecoverUnbound:
		found, matches, lookupErr := r.Garage.GetKeyInfo(ctx, decision.id, secretDigestForVerification(decision.password))
		return r.executeKeyOutcome(ctx, &key, &secret, decideUnboundRecovery(&key, decision.id, keyLookupObservation{key: found, matches: matches, err: lookupErr}, decision.secretErr, r.now()))
	case accessKeyEntryImportOrRecover:
		return r.importOrRecoverKey(ctx, &key, &secret, decision.id, decision.password)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown access key entry action %d", decision.action)
	}
}

func (r *GarageAccessKeyReconciler) importOrRecoverKey(ctx context.Context, key *v1alpha1.GarageAccessKey, secret *corev1.Secret, id, password string) (ctrl.Result, error) {
	observed, err := r.Garage.ImportKey(ctx, id, password, desiredKeyName(key))
	if errors.Is(err, garage.ErrKeyAlreadyExists) {
		digest := garage.SecretDigest(password)
		found, matches, lookupErr := r.Garage.GetKeyInfo(ctx, id, digest)
		outcome := decideImportCollision(key, id, digest, secret.UID, keyLookupObservation{key: found, matches: matches, err: lookupErr}, secret.CreationTimestamp.Time, r.now())
		return r.executeKeyOutcome(ctx, key, secret, outcome)
	}
	if err != nil {
		return r.reportError(ctx, key, "ImportFailed", "Garage could not confirm key import.", err)
	}
	return r.executeKeyOutcome(ctx, key, secret, decideObservedKey(key, id, observed, nil, r.now()))
}

func (r *GarageAccessKeyReconciler) executeKeyOutcome(ctx context.Context, key *v1alpha1.GarageAccessKey, secret *corev1.Secret, outcome accessKeyOutcome) (ctrl.Result, error) {
	switch outcome.kind {
	case accessKeyOutcomeReport:
		state := outcome.conditionStatus
		if state == "" {
			state = metav1.ConditionFalse
		}
		return r.writeStatus(ctx, key, key.Status.DeepCopy(), readyReport{
			status:    state,
			reason:    outcome.reason,
			message:   outcome.message,
			emitEvent: true,
		}, scheduleBlocked())
	case accessKeyOutcomeRecordUnconfirmed:
		status := key.Status.DeepCopy()
		status.PendingImport = outcome.pendingImport.DeepCopy()
		return r.writeStatus(ctx, key, status, readyReport{
			status:    metav1.ConditionUnknown,
			reason:    outcome.reason,
			message:   outcome.message,
			emitEvent: true,
		}, scheduleAfter(pendingImportGracePeriod))
	case accessKeyOutcomeClearPendingImport:
		key.Status.PendingImport = nil
		if err := r.Status().Update(ctx, key); err != nil {
			return ctrl.Result{}, err
		}
		return scheduleImmediate().result(r.ReconcileInterval)
	case accessKeyOutcomeObservationFailed:
		return r.observationFailed(ctx, key, outcome.err)
	case accessKeyOutcomeDeleteSecret:
		return r.deleteSecret(ctx, key, secret)
	case accessKeyOutcomeBindBeforeUpdate:
		status := key.Status.DeepCopy()
		status.AccessKeyID = outcome.id
		status.PendingImport = nil
		return r.writeStatus(ctx, key, status, readyReport{
			status:  metav1.ConditionFalse,
			reason:  "KeyUpdating",
			message: "Updating Garage access key configuration.",
		}, scheduleImmediate())
	case accessKeyOutcomeUpdateKey:
		if _, err := r.Garage.UpdateKey(ctx, outcome.id, outcome.updateReq); err != nil {
			if errors.Is(err, garage.ErrNoSuchAccessKey) {
				return r.reportBlocked(ctx, key, "KeyMissing", "The bound Garage key is absent.")
			}
			return r.reportError(ctx, key, "UpdateFailed", "Garage could not confirm key update.", err)
		}
		return scheduleImmediate().result(r.ReconcileInterval)
	case accessKeyOutcomeSaveStatus:
		status := key.Status.DeepCopy()
		status.AccessKeyID = outcome.id
		status.PendingImport = nil
		if outcome.conditionStatus == metav1.ConditionTrue {
			report, sched := r.verifiedKeyOutcome(outcome.reason, outcome.message, outcome.expiration)
			return r.writeStatus(ctx, key, status, report, sched)
		}
		return r.writeStatus(ctx, key, status, readyReport{
			status:    outcome.conditionStatus,
			reason:    outcome.reason,
			message:   outcome.message,
			emitEvent: true,
		}, scheduleBlocked())
	default:
		return ctrl.Result{}, fmt.Errorf("unknown access key outcome %d", outcome.kind)
	}
}

func shouldDiscardPendingImport(pending *v1alpha1.GarageAccessKeyPendingImport, secretUID types.UID, secretCreated, now time.Time) bool {
	return pending != nil && pending.SecretUID == secretUID &&
		pending.ObservedAt != nil &&
		now.Sub(pending.ObservedAt.Time) >= pendingImportGracePeriod &&
		now.Sub(secretCreated) >= pendingImportGracePeriod
}

func desiredKeyName(key *v1alpha1.GarageAccessKey) string {
	if key.Spec.Name != "" {
		return key.Spec.Name
	}
	return key.Namespace + "/" + key.Name
}

func decideKeyPrivilegeReduction(key *v1alpha1.GarageAccessKey, observed garage.AccessKey) (*garage.UpdateKeyRequest, error) {
	if key.Spec.ExpiresAt != nil && key.Spec.NeverExpires {
		return nil, errors.New("expiresAt and neverExpires cannot both be set")
	}
	var req garage.UpdateKeyRequest
	changed := false
	if observed.Permissions.CreateBucket && !key.Spec.Permissions.CreateBucket {
		req.Deny = &garage.AccessKeyPermissions{CreateBucket: true}
		changed = true
	}
	if key.Spec.ExpiresAt != nil {
		wantExp := key.Spec.ExpiresAt.Time.UTC().Truncate(time.Second)
		if observed.Expiration == nil || wantExp.Before(observed.Expiration.UTC().Truncate(time.Second)) {
			req.Expiration = &wantExp
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	return &req, nil
}

func decideKeyUpdate(key *v1alpha1.GarageAccessKey, observed garage.AccessKey) (*garage.UpdateKeyRequest, error) {
	if key.Spec.ExpiresAt != nil && key.Spec.NeverExpires {
		return nil, errors.New("expiresAt and neverExpires cannot both be set")
	}
	var req garage.UpdateKeyRequest
	changed := false

	wantName := desiredKeyName(key)
	if observed.Name != wantName {
		req.Name = &wantName
		changed = true
	}
	if observed.Permissions.CreateBucket != key.Spec.Permissions.CreateBucket {
		if key.Spec.Permissions.CreateBucket {
			req.Allow = &garage.AccessKeyPermissions{CreateBucket: true}
		} else {
			req.Deny = &garage.AccessKeyPermissions{CreateBucket: true}
		}
		changed = true
	}
	switch {
	case key.Spec.ExpiresAt != nil:
		wantExp := key.Spec.ExpiresAt.Time.UTC().Truncate(time.Second)
		if observed.Expiration == nil || !observed.Expiration.UTC().Truncate(time.Second).Equal(wantExp) {
			req.Expiration = &wantExp
			changed = true
		}
	case key.Spec.NeverExpires:
		if observed.Expiration != nil {
			req.NeverExpires = true
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	return &req, nil
}

func (r *GarageAccessKeyReconciler) observationFailed(ctx context.Context, key *v1alpha1.GarageAccessKey, err error) (ctrl.Result, error) {
	return r.reportError(ctx, key, "ObservationFailed", "Garage credential verification failed.", err)
}

func (r *GarageAccessKeyReconciler) deleteKey(ctx context.Context, key *v1alpha1.GarageAccessKey, secret *corev1.Secret, owned, secretForbidden bool) (ctrl.Result, error) {
	rpcCtx, cancel := finalizerRPCContext(ctx, r.FinalizerRPCTimeout)
	defer cancel()

	id, expectedDigest, needLookup := decideAccessKeyDeletionTarget(key, secret, owned)
	lookupFound := false
	matches := false
	if needLookup {
		var err error
		_, matches, err = r.Garage.GetKeyInfo(rpcCtx, id, expectedDigest)
		switch {
		case err == nil:
			lookupFound = true
		case !errors.Is(err, garage.ErrNoSuchAccessKey):
			return r.observationFailed(ctx, key, err)
		}
	}
	action := decideAccessKeyDeletion(accessKeyDeletionObservation{
		bound:            key.Status.AccessKeyID != "",
		hasPendingImport: key.Status.PendingImport != nil,
		secretOwned:      owned,
		secretForbidden:  secretForbidden,
		lookupFound:      lookupFound,
		secretMatches:    matches,
	})
	switch action {
	case accessKeyDeletionDeleteGarageKey:
		if err := r.Garage.DeleteKey(rpcCtx, id); err != nil {
			return r.reportError(ctx, key, "DeletionFailed", "Garage could not confirm key deletion.", err)
		}
		return scheduleAfter(time.Second).result(r.ReconcileInterval)
	case accessKeyDeletionClearPendingImport:
		key.Status.PendingImport = nil
		if err := r.Status().Update(ctx, key); err != nil {
			return ctrl.Result{}, err
		}
		return scheduleImmediate().result(r.ReconcileInterval)
	case accessKeyDeletionSecretForbidden:
		return r.reportSecretForbidden(ctx, key, metav1.ConditionUnknown, secretOpRead)
	case accessKeyDeletionDeleteSecret:
		return r.deleteSecret(ctx, key, secret)
	case accessKeyDeletionReleaseFinalizer:
		return ctrl.Result{}, releaseFinalizer(ctx, r.Client, key, keyFinalizer)
	default:
		return ctrl.Result{}, fmt.Errorf("unknown access key deletion action %d", action)
	}
}

func (r *GarageAccessKeyReconciler) verifiedKeyOutcome(reason, message string, expiration *time.Time) (readyReport, reconcileSchedule) {
	if expiration != nil {
		untilExpiry := expiration.UTC().Sub(r.now())
		if untilExpiry <= 0 {
			return readyReport{
				status:    metav1.ConditionFalse,
				reason:    "KeyExpired",
				message:   "Garage access key is expired.",
				emitEvent: true,
			}, scheduleBlocked()
		}
		return readyReport{
			status:    metav1.ConditionTrue,
			reason:    reason,
			message:   message,
			emitEvent: true,
		}, scheduleDriftCheckBefore(untilExpiry)
	}
	return readyReport{
		status:    metav1.ConditionTrue,
		reason:    reason,
		message:   message,
		emitEvent: true,
	}, scheduleDriftCheck()
}

func (r *GarageAccessKeyReconciler) reportBlocked(ctx context.Context, key *v1alpha1.GarageAccessKey, reason, message string) (ctrl.Result, error) {
	return r.writeStatus(ctx, key, key.Status.DeepCopy(), readyReport{
		status:    metav1.ConditionFalse,
		reason:    reason,
		message:   message,
		emitEvent: true,
	}, scheduleBlocked())
}

func (r *GarageAccessKeyReconciler) reportError(ctx context.Context, key *v1alpha1.GarageAccessKey, reason, message string, err error) (ctrl.Result, error) {
	return r.writeStatus(ctx, key, key.Status.DeepCopy(), readyReport{
		status:    metav1.ConditionUnknown,
		reason:    reason,
		message:   message,
		emitEvent: true,
	}, scheduleError(err))
}

func (r *GarageAccessKeyReconciler) writeStatus(ctx context.Context, key *v1alpha1.GarageAccessKey, status *v1alpha1.GarageAccessKeyStatus, report readyReport, sched reconcileSchedule) (ctrl.Result, error) {
	status.ObservedGeneration = key.Generation
	transitioned := setReadyCondition(&status.Conditions, key.Generation, report.status, report.reason, report.message)
	if !equality.Semantic.DeepEqual(&key.Status, status) {
		previousConditions := key.Status.Conditions
		key.Status = *status
		if err := commitStatusUpdate(ctx, r.Status(), r.Recorder, key, previousConditions, key.Status.Conditions, report, transitioned); err != nil {
			if sched.kind == scheduleKindError {
				return ctrl.Result{}, errors.Join(sched.err, err)
			}
			return ctrl.Result{}, err
		}
	}
	return sched.result(r.ReconcileInterval)
}
