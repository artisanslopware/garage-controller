package controller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/config"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	keyOwner                  = "garage.artisanslopware.github.io/access-key-uid"
	keyIDField                = "AWS_ACCESS_KEY_ID"
	keySecretField            = "AWS_SECRET_ACCESS_KEY"
	keyEndpointField          = "S3_ENDPOINT"
	keyRegionField            = "AWS_REGION"
	keyCredentialsFileField   = "credentials"
	keyCredentialsFileProfile = "default"
	secretOpRead              = "reading"
	secretOpCreate            = "creating"
	secretOpDelete            = "deleting"
)

var validCredentialsProfilePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

type resolvedSecretTemplate struct {
	idKey            string
	secretKey        string
	endpointKey      string
	endpointRequired bool
	endpointDisabled bool
	regionKey        string
	regionRequired   bool
	regionDisabled   bool
	credsFileKey     string
	credsProfile     string
	labels           map[string]string
	annotations      map[string]string
}

func (t resolvedSecretTemplate) isClaimedKey(name string) bool {
	return name == t.idKey || name == t.secretKey ||
		(t.credsFileKey != "" && name == t.credsFileKey) ||
		(!t.endpointDisabled && name == t.endpointKey) ||
		(!t.regionDisabled && name == t.regionKey)
}

type secretFormat struct {
	idKey        string
	secretKey    string
	endpointKey  string
	regionKey    string
	credsFileKey string
	credsProfile string
	endpoint     string
	region       string
	labels       map[string]string
	annotations  map[string]string
}

func credentialDataKeys(key *v1alpha1.GarageAccessKey) (string, string) {
	idKey, secretKey := keyIDField, keySecretField
	if key.Spec.SecretTemplate != nil && key.Spec.SecretTemplate.Keys != nil {
		idKey = cmp.Or(key.Spec.SecretTemplate.Keys.AccessKeyID, keyIDField)
		secretKey = cmp.Or(key.Spec.SecretTemplate.Keys.SecretAccessKey, keySecretField)
	}
	return idKey, secretKey
}

func formatCredentialsFile(profile, id, password string) string {
	return fmt.Sprintf("[%s]\naws_access_key_id=%s\naws_secret_access_key=%s\n", profile, id, password)
}

func resolveSecretTemplate(key *v1alpha1.GarageAccessKey) (resolvedSecretTemplate, error) {
	idKey, secretKey := credentialDataKeys(key)
	resolved := resolvedSecretTemplate{
		idKey:       idKey,
		secretKey:   secretKey,
		endpointKey: keyEndpointField,
		regionKey:   keyRegionField,
	}
	tmpl := key.Spec.SecretTemplate
	if tmpl == nil {
		return resolved, nil
	}
	for _, k := range slices.Sorted(maps.Keys(tmpl.Labels)) {
		if len(utilvalidation.IsQualifiedName(k)) > 0 || len(utilvalidation.IsValidLabelValue(tmpl.Labels[k])) > 0 {
			return resolvedSecretTemplate{}, fmt.Errorf("invalid label %q in spec.secretTemplate.labels", k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(tmpl.Annotations)) {
		if k == keyOwner {
			return resolvedSecretTemplate{}, fmt.Errorf("spec.secretTemplate.annotations must not set %s", keyOwner)
		}
		if len(utilvalidation.IsQualifiedName(k)) > 0 {
			return resolvedSecretTemplate{}, fmt.Errorf("invalid annotation %q in spec.secretTemplate.annotations", k)
		}
	}
	if tmpl.Keys != nil {
		for _, pair := range []struct{ field, value string }{
			{"keys.accessKeyID", tmpl.Keys.AccessKeyID},
			{"keys.secretAccessKey", tmpl.Keys.SecretAccessKey},
			{"keys.endpoint", tmpl.Keys.Endpoint},
			{"keys.region", tmpl.Keys.Region},
		} {
			if pair.value != "" && len(utilvalidation.IsConfigMapKey(pair.value)) > 0 {
				return resolvedSecretTemplate{}, fmt.Errorf("invalid Secret data key in spec.secretTemplate.%s", pair.field)
			}
		}
		if idKey == secretKey {
			return resolvedSecretTemplate{}, errors.New("spec.secretTemplate.keys.accessKeyID and secretAccessKey must be distinct")
		}
		if tmpl.Keys.Endpoint != "" {
			resolved.endpointKey = tmpl.Keys.Endpoint
			resolved.endpointRequired = true
		}
		if tmpl.Keys.Region != "" {
			resolved.regionKey = tmpl.Keys.Region
			resolved.regionRequired = true
		}
	}
	if tmpl.CredentialsFile != nil {
		if tmpl.CredentialsFile.Key != "" && len(utilvalidation.IsConfigMapKey(tmpl.CredentialsFile.Key)) > 0 {
			return resolvedSecretTemplate{}, errors.New("invalid Secret data key in spec.secretTemplate.credentialsFile.key")
		}
		if tmpl.CredentialsFile.Profile != "" && !validCredentialsProfilePattern.MatchString(tmpl.CredentialsFile.Profile) {
			return resolvedSecretTemplate{}, errors.New("invalid profile name in spec.secretTemplate.credentialsFile.profile")
		}
		resolved.credsFileKey = cmp.Or(tmpl.CredentialsFile.Key, keyCredentialsFileField)
		resolved.credsProfile = cmp.Or(tmpl.CredentialsFile.Profile, keyCredentialsFileProfile)
	}
	if tmpl.IncludeEndpoint != nil {
		if !*tmpl.IncludeEndpoint {
			if resolved.endpointRequired {
				return resolvedSecretTemplate{}, errors.New("spec.secretTemplate.keys.endpoint cannot be set when includeEndpoint is false")
			}
			resolved.endpointDisabled = true
		} else {
			resolved.endpointRequired = true
		}
	}
	if tmpl.IncludeRegion != nil {
		if !*tmpl.IncludeRegion {
			if resolved.regionRequired {
				return resolvedSecretTemplate{}, errors.New("spec.secretTemplate.keys.region cannot be set when includeRegion is false")
			}
			resolved.regionDisabled = true
		} else {
			resolved.regionRequired = true
		}
	}
	resolved.labels = tmpl.Labels
	resolved.annotations = tmpl.Annotations
	return resolved, nil
}

func prepareSecretFormat(spec resolvedSecretTemplate, defaults AccessKeyDefaults) (secretFormat, error) {
	out := secretFormat{
		idKey:        spec.idKey,
		secretKey:    spec.secretKey,
		credsFileKey: spec.credsFileKey,
		credsProfile: spec.credsProfile,
		labels:       spec.labels,
		annotations:  spec.annotations,
	}

	if spec.endpointRequired && defaults.S3Endpoint == "" {
		return secretFormat{}, errors.New("S3 endpoint is not configured on the controller")
	}
	if !spec.endpointDisabled && defaults.S3Endpoint != "" {
		endpoint, err := config.NormalizeS3Endpoint(defaults.S3Endpoint)
		if err != nil {
			return secretFormat{}, err
		}
		out.endpointKey, out.endpoint = spec.endpointKey, endpoint
	}

	if spec.regionRequired && defaults.S3Region == "" {
		return secretFormat{}, errors.New("S3 region is not configured on the controller")
	}
	if !spec.regionDisabled && defaults.S3Region != "" {
		if err := config.ValidateS3Region(defaults.S3Region); err != nil {
			return secretFormat{}, err
		}
		out.regionKey, out.region = spec.regionKey, defaults.S3Region
	}

	used := make(map[string]struct{}, 5)
	for _, k := range []string{out.idKey, out.secretKey, out.endpointKey, out.regionKey, out.credsFileKey} {
		if k == "" {
			continue
		}
		if _, exists := used[k]; exists {
			return secretFormat{}, fmt.Errorf("duplicate Secret data key %q in spec.secretTemplate", k)
		}
		used[k] = struct{}{}
	}
	return out, nil
}

func verifySecretOutput(spec resolvedSecretTemplate, secret *corev1.Secret, id, password string) error {
	for _, k := range slices.Sorted(maps.Keys(spec.labels)) {
		if value, exists := secret.Labels[k]; !exists || value != spec.labels[k] {
			return fmt.Errorf("credential Secret is missing or has a mismatched label %q", k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(spec.annotations)) {
		if value, exists := secret.Annotations[k]; !exists || value != spec.annotations[k] {
			return fmt.Errorf("credential Secret is missing or has a mismatched annotation %q", k)
		}
	}
	if spec.credsFileKey != "" && string(secret.Data[spec.credsFileKey]) != formatCredentialsFile(spec.credsProfile, id, password) {
		return fmt.Errorf("credential Secret data key %q does not match the expected credentials file", spec.credsFileKey)
	}
	switch {
	case spec.endpointDisabled:
		if !spec.isClaimedKey(keyEndpointField) {
			if _, exists := secret.Data[keyEndpointField]; exists {
				return fmt.Errorf("credential Secret unexpectedly contains %q", keyEndpointField)
			}
		}
	case spec.endpointRequired:
		if err := config.ValidateS3Endpoint(string(secret.Data[spec.endpointKey])); err != nil {
			return fmt.Errorf("credential Secret data key %q is missing or invalid", spec.endpointKey)
		}
	}
	switch {
	case spec.regionDisabled:
		if !spec.isClaimedKey(keyRegionField) {
			if _, exists := secret.Data[keyRegionField]; exists {
				return fmt.Errorf("credential Secret unexpectedly contains %q", keyRegionField)
			}
		}
	case spec.regionRequired:
		if err := config.ValidateS3Region(string(secret.Data[spec.regionKey])); err != nil {
			return fmt.Errorf("credential Secret data key %q is missing or invalid", spec.regionKey)
		}
	}
	return nil
}

func renderSecret(key *v1alpha1.GarageAccessKey, format secretFormat, id, password string) *corev1.Secret {
	annotations := maps.Clone(format.annotations)
	if annotations == nil {
		annotations = make(map[string]string, 1)
	}
	annotations[keyOwner] = string(key.UID)

	data := map[string][]byte{
		format.idKey:     []byte(id),
		format.secretKey: []byte(password),
	}
	if format.endpointKey != "" {
		data[format.endpointKey] = []byte(format.endpoint)
	}
	if format.regionKey != "" {
		data[format.regionKey] = []byte(format.region)
	}
	if format.credsFileKey != "" {
		data[format.credsFileKey] = []byte(formatCredentialsFile(format.credsProfile, id, password))
	}

	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   key.Namespace,
			Name:        key.Spec.SecretName,
			Labels:      maps.Clone(format.labels),
			Annotations: annotations,
		},
		Immutable: ptr.To(true),
		Type:      corev1.SecretTypeOpaque,
		Data:      data,
	}
}

func ownsCredentials(key *v1alpha1.GarageAccessKey, secret *corev1.Secret) bool {
	idKey, secretKey := credentialDataKeys(key)
	if idKey == "" || secretKey == "" || idKey == secretKey {
		return false
	}
	id := string(secret.Data[idKey])
	return key.UID != "" && secret.Annotations[keyOwner] == string(key.UID) &&
		secret.UID != "" && secret.Type == corev1.SecretTypeOpaque && ptr.Deref(secret.Immutable, false) &&
		len(id) == 26 && id[:2] == "GK" && len(secret.Data[secretKey]) == 64 &&
		(key.Status.AccessKeyID == "" || key.Status.AccessKeyID == id)
}

func (r *GarageAccessKeyReconciler) createSecret(ctx context.Context, key *v1alpha1.GarageAccessKey, format secretFormat) (ctrl.Result, error) {
	var id [12]byte
	var password [32]byte
	_, _ = rand.Read(id[:])
	_, _ = rand.Read(password[:])
	secret := renderSecret(key, format, "GK"+hex.EncodeToString(id[:]), hex.EncodeToString(password[:]))
	if err := r.Create(ctx, secret); err != nil {
		if apierrors.IsInvalid(err) {
			return r.reportBlocked(ctx, key, "InvalidSpec", "Kubernetes rejected the credential Secret specification.")
		}
		if apierrors.IsForbidden(err) {
			return r.reportSecretForbidden(ctx, key, metav1.ConditionFalse, secretOpCreate)
		}
		return ctrl.Result{}, fmt.Errorf("could not create credential Secret: %s", cmp.Or(apierrors.ReasonForError(err), "Kubernetes request failed"))
	}
	return scheduleAfter(time.Second).result(r.ReconcileInterval)
}

func (r *GarageAccessKeyReconciler) deleteSecret(ctx context.Context, key *v1alpha1.GarageAccessKey, secret *corev1.Secret) (ctrl.Result, error) {
	preconditions := client.Preconditions{UID: &secret.UID, ResourceVersion: &secret.ResourceVersion}
	if err := r.Delete(ctx, secret, preconditions); client.IgnoreNotFound(err) != nil {
		if apierrors.IsForbidden(err) {
			return r.reportSecretForbidden(ctx, key, metav1.ConditionFalse, secretOpDelete)
		}
		return ctrl.Result{}, fmt.Errorf("could not delete credential Secret: %s", cmp.Or(apierrors.ReasonForError(err), "Kubernetes request failed"))
	}
	return scheduleAfter(time.Second).result(r.ReconcileInterval)
}

func secretForbiddenMessage(operation, name, namespace string) string {
	return fmt.Sprintf("Kubernetes denied %s Secret %q in namespace %q; check Secret RBAC (get, create, delete), admission policies, and resource quotas in this namespace.", operation, name, namespace)
}

func (r *GarageAccessKeyReconciler) reportSecretForbidden(ctx context.Context, key *v1alpha1.GarageAccessKey, state metav1.ConditionStatus, operation string) (ctrl.Result, error) {
	message := secretForbiddenMessage(operation, key.Spec.SecretName, key.Namespace)
	return r.writeStatus(ctx, key, key.Status.DeepCopy(), readyReport{
		status:    state,
		reason:    "SecretForbidden",
		message:   message,
		emitEvent: true,
	}, scheduleBlocked())
}
