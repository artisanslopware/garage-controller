package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// GarageAccessKeyPermissions selects cluster-wide permissions for a Garage access key.
type GarageAccessKeyPermissions struct {
	// CreateBucket allows this access key to create buckets via the S3 API.
	// +optional
	CreateBucket bool `json:"createBucket,omitempty"`
}

// GarageAccessKeySecretKeys customizes Secret data key names for a Garage access key.
// +kubebuilder:validation:XValidation:rule="(has(self.accessKeyID) ? self.accessKeyID : 'AWS_ACCESS_KEY_ID') != (has(self.secretAccessKey) ? self.secretAccessKey : 'AWS_SECRET_ACCESS_KEY')",message="accessKeyID and secretAccessKey must use distinct Secret data keys"
type GarageAccessKeySecretKeys struct {
	// AccessKeyID sets the Secret data key for the S3 access key ID. Defaults to "AWS_ACCESS_KEY_ID".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="key name must not be '.' or '..'"
	// +optional
	AccessKeyID string `json:"accessKeyID,omitempty"`
	// SecretAccessKey sets the Secret data key for the S3 secret access key. Defaults to "AWS_SECRET_ACCESS_KEY".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="key name must not be '.' or '..'"
	// +optional
	SecretAccessKey string `json:"secretAccessKey,omitempty"`
	// Endpoint sets the Secret data key for the S3 endpoint URL. Defaults to "S3_ENDPOINT".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="key name must not be '.' or '..'"
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// Region sets the Secret data key for the S3 region. Defaults to "AWS_REGION".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="key name must not be '.' or '..'"
	// +optional
	Region string `json:"region,omitempty"`
}

// GarageAccessKeyCredentialsFile configures an AWS shared credentials file entry in the Secret.
type GarageAccessKeyCredentialsFile struct {
	// Key sets the Secret data key for the AWS shared credentials file. Defaults to "credentials".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="key name must not be '.' or '..'"
	// +optional
	Key string `json:"key,omitempty"`
	// Profile sets the INI profile name inside the shared credentials file. Defaults to "default".
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9_.-]*$`
	// +optional
	Profile string `json:"profile,omitempty"`
}

// GarageAccessKeySecretTemplate customizes metadata and data keys on the immutable credential Secret.
// +kubebuilder:validation:XValidation:rule="!(has(self.annotations) && 'garage.artisanslopware.github.io/access-key-uid' in self.annotations)",message="annotations must not set the controller-managed garage.artisanslopware.github.io/access-key-uid annotation"
// +kubebuilder:validation:XValidation:rule="!(has(self.includeEndpoint) && !self.includeEndpoint && has(self.keys) && has(self.keys.endpoint))",message="keys.endpoint cannot be set when includeEndpoint is false"
// +kubebuilder:validation:XValidation:rule="!(has(self.includeRegion) && !self.includeRegion && has(self.keys) && has(self.keys.region))",message="keys.region cannot be set when includeRegion is false"
type GarageAccessKeySecretTemplate struct {
	// Labels adds custom labels to the generated Secret.
	// +optional
	Labels map[string]string `json:"labels,omitzero"`
	// Annotations adds custom annotations to the generated Secret. The garage.artisanslopware.github.io/access-key-uid annotation is reserved.
	// +optional
	Annotations map[string]string `json:"annotations,omitzero"`
	// Keys overrides Secret data key names for generated credentials, endpoint, and region.
	// +optional
	Keys *GarageAccessKeySecretKeys `json:"keys,omitempty"`
	// IncludeEndpoint controls whether the controller-configured S3 endpoint is written to the Secret. Defaults to true when configured on the controller.
	// +optional
	IncludeEndpoint *bool `json:"includeEndpoint,omitempty"`
	// IncludeRegion controls whether the controller-configured S3 region is written to the Secret. Defaults to true when configured on the controller.
	// +optional
	IncludeRegion *bool `json:"includeRegion,omitempty"`
	// CredentialsFile writes an AWS shared credentials file entry to the Secret when set (use {} for defaults).
	// +optional
	CredentialsFile *GarageAccessKeyCredentialsFile `json:"credentialsFile,omitempty"`
}

// GarageAccessKeySpec defines the desired state of a Garage access key.
// +kubebuilder:validation:XValidation:rule="self.secretName == oldSelf.secretName",message="secretName is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.secretTemplate) == has(oldSelf.secretTemplate) && (!has(self.secretTemplate) || self.secretTemplate == oldSelf.secretTemplate)",message="secretTemplate is immutable"
// +kubebuilder:validation:XValidation:rule="!(has(self.expiresAt) && has(self.neverExpires) && self.neverExpires)",message="expiresAt and neverExpires cannot both be set"
type GarageAccessKeySpec struct {
	// SecretName names the immutable S3 credential Secret in this namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	SecretName string `json:"secretName"`
	// SecretTemplate customizes metadata and data keys on the generated immutable Secret.
	// +optional
	SecretTemplate *GarageAccessKeySecretTemplate `json:"secretTemplate,omitempty"`
	// Name sets the display name of the access key in Garage. Defaults to "<namespace>/<name>" when omitted.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Name string `json:"name,omitempty"`
	// Permissions configures cluster-wide key permissions in Garage.
	// +optional
	Permissions GarageAccessKeyPermissions `json:"permissions,omitempty"`
	// ExpiresAt sets the RFC3339 expiration timestamp for the access key in Garage.
	// +optional
	ExpiresAt *metav1.Time `json:"expiresAt,omitempty"`
	// NeverExpires clears any expiration on the access key in Garage.
	// +optional
	NeverExpires bool `json:"neverExpires,omitempty"`
}

// GarageAccessKeyPendingImport records an in-flight key import claim persisted before dispatching ImportKey.
type GarageAccessKeyPendingImport struct {
	// SecretUID identifies the owned credential Secret whose key import is pending confirmation.
	SecretUID types.UID `json:"secretUID"`
	// AccessKeyID is the generated Garage access key ID being imported.
	// +kubebuilder:validation:MinLength=1
	AccessKeyID string `json:"accessKeyID"`
	// SecretDigest is the lowercase hexadecimal SHA-256 digest of the generated secret access key.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	SecretDigest string `json:"secretDigest"`
	// ObservedAt records when an unconfirmed import absence was first observed for the grace period.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// GarageAccessKeyStatus defines the observed state of a Garage access key.
type GarageAccessKeyStatus struct {
	// AccessKeyID is Garage's stable identifier for the access key.
	AccessKeyID string `json:"accessKeyID,omitempty"`
	// PendingImport tracks an in-flight key import claim until the key is bound or confirmed absent.
	// +optional
	PendingImport *GarageAccessKeyPendingImport `json:"pendingImport,omitempty"`
	// Conditions represent the latest available observations of the access key.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// ObservedGeneration is the latest generation observed by the controller.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=gaccesskey,categories=garage
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=SecretName,type=string,JSONPath=.spec.secretName
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].status
// +kubebuilder:printcolumn:name=Reason,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].reason
// +kubebuilder:printcolumn:name=AccessKeyID,type=string,JSONPath=.status.accessKeyID
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=.metadata.creationTimestamp

// GarageAccessKey manages a Garage key and its credential Secret. Deleting the resource removes both.
type GarageAccessKey struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GarageAccessKeySpec   `json:"spec"`
	Status GarageAccessKeyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GarageAccessKeyList contains a list of GarageAccessKey resources.
type GarageAccessKeyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GarageAccessKey `json:"items"`
}
