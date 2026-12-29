package v1alpha1

import (
	resource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// GarageBucketDeletionPolicy defines how the controller handles a Garage bucket when its resource is deleted.
type GarageBucketDeletionPolicy string

const (
	// GarageBucketDeletionPolicyRetain leaves the Garage bucket after resource deletion.
	GarageBucketDeletionPolicyRetain GarageBucketDeletionPolicy = "Retain"
	// GarageBucketDeletionPolicyDelete deletes a controller-owned Garage bucket with its resource.
	GarageBucketDeletionPolicyDelete GarageBucketDeletionPolicy = "Delete"
)

// GarageBucketQuotas limits storage usage for a Garage bucket.
type GarageBucketQuotas struct {
	// MaxSize limits total object bytes stored in the bucket. Omit to leave size unlimited.
	// +optional
	MaxSize *resource.Quantity `json:"maxSize,omitempty"`
	// MaxObjects limits the number of objects stored in the bucket. Omit to leave object count unlimited.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxObjects *int64 `json:"maxObjects,omitempty"`
}

// GarageBucketWebsiteCondition matches requests eligible for a website routing rule redirect.
type GarageBucketWebsiteCondition struct {
	// HTTPErrorCodeReturnedEquals matches responses returning this HTTP error status code.
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=599
	// +optional
	HTTPErrorCodeReturnedEquals *int32 `json:"httpErrorCodeReturnedEquals,omitempty"`
	// KeyPrefixEquals matches object keys starting with this prefix.
	// +optional
	KeyPrefixEquals *string `json:"keyPrefixEquals,omitempty"`
}

// GarageBucketWebsiteRedirect describes how Garage redirects or rewrites matching website requests.
// +kubebuilder:validation:XValidation:rule="!(has(self.replaceKeyPrefixWith) && has(self.replaceKeyWith))",message="replaceKeyPrefixWith and replaceKeyWith cannot both be set"
type GarageBucketWebsiteRedirect struct {
	// HostName sets the redirect target host name.
	// +optional
	HostName string `json:"hostName,omitempty"`
	// Protocol sets the redirect target protocol.
	// +kubebuilder:validation:Enum=http;https
	// +optional
	Protocol string `json:"protocol,omitempty"`
	// HTTPRedirectCode sets the HTTP status code returned for the redirect or rewrite. Defaults to 302 in Garage.
	// +kubebuilder:validation:Enum=200;301;302;303;307;308;404
	// +optional
	HTTPRedirectCode *int32 `json:"httpRedirectCode,omitempty"`
	// ReplaceKeyPrefixWith replaces the matched key prefix in the redirect target.
	// +optional
	ReplaceKeyPrefixWith *string `json:"replaceKeyPrefixWith,omitempty"`
	// ReplaceKeyWith replaces the entire object key in the redirect target.
	// +optional
	ReplaceKeyWith *string `json:"replaceKeyWith,omitempty"`
}

// GarageBucketWebsiteRoutingRule defines a conditional website redirect rule.
type GarageBucketWebsiteRoutingRule struct {
	// Condition selects which website requests trigger this redirect rule.
	// +optional
	Condition *GarageBucketWebsiteCondition `json:"condition,omitempty"`
	// Redirect specifies how matching website requests are redirected or rewritten.
	Redirect GarageBucketWebsiteRedirect `json:"redirect"`
}

// GarageBucketWebsiteAccess configures static website hosting for a Garage bucket.
// +kubebuilder:validation:XValidation:rule="!self.enabled || (has(self.indexDocument) && size(self.indexDocument) > 0)",message="indexDocument is required when websiteAccess is enabled"
// +kubebuilder:validation:XValidation:rule="self.enabled || (!has(self.indexDocument) && !has(self.errorDocument) && (!has(self.routingRules) || size(self.routingRules) == 0))",message="indexDocument, errorDocument, and routingRules must not be set when websiteAccess is disabled"
type GarageBucketWebsiteAccess struct {
	// Enabled controls whether static website access is enabled for the bucket.
	Enabled bool `json:"enabled"`
	// IndexDocument is the suffix appended to directory requests when website access is enabled.
	// +optional
	IndexDocument string `json:"indexDocument,omitempty"`
	// ErrorDocument is the optional object key served on errors when website access is enabled.
	// +optional
	ErrorDocument string `json:"errorDocument,omitempty"`
	// RoutingRules defines optional website redirect and rewrite rules.
	// +optional
	RoutingRules []GarageBucketWebsiteRoutingRule `json:"routingRules,omitempty"`
}

// GarageBucketCORSRule defines a Cross-Origin Resource Sharing rule on a Garage bucket.
type GarageBucketCORSRule struct {
	// ID is an optional identifier for the CORS rule.
	// +optional
	ID string `json:"id,omitempty"`
	// MaxAgeSeconds sets how long browsers may cache preflight responses.
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxAgeSeconds *int64 `json:"maxAgeSeconds,omitempty"`
	// AllowedOrigins lists origins permitted to access the bucket.
	// +kubebuilder:validation:MinItems=1
	AllowedOrigins []string `json:"allowedOrigins"`
	// AllowedMethods lists HTTP methods permitted for matching origins.
	// +kubebuilder:validation:MinItems=1
	AllowedMethods []string `json:"allowedMethods"`
	// AllowedHeaders lists request headers permitted in preflight requests.
	// +optional
	AllowedHeaders []string `json:"allowedHeaders,omitempty"`
	// ExposeHeaders lists response headers exposed to browser clients.
	// +optional
	ExposeHeaders []string `json:"exposeHeaders,omitempty"`
}

// GarageBucketLifecycleFilter narrows which objects or multipart uploads a lifecycle rule applies to.
// Object size fields use bounded strings rather than resource.Quantity because controller-gen cannot attach
// maxLength to x-kubernetes-int-or-string, which would exceed the Kubernetes CRD CEL cost budget inside a 1000-item list.
// +kubebuilder:validation:XValidation:rule="((has(self.matchAll) && self.matchAll) && !has(self.prefix) && !has(self.objectSizeGreaterThan) && !has(self.objectSizeLessThan)) || (!(has(self.matchAll) && self.matchAll) && (has(self.prefix) || has(self.objectSizeGreaterThan) || has(self.objectSizeLessThan)))",message="filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan"
// +kubebuilder:validation:XValidation:rule="!(has(self.objectSizeGreaterThan) && has(self.objectSizeLessThan)) || !isQuantity(self.objectSizeGreaterThan) || !isQuantity(self.objectSizeLessThan) || quantity(self.objectSizeGreaterThan).isLessThan(quantity(self.objectSizeLessThan))",message="objectSizeGreaterThan must be less than objectSizeLessThan"
type GarageBucketLifecycleFilter struct {
	// MatchAll explicitly applies the rule to all objects in the bucket. Cannot be combined with prefix or object size filters.
	// +optional
	MatchAll bool `json:"matchAll,omitempty"`
	// Prefix matches object keys starting with this prefix.
	// +kubebuilder:validation:MinLength=1
	// +optional
	Prefix *string `json:"prefix,omitempty"`
	// ObjectSizeGreaterThan matches objects strictly larger than this Kubernetes byte quantity string (for example "1Ki" or "1.5Gi"; applies to expiration rules only).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="isQuantity(self) && quantity(self).compareTo(quantity('0')) >= 0",message="objectSizeGreaterThan must be a non-negative Kubernetes quantity"
	// +optional
	ObjectSizeGreaterThan *string `json:"objectSizeGreaterThan,omitempty"`
	// ObjectSizeLessThan matches objects strictly smaller than this Kubernetes byte quantity string (for example "10Mi"; applies to expiration rules only).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="isQuantity(self) && quantity(self).compareTo(quantity('0')) >= 0",message="objectSizeLessThan must be a non-negative Kubernetes quantity"
	// +optional
	ObjectSizeLessThan *string `json:"objectSizeLessThan,omitempty"`
}

// GarageBucketLifecycleExpiration defines when matching objects are automatically deleted.
// +kubebuilder:validation:XValidation:rule="(has(self.days) ? 1 : 0) + (has(self.date) && size(self.date) > 0 ? 1 : 0) == 1",message="exactly one of days or date must be set"
type GarageBucketLifecycleExpiration struct {
	// Days sets the number of days after object creation before matching objects expire.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=2147483647
	// +optional
	Days *int32 `json:"days,omitempty"`
	// Date sets the UTC date when matching objects expire (YYYY-MM-DD or YYYY-MM-DDT00:00:00Z).
	// +kubebuilder:validation:Pattern=`^\d{4}-\d{2}-\d{2}(T00:00:00Z)?$`
	// +optional
	Date string `json:"date,omitempty"`
}

// GarageBucketLifecycleAbortIncompleteMultipartUpload defines when incomplete multipart uploads are aborted.
type GarageBucketLifecycleAbortIncompleteMultipartUpload struct {
	// DaysAfterInitiation sets the number of days after upload initiation before incomplete multipart uploads are aborted.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=2147483647
	DaysAfterInitiation int32 `json:"daysAfterInitiation"`
}

// GarageBucketLifecycleRule defines an object retention or lifecycle rule on a Garage bucket.
// +kubebuilder:validation:XValidation:rule="has(self.expiration) || has(self.abortIncompleteMultipartUpload)",message="at least one of expiration or abortIncompleteMultipartUpload must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.abortIncompleteMultipartUpload) || (!has(self.filter.objectSizeGreaterThan) && !has(self.filter.objectSizeLessThan))",message="objectSizeGreaterThan and objectSizeLessThan cannot be combined with abortIncompleteMultipartUpload"
type GarageBucketLifecycleRule struct {
	// ID is an optional identifier for the lifecycle rule.
	// +optional
	ID string `json:"id,omitempty"`
	// Enabled controls whether the lifecycle rule is active.
	Enabled bool `json:"enabled"`
	// Filter restricts which objects or multipart uploads this rule applies to. Set matchAll: true to match all objects explicitly.
	Filter GarageBucketLifecycleFilter `json:"filter"`
	// Expiration configures automatic deletion of matching objects.
	// +optional
	Expiration *GarageBucketLifecycleExpiration `json:"expiration,omitempty"`
	// AbortIncompleteMultipartUpload configures automatic cleanup of incomplete multipart uploads.
	// +optional
	AbortIncompleteMultipartUpload *GarageBucketLifecycleAbortIncompleteMultipartUpload `json:"abortIncompleteMultipartUpload,omitempty"`
}

// GarageBucketLocalAlias declares a bucket alias scoped to a GarageAccessKey in this namespace.
type GarageBucketLocalAlias struct {
	// AccessKeyRef names a GarageAccessKey in this namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	AccessKeyRef string `json:"accessKeyRef"`
	// Alias is the bucket alias scoped to the referenced access key.
	// +kubebuilder:validation:MinLength=1
	Alias string `json:"alias"`
}

// GarageBucketSpec defines the desired state of a Garage bucket.
// +kubebuilder:validation:XValidation:rule="!self.globalAlias.startsWith('gc-uid-')",message="globalAlias must not use the reserved gc-uid- prefix"
type GarageBucketSpec struct {
	// GlobalAlias is the global alias used to identify the bucket in Garage.
	// +kubebuilder:validation:MinLength=1
	GlobalAlias string `json:"globalAlias"`
	// Adopt allows an unbound resource to take ownership of an existing Garage bucket matching globalAlias.
	// +kubebuilder:default=false
	// +optional
	Adopt bool `json:"adopt,omitempty"`
	// DeletionPolicy controls whether deleting this resource deletes its Garage bucket.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	DeletionPolicy GarageBucketDeletionPolicy `json:"deletionPolicy,omitempty"`
	// Quotas limits storage size and object count on the bucket. Omit to leave existing quotas unmanaged; set to {} to clear both limits.
	// +optional
	Quotas *GarageBucketQuotas `json:"quotas,omitempty"`
	// WebsiteAccess configures static website hosting on the bucket. Omit to leave existing website settings unmanaged; set enabled: false to disable.
	// +optional
	WebsiteAccess *GarageBucketWebsiteAccess `json:"websiteAccess,omitempty"`
	// CORSRules configures Cross-Origin Resource Sharing rules on the bucket. Omit to leave existing CORS rules unmanaged; set to [] to clear all rules.
	// +optional
	CORSRules *[]GarageBucketCORSRule `json:"corsRules,omitempty"`
	// LifecycleRules configures object retention and lifecycle rules on the bucket. Omit before management to leave external rules untouched; set a non-empty list to own and enforce all rules; set [] to own and enforce the absence of rules. Once managed, omitting lifecycleRules or deleting the CR with deletionPolicy: Retain clears managed rules and verifies removal before relinquishing ownership.
	// +kubebuilder:validation:MaxItems=1000
	// +optional
	LifecycleRules *[]GarageBucketLifecycleRule `json:"lifecycleRules,omitempty"`
	// LocalAliases declares key-scoped aliases managed on this bucket.
	// +listType=map
	// +listMapKey=accessKeyRef
	// +listMapKey=alias
	// +optional
	LocalAliases []GarageBucketLocalAlias `json:"localAliases,omitempty"`
	// ConfigMapName optionally names a controller-managed ConfigMap in this namespace populated with BUCKET_NAME and, when configured on the controller, S3_ENDPOINT.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	ConfigMapName string `json:"configMapName,omitempty"`
}

// GarageBucketProvisioningPhase tracks an in-flight bucket reservation or staging cleanup.
type GarageBucketProvisioningPhase string

const (
	// GarageBucketProvisioningPhaseReserved indicates the reservation alias was claimed before bucket creation.
	GarageBucketProvisioningPhaseReserved GarageBucketProvisioningPhase = "reserved"
	// GarageBucketProvisioningPhaseAbandoning indicates a staging bucket is being deleted.
	GarageBucketProvisioningPhaseAbandoning GarageBucketProvisioningPhase = "abandoning"
)

// GarageBucketProvisioning records an in-flight reservation-based bucket creation or staging cleanup.
type GarageBucketProvisioning struct {
	// ReservationAlias is the deterministic UID-bound alias used during creation.
	ReservationAlias string `json:"reservationAlias"`
	// Phase distinguishes active provisioning from staging cleanup.
	// +kubebuilder:validation:Enum=reserved;abandoning
	Phase GarageBucketProvisioningPhase `json:"phase"`
}

// GarageBucketOwnedLocalAlias records a key-scoped local alias owned by this resource.
type GarageBucketOwnedLocalAlias struct {
	// AccessKeyID is Garage's stable identifier for the access key.
	AccessKeyID string `json:"accessKeyID"`
	// Alias is the local alias owned on this bucket for AccessKeyID.
	Alias string `json:"alias"`
}

// GarageBucketStatus defines the observed state of a Garage bucket.
type GarageBucketStatus struct {
	// BucketID is Garage's stable identifier for the bucket.
	BucketID string `json:"bucketID,omitempty"`
	// Provisioning records an in-flight reservation-based bucket creation or staging cleanup.
	Provisioning *GarageBucketProvisioning `json:"provisioning,omitempty"`
	// AdoptingBucketID records a pending adoption claim for a Garage bucket ID before binding ownership.
	AdoptingBucketID string `json:"adoptingBucketID,omitempty"`
	// OwnedGlobalAliases identifies global aliases this resource is authorized to add and remove on BucketID.
	OwnedGlobalAliases []string `json:"ownedGlobalAliases,omitempty"`
	// InvalidGlobalAlias records a spec.globalAlias value rejected by Garage or reserved by the controller.
	InvalidGlobalAlias string `json:"invalidGlobalAlias,omitempty"`
	// OwnedLocalAliases identifies key-scoped local aliases this resource is authorized to add and remove.
	OwnedLocalAliases []GarageBucketOwnedLocalAlias `json:"ownedLocalAliases,omitempty"`
	// OwnedLifecycle reports whether this resource owns lifecycle rules on BucketID.
	OwnedLifecycle bool `json:"ownedLifecycle,omitempty"`
	// Conditions represent the latest available observations of the bucket.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// ObservedGeneration is the latest generation observed by the controller.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=gbucket,categories=garage
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=GlobalAlias,type=string,JSONPath=.spec.globalAlias
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].status
// +kubebuilder:printcolumn:name=Reason,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].reason
// +kubebuilder:printcolumn:name=BucketID,type=string,JSONPath=.status.bucketID
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=.metadata.creationTimestamp

// GarageBucket is the Schema for the garagebuckets API.
type GarageBucket struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GarageBucketSpec   `json:"spec"`
	Status GarageBucketStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GarageBucketList contains a list of GarageBucket resources.
type GarageBucketList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GarageBucket `json:"items"`
}
