package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// GarageBucketPermissions selects individual permissions on a bucket.
type GarageBucketPermissions struct {
	// +optional
	// Read allows reading objects.
	Read bool `json:"read"`
	// +optional
	// Write allows writing objects.
	Write bool `json:"write"`
	// +optional
	// Owner grants bucket administration permissions.
	Owner bool `json:"owner"`
}

// GarageBucketPermissionSpec links a bucket and an access key in this namespace.
// +kubebuilder:validation:XValidation:rule="self.bucketRef == oldSelf.bucketRef && self.accessKeyRef == oldSelf.accessKeyRef",message="bucketRef and accessKeyRef are immutable"
type GarageBucketPermissionSpec struct {
	// BucketRef names a GarageBucket in this namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	BucketRef string `json:"bucketRef"`
	// AccessKeyRef names a GarageAccessKey in this namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	AccessKeyRef string `json:"accessKeyRef"`
	// Permissions selects the grants managed by this resource.
	Permissions GarageBucketPermissions `json:"permissions"`
}

// GarageBucketPermissionStatus records the target and ownership of individual grants.
type GarageBucketPermissionStatus struct {
	// BucketID identifies the original Garage bucket.
	BucketID string `json:"bucketID,omitempty"`
	// AccessKeyID identifies the original Garage access key.
	AccessKeyID string `json:"accessKeyID,omitempty"`
	// Owned identifies permissions this resource is authorized to grant and revoke.
	// +optional
	Owned GarageBucketPermissions `json:"owned,omitempty"`
	// Conditions represent the latest available observations of the grants.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// ObservedGeneration is the latest generation observed by the controller.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=gbpermission,categories=garage
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=Bucket,type=string,JSONPath=.spec.bucketRef
// +kubebuilder:printcolumn:name=AccessKey,type=string,JSONPath=.spec.accessKeyRef
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].status
// +kubebuilder:printcolumn:name=Reason,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].reason
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=.metadata.creationTimestamp

// GarageBucketPermission manages bucket grants. Deleting the resource revokes only grants it owns.
type GarageBucketPermission struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GarageBucketPermissionSpec   `json:"spec"`
	Status GarageBucketPermissionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GarageBucketPermissionList contains a list of GarageBucketPermission resources.
type GarageBucketPermissionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GarageBucketPermission `json:"items"`
}
