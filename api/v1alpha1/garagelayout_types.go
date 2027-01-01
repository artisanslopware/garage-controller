package v1alpha1

import (
	resource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// GarageLayoutSpec defines the storage assignment managed for Garage's single node.
type GarageLayoutSpec struct {
	// Zone is the placement zone assigned to the node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Zone string `json:"zone"`
	// Capacity is the storage capacity assigned to the node.
	Capacity *resource.Quantity `json:"capacity"`
	// Tags are placement tags assigned to the node.
	// +listType=set
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=128
	Tags []string `json:"tags,omitempty"`
	// Adopt allows an unbound resource to take ownership of an existing Garage node role.
	// +kubebuilder:default=false
	// +optional
	Adopt bool `json:"adopt,omitempty"`
}

// GarageLayoutIntentWriter identifies the process that created a pending intent.
type GarageLayoutIntentWriter string

const (
	// GarageLayoutIntentWriterController identifies steady-state reconciliation.
	GarageLayoutIntentWriterController GarageLayoutIntentWriter = "controller"
	// GarageLayoutIntentWriterBootstrap identifies first-layout provisioning.
	GarageLayoutIntentWriterBootstrap GarageLayoutIntentWriter = "bootstrap"
)

// GarageLayoutIntentPhase identifies progress through a pending assignment.
type GarageLayoutIntentPhase string

const (
	// GarageLayoutIntentPhasePrepared permits the next dispatch claim.
	GarageLayoutIntentPhasePrepared GarageLayoutIntentPhase = "prepared"
	// GarageLayoutIntentPhaseDispatched marks a request whose result is being recovered.
	GarageLayoutIntentPhaseDispatched GarageLayoutIntentPhase = "dispatched"
)

// GarageLayoutIntentAction identifies the mutation protected by a dispatch claim.
type GarageLayoutIntentAction string

const (
	// GarageLayoutIntentActionStage identifies an UpdateClusterLayout request.
	GarageLayoutIntentActionStage GarageLayoutIntentAction = "stage"
	// GarageLayoutIntentActionApply identifies an ApplyClusterLayout request.
	GarageLayoutIntentActionApply GarageLayoutIntentAction = "apply"
	// GarageLayoutIntentActionCompensate identifies an UpdateClusterLayout request that neutralizes a staged assignment.
	GarageLayoutIntentActionCompensate GarageLayoutIntentAction = "compensate"
)

// GarageLayoutAssignment is a complete storage assignment for Garage's single node.
type GarageLayoutAssignment struct {
	// ID is Garage's full-length node identifier.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	ID string `json:"id"`
	// Zone is the placement zone assigned to the node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Zone string `json:"zone"`
	// Tags is the ordered tag list used for the assignment.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=128
	Tags []string `json:"tags"`
	// Capacity is the storage capacity in bytes.
	// +kubebuilder:validation:Minimum=0
	Capacity int64 `json:"capacity"`
}

// GarageLayoutPendingIntent records a single-node assignment whose Garage mutation is not complete.
type GarageLayoutPendingIntent struct {
	// Writer identifies the bootstrap or steady-state writer.
	// +kubebuilder:validation:Enum=bootstrap;controller
	Writer GarageLayoutIntentWriter `json:"writer"`
	// ResourceUID prevents an intent from being recovered for a replacement resource.
	ResourceUID string `json:"resourceUID"`
	// Generation is the declaration generation used to prepare the assignment.
	// +kubebuilder:validation:Minimum=1
	Generation int64 `json:"generation"`
	// BaseVersion is the Garage layout version read before staging.
	BaseVersion int64 `json:"baseVersion"`
	// Assignment is the complete node assignment sent to Garage.
	Assignment GarageLayoutAssignment `json:"assignment"`
	// Phase distinguishes a prepared assignment from an authorized write.
	// +kubebuilder:validation:Enum=prepared;dispatched
	Phase GarageLayoutIntentPhase `json:"phase"`
	// Action identifies whether the current claim protects staging, applying, or compensation.
	// +kubebuilder:validation:Enum=stage;apply;compensate
	Action GarageLayoutIntentAction `json:"action"`
}

// GarageLayoutRejection records a rejected assignment and the normalized inputs that produced it.
type GarageLayoutRejection struct {
	// Generation is the declaration generation that was rejected.
	Generation int64 `json:"generation"`
	// BaseVersion is the Garage layout version used by the rejected assignment.
	BaseVersion int64 `json:"baseVersion"`
	// Digest identifies the normalized assignment and rejection-specific inputs.
	Digest string `json:"digest"`
	// Reason is the stable condition reason for the rejection.
	Reason string `json:"reason"`
}

// GarageLayoutStatus defines the observed state of GarageLayout.
type GarageLayoutStatus struct {
	// Version is the last verified Garage layout version.
	Version *int64 `json:"version,omitempty"`
	// NodeID is Garage's stable node identifier pinned to this resource.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{64}$`
	NodeID string `json:"nodeID,omitempty"`
	// Owned reports whether this resource owns the committed Garage role for NodeID.
	Owned bool `json:"owned,omitempty"`
	// Conditions represent the latest available observations.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// ObservedGeneration is the latest declaration generation observed.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// PendingIntent is a restartable layout assignment.
	PendingIntent *GarageLayoutPendingIntent `json:"pendingIntent,omitempty"`
	// Rejection suppresses a repeated rejected assignment until its inputs change, or until the garage.artisanslopware.github.io/retry-placement annotation changes for placement rejections.
	Rejection *GarageLayoutRejection `json:"rejection,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=glayout,categories=garage
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].status
// +kubebuilder:printcolumn:name=Reason,type=string,JSONPath=.status.conditions[?(@.type=="Ready")].reason
// +kubebuilder:printcolumn:name=Version,type=integer,JSONPath=.status.version
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=.metadata.creationTimestamp
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'cluster'",message="GarageLayout must be named cluster"

// GarageLayout is the Schema for Garage's single-node layout singleton.
type GarageLayout struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   GarageLayoutSpec   `json:"spec"`
	Status GarageLayoutStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// GarageLayoutList contains a list of GarageLayout resources.
type GarageLayoutList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []GarageLayout `json:"items"`
}
