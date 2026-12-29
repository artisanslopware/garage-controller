package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is the single API identity used by generated and runtime types.
	GroupVersion = schema.GroupVersion{Group: "garage.artisanslopware.github.io", Version: "v1alpha1"}

	// SchemeBuilder centralizes registration for Kubernetes clients.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme is the public registration hook used by Kubernetes clients.
	AddToScheme = SchemeBuilder.AddToScheme
)

func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&GarageAccessKey{},
		&GarageAccessKeyList{},
		&GarageBucket{},
		&GarageBucketList{},
		&GarageBucketPermission{},
		&GarageBucketPermissionList{},
		&GarageLayout{},
		&GarageLayoutList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}
