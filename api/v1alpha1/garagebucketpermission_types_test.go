package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newBucketPermissionObject(mutate func(spec map[string]any)) map[string]any {
	spec := map[string]any{
		"bucketRef":    "media",
		"accessKeyRef": "app-key",
		"permissions": map[string]any{
			"read":  true,
			"write": false,
			"owner": false,
		},
	}
	if mutate != nil {
		mutate(spec)
	}
	return map[string]any{
		"apiVersion": GroupVersion.String(),
		"kind":       "GarageBucketPermission",
		"metadata": map[string]any{
			"name":      "media-rw",
			"namespace": "apps",
		},
		"spec": spec,
	}
}

func TestGarageBucketPermissionJSONRoundTrip(t *testing.T) {
	t.Parallel()

	want := GarageBucketPermission{
		TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucketPermission"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "media-rw",
			Namespace: "apps",
		},
		Spec: GarageBucketPermissionSpec{
			BucketRef:    "media",
			AccessKeyRef: "app-key",
			Permissions: GarageBucketPermissions{
				Read:  true,
				Write: true,
			},
		},
		Status: GarageBucketPermissionStatus{
			BucketID:    "bucket-id",
			AccessKeyID: "GK0123456789abcdef01234567",
			Owned: GarageBucketPermissions{
				Read:  true,
				Write: true,
			},
			ObservedGeneration: 1,
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Granted"},
			},
		},
	}

	data, err := json.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}

	var got GarageBucketPermission
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip changed resource: got %#v, want %#v", got, want)
	}
}

func TestGarageBucketPermissionCELTransitions(t *testing.T) {
	t.Parallel()

	validator, structural := loadCRDCELValidator(t, "garage.artisanslopware.github.io_garagebucketpermissions.yaml")
	oldObj := newBucketPermissionObject(nil)

	t.Run("allows mutable permission updates and finalizer round-trip", func(t *testing.T) {
		updated := newBucketPermissionObject(func(spec map[string]any) {
			spec["permissions"] = map[string]any{"read": true, "write": true, "owner": true}
		})
		assertCELAllowed(t, validateCEL(validator, structural, updated, oldObj))

		rawJSON, err := json.Marshal(oldObj)
		if err != nil {
			t.Fatal(err)
		}
		var typed GarageBucketPermission
		if err := json.Unmarshal(rawJSON, &typed); err != nil {
			t.Fatal(err)
		}
		typed.Finalizers = append(typed.Finalizers, "garage.artisanslopware.github.io/bucket-permission-cleanup")
		assertCELAllowed(t, validateCEL(validator, structural, toUnstructured(t, &typed).Object, oldObj))
	})

	for _, tc := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "rejects bucketRef change",
			mutate: func(spec map[string]any) {
				spec["bucketRef"] = "other-bucket"
			},
		},
		{
			name: "rejects accessKeyRef change",
			mutate: func(spec map[string]any) {
				spec["accessKeyRef"] = "other-key"
			},
		},
		{
			name: "rejects changing both refs",
			mutate: func(spec map[string]any) {
				spec["bucketRef"] = "other-bucket"
				spec["accessKeyRef"] = "other-key"
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertCELRejected(t, validateCEL(validator, structural, newBucketPermissionObject(tc.mutate), oldObj), "bucketRef and accessKeyRef are immutable")
		})
	}
}
