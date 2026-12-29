package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func newAccessKeyObject(mutate func(spec map[string]any)) map[string]any {
	spec := map[string]any{
		"secretName": "backup-s3",
	}
	if mutate != nil {
		mutate(spec)
	}
	return map[string]any{
		"apiVersion": GroupVersion.String(),
		"kind":       "GarageAccessKey",
		"metadata": map[string]any{
			"name":      "backup",
			"namespace": "apps",
		},
		"spec": spec,
	}
}

func TestGarageAccessKeyJSONRoundTrip(t *testing.T) {
	t.Parallel()

	want := GarageAccessKey{
		TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageAccessKey"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "velero",
			Namespace: "backups",
		},
		Spec: GarageAccessKeySpec{
			SecretName: "velero-s3",
			SecretTemplate: &GarageAccessKeySecretTemplate{
				Labels:      map[string]string{"app.kubernetes.io/part-of": "velero"},
				Annotations: map[string]string{"example.org/sync": "true"},
				Keys: &GarageAccessKeySecretKeys{
					AccessKeyID:     "ACCESS_KEY",
					SecretAccessKey: "SECRET_KEY",
					Endpoint:        "AWS_ENDPOINT_URL_S3",
					Region:          "AWS_DEFAULT_REGION",
				},
				IncludeEndpoint: ptr.To(true),
				IncludeRegion:   ptr.To(true),
				CredentialsFile: &GarageAccessKeyCredentialsFile{
					Key:     "cloud",
					Profile: "velero",
				},
			},
		},
		Status: GarageAccessKeyStatus{
			AccessKeyID:        "GK0123456789abcdef01234567",
			ObservedGeneration: 1,
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue, Reason: "KeyVerified"},
			},
		},
	}

	data, err := json.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}

	var got GarageAccessKey
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip changed resource: got %#v, want %#v", got, want)
	}
}

func TestGarageAccessKeyCELValidation(t *testing.T) {
	t.Parallel()

	validator, structural := loadCRDCELValidator(t, "garage.artisanslopware.github.io_garageaccesskeys.yaml")

	for _, tc := range []struct {
		name    string
		mutate  func(spec map[string]any)
		wantErr string
	}{
		{
			name: "valid minimal key",
		},
		{
			name: "allows expiresAt with neverExpires false",
			mutate: func(spec map[string]any) {
				spec["expiresAt"] = "2027-01-01T00:00:00Z"
				spec["neverExpires"] = false
			},
		},
		{
			name: "allows neverExpires without expiresAt",
			mutate: func(spec map[string]any) {
				spec["neverExpires"] = true
			},
		},
		{
			name: "rejects expiresAt with neverExpires true",
			mutate: func(spec map[string]any) {
				spec["expiresAt"] = "2027-01-01T00:00:00Z"
				spec["neverExpires"] = true
			},
			wantErr: "expiresAt and neverExpires cannot both be set",
		},
		{
			name: "rejects reserved access-key-uid annotation",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"annotations": map[string]any{"garage.artisanslopware.github.io/access-key-uid": "forged"},
				}
			},
			wantErr: "annotations must not set the controller-managed garage.artisanslopware.github.io/access-key-uid annotation",
		},
		{
			name: "rejects keys.endpoint when includeEndpoint is false",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"includeEndpoint": false,
					"keys":            map[string]any{"endpoint": "S3_URL"},
				}
			},
			wantErr: "keys.endpoint cannot be set when includeEndpoint is false",
		},
		{
			name: "rejects keys.region when includeRegion is false",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"includeRegion": false,
					"keys":          map[string]any{"region": "S3_REGION"},
				}
			},
			wantErr: "keys.region cannot be set when includeRegion is false",
		},
		{
			name: "rejects explicit accessKeyID and secretAccessKey collision",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"keys": map[string]any{"accessKeyID": "SAME", "secretAccessKey": "SAME"},
				}
			},
			wantErr: "accessKeyID and secretAccessKey must use distinct Secret data keys",
		},
		{
			name: "rejects accessKeyID colliding with default secretAccessKey",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"keys": map[string]any{"accessKeyID": "AWS_SECRET_ACCESS_KEY"},
				}
			},
			wantErr: "accessKeyID and secretAccessKey must use distinct Secret data keys",
		},
		{
			name: "rejects secretAccessKey colliding with default accessKeyID",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"keys": map[string]any{"secretAccessKey": "AWS_ACCESS_KEY_ID"},
				}
			},
			wantErr: "accessKeyID and secretAccessKey must use distinct Secret data keys",
		},
		{
			name: "rejects dot key name in keys.accessKeyID",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{"keys": map[string]any{"accessKeyID": "."}}
			},
			wantErr: "key name must not be '.' or '..'",
		},
		{
			name: "rejects dotdot key name in keys.secretAccessKey",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{"keys": map[string]any{"secretAccessKey": ".."}}
			},
			wantErr: "key name must not be '.' or '..'",
		},
		{
			name: "rejects dot key name in keys.endpoint",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{"keys": map[string]any{"endpoint": "."}}
			},
			wantErr: "key name must not be '.' or '..'",
		},
		{
			name: "rejects dotdot key name in keys.region",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{"keys": map[string]any{"region": ".."}}
			},
			wantErr: "key name must not be '.' or '..'",
		},
		{
			name: "rejects dotdot key name in credentialsFile.key",
			mutate: func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{"credentialsFile": map[string]any{"key": ".."}}
			},
			wantErr: "key name must not be '.' or '..'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := validateCEL(validator, structural, newAccessKeyObject(tc.mutate), nil)
			if tc.wantErr != "" {
				assertCELRejected(t, errs, tc.wantErr)
				return
			}
			assertCELAllowed(t, errs)
		})
	}
}

func TestGarageAccessKeyCELTransitions(t *testing.T) {
	t.Parallel()
	validator, structural := loadCRDCELValidator(t, "garage.artisanslopware.github.io_garageaccesskeys.yaml")

	t.Run("finalizer update round-trips empty maps and empty structs", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			template map[string]any
		}{
			{
				name:     "empty labels map",
				template: map[string]any{"labels": map[string]any{}},
			},
			{
				name: "empty labels annotations and keys",
				template: map[string]any{
					"labels":      map[string]any{},
					"annotations": map[string]any{},
					"keys":        map[string]any{},
				},
			},
			{
				name: "empty credentialsFile enabled",
				template: map[string]any{
					"labels":          map[string]any{},
					"credentialsFile": map[string]any{},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oldObj := newAccessKeyObject(func(spec map[string]any) {
					spec["secretTemplate"] = tc.template
				})
				rawJSON, err := json.Marshal(oldObj)
				if err != nil {
					t.Fatal(err)
				}
				// Simulate controller reading the CR into typed Go structs, adding a finalizer, and updating.
				var typed GarageAccessKey
				if err := json.Unmarshal(rawJSON, &typed); err != nil {
					t.Fatal(err)
				}
				typed.Finalizers = append(typed.Finalizers, "garage.artisanslopware.github.io/access-key-cleanup")
				assertCELAllowed(t, validateCEL(validator, structural, toUnstructured(t, &typed).Object, oldObj))
			})
		}
	})

	t.Run("rejects adding secretTemplate when previously omitted", func(t *testing.T) {
		oldObj := newAccessKeyObject(nil)
		newObj := newAccessKeyObject(func(spec map[string]any) {
			spec["secretTemplate"] = map[string]any{"labels": map[string]any{"app": "backups"}}
		})
		assertCELRejected(t, validateCEL(validator, structural, newObj, oldObj), "secretTemplate is immutable")
	})

	t.Run("allows mutable spec updates while rejecting secretName and secretTemplate mutations", func(t *testing.T) {
		withTemplate := func(mutate func(spec map[string]any)) map[string]any {
			return newAccessKeyObject(func(spec map[string]any) {
				spec["secretTemplate"] = map[string]any{
					"labels":          map[string]any{"app": "backups"},
					"annotations":     map[string]any{"example.org/a": "1"},
					"includeEndpoint": true,
					"includeRegion":   true,
					"keys":            map[string]any{"accessKeyID": "CUSTOM_ID"},
					"credentialsFile": map[string]any{},
				}
				if mutate != nil {
					mutate(spec)
				}
			})
		}
		oldObj := withTemplate(nil)

		mutableUpdate := withTemplate(func(spec map[string]any) {
			spec["name"] = "renamed-key"
			spec["permissions"] = map[string]any{"createBucket": true}
			spec["neverExpires"] = true
		})
		assertCELAllowed(t, validateCEL(validator, structural, mutableUpdate, oldObj))

		for _, tc := range []struct {
			name    string
			mutate  func(map[string]any)
			wantErr string
		}{
			{
				name: "change secretName",
				mutate: func(spec map[string]any) {
					spec["secretName"] = "other-s3"
				},
				wantErr: "secretName is immutable",
			},
			{
				name: "remove secretTemplate",
				mutate: func(spec map[string]any) {
					delete(spec, "secretTemplate")
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change labels",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["labels"] = map[string]any{"app": "other"}
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change annotations",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["annotations"] = map[string]any{}
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change includeEndpoint",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["includeEndpoint"] = false
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change includeRegion",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["includeRegion"] = false
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change keys",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["keys"] = map[string]any{"accessKeyID": "OTHER_ID"}
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "remove credentialsFile",
				mutate: func(spec map[string]any) {
					delete(spec["secretTemplate"].(map[string]any), "credentialsFile")
				},
				wantErr: "secretTemplate is immutable",
			},
			{
				name: "change credentialsFile profile",
				mutate: func(spec map[string]any) {
					spec["secretTemplate"].(map[string]any)["credentialsFile"] = map[string]any{"profile": "other"}
				},
				wantErr: "secretTemplate is immutable",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				assertCELRejected(t, validateCEL(validator, structural, withTemplate(tc.mutate), oldObj), tc.wantErr)
			})
		}
	})
}
