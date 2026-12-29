package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

func newBucketObject(mutate func(spec map[string]any)) map[string]any {
	spec := map[string]any{
		"globalAlias":    "media-assets",
		"deletionPolicy": "Retain",
	}
	if mutate != nil {
		mutate(spec)
	}
	return map[string]any{
		"apiVersion": GroupVersion.String(),
		"kind":       "GarageBucket",
		"metadata": map[string]any{
			"name":      "media",
			"namespace": "apps",
		},
		"spec": spec,
	}
}

func TestAddToScheme(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme() error = %v", err)
	}

	for _, object := range []runtime.Object{
		&GarageBucket{},
		&GarageBucketList{},
	} {
		kinds, _, err := scheme.ObjectKinds(object)
		if err != nil {
			t.Fatalf("ObjectKinds(%T) error = %v", object, err)
		}
		if len(kinds) != 1 || kinds[0].GroupVersion() != GroupVersion {
			t.Fatalf("ObjectKinds(%T) = %v, want group version %s", object, kinds, GroupVersion)
		}
	}
}

func TestGarageBucketJSONRoundTrip(t *testing.T) {
	t.Parallel()

	want := GarageBucket{
		TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucket"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "example-bucket",
			Namespace: "default",
		},
		Spec: GarageBucketSpec{
			GlobalAlias:    "example-bucket",
			Adopt:          true,
			DeletionPolicy: GarageBucketDeletionPolicyDelete,
		},
		Status: GarageBucketStatus{
			BucketID:           "bucket-id",
			OwnedGlobalAliases: []string{"example-bucket"},
			ObservedGeneration: 1,
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Ready"},
			},
		},
	}

	data, err := json.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}

	var got GarageBucket
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip changed resource: got %#v, want %#v", got, want)
	}
}

func TestGarageBucketCELValidation(t *testing.T) {
	t.Parallel()

	validator, structural := loadCRDCELValidator(t, "garage.artisanslopware.github.io_garagebuckets.yaml")

	for _, tc := range []struct {
		name    string
		mutate  func(spec map[string]any)
		wantErr string
	}{
		{
			name: "allows normal globalAlias",
			mutate: func(spec map[string]any) {
				spec["globalAlias"] = "media-gc-uid-1"
			},
		},
		{
			name: "rejects reserved gc-uid- globalAlias prefix",
			mutate: func(spec map[string]any) {
				spec["globalAlias"] = "gc-uid-12345"
			},
			wantErr: "globalAlias must not use the reserved gc-uid- prefix",
		},
		{
			name: "allows enabled websiteAccess with indexDocument and redirect",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{
					"enabled":       true,
					"indexDocument": "index.html",
					"errorDocument": "404.html",
					"routingRules": []any{
						map[string]any{
							"redirect": map[string]any{"replaceKeyPrefixWith": "docs/"},
						},
					},
				}
			},
		},
		{
			name: "rejects enabled websiteAccess without indexDocument",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{"enabled": true}
			},
			wantErr: "indexDocument is required when websiteAccess is enabled",
		},
		{
			name: "rejects enabled websiteAccess with empty indexDocument",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{"enabled": true, "indexDocument": ""}
			},
			wantErr: "indexDocument is required when websiteAccess is enabled",
		},
		{
			name: "allows disabled websiteAccess with empty routingRules",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{"enabled": false, "routingRules": []any{}}
			},
		},
		{
			name: "rejects disabled websiteAccess with indexDocument",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{"enabled": false, "indexDocument": "index.html"}
			},
			wantErr: "indexDocument, errorDocument, and routingRules must not be set when websiteAccess is disabled",
		},
		{
			name: "rejects disabled websiteAccess with errorDocument",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{"enabled": false, "errorDocument": "404.html"}
			},
			wantErr: "indexDocument, errorDocument, and routingRules must not be set when websiteAccess is disabled",
		},
		{
			name: "rejects disabled websiteAccess with non-empty routingRules",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{
					"enabled": false,
					"routingRules": []any{
						map[string]any{"redirect": map[string]any{"hostName": "example.com"}},
					},
				}
			},
			wantErr: "indexDocument, errorDocument, and routingRules must not be set when websiteAccess is disabled",
		},
		{
			name: "rejects redirect setting both replaceKeyPrefixWith and replaceKeyWith",
			mutate: func(spec map[string]any) {
				spec["websiteAccess"] = map[string]any{
					"enabled":       true,
					"indexDocument": "index.html",
					"routingRules": []any{
						map[string]any{
							"redirect": map[string]any{
								"replaceKeyPrefixWith": "docs/",
								"replaceKeyWith":       "index.html",
							},
						},
					},
				}
			},
			wantErr: "replaceKeyPrefixWith and replaceKeyWith cannot both be set",
		},
		{
			name: "allows lifecycleRules with expiration days, date, filter, matchAll, whole-byte decimal quantities, and mpu abort",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"id":      "expire-logs",
						"enabled": true,
						"filter": map[string]any{
							"prefix":                "logs/",
							"objectSizeGreaterThan": "0.5Mi",
							"objectSizeLessThan":    "1.5Gi",
						},
						"expiration": map[string]any{"days": int64(30)},
					},
					map[string]any{
						"id":      "max-int64-size",
						"enabled": true,
						"filter": map[string]any{
							"objectSizeGreaterThan": "1.000",
							"objectSizeLessThan":    "9223372036854775807",
						},
						"expiration": map[string]any{"days": int64(30)},
					},
					map[string]any{
						"id":                             "abort-uploads",
						"enabled":                        true,
						"filter":                         map[string]any{"prefix": "logs/"},
						"abortIncompleteMultipartUpload": map[string]any{"daysAfterInitiation": int64(7)},
					},
					map[string]any{
						"id":         "archive-cutoff",
						"enabled":    false,
						"filter":     map[string]any{"matchAll": true},
						"expiration": map[string]any{"date": "2032-06-15"},
					},
				}
			},
		},
		{
			name: "rejects empty lifecycle filter",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{},
						"expiration": map[string]any{"days": int64(7)},
					},
				}
			},
			wantErr: "filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan",
		},
		{
			name: "rejects matchAll combined with prefix",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"matchAll": true, "prefix": "logs/"},
						"expiration": map[string]any{"days": int64(7)},
					},
				}
			},
			wantErr: "filter must set either matchAll: true alone or at least one of prefix, objectSizeGreaterThan, or objectSizeLessThan",
		},
		{
			name: "rejects invalid quantity syntax in objectSizeGreaterThan",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"objectSizeGreaterThan": "1e1.2"},
						"expiration": map[string]any{"days": int64(7)},
					},
				}
			},
			wantErr: "objectSizeGreaterThan must be a non-negative Kubernetes quantity",
		},
		{
			name: "rejects negative objectSizeLessThan",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"objectSizeLessThan": "-1Ki"},
						"expiration": map[string]any{"days": int64(7)},
					},
				}
			},
			wantErr: "objectSizeLessThan must be a non-negative Kubernetes quantity",
		},
		{
			name: "rejects objectSizeGreaterThan >= objectSizeLessThan",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"objectSizeGreaterThan": "10Mi", "objectSizeLessThan": "1Ki"},
						"expiration": map[string]any{"days": int64(7)},
					},
				}
			},
			wantErr: "objectSizeGreaterThan must be less than objectSizeLessThan",
		},
		{
			name: "rejects lifecycle rule combining objectSizeGreaterThan with abortIncompleteMultipartUpload",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":                        true,
						"filter":                         map[string]any{"objectSizeGreaterThan": "1Ki"},
						"abortIncompleteMultipartUpload": map[string]any{"daysAfterInitiation": int64(7)},
					},
				}
			},
			wantErr: "objectSizeGreaterThan and objectSizeLessThan cannot be combined with abortIncompleteMultipartUpload",
		},
		{
			name: "rejects lifecycle rule combining objectSizeLessThan with abortIncompleteMultipartUpload",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":                        true,
						"filter":                         map[string]any{"objectSizeLessThan": "10Mi"},
						"abortIncompleteMultipartUpload": map[string]any{"daysAfterInitiation": int64(7)},
					},
				}
			},
			wantErr: "objectSizeGreaterThan and objectSizeLessThan cannot be combined with abortIncompleteMultipartUpload",
		},
		{
			name: "rejects lifecycle rule without expiration or abortIncompleteMultipartUpload",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"id":      "noop",
						"enabled": true,
						"filter":  map[string]any{"matchAll": true},
					},
				}
			},
			wantErr: "at least one of expiration or abortIncompleteMultipartUpload must be set",
		},
		{
			name: "rejects lifecycle expiration setting both days and date",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"matchAll": true},
						"expiration": map[string]any{"days": int64(7), "date": "2030-01-01"},
					},
				}
			},
			wantErr: "exactly one of days or date must be set",
		},
		{
			name: "rejects lifecycle expiration with neither days nor date",
			mutate: func(spec map[string]any) {
				spec["lifecycleRules"] = []any{
					map[string]any{
						"enabled":    true,
						"filter":     map[string]any{"matchAll": true},
						"expiration": map[string]any{},
					},
				}
			},
			wantErr: "exactly one of days or date must be set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := validateCEL(validator, structural, newBucketObject(tc.mutate), nil)
			if tc.wantErr != "" {
				assertCELRejected(t, errs, tc.wantErr)
				return
			}
			assertCELAllowed(t, errs)
		})
	}

	t.Run("transitions", func(t *testing.T) {
		oldObj := newBucketObject(nil)

		mutableUpdate := newBucketObject(func(spec map[string]any) {
			spec["adopt"] = true
			spec["deletionPolicy"] = "Delete"
			spec["quotas"] = map[string]any{"maxObjects": int64(100)}
			spec["configMapName"] = "media-config"
		})
		assertCELAllowed(t, validateCEL(validator, structural, mutableUpdate, oldObj))

		clearConfigMap := newBucketObject(func(spec map[string]any) {
			spec["adopt"] = false
			spec["deletionPolicy"] = "Delete"
			spec["quotas"] = map[string]any{"maxObjects": int64(100)}
		})
		assertCELAllowed(t, validateCEL(validator, structural, clearConfigMap, mutableUpdate))

		rawJSON, err := json.Marshal(oldObj)
		if err != nil {
			t.Fatal(err)
		}
		var typed GarageBucket
		if err := json.Unmarshal(rawJSON, &typed); err != nil {
			t.Fatal(err)
		}
		typed.Finalizers = append(typed.Finalizers, "garage.artisanslopware.github.io/bucket-cleanup")
		assertCELAllowed(t, validateCEL(validator, structural, toUnstructured(t, &typed).Object, oldObj))

		aliasChange := newBucketObject(func(spec map[string]any) {
			spec["globalAlias"] = "renamed-assets"
		})
		assertCELAllowed(t, validateCEL(validator, structural, aliasChange, oldObj))

		reservedAliasChange := newBucketObject(func(spec map[string]any) {
			spec["globalAlias"] = "gc-uid-12345"
		})
		assertCELRejected(t, validateCEL(validator, structural, reservedAliasChange, oldObj), "globalAlias must not use the reserved gc-uid- prefix")
	})
}
