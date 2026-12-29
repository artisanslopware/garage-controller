package v1alpha1

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	schemaCEL "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/registry/customresource/tableconvertor"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

func loadGeneratedCRD(t *testing.T, filename string) *apiextensionsv1.CustomResourceDefinition {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "files", "crds", filename))
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(raw, &crd); err != nil {
		t.Fatalf("unmarshal CRD %s: %v", filename, err)
	}
	apiextensionsv1.SetObjectDefaults_CustomResourceDefinition(&crd)
	return &crd
}

func loadCRDCELValidator(t *testing.T, filename string) (*schemaCEL.Validator, *structuralschema.Structural) {
	t.Helper()

	v1CRD := loadGeneratedCRD(t, filename)
	var internal apiextensions.CustomResourceDefinition
	if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(v1CRD, &internal, nil); err != nil {
		t.Fatal(err)
	}
	crdSchema := internal.Spec.Versions[0].Schema
	if crdSchema == nil {
		crdSchema = internal.Spec.Validation
	}
	structural, err := structuralschema.NewStructural(crdSchema.OpenAPIV3Schema)
	if err != nil {
		t.Fatal(err)
	}
	validator := schemaCEL.NewValidator(structural, true, celconfig.PerCallLimit)
	if validator == nil {
		t.Fatalf("expected CEL validator for %s", filename)
	}
	return validator, structural
}

func validateCEL(validator *schemaCEL.Validator, structural *structuralschema.Structural, newObj, oldObj map[string]any) field.ErrorList {
	errs, _ := validator.Validate(context.Background(), field.NewPath(""), structural, newObj, oldObj, celconfig.RuntimeCELCostBudget)
	return errs
}

func assertCELAllowed(t *testing.T, errs field.ErrorList) {
	t.Helper()
	if len(errs) > 0 {
		t.Fatalf("unexpected CEL rejection: %v", errs)
	}
}

func assertCELRejected(t *testing.T, errs field.ErrorList, wantMsg string) {
	t.Helper()
	if len(errs) == 0 {
		t.Fatalf("expected CEL rejection containing %q, got no errors", wantMsg)
	}
	for _, err := range errs {
		if strings.Contains(err.Error(), wantMsg) {
			return
		}
	}
	t.Fatalf("expected CEL rejection containing %q, got %v", wantMsg, errs)
}

func toUnstructured(t *testing.T, obj any) *unstructured.Unstructured {
	t.Helper()

	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	var content map[string]any
	if err := json.Unmarshal(raw, &content); err != nil {
		t.Fatal(err)
	}
	return &unstructured.Unstructured{Object: content}
}

func TestGeneratedCRDsValidateWithKubernetes(t *testing.T) {
	t.Parallel()

	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "files", "crds", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("expected generated CRD files")
	}

	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()

			v1CRD := loadGeneratedCRD(t, filepath.Base(path))
			var internalCRD apiextensions.CustomResourceDefinition
			if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(v1CRD, &internalCRD, nil); err != nil {
				t.Fatalf("convert CRD: %v", err)
			}
			for _, version := range internalCRD.Spec.Versions {
				if version.Storage {
					internalCRD.Status.StoredVersions = append(internalCRD.Status.StoredVersions, version.Name)
				}
			}
			if errs := apiextensionsvalidation.ValidateCustomResourceDefinition(context.Background(), &internalCRD); len(errs) > 0 {
				t.Fatalf("CRD validation failed: %v", errs)
			}
			for _, version := range v1CRD.Spec.Versions {
				if version.Schema == nil || version.Schema.OpenAPIV3Schema == nil {
					t.Fatalf("version %s is missing OpenAPIV3Schema", version.Name)
				}
				if !slices.Contains(version.Schema.OpenAPIV3Schema.Required, "spec") {
					t.Fatalf("version %s OpenAPIV3Schema.Required = %v, want spec", version.Name, version.Schema.OpenAPIV3Schema.Required)
				}
			}
		})
	}
}

func TestGeneratedCRDPrinterColumns(t *testing.T) {
	t.Parallel()

	created := metav1.NewTime(time.Now().Add(-5 * time.Minute).UTC().Truncate(time.Second))

	type columnSpec struct {
		name string
		typ  string
	}

	cases := []struct {
		name        string
		crdFile     string
		wantColumns []columnSpec
		populated   any
		wantPop     []any
		empty       any
		wantEmpty   []any
	}{
		{
			name:    "GarageAccessKey",
			crdFile: "garage.artisanslopware.github.io_garageaccesskeys.yaml",
			wantColumns: []columnSpec{
				{name: "Name", typ: "string"},
				{name: "SecretName", typ: "string"},
				{name: "Ready", typ: "string"},
				{name: "Reason", typ: "string"},
				{name: "AccessKeyID", typ: "string"},
				{name: "Age", typ: "date"},
			},
			populated: &GarageAccessKey{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageAccessKey"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "backup",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageAccessKeySpec{SecretName: "backup-s3"},
				Status: GarageAccessKeyStatus{
					AccessKeyID: "GK0123456789abcdef01234567",
					Conditions: []metav1.Condition{
						{Type: "Synced", Status: metav1.ConditionFalse, Reason: "SyncPending"},
						{Type: "Ready", Status: metav1.ConditionTrue, Reason: "KeyReady"},
					},
				},
			},
			wantPop: []any{"backup", "backup-s3", "True", "KeyReady", "GK0123456789abcdef01234567"},
			empty: &GarageAccessKey{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageAccessKey"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "pending",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageAccessKeySpec{SecretName: "pending-s3"},
			},
			wantEmpty: []any{"pending", "pending-s3", nil, nil, nil},
		},
		{
			name:    "GarageBucket",
			crdFile: "garage.artisanslopware.github.io_garagebuckets.yaml",
			wantColumns: []columnSpec{
				{name: "Name", typ: "string"},
				{name: "GlobalAlias", typ: "string"},
				{name: "Ready", typ: "string"},
				{name: "Reason", typ: "string"},
				{name: "BucketID", typ: "string"},
				{name: "Age", typ: "date"},
			},
			populated: &GarageBucket{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucket"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "media",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageBucketSpec{GlobalAlias: "media-assets"},
				Status: GarageBucketStatus{
					BucketID: "bkt-123",
					Conditions: []metav1.Condition{
						{Type: "Synced", Status: metav1.ConditionFalse, Reason: "SyncPending"},
						{Type: "Ready", Status: metav1.ConditionTrue, Reason: "BucketReady"},
					},
				},
			},
			wantPop: []any{"media", "media-assets", "True", "BucketReady", "bkt-123"},
			empty: &GarageBucket{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucket"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "pending",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageBucketSpec{GlobalAlias: "pending-assets"},
			},
			wantEmpty: []any{"pending", "pending-assets", nil, nil, nil},
		},
		{
			name:    "GarageBucketPermission",
			crdFile: "garage.artisanslopware.github.io_garagebucketpermissions.yaml",
			wantColumns: []columnSpec{
				{name: "Name", typ: "string"},
				{name: "Bucket", typ: "string"},
				{name: "AccessKey", typ: "string"},
				{name: "Ready", typ: "string"},
				{name: "Reason", typ: "string"},
				{name: "Age", typ: "date"},
			},
			populated: &GarageBucketPermission{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucketPermission"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "media-rw",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageBucketPermissionSpec{
					BucketRef:    "media",
					AccessKeyRef: "backup",
				},
				Status: GarageBucketPermissionStatus{
					Conditions: []metav1.Condition{
						{Type: "Synced", Status: metav1.ConditionFalse, Reason: "SyncPending"},
						{Type: "Ready", Status: metav1.ConditionTrue, Reason: "PermissionReady"},
					},
				},
			},
			wantPop: []any{"media-rw", "media", "backup", "True", "PermissionReady"},
			empty: &GarageBucketPermission{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageBucketPermission"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "pending-rw",
					Namespace:         "apps",
					CreationTimestamp: created,
				},
				Spec: GarageBucketPermissionSpec{
					BucketRef:    "media",
					AccessKeyRef: "backup",
				},
			},
			wantEmpty: []any{"pending-rw", "media", "backup", nil, nil},
		},
		{
			name:    "GarageLayout",
			crdFile: "garage.artisanslopware.github.io_garagelayouts.yaml",
			wantColumns: []columnSpec{
				{name: "Name", typ: "string"},
				{name: "Ready", typ: "string"},
				{name: "Reason", typ: "string"},
				{name: "Version", typ: "integer"},
				{name: "Age", typ: "date"},
			},
			populated: &GarageLayout{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageLayout"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "cluster",
					CreationTimestamp: created,
				},
				Spec: GarageLayoutSpec{Zone: "dc1"},
				Status: GarageLayoutStatus{
					Version: ptr.To(int64(3)),
					Conditions: []metav1.Condition{
						{Type: "Synced", Status: metav1.ConditionFalse, Reason: "SyncPending"},
						{Type: "Ready", Status: metav1.ConditionTrue, Reason: "LayoutReady"},
					},
				},
			},
			wantPop: []any{"cluster", "True", "LayoutReady", int64(3)},
			empty: &GarageLayout{
				TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageLayout"},
				ObjectMeta: metav1.ObjectMeta{
					Name:              "cluster",
					CreationTimestamp: created,
				},
				Spec: GarageLayoutSpec{Zone: "dc1"},
			},
			wantEmpty: []any{"cluster", nil, nil, nil},
		},
	}

	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "files", "crds", "*.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != len(cases) {
		t.Fatalf("printer column test covers %d CRDs, found %d generated CRD files", len(cases), len(paths))
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			crd := loadGeneratedCRD(t, tc.crdFile)
			convertor, err := tableconvertor.New(crd.Spec.Versions[0].AdditionalPrinterColumns)
			if err != nil {
				t.Fatalf("tableconvertor.New(%s): %v", tc.crdFile, err)
			}

			for _, sub := range []struct {
				name      string
				obj       any
				wantCells []any
			}{
				{name: "populated", obj: tc.populated, wantCells: tc.wantPop},
				{name: "empty status", obj: tc.empty, wantCells: tc.wantEmpty},
			} {
				t.Run(sub.name, func(t *testing.T) {
					table, err := convertor.ConvertToTable(context.Background(), toUnstructured(t, sub.obj), &metav1.TableOptions{})
					if err != nil {
						t.Fatalf("ConvertToTable: %v", err)
					}

					gotCols := make([]columnSpec, len(table.ColumnDefinitions))
					for i, col := range table.ColumnDefinitions {
						gotCols[i] = columnSpec{name: col.Name, typ: col.Type}
					}
					if !reflect.DeepEqual(gotCols, tc.wantColumns) {
						t.Fatalf("columns = %#v, want %#v", gotCols, tc.wantColumns)
					}
					if len(table.Rows) != 1 {
						t.Fatalf("len(rows) = %d, want 1", len(table.Rows))
					}

					cells := table.Rows[0].Cells
					if len(cells) != len(tc.wantColumns) {
						t.Fatalf("len(cells) = %d, want %d", len(cells), len(tc.wantColumns))
					}
					if got := cells[:len(cells)-1]; !reflect.DeepEqual(got, sub.wantCells) {
						t.Fatalf("cells = %#v, want %#v", got, sub.wantCells)
					}
					age, ok := cells[len(cells)-1].(string)
					if !ok || age == "" || age == "<unknown>" {
						t.Fatalf("Age cell = %#v, want formatted duration", cells[len(cells)-1])
					}
				})
			}
		})
	}
}
