package v1alpha1

import (
	"encoding/json"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGarageLayoutJSONRoundTrip(t *testing.T) {
	t.Parallel()

	nodeID := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	capacity := resource.MustParse("9007199254740993")
	version := int64(7)
	want := GarageLayout{
		TypeMeta: metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "GarageLayout"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "cluster",
		},
		Spec: GarageLayoutSpec{
			Zone:     "dc1",
			Capacity: &capacity,
			Tags:     []string{"storage", "fast"},
			Adopt:    true,
		},
		Status: GarageLayoutStatus{
			Version: &version,
			NodeID:  nodeID,
			Owned:   true,
			PendingIntent: &GarageLayoutPendingIntent{
				Writer:      GarageLayoutIntentWriterController,
				Generation:  2,
				BaseVersion: 6,
				Assignment: GarageLayoutAssignment{
					ID:       nodeID,
					Zone:     "dc1",
					Tags:     []string{},
					Capacity: 0,
				},
				Phase:  GarageLayoutIntentPhasePrepared,
				Action: GarageLayoutIntentActionStage,
			},
		},
	}

	data, err := json.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}

	var got GarageLayout
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip changed resource: got %#v, want %#v", got, want)
	}
}

func TestGarageLayoutCELValidation(t *testing.T) {
	t.Parallel()

	validator, structural := loadCRDCELValidator(t, "garage.artisanslopware.github.io_garagelayouts.yaml")

	newLayout := func(name string) map[string]any {
		return map[string]any{
			"apiVersion": GroupVersion.String(),
			"kind":       "GarageLayout",
			"metadata":   map[string]any{"name": name},
			"spec":       map[string]any{"zone": "dc1", "capacity": "1Gi"},
		}
	}

	assertCELAllowed(t, validateCEL(validator, structural, newLayout("cluster"), nil))
	assertCELRejected(t, validateCEL(validator, structural, newLayout("other"), nil), "GarageLayout must be named cluster")

	oldObj := newLayout("cluster")
	adoptEnabled := newLayout("cluster")
	adoptEnabled["spec"].(map[string]any)["adopt"] = true
	assertCELAllowed(t, validateCEL(validator, structural, adoptEnabled, oldObj))

	adoptDisabled := newLayout("cluster")
	adoptDisabled["spec"].(map[string]any)["adopt"] = false
	assertCELAllowed(t, validateCEL(validator, structural, adoptDisabled, adoptEnabled))
}
