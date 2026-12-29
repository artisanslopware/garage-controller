package bootstrap

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func TestCRDEstablishment(t *testing.T) {
	var last crdObservation
	missing := apierrors.NewNotFound(apiextensions.Resource("customresourcedefinitions"), "layout")
	if ready, err := last.observe(nil, missing); ready || err != nil {
		t.Fatalf("absent: %v, %v", ready, err)
	}
	def := &apiextensions.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{UID: "original"}}
	if ready, err := last.observe(def, nil); ready || err != nil {
		t.Fatalf("pending: %v, %v", ready, err)
	}
	def.Status.Conditions = []apiextensions.CustomResourceDefinitionCondition{{Type: apiextensions.Established, Status: apiextensions.ConditionTrue}}
	if ready, err := last.observe(def, nil); !ready || err != nil {
		t.Fatalf("established: %v, %v", ready, err)
	}
	if _, err := last.observe(nil, missing); !apierrors.IsNotFound(err) {
		t.Fatalf("deleted: %v", err)
	}
	def.UID = "replacement"
	if ready, err := last.observe(def, nil); ready || err == nil {
		t.Fatal("accepted replacement")
	}
}

func TestWaitForCRDDiagnostics(t *testing.T) {
	const name = "garagelayouts.garage.artisanslopware.github.io"
	for _, tc := range []struct {
		name      string
		condition apiextensions.CustomResourceDefinitionCondition
		want      string
		timeout   bool
	}{
		{"missing", apiextensions.CustomResourceDefinitionCondition{}, "not found", true},
		{"pending", apiextensions.CustomResourceDefinitionCondition{Type: apiextensions.Established, Status: apiextensions.ConditionFalse, Reason: "Installing", Message: "pending discovery"}, "Established=False Installing pending discovery", true},
		{"conflict", apiextensions.CustomResourceDefinitionCondition{Type: apiextensions.NamesAccepted, Status: apiextensions.ConditionFalse, Reason: "PluralConflict", Message: "name in use"}, "NamesAccepted=False PluralConflict name in use", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				kube := extensionsfake.NewSimpleClientset()
				defs := kube.ApiextensionsV1().CustomResourceDefinitions()
				if tc.condition.Type != "" {
					def := &apiextensions.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: name, UID: "original"}}
					def.Status.Conditions = []apiextensions.CustomResourceDefinitionCondition{tc.condition}
					if _, err := defs.Create(t.Context(), def, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				err := waitForCRD(ctx, defs, name)
				if err == nil || !strings.Contains(err.Error(), tc.want) || errors.Is(err, context.DeadlineExceeded) != tc.timeout {
					t.Fatalf("waitForCRD() = %v", err)
				}
			})
		})
	}
}

func TestWaitForCRDPropagatesAPIError(t *testing.T) {
	kube := extensionsfake.NewSimpleClientset()
	kube.PrependReactor("get", "customresourcedefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(apiextensions.Resource("customresourcedefinitions"), "layout", errors.New("denied"))
	})
	err := waitForCRD(t.Context(), kube.ApiextensionsV1().CustomResourceDefinitions(), "layout")
	if !apierrors.IsForbidden(err) {
		t.Fatal(err)
	}
}
