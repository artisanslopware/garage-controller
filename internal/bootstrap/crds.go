package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
)

// +kubebuilder:rbac:groups=apiextensions.k8s.io,resources=customresourcedefinitions,resourceNames=garageaccesskeys.garage.artisanslopware.github.io;garagebucketpermissions.garage.artisanslopware.github.io;garagebuckets.garage.artisanslopware.github.io;garagelayouts.garage.artisanslopware.github.io,verbs=get

// WaitForCRDs blocks until each named Garage CRD is established in Kubernetes.
// Helm can submit the Deployment before the API server has established the CRDs.
func WaitForCRDs(ctx context.Context, config *rest.Config, resources ...string) error {
	extensions, err := extensionsclient.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("configure CRD client: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for _, resource := range resources {
		name := resource + "." + v1alpha1.GroupVersion.Group
		if err := waitForCRD(ctx, extensions.CustomResourceDefinitions(), name); err != nil {
			return fmt.Errorf("wait for CRD %s: %w", name, err)
		}
	}
	return nil
}

func waitForCRD(ctx context.Context, definitions extensionsclient.CustomResourceDefinitionInterface, name string) error {
	var last crdObservation
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		crd, err := definitions.Get(ctx, name, metav1.GetOptions{})
		return last.observe(crd, err)
	})
	if errors.Is(err, context.DeadlineExceeded) && last.pending != "" {
		return fmt.Errorf("%w (last observation: %s)", err, last.pending)
	}
	return err
}

type crdObservation struct {
	uid     types.UID
	pending string
}

func (last *crdObservation) observe(crd *apiextensions.CustomResourceDefinition, err error) (bool, error) {
	if apierrors.IsNotFound(err) && last.uid == "" {
		last.pending = "not found"
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !crd.DeletionTimestamp.IsZero() {
		return false, errors.New("definition is being deleted")
	}
	if last.uid != "" && crd.UID != last.uid {
		return false, errors.New("definition was replaced")
	}
	last.uid = crd.UID
	established := false
	last.pending = "present without an Established condition"
	for _, condition := range crd.Status.Conditions {
		switch condition.Type {
		case apiextensions.Established:
			established = condition.Status == apiextensions.ConditionTrue
			last.pending = describeCondition(condition)
		case apiextensions.NamesAccepted:
			if condition.Status == apiextensions.ConditionFalse {
				return false, errors.New(describeCondition(condition))
			}
		}
	}
	return established, nil
}

func describeCondition(condition apiextensions.CustomResourceDefinitionCondition) string {
	return strings.TrimSpace(fmt.Sprintf("%s=%s %s %s", condition.Type, condition.Status, condition.Reason, condition.Message))
}
