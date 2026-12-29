package controller

import (
	"errors"
	"fmt"
	"strings"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	layoutdomain "github.com/artisanslopware/garage-controller/internal/layout"
)

func validateGarageBucketStatus(status *v1alpha1.GarageBucketStatus) error {
	if status.BucketID != "" && status.AdoptingBucketID != "" {
		return errors.New("status cannot set both bucketID and adoptingBucketID")
	}
	if status.Provisioning != nil {
		if status.AdoptingBucketID != "" {
			return errors.New("status cannot set both provisioning and adoptingBucketID")
		}
		if status.Provisioning.ReservationAlias == "" {
			return errors.New("status.provisioning.reservationAlias must be set")
		}
		switch status.Provisioning.Phase {
		case v1alpha1.GarageBucketProvisioningPhaseReserved:
		case v1alpha1.GarageBucketProvisioningPhaseAbandoning:
			if status.BucketID == "" {
				return errors.New("status.provisioning phase abandoning requires status.bucketID")
			}
		default:
			return fmt.Errorf("status.provisioning.phase %q is invalid", status.Provisioning.Phase)
		}
	}
	if status.BucketID == "" {
		if status.OwnedLifecycle {
			return errors.New("status.ownedLifecycle cannot be true without status.bucketID")
		}
		if len(status.OwnedGlobalAliases) > 0 {
			return errors.New("status.ownedGlobalAliases cannot be set without status.bucketID")
		}
		if len(status.OwnedLocalAliases) > 0 {
			return errors.New("status.ownedLocalAliases cannot be set without status.bucketID")
		}
	}
	for _, alias := range status.OwnedGlobalAliases {
		if alias == "" {
			return errors.New("status.ownedGlobalAliases cannot contain an empty alias")
		}
		if strings.HasPrefix(alias, reservationAliasPrefix) {
			return fmt.Errorf("status.ownedGlobalAliases cannot contain reserved alias %q", alias)
		}
	}
	for _, alias := range status.OwnedLocalAliases {
		if alias.AccessKeyID == "" || alias.Alias == "" {
			return errors.New("status.ownedLocalAliases entries require both accessKeyID and alias")
		}
	}
	return nil
}

func validateGarageLayoutStatus(generation int64, status *v1alpha1.GarageLayoutStatus) error {
	return layoutdomain.ValidateStatus(generation, status)
}

func validateGarageAccessKeyStatus(status *v1alpha1.GarageAccessKeyStatus) error {
	if status.AccessKeyID != "" && status.PendingImport != nil {
		return errors.New("status cannot set both accessKeyID and pendingImport")
	}
	if status.PendingImport != nil {
		if status.PendingImport.SecretUID == "" {
			return errors.New("status.pendingImport.secretUID must be set")
		}
		if status.PendingImport.AccessKeyID == "" {
			return errors.New("status.pendingImport.accessKeyID must be set")
		}
		if !garage.IsValidSecretDigest(status.PendingImport.SecretDigest) {
			return errors.New("status.pendingImport.secretDigest must be a 64-character lowercase hex SHA-256 digest")
		}
		if status.PendingImport.ObservedAt != nil && status.PendingImport.ObservedAt.IsZero() {
			return errors.New("status.pendingImport.observedAt must not be zero when set")
		}
	}
	return nil
}

func validateGarageBucketPermissionStatus(status *v1alpha1.GarageBucketPermissionStatus) error {
	if (status.BucketID == "") != (status.AccessKeyID == "") {
		return errors.New("status.bucketID and status.accessKeyID must be set together")
	}
	if status.Owned != (v1alpha1.GarageBucketPermissions{}) && (status.BucketID == "" || status.AccessKeyID == "") {
		return errors.New("status.owned cannot be set without status.bucketID and status.accessKeyID")
	}
	return nil
}
