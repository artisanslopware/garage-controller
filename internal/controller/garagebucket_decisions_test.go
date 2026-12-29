package controller

import (
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestDecideBucketPureTransitions(t *testing.T) {
	res := bucketReservationAlias("uid-1")
	tests := []struct {
		name  string
		state bucketState
		obs   bucketObservation
		want  bucketActionKind
	}{
		{
			name:  "rejects reserved prefix globalAlias",
			state: bucketState{GlobalAlias: "gc-uid-other", ExpectedReservation: res},
			want:  bucketActionReportStatus,
		},
		{
			name:  "fresh adds finalizer before reserving",
			state: bucketState{GlobalAlias: "logs", ExpectedReservation: res},
			want:  bucketActionAddFinalizer,
		},
		{
			name:  "fresh reserves after finalizer",
			state: bucketState{GlobalAlias: "logs", ExpectedReservation: res, HasFinalizer: true},
			want:  bucketActionReserve,
		},
		{
			name:  "fresh reports existing globalAlias without creating",
			state: bucketState{GlobalAlias: "logs", ExpectedReservation: res},
			obs:   bucketObservation{ByGlobal: &garage.Bucket{ID: "ext", GlobalAliases: []string{"logs"}}},
			want:  bucketActionReportStatus,
		},
		{
			name: "reserved recovers pure reservation bucket",
			state: bucketState{
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				HasFinalizer:        true,
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs:  bucketObservation{ByReservation: &garage.Bucket{ID: "b1", GlobalAliases: []string{res}}},
			want: bucketActionBindBucket,
		},
		{
			name: "unbound deletion pins bucket ID before deleting",
			state: bucketState{
				Deleting:            true,
				HasFinalizer:        true,
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs:  bucketObservation{ByReservation: &garage.Bucket{ID: "b1", GlobalAliases: []string{res}}},
			want: bucketActionStageAbandon,
		},
		{
			name: "abandoning finishes after confirmed deletion",
			state: bucketState{
				GlobalAlias:         "BAD_NAME",
				ExpectedReservation: res,
				HasFinalizer:        true,
				BucketID:            "b1",
				InvalidGlobalAlias:  "BAD_NAME",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs:  bucketObservation{BoundAbsent: true},
			want: bucketActionFinishAbandon,
		},
		{
			name: "steady bound ignores reservation alias",
			state: bucketState{
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionFinalizeReady,
		},
		{
			name: "steady bound rename claims new alias before adding",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionClaimOwnedGlobalAlias,
		},
		{
			name: "steady bound rename reports BucketAlreadyExists on precheck conflict",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
			},
			obs: bucketObservation{
				Bound:    &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}},
				ByGlobal: &garage.Bucket{ID: "b2", GlobalAliases: []string{"archive"}},
			},
			want: bucketActionReportStatus,
		},
		{
			name: "steady bound rename refuses to adopt externally attached alias on same bucket",
			state: bucketState{
				GlobalAlias:         "external",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs", "external"}}},
			want: bucketActionReportStatus,
		},
		{
			name: "steady bound rename adds claimed alias before removing old",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive", "logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionAddGlobalAlias,
		},
		{
			name: "steady bound rename removes owned old alias once new alias is confirmed",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive", "logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs", "archive", "external"}}},
			want: bucketActionRemoveGlobalAlias,
		},
		{
			name: "steady bound rename prunes removed old alias from status",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive", "logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"archive", "external"}}},
			want: bucketActionPruneOwnedGlobalAlias,
		},
		{
			name: "steady bound leaves unowned external alias untouched once desired alias is ready",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"archive", "external"}}},
			want: bucketActionFinalizeReady,
		},
		{
			name: "steady bound prunes absent obsolete claim before reporting blocked rename",
			state: bucketState{
				GlobalAlias:         "taken",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive", "logs"},
			},
			obs: bucketObservation{
				Bound:    &garage.Bucket{ID: "b1", GlobalAliases: []string{"archive"}},
				ByGlobal: &garage.Bucket{ID: "b2", GlobalAliases: []string{"taken"}},
			},
			want: bucketActionPruneOwnedGlobalAlias,
		},
		{
			name: "steady bound does not remove obsolete globalAlias while local alias key is unresolved",
			state: bucketState{
				GlobalAlias:         "archive",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"archive", "logs"},
				LocalAliases:        []v1alpha1.GarageBucketLocalAlias{{AccessKeyRef: "missing-key", Alias: "u"}},
			},
			obs: bucketObservation{
				Bound:            &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs", "archive"}},
				UnresolvedKeyRef: "missing-key",
			},
			want: bucketActionReportStatus,
		},
		{
			name: "steady bound skips mutation for previously rejected invalid globalAlias",
			state: bucketState{
				GlobalAlias:         "BAD_NAME",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
				InvalidGlobalAlias:  "BAD_NAME",
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionReportStatus,
		},
		{
			name: "unbound recovers when invalid globalAlias is changed",
			state: bucketState{
				GlobalAlias:         "good-name",
				ExpectedReservation: res,
				InvalidGlobalAlias:  "BAD_NAME",
			},
			want: bucketActionAddFinalizer,
		},
		{
			name: "provisioning removes reservation alias when an owned alias is already attached",
			state: bucketState{
				GlobalAlias:         "second",
				ExpectedReservation: res,
				HasFinalizer:        true,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"first"},
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{res, "first"}}},
			want: bucketActionRemoveReservationAlias,
		},
		{
			name: "provisioning prunes unused alias claim on pure staging bucket before claiming new alias",
			state: bucketState{
				GlobalAlias:         "second",
				ExpectedReservation: res,
				HasFinalizer:        true,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"first"},
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{res}}},
			want: bucketActionPruneOwnedGlobalAlias,
		},
		{
			name: "provisioning claims updated globalAlias on pure staging bucket once unused claim is pruned",
			state: bucketState{
				GlobalAlias:         "second",
				ExpectedReservation: res,
				HasFinalizer:        true,
				BucketID:            "b1",
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{res}}},
			want: bucketActionClaimOwnedGlobalAlias,
		},
		{
			name: "provisioning with lifecycleRules finishes provisioning before configuring",
			state: bucketState{
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				HasFinalizer:        true,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
				LifecycleRules:      &[]v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))}}},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionFinishProvisioning,
		},
		{
			name: "steady bound with lifecycleRules claims lifecycle finalizer before updating",
			state: bucketState{
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
				LifecycleRules:      &[]v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))}}},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionAddLifecycleFinalizer,
		},
		{
			name: "steady bound refuses pre-existing external lifecycle rules without claiming finalizer",
			state: bucketState{
				GlobalAlias:         "logs",
				ExpectedReservation: res,
				BucketID:            "b1",
				OwnedGlobalAliases:  []string{"logs"},
				LifecycleRules:      &[]v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))}}},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
					}},
				},
			},
			want: bucketActionReportStatus,
		},
		{
			name: "steady bound prioritizes explicit lifecycle removal over occupied globalAlias rename",
			state: bucketState{
				GlobalAlias:           "taken",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
				LifecycleRules:        &[]v1alpha1.GarageBucketLifecycleRule{},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(7))},
					}},
				},
				ByGlobal: &garage.Bucket{ID: "b2", GlobalAliases: []string{"taken"}},
			},
			want: bucketActionUpdateBucket,
		},
		{
			name: "steady bound reconciles disabling an owned expiration rule ahead of occupied globalAlias rename",
			state: bucketState{
				GlobalAlias:           "taken",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
				LifecycleRules: &[]v1alpha1.GarageBucketLifecycleRule{{
					Enabled:    false,
					Filter:     v1alpha1.GarageBucketLifecycleFilter{MatchAll: true},
					Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))},
				}},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(7))},
					}},
				},
				ByGlobal: &garage.Bucket{ID: "b2", GlobalAliases: []string{"taken"}},
			},
			want: bucketActionUpdateBucket,
		},
		{
			name: "steady bound reconciles removing owned expiration while keeping mpu abort ahead of occupied globalAlias rename",
			state: bucketState{
				GlobalAlias:           "taken",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
				LifecycleRules: &[]v1alpha1.GarageBucketLifecycleRule{{
					Enabled:                        true,
					Filter:                         v1alpha1.GarageBucketLifecycleFilter{Prefix: ptr.To("logs/")},
					AbortIncompleteMultipartUpload: &v1alpha1.GarageBucketLifecycleAbortIncompleteMultipartUpload{DaysAfterInitiation: 7},
				}},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{
						{
							Enabled:    true,
							Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(7))},
						},
						{
							Enabled:                        true,
							Filter:                         &garage.BucketLifecycleFilter{Prefix: ptr.To("logs/")},
							AbortIncompleteMultipartUpload: &garage.BucketLifecycleAbortIncompleteMPU{DaysAfterInitiation: 7},
						},
					},
				},
				ByGlobal: &garage.Bucket{ID: "b2", GlobalAliases: []string{"taken"}},
			},
			want: bucketActionUpdateBucket,
		},
		{
			name: "steady bound claims status lifecycle ownership after adding lifecycle finalizer",
			state: bucketState{
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
				LifecycleRules:        &[]v1alpha1.GarageBucketLifecycleRule{},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionClaimLifecycleOwnership,
		},
		{
			name: "steady bound releases copied lifecycle finalizer without touching external rules when not owned",
			state: bucketState{
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
					}},
				},
			},
			want: bucketActionReleaseLifecycleFinalizer,
		},
		{
			name: "steady bound omitting lifecycleRules after managing clears active Garage rules",
			state: bucketState{
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(7))},
					}},
				},
			},
			want: bucketActionUpdateBucket,
		},
		{
			name: "steady bound omitting lifecycleRules releases status lifecycle ownership after verified empty readback",
			state: bucketState{
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionReleaseLifecycleOwnership,
		},
		{
			name: "steady bound omitting lifecycleRules releases status lifecycle ownership when bucket is confirmed absent",
			state: bucketState{
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				BucketID:              "b1",
				OwnedGlobalAliases:    []string{"logs"},
			},
			obs:  bucketObservation{BoundAbsent: true},
			want: bucketActionReleaseLifecycleOwnership,
		},
		{
			name: "deleting Retain with owned lifecycle clears active Garage rules",
			state: bucketState{
				Deleting:              true,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				BucketID:              "b1",
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(7))},
					}},
				},
			},
			want: bucketActionUpdateBucket,
		},
		{
			name: "deleting Retain with unowned copied lifecycle finalizer releases finalizer without touching Garage",
			state: bucketState{
				Deleting:              true,
				HasLifecycleFinalizer: true,
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				BucketID:              "b1",
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{
					ID:            "b1",
					GlobalAliases: []string{"logs"},
					LifecycleRules: []garage.BucketLifecycleRule{{
						Enabled:    true,
						Expiration: &garage.BucketLifecycleExpiration{Days: ptr.To(int64(30))},
					}},
				},
			},
			want: bucketActionReleaseLifecycleFinalizer,
		},
		{
			name: "deleting Retain with owned lifecycle releases status ownership once Garage rules are verified empty",
			state: bucketState{
				Deleting:              true,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				BucketID:              "b1",
			},
			obs:  bucketObservation{Bound: &garage.Bucket{ID: "b1", GlobalAliases: []string{"logs"}}},
			want: bucketActionReleaseLifecycleOwnership,
		},
		{
			name: "deleting Retain with owned lifecycle releases status ownership when bucket is absent",
			state: bucketState{
				Deleting:              true,
				HasLifecycleFinalizer: true,
				OwnedLifecycle:        true,
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				BucketID:              "b1",
			},
			obs:  bucketObservation{BoundAbsent: true},
			want: bucketActionReleaseLifecycleOwnership,
		},
		{
			name: "deleting Delete with both finalizers deletes bucket directly",
			state: bucketState{
				Deleting:              true,
				HasFinalizer:          true,
				HasLifecycleFinalizer: true,
				DeleteOnRemoval:       true,
				GlobalAlias:           "logs",
				ExpectedReservation:   res,
				BucketID:              "b1",
				LifecycleRules:        &[]v1alpha1.GarageBucketLifecycleRule{{Filter: v1alpha1.GarageBucketLifecycleFilter{MatchAll: true}, Expiration: &v1alpha1.GarageBucketLifecycleExpiration{Days: ptr.To(int32(7))}}},
			},
			want: bucketActionDeleteBucket,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := decideGarageBucket(tc.state, tc.obs)
			if got.kind != tc.want {
				t.Fatalf("decideGarageBucket() = %+v, want kind %d", got, tc.want)
			}
		})
	}
}

func TestDecideFinishAbandonPureTransitions(t *testing.T) {
	res := bucketReservationAlias("uid-1")
	tests := []struct {
		name            string
		state           bucketState
		obs             bucketObservation
		wantReason      string
		wantResume      bool
		wantMarkInvalid bool
	}{
		{
			name: "invalid alias unchanged stays rejected",
			state: bucketState{
				GlobalAlias:         "BAD_NAME",
				ExpectedReservation: res,
				BucketID:            "b1",
				InvalidGlobalAlias:  "BAD_NAME",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs:             bucketObservation{BoundAbsent: true},
			wantReason:      "InvalidGlobalAlias",
			wantMarkInvalid: true,
		},
		{
			name: "invalid alias updated during abandonment resumes creation",
			state: bucketState{
				GlobalAlias:         "good-name",
				ExpectedReservation: res,
				BucketID:            "b1",
				InvalidGlobalAlias:  "BAD_NAME",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs:        bucketObservation{BoundAbsent: true},
			wantReason: "BucketCreating",
			wantResume: true,
		},
		{
			name: "conflict cleared or alias updated during abandonment resumes creation",
			state: bucketState{
				GlobalAlias:         "available",
				ExpectedReservation: res,
				BucketID:            "b1",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs:        bucketObservation{BoundAbsent: true},
			wantReason: "BucketCreating",
			wantResume: true,
		},
		{
			name: "conflict still present reports BucketAlreadyExists for current alias",
			state: bucketState{
				GlobalAlias:         "still-taken",
				ExpectedReservation: res,
				BucketID:            "b1",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs: bucketObservation{
				BoundAbsent: true,
				ByGlobal:    &garage.Bucket{ID: "other", GlobalAliases: []string{"still-taken"}},
			},
			wantReason: "BucketAlreadyExists",
		},
		{
			name: "conflict still present with adopt enabled resumes for adoption precheck",
			state: bucketState{
				GlobalAlias:         "still-taken",
				Adopt:               true,
				ExpectedReservation: res,
				BucketID:            "b1",
				Provisioning: &v1alpha1.GarageBucketProvisioning{
					ReservationAlias: res,
					Phase:            v1alpha1.GarageBucketProvisioningPhaseAbandoning,
				},
			},
			obs: bucketObservation{
				BoundAbsent: true,
				ByGlobal:    &garage.Bucket{ID: "other", GlobalAliases: []string{"still-taken"}},
			},
			wantReason: "BucketAdopting",
			wantResume: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := decideGarageBucket(tc.state, tc.obs)
			if got.kind != bucketActionFinishAbandon || got.reason != tc.wantReason || got.resume != tc.wantResume || got.markInvalidAlias != tc.wantMarkInvalid {
				t.Fatalf("decideGarageBucket() = %+v, want reason=%q resume=%v markInvalid=%v", got, tc.wantReason, tc.wantResume, tc.wantMarkInvalid)
			}
		})
	}
}

func TestDecideBucketAdoptTransitions(t *testing.T) {
	res := bucketReservationAlias("uid-adopt")
	tests := []struct {
		name         string
		state        bucketState
		obs          bucketObservation
		wantKind     bucketActionKind
		wantBucketID string
		wantReason   string
	}{
		{
			name: "unbound adopt releases orphaned lifecycle finalizer before claiming",
			state: bucketState{
				GlobalAlias:           "media",
				Adopt:                 true,
				HasLifecycleFinalizer: true,
				ExpectedReservation:   res,
			},
			wantKind: bucketActionReleaseLifecycleFinalizer,
		},
		{
			name: "claimed adopt releases orphaned lifecycle finalizer before promoting",
			state: bucketState{
				GlobalAlias:           "media",
				Adopt:                 true,
				HasLifecycleFinalizer: true,
				AdoptingBucketID:      "b-ext",
				ExpectedReservation:   res,
			},
			wantKind: bucketActionReleaseLifecycleFinalizer,
		},
		{
			name: "unbound adopt claims existing bucket before binding",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media", "legacy"}},
			},
			wantKind:     bucketActionClaimAdoption,
			wantBucketID: "b-ext",
		},
		{
			name: "unbound adopt with Delete adds finalizer before claiming",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				DeleteOnRemoval:     true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
			},
			wantKind: bucketActionAddFinalizer,
		},
		{
			name: "unbound adopt with Delete claims after finalizer is present",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				DeleteOnRemoval:     true,
				HasFinalizer:        true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
			},
			wantKind:     bucketActionClaimAdoption,
			wantBucketID: "b-ext",
		},
		{
			name: "claimed adopt promotes to bound bucket when exclusive",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media", "legacy"}},
			},
			wantKind:     bucketActionAdoptBucket,
			wantBucketID: "b-ext",
		},
		{
			name: "claimed adopt with Delete adds finalizer before promoting",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				DeleteOnRemoval:     true,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
			},
			wantKind: bucketActionAddFinalizer,
		},
		{
			name: "claimed adopt yields when a preceding claim exists",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal:           &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
				CompetingClaimWins: true,
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
		{
			name: "claimed adopt waits when only losing claims exist",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal:              &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
				CompetingClaimPending: true,
			},
			wantKind:     bucketActionWaitAdoptionClaim,
			wantBucketID: "b-ext",
		},
		{
			name: "claimed adopt clears stale claim when alias disappears",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			wantKind: bucketActionClearAdoptionClaim,
		},
		{
			name: "claimed adopt clears stale claim when adopt is disabled",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               false,
				AdoptingBucketID:    "b-ext",
				ExpectedReservation: res,
			},
			wantKind: bucketActionClearAdoptionClaim,
		},
		{
			name: "unbound adopt rejects bucket already claimed by another resource",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal:              &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
				CompetingClaimPending: true,
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
		{
			name: "unbound adopt keeps normal creation when alias is absent",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			wantKind: bucketActionAddFinalizer,
		},
		{
			name: "unbound adopt rejects bucket still holding a reservation alias",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-prov", GlobalAliases: []string{"gc-uid-other", "media"}},
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
		{
			name: "unbound adopt releases stray finalizer before rejecting provisioning bucket",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				HasFinalizer:        true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-prov", GlobalAliases: []string{"gc-uid-other", "media"}},
			},
			wantKind: bucketActionReleaseFinalizer,
		},
		{
			name: "unbound adopt rejects bucket with competing provisioning owner",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal:              &garage.Bucket{ID: "b-prov", GlobalAliases: []string{"media"}},
				CompetingProvisioning: true,
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
		{
			name: "unbound adopt rejects bucket with competing owner",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
			},
			obs: bucketObservation{
				ByGlobal:       &garage.Bucket{ID: "b-owned", GlobalAliases: []string{"media"}},
				CompetingOwner: true,
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
		{
			name: "reserved adopt clears provisioning when existing alias appears",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				HasFinalizer:        true,
				ExpectedReservation: res,
				Provisioning:        &v1alpha1.GarageBucketProvisioning{ReservationAlias: res, Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
			obs: bucketObservation{
				ByGlobal: &garage.Bucket{ID: "b-ext", GlobalAliases: []string{"media"}},
			},
			wantKind: bucketActionFinishProvisioning,
		},
		{
			name: "bound adopt reports BucketNotFound instead of transferring to replacement",
			state: bucketState{
				GlobalAlias:         "media",
				Adopt:               true,
				ExpectedReservation: res,
				BucketID:            "b-original",
				OwnedGlobalAliases:  []string{"media"},
			},
			obs:        bucketObservation{BoundAbsent: true},
			wantKind:   bucketActionReportStatus,
			wantReason: "BucketNotFound",
		},
		{
			name: "bound adopt rename refuses external bucket holding target alias",
			state: bucketState{
				GlobalAlias:         "taken",
				Adopt:               true,
				ExpectedReservation: res,
				BucketID:            "b-original",
				OwnedGlobalAliases:  []string{"media"},
			},
			obs: bucketObservation{
				Bound:    &garage.Bucket{ID: "b-original", GlobalAliases: []string{"media"}},
				ByGlobal: &garage.Bucket{ID: "b-other", GlobalAliases: []string{"taken"}},
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "BucketAlreadyExists",
		},
		{
			name: "bound adopt rename refuses externally attached alias on same bucket",
			state: bucketState{
				GlobalAlias:         "legacy",
				Adopt:               true,
				ExpectedReservation: res,
				BucketID:            "b-original",
				OwnedGlobalAliases:  []string{"media"},
			},
			obs: bucketObservation{
				Bound: &garage.Bucket{ID: "b-original", GlobalAliases: []string{"media", "legacy"}},
			},
			wantKind:   bucketActionReportStatus,
			wantReason: "OwnershipConflict",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := decideGarageBucket(tc.state, tc.obs)
			if got.kind != tc.wantKind {
				t.Fatalf("decideGarageBucket().kind = %d, want %d (%+v)", got.kind, tc.wantKind, got)
			}
			if tc.wantBucketID != "" && got.bucketID != tc.wantBucketID {
				t.Fatalf("decideGarageBucket().bucketID = %q, want %q", got.bucketID, tc.wantBucketID)
			}
			if tc.wantReason != "" && got.reason != tc.wantReason {
				t.Fatalf("decideGarageBucket().reason = %q, want %q", got.reason, tc.wantReason)
			}
		})
	}
}

func TestClassifyCompetingBucketOwners(t *testing.T) {
	self := bucketState{Namespace: "ns-b", Name: "media", UID: "uid-b"}
	peers := []v1alpha1.GarageBucket{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-b", Name: "media", UID: "uid-b"}, Status: v1alpha1.GarageBucketStatus{BucketID: "b1"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "other", UID: "uid-a"}, Status: v1alpha1.GarageBucketStatus{BucketID: "b1"}},
		{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns-c", Name: "prov", UID: "uid-c"},
			Status: v1alpha1.GarageBucketStatus{
				BucketID:     "b2",
				Provisioning: &v1alpha1.GarageBucketProvisioning{ReservationAlias: "gc-uid-c", Phase: v1alpha1.GarageBucketProvisioningPhaseReserved},
			},
		},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "earlier-claim", UID: "uid-a"}, Status: v1alpha1.GarageBucketStatus{AdoptingBucketID: "b3"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-c", Name: "later-claim", UID: "uid-c"}, Status: v1alpha1.GarageBucketStatus{AdoptingBucketID: "b4"}},
	}

	got := classifyCompetingBucketOwners(self, "b1", peers)
	if !got.Owner || got.Provisioning || got.ClaimWins || got.ClaimPending {
		t.Fatalf("classifyCompetingBucketOwners(b1) = %+v", got)
	}
	got = classifyCompetingBucketOwners(self, "b2", peers)
	if got.Owner || !got.Provisioning || got.ClaimWins || got.ClaimPending {
		t.Fatalf("classifyCompetingBucketOwners(b2) = %+v", got)
	}
	got = classifyCompetingBucketOwners(self, "b3", peers)
	if got.Owner || got.Provisioning || !got.ClaimWins || got.ClaimPending {
		t.Fatalf("classifyCompetingBucketOwners(b3) = %+v", got)
	}
	got = classifyCompetingBucketOwners(self, "b4", peers)
	if got.Owner || got.Provisioning || got.ClaimWins || !got.ClaimPending {
		t.Fatalf("classifyCompetingBucketOwners(b4) = %+v", got)
	}
	got = classifyCompetingBucketOwners(self, "b5", peers)
	if got != (competingBucketClaims{}) {
		t.Fatalf("classifyCompetingBucketOwners(b5) = %+v", got)
	}
}
