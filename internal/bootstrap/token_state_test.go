package bootstrap

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestObserveBootstrapSecretRejectsInvalidAnnotationCombinations(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).Format(time.RFC3339)
	const attempt = "1-0123456789abcdef"

	cases := []struct {
		name   string
		mutate func(*corev1.Secret)
	}{
		{
			name: "pending without attempts",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenPendingAnnotation] = attempt
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "pending without pending-since",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenPendingAnnotation] = attempt
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
			},
		},
		{
			name: "pending not in attempts list",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenPendingAnnotation] = "2-0123456789abcdef"
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "fenced without pending-since",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
			},
		},
		{
			name: "empty with stray pending-since",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "published with attempts but missing pending-since",
			mutate: func(s *corev1.Secret) {
				s.Data["GARAGE_ADMIN_TOKEN"] = []byte("token-id.secret")
				s.Annotations[TokenIDAnnotation] = "token-id"
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
			},
		},
		{
			name: "published with stray pending-since",
			mutate: func(s *corev1.Secret) {
				s.Data["GARAGE_ADMIN_TOKEN"] = []byte("token-id.secret")
				s.Annotations[TokenIDAnnotation] = "token-id"
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "published with active pending annotation",
			mutate: func(s *corev1.Secret) {
				s.Data["GARAGE_ADMIN_TOKEN"] = []byte("token-id.secret")
				s.Annotations[TokenIDAnnotation] = "token-id"
				s.Annotations[bootstrapTokenPendingAnnotation] = attempt
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "duplicate attempts",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt + "," + attempt
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = now
			},
		},
		{
			name: "invalid pending-since timestamp",
			mutate: func(s *corev1.Secret) {
				s.Annotations[bootstrapTokenAttemptsAnnotation] = attempt
				s.Annotations[bootstrapTokenPendingSinceAnnotation] = "not-a-timestamp"
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			secret := bootstrapOwnedSecret("")
			tc.mutate(secret)
			_, err := observeBootstrapSecret(secret, "release", "operator", "GARAGE_ADMIN_TOKEN")
			if !errors.Is(err, errTokenIdentity) {
				t.Fatalf("observeBootstrapSecret() error = %v, want %v", err, errTokenIdentity)
			}
		})
	}
}

func TestIsSecretTokenNameCollisionRequiresAttemptPrefix(t *testing.T) {
	if isSecretTokenNameCollision("uid-1", "garage-controller-uid-1") {
		t.Fatal("unsuffixed legacy name matched")
	}
	if !isSecretTokenNameCollision("uid-1", "garage-controller-uid-1-1-0123456789abcdef") {
		t.Fatal("prefixed attempt name did not match")
	}
}

func TestDecideSlotReservation(t *testing.T) {
	plan, err := decideSlotReservation(bootstrapSecretState{Phase: tokenPhaseEmpty})
	if err != nil || !plan.checkCollision || plan.fencePending || plan.revokePriorOrphan || plan.nextGen != 1 {
		t.Fatalf("empty plan = %+v, err = %v", plan, err)
	}

	plan, err = decideSlotReservation(bootstrapSecretState{Phase: tokenPhasePending, MaxAttemptGen: 2})
	if err != nil || plan.checkCollision || !plan.fencePending || !plan.revokePriorOrphan || plan.maxPriorGen != 2 || plan.nextGen != 3 {
		t.Fatalf("pending plan = %+v, err = %v", plan, err)
	}

	plan, err = decideSlotReservation(bootstrapSecretState{Phase: tokenPhaseFenced, MaxAttemptGen: 2})
	if err != nil || plan.checkCollision || plan.fencePending || !plan.revokePriorOrphan || plan.maxPriorGen != 2 || plan.nextGen != 3 {
		t.Fatalf("fenced plan = %+v, err = %v", plan, err)
	}

	if _, err := decideSlotReservation(bootstrapSecretState{Phase: tokenPhasePending, MaxAttemptGen: math.MaxUint64}); !errors.Is(err, errTokenNeedsRepair) {
		t.Fatalf("overflow error = %v, want %v", err, errTokenNeedsRepair)
	}
}

func TestDecideUnresolvedAttemptsUpdate(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	unresolved := []string{"1-0000000000000001", "2-0000000000000002"}

	action, remaining := decideUnresolvedAttemptsUpdate(unresolved, nil, base, base.Add(time.Minute))
	if action != attemptsActionKeep || remaining != nil {
		t.Fatalf("keep = (%v, %v)", action, remaining)
	}

	action, remaining = decideUnresolvedAttemptsUpdate(unresolved, map[string]struct{}{"1-0000000000000001": {}}, base, base.Add(time.Minute))
	if action != attemptsActionUpdate || !slices.Equal(remaining, []string{"2-0000000000000002"}) {
		t.Fatalf("update = (%v, %v)", action, remaining)
	}

	action, remaining = decideUnresolvedAttemptsUpdate(unresolved, nil, base, base.Add(pendingTokenCleanupGracePeriod))
	if action != attemptsActionClear || remaining != nil {
		t.Fatalf("clear after grace = (%v, %v)", action, remaining)
	}
}

func TestSecretPatchBuilderPreconditions(t *testing.T) {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			ResourceVersion: "42",
			Annotations: map[string]string{
				bootstrapTokenPendingAnnotation: "1-0123456789abcdef",
			},
		},
	}
	raw, err := newSecretPatch(secret).
		testAnnotation(bootstrapTokenPendingAnnotation, "1-0123456789abcdef").
		removeAnnotation(bootstrapTokenPendingAnnotation).
		setAnnotation(TokenIDAnnotation, "id-1").
		setDataKey("KEY", []byte("val")).
		marshal()
	if err != nil {
		t.Fatal(err)
	}
	var ops []map[string]any
	if err := json.Unmarshal(raw, &ops); err != nil {
		t.Fatal(err)
	}
	if len(ops) != 5 {
		t.Fatalf("ops = %#v", ops)
	}
	if ops[0]["op"] != "test" || ops[0]["path"] != "/metadata/resourceVersion" || ops[0]["value"] != "42" {
		t.Fatalf("first op = %#v", ops[0])
	}
	if ops[4]["op"] != "add" || ops[4]["path"] != "/data" {
		t.Fatalf("data op = %#v", ops[4])
	}
}
