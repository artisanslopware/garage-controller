package bootstrap

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/artisanslopware/garage-controller/internal/garage"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
)

type tokenPhase int

const (
	tokenPhaseEmpty tokenPhase = iota
	tokenPhasePending
	tokenPhaseFenced
	tokenPhasePublished
)

type bootstrapSecretState struct {
	Name            string
	UID             types.UID
	ResourceVersion string
	Deleting        bool
	Immutable       bool
	Owned           bool
	Phase           tokenPhase
	Token           string
	TokenID         string
	PendingAttempt  string
	Attempts        []string
	MaxAttemptGen   uint64
	PendingSince    time.Time
}

var (
	errTokenNeedsRepair   = errors.New("bootstrap token needs repair")
	errTokenMissingScopes = errors.New("bootstrap token missing required scopes")
)

func observeBootstrapSecret(secret *corev1.Secret, releaseName, releaseNamespace, secretKey string) (bootstrapSecretState, error) {
	state := bootstrapSecretState{
		Name:            secret.Name,
		UID:             secret.UID,
		ResourceVersion: secret.ResourceVersion,
		Deleting:        !secret.DeletionTimestamp.IsZero(),
		Immutable:       secret.Immutable != nil && *secret.Immutable,
		Owned: secret.Annotations[ReleaseNameAnnotation] == releaseName &&
			secret.Annotations[ReleaseNamespaceAnnotation] == releaseNamespace,
	}
	if !state.Owned {
		return state, nil
	}
	if state.UID == "" {
		return state, errTokenIdentity
	}

	token := string(secret.Data[secretKey])
	tokenID := secret.Annotations[TokenIDAnnotation]
	pending := secret.Annotations[bootstrapTokenPendingAnnotation]
	attempts, maxGen, validAttempts := parseBootstrapAttempts(secret.Annotations[bootstrapTokenAttemptsAnnotation])
	pendingSince, validSince := parsePendingSince(secret.Annotations[bootstrapTokenPendingSinceAnnotation])
	if !validAttempts || !validSince {
		return state, errTokenIdentity
	}

	switch {
	case token != "" || tokenID != "":
		actualID, ok := adminTokenID(token)
		if !ok || actualID != tokenID || pending != "" {
			return state, errTokenIdentity
		}
		if (len(attempts) > 0) != !pendingSince.IsZero() {
			return state, errTokenIdentity
		}
		state.Phase = tokenPhasePublished
		state.Token = token
		state.TokenID = tokenID
		state.Attempts = attempts
		state.MaxAttemptGen = maxGen
		state.PendingSince = pendingSince
		return state, nil

	case pending != "":
		if !isValidBootstrapAttemptID(pending) || !slices.Contains(attempts, pending) || pendingSince.IsZero() {
			return state, errTokenIdentity
		}
		state.Phase = tokenPhasePending
		state.PendingAttempt = pending
		state.Attempts = attempts
		state.MaxAttemptGen = maxGen
		state.PendingSince = pendingSince
		return state, nil

	case len(attempts) > 0:
		if pendingSince.IsZero() {
			return state, errTokenIdentity
		}
		state.Phase = tokenPhaseFenced
		state.Attempts = attempts
		state.MaxAttemptGen = maxGen
		state.PendingSince = pendingSince
		return state, nil

	default:
		if !pendingSince.IsZero() {
			return state, errTokenIdentity
		}
		state.Phase = tokenPhaseEmpty
		return state, nil
	}
}

func bootstrapTokenPrefix(uid types.UID) string {
	return "garage-controller-" + string(uid) + "-"
}

func bootstrapAttemptTokenName(uid types.UID, attemptID string) string {
	return bootstrapTokenPrefix(uid) + attemptID
}

func isSecretTokenNameCollision(uid types.UID, tokenName string) bool {
	return strings.HasPrefix(tokenName, bootstrapTokenPrefix(uid))
}

func parseBootstrapTokenAttempt(uid types.UID, tokenName string) (uint64, string, bool) {
	suffix, ok := strings.CutPrefix(tokenName, bootstrapTokenPrefix(uid))
	if !ok {
		return 0, "", false
	}
	gen, ok := parseBootstrapAttemptID(suffix)
	if !ok {
		return 0, "", false
	}
	return gen, suffix, true
}

func newBootstrapAttemptID(gen uint64) (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate bootstrap attempt ID: %w", err)
	}
	return strconv.FormatUint(gen, 10) + "-" + hex.EncodeToString(raw[:]), nil
}

func parseBootstrapAttemptID(value string) (uint64, bool) {
	genStr, nonce, ok := strings.Cut(value, "-")
	if !ok || len(nonce) != 16 || len(genStr) == 0 || genStr[0] == '0' {
		return 0, false
	}
	for i := range len(nonce) {
		ch := nonce[i]
		isHex := (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')
		if !isHex {
			return 0, false
		}
	}
	gen, err := strconv.ParseUint(genStr, 10, 64)
	if err != nil || gen == 0 {
		return 0, false
	}
	return gen, true
}

func isValidBootstrapAttemptID(value string) bool {
	_, ok := parseBootstrapAttemptID(value)
	return ok
}

func parseBootstrapAttempts(raw string) ([]string, uint64, bool) {
	if raw == "" {
		return nil, 0, true
	}
	var attempts []string
	var maxGen uint64
	for part := range strings.SplitSeq(raw, ",") {
		gen, ok := parseBootstrapAttemptID(part)
		if !ok || slices.Contains(attempts, part) {
			return nil, 0, false
		}
		attempts = append(attempts, part)
		if gen > maxGen {
			maxGen = gen
		}
	}
	return attempts, maxGen, true
}

func parsePendingSince(raw string) (time.Time, bool) {
	if raw == "" {
		return time.Time{}, true
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

func remainingAttempts(attempts []string, revoked map[string]struct{}) []string {
	var remaining []string
	for _, attempt := range attempts {
		if _, ok := revoked[attempt]; !ok {
			remaining = append(remaining, attempt)
		}
	}
	return remaining
}

func allAttemptsRevoked(attempts []string, revoked map[string]struct{}) bool {
	return len(remainingAttempts(attempts, revoked)) == 0
}

func adminTokenID(token string) (string, bool) {
	if strings.IndexFunc(token, unicode.IsSpace) >= 0 {
		return "", false
	}
	id, secret, ok := strings.Cut(token, ".")
	if !ok || id == "" || secret == "" || strings.Contains(secret, ".") {
		return "", false
	}
	return id, true
}

func verifyPublishedTokenMetadata(uid types.UID, tokenID string, info garage.AdminTokenInfo) (uint64, error) {
	publishedGen, _, validName := parseBootstrapTokenAttempt(uid, info.Name)
	if info.Expired || info.ID == nil || *info.ID != tokenID || !validName {
		return 0, errTokenNeedsRepair
	}
	if !hasAllAdminTokenScopes(info.Scope, requiredAdminTokenScopes) {
		return 0, errTokenMissingScopes
	}
	return publishedGen, nil
}

func verifyPublishedTokenBearer(tokenID, expectedName string, verified garage.AdminTokenInfo) error {
	if verified.Expired || verified.ID == nil || *verified.ID != tokenID || verified.Name != expectedName {
		return errTokenNeedsRepair
	}
	if !hasAllAdminTokenScopes(verified.Scope, requiredAdminTokenScopes) {
		return errTokenMissingScopes
	}
	return nil
}

type attemptsAction int

const (
	attemptsActionKeep attemptsAction = iota
	attemptsActionClear
	attemptsActionUpdate
)

func decideUnresolvedAttemptsUpdate(unresolved []string, revoked map[string]struct{}, pendingSince, now time.Time) (attemptsAction, []string) {
	if len(unresolved) == 0 {
		return attemptsActionKeep, nil
	}
	remaining := remainingAttempts(unresolved, revoked)
	if len(remaining) == 0 || (!pendingSince.IsZero() && !now.Before(pendingSince.Add(pendingTokenCleanupGracePeriod))) {
		return attemptsActionClear, nil
	}
	if len(remaining) < len(unresolved) {
		return attemptsActionUpdate, remaining
	}
	return attemptsActionKeep, nil
}

type reservationPlan struct {
	checkCollision    bool
	fencePending      bool
	revokePriorOrphan bool
	maxPriorGen       uint64
	nextGen           uint64
}

func decideSlotReservation(state bootstrapSecretState) (reservationPlan, error) {
	switch state.Phase {
	case tokenPhaseEmpty:
		return reservationPlan{
			checkCollision: true,
			nextGen:        1,
		}, nil
	case tokenPhasePending:
		if state.MaxAttemptGen == 0 || state.MaxAttemptGen == math.MaxUint64 {
			return reservationPlan{}, errTokenNeedsRepair
		}
		return reservationPlan{
			fencePending:      true,
			revokePriorOrphan: true,
			maxPriorGen:       state.MaxAttemptGen,
			nextGen:           state.MaxAttemptGen + 1,
		}, nil
	case tokenPhaseFenced:
		if state.MaxAttemptGen == 0 || state.MaxAttemptGen == math.MaxUint64 {
			return reservationPlan{}, errTokenNeedsRepair
		}
		return reservationPlan{
			revokePriorOrphan: true,
			maxPriorGen:       state.MaxAttemptGen,
			nextGen:           state.MaxAttemptGen + 1,
		}, nil
	default:
		return reservationPlan{}, errTokenNeedsRepair
	}
}

type publishCheckResult int

const (
	publishDestinationChanged publishCheckResult = iota
	publishAlreadyCommitted
	publishCorruptedCommitted
	publishReady
)

func decidePublishCheck(current *corev1.Secret, expectedUID types.UID, options bootstrapOptions, attemptID, tokenID, secretToken string) publishCheckResult {
	state, err := observeBootstrapSecret(current, options.ReleaseName, options.ReleaseNamespace, options.SecretKey)
	if !state.Owned || state.UID != expectedUID || state.Deleting {
		return publishDestinationChanged
	}
	if err != nil {
		// Preserve an already-published credential when only its coordination metadata was corrupted concurrently.
		if string(current.Data[options.SecretKey]) == secretToken &&
			current.Annotations[TokenIDAnnotation] == tokenID &&
			current.Annotations[bootstrapTokenPendingAnnotation] == "" {
			return publishCorruptedCommitted
		}
		return publishDestinationChanged
	}
	switch state.Phase {
	case tokenPhasePublished:
		if state.Token == secretToken && state.TokenID == tokenID {
			return publishAlreadyCommitted
		}
		return publishDestinationChanged
	case tokenPhasePending:
		if state.PendingAttempt == attemptID {
			return publishReady
		}
		return publishDestinationChanged
	default:
		return publishDestinationChanged
	}
}

func decideCleanupSettle(attempts []string, revoked map[string]struct{}, pendingSince, now time.Time) error {
	if allAttemptsRevoked(attempts, revoked) {
		return nil
	}
	// Keep Secret ownership identity intact until unresolved attempts can no longer commit a late token in Garage.
	if pendingSince.IsZero() || now.Before(pendingSince.Add(pendingTokenCleanupGracePeriod)) {
		return errPendingTokenUnconfirmed
	}
	return nil
}

type secretPatchBuilder struct {
	secret *corev1.Secret
	ops    []map[string]any
}

func newSecretPatch(secret *corev1.Secret) *secretPatchBuilder {
	b := &secretPatchBuilder{secret: secret}
	if secret.ResourceVersion != "" {
		b.ops = append(b.ops, map[string]any{
			"op":    "test",
			"path":  "/metadata/resourceVersion",
			"value": secret.ResourceVersion,
		})
	}
	return b
}

func annotationPatchPath(key string) string {
	return "/metadata/annotations/" + jsonPatchEscape(key)
}

func jsonPatchEscape(segment string) string {
	return strings.NewReplacer("~", "~0", "/", "~1").Replace(segment)
}

func (b *secretPatchBuilder) testAnnotationsMap() *secretPatchBuilder {
	b.ops = append(b.ops, map[string]any{
		"op":    "test",
		"path":  "/metadata/annotations",
		"value": b.secret.Annotations,
	})
	return b
}

func (b *secretPatchBuilder) testAnnotation(key, value string) *secretPatchBuilder {
	b.ops = append(b.ops, map[string]any{
		"op":    "test",
		"path":  annotationPatchPath(key),
		"value": value,
	})
	return b
}

func (b *secretPatchBuilder) setAnnotation(key, value string) *secretPatchBuilder {
	op := "add"
	if _, exists := b.secret.Annotations[key]; exists {
		op = "replace"
	}
	b.ops = append(b.ops, map[string]any{
		"op":    op,
		"path":  annotationPatchPath(key),
		"value": value,
	})
	return b
}

func (b *secretPatchBuilder) removeAnnotation(key string) *secretPatchBuilder {
	if _, exists := b.secret.Annotations[key]; exists {
		b.ops = append(b.ops, map[string]any{
			"op":   "remove",
			"path": annotationPatchPath(key),
		})
	}
	return b
}

func (b *secretPatchBuilder) setDataKey(key string, value []byte) *secretPatchBuilder {
	if len(b.secret.Data) == 0 {
		b.ops = append(b.ops, map[string]any{
			"op":    "add",
			"path":  "/data",
			"value": map[string][]byte{key: value},
		})
	} else {
		b.ops = append(b.ops, map[string]any{
			"op":    "add",
			"path":  "/data/" + jsonPatchEscape(key),
			"value": value,
		})
	}
	return b
}

func (b *secretPatchBuilder) addFinalizer(name string) *secretPatchBuilder {
	if slices.Contains(b.secret.Finalizers, name) {
		return b
	}
	if len(b.secret.Finalizers) == 0 {
		b.ops = append(b.ops, map[string]any{
			"op":    "add",
			"path":  "/metadata/finalizers",
			"value": []string{name},
		})
		return b
	}
	b.ops = append(b.ops,
		map[string]any{
			"op":    "test",
			"path":  "/metadata/finalizers",
			"value": b.secret.Finalizers,
		},
		map[string]any{
			"op":    "add",
			"path":  "/metadata/finalizers/-",
			"value": name,
		},
	)
	return b
}

func (b *secretPatchBuilder) removeFinalizer(name string) *secretPatchBuilder {
	idx := slices.Index(b.secret.Finalizers, name)
	if idx < 0 {
		return b
	}
	b.ops = append(b.ops,
		map[string]any{
			"op":    "test",
			"path":  "/metadata/finalizers",
			"value": b.secret.Finalizers,
		},
		map[string]any{
			"op":   "remove",
			"path": fmt.Sprintf("/metadata/finalizers/%d", idx),
		},
	)
	return b
}

func (b *secretPatchBuilder) marshal() ([]byte, error) {
	return json.Marshal(b.ops)
}

func isJSONPatchTestFailure(err error) bool {
	if err == nil {
		return false
	}
	if apierrors.IsInvalid(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "test operation failed") ||
		strings.Contains(msg, "missing path") ||
		strings.Contains(msg, "does not exist")
}
