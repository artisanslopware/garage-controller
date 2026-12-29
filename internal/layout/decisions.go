package layout

import (
	"fmt"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
)

// IntentContext captures the resource and ownership facts needed to evaluate a pending layout intent.
type IntentContext struct {
	ResourceUID   string
	Generation    int64
	Deleting      bool
	NodeID        string
	Owned         bool
	BootstrapOnly bool
}

// IntentAction identifies the next safe transition for a pending layout intent.
type IntentAction int

const (
	// IntentConflict indicates unattributable, inconsistent, or conflicting Garage state.
	IntentConflict IntentAction = iota
	// IntentCommittedAttributable indicates Garage committed the exact dispatched apply intent.
	IntentCommittedAttributable
	// IntentCommittedUnattributable indicates Garage committed the target role without a recorded apply dispatch.
	IntentCommittedUnattributable
	// IntentVersionChanged indicates Garage advanced away from the intent base version without matching the intent.
	IntentVersionChanged
	// IntentClearObsolete indicates an obsolete intent has no remaining staging and can be cleared.
	IntentClearObsolete
	// IntentDispatchStage indicates the intent is ready to dispatch staging to Garage.
	IntentDispatchStage
	// IntentPrepareApply indicates exact staging is confirmed and ready to transition to apply.
	IntentPrepareApply
	// IntentDispatchApply indicates the intent is ready to dispatch apply to Garage.
	IntentDispatchApply
	// IntentBeginCompensation indicates obsolete attributable staging must be neutralized.
	IntentBeginCompensation
	// IntentDispatchCompensation indicates compensation staging should be dispatched using RestoreChange.
	IntentDispatchCompensation
	// IntentCompensationComplete indicates compensation finished and staging is empty.
	IntentCompensationComplete
)

// IntentDecision is the deterministic outcome of evaluating a pending layout intent.
type IntentDecision struct {
	Action        IntentAction
	Change        garage.LayoutRoleChange
	RestoreChange garage.LayoutRoleChange
	Message       string
	Obsolete      bool
}

// DecideIntent determines the next safe transition for a pending layout intent from observed Garage state.
func DecideIntent(ctx IntentContext, intent *v1alpha1.GarageLayoutPendingIntent, observed garage.ClusterLayout) IntentDecision {
	if intent == nil {
		return IntentDecision{Action: IntentConflict, Message: "Pending layout intent is missing."}
	}
	if intent.ResourceUID != ctx.ResourceUID {
		return IntentDecision{Action: IntentConflict, Message: "Pending layout intent belongs to a different GarageLayout UID."}
	}
	if ctx.BootstrapOnly {
		if intent.Writer != v1alpha1.GarageLayoutIntentWriterBootstrap || intent.BaseVersion != 0 {
			return IntentDecision{Action: IntentConflict, Message: "inconsistent bootstrap layout versions"}
		}
	} else {
		bootstrap := intent.Writer == v1alpha1.GarageLayoutIntentWriterBootstrap && intent.BaseVersion == 0
		if intent.BaseVersion < 0 || (!bootstrap && intent.Writer != v1alpha1.GarageLayoutIntentWriterController) {
			return IntentDecision{Action: IntentConflict, Message: "Pending layout intent has an invalid writer or base version."}
		}
	}
	switch intent.Action {
	case v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentActionCompensate:
	default:
		return IntentDecision{Action: IntentConflict, Message: "Pending layout intent has an unknown action."}
	}

	change, err := RoleChange(intent.Assignment)
	if err != nil {
		return IntentDecision{Action: IntentConflict, Message: err.Error()}
	}
	if intent.Generation < 0 || intent.Generation > ctx.Generation {
		return IntentDecision{Action: IntentConflict, Message: "Pending layout intent generation exceeds the resource generation."}
	}

	base := uint64(intent.BaseVersion)
	obsolete := ctx.Deleting || intent.Generation != ctx.Generation

	if observed.Version != base {
		if intent.Action == v1alpha1.GarageLayoutIntentActionCompensate && !ctx.BootstrapOnly {
			return IntentDecision{
				Action:   IntentConflict,
				Change:   change,
				Obsolete: obsolete,
				Message:  "Garage changed version while layout compensation was pending.",
			}
		}
		if observed.Version == base+1 && observed.Applied(change) {
			if isAttributableApplyCommit(intent) {
				return IntentDecision{
					Action:   IntentCommittedAttributable,
					Change:   change,
					Obsolete: obsolete,
				}
			}
			return IntentDecision{
				Action:   IntentCommittedUnattributable,
				Change:   change,
				Obsolete: obsolete,
				Message:  "Garage committed a layout version without an attributable apply dispatch; ownership was not recorded.",
			}
		}
		return IntentDecision{
			Action:   IntentVersionChanged,
			Change:   change,
			Obsolete: obsolete,
			Message:  fmt.Sprintf("Garage layout changed from version %d to %d while the assignment was pending.", base, observed.Version),
		}
	}

	if ctx.BootstrapOnly && len(observed.Roles) != 0 {
		return IntentDecision{Action: IntentConflict, Change: change, Obsolete: obsolete, Message: "garage layout changed during bootstrap"}
	}

	if intent.Action == v1alpha1.GarageLayoutIntentActionCompensate {
		if !observed.HasStaging() {
			return IntentDecision{Action: IntentCompensationComplete, Change: change, Obsolete: obsolete}
		}
		restore, err := observed.RestoreStaging(intent.BaseVersion, change)
		if err != nil {
			return IntentDecision{Action: IntentConflict, Change: change, Obsolete: obsolete, Message: err.Error()}
		}
		return IntentDecision{
			Action:        IntentDispatchCompensation,
			Change:        change,
			RestoreChange: restore,
			Obsolete:      obsolete,
		}
	}

	_, present := observed.Role(ctx.NodeID)
	if !observed.HasStaging() {
		if obsolete {
			return IntentDecision{Action: IntentClearObsolete, Change: change, Obsolete: true}
		}
		if present && !ctx.Owned {
			return IntentDecision{
				Action:  IntentConflict,
				Change:  change,
				Message: fmt.Sprintf("node %q is already assigned in Garage but is not owned by this resource", ctx.NodeID),
			}
		}
		return IntentDecision{Action: IntentDispatchStage, Change: change}
	}

	if !observed.StagedExactly(change) {
		return IntentDecision{
			Action:  IntentConflict,
			Change:  change,
			Message: "Garage contains staged layout changes different from the pending assignment.",
		}
	}
	if intent.Action == v1alpha1.GarageLayoutIntentActionStage && intent.Phase != v1alpha1.GarageLayoutIntentPhaseDispatched {
		return IntentDecision{
			Action:  IntentConflict,
			Change:  change,
			Message: "Garage contains the pending assignment before its stage dispatch was claimed.",
		}
	}
	if obsolete {
		return IntentDecision{Action: IntentBeginCompensation, Change: change, Obsolete: true}
	}
	if present && !ctx.Owned {
		return IntentDecision{
			Action:  IntentConflict,
			Change:  change,
			Message: fmt.Sprintf("node %q is already assigned in Garage but is not owned by this resource", ctx.NodeID),
		}
	}
	if intent.Action == v1alpha1.GarageLayoutIntentActionStage {
		return IntentDecision{Action: IntentPrepareApply, Change: change}
	}
	return IntentDecision{Action: IntentDispatchApply, Change: change}
}

// ApplyErrorAction classifies the post-apply re-observation outcome after a definitive apply error.
type ApplyErrorAction int

const (
	// ApplyErrorUncertain indicates the apply error outcome could not be attributed to the intent.
	ApplyErrorUncertain ApplyErrorAction = iota
	// ApplyErrorConflict indicates the intent itself is invalid or committed without apply attribution.
	ApplyErrorConflict
	// ApplyErrorFinalize indicates Garage committed the dispatched apply despite returning an error.
	ApplyErrorFinalize
	// ApplyErrorPreview indicates the exact batch remains staged and should be previewed for placement errors.
	ApplyErrorPreview
)

// ApplyErrorDecision is the deterministic outcome of re-observing Garage after a definitive apply error.
type ApplyErrorDecision struct {
	Action  ApplyErrorAction
	Change  garage.LayoutRoleChange
	Message string
}

// DecideApplyError classifies a post-apply layout observation against the pending intent.
func DecideApplyError(intent *v1alpha1.GarageLayoutPendingIntent, observed garage.ClusterLayout) ApplyErrorDecision {
	if intent == nil {
		return ApplyErrorDecision{Action: ApplyErrorConflict, Message: "Pending layout intent is missing."}
	}
	change, err := RoleChange(intent.Assignment)
	if err != nil {
		return ApplyErrorDecision{Action: ApplyErrorConflict, Message: err.Error()}
	}
	baseVersion := uint64(intent.BaseVersion)
	if observed.Version == baseVersion+1 && observed.Applied(change) {
		if isAttributableApplyCommit(intent) {
			return ApplyErrorDecision{Action: ApplyErrorFinalize, Change: change}
		}
		return ApplyErrorDecision{
			Action:  ApplyErrorConflict,
			Change:  change,
			Message: "Garage committed a layout version without an attributable apply dispatch; ownership was not recorded.",
		}
	}
	if observed.Version == baseVersion && observed.StagedExactly(change) {
		return ApplyErrorDecision{Action: ApplyErrorPreview, Change: change}
	}
	return ApplyErrorDecision{
		Action:  ApplyErrorUncertain,
		Change:  change,
		Message: "Garage apply returned an error before its result became attributable.",
	}
}

func isAttributableApplyCommit(intent *v1alpha1.GarageLayoutPendingIntent) bool {
	return intent != nil &&
		intent.Action == v1alpha1.GarageLayoutIntentActionApply &&
		intent.Phase == v1alpha1.GarageLayoutIntentPhaseDispatched
}

// PreviewAction classifies a placement preview and optional staging re-verification.
type PreviewAction int

const (
	// PreviewValid indicates Garage produced a computed candidate layout without error.
	PreviewValid PreviewAction = iota
	// PreviewNeedsReobserve indicates Garage reported a placement error and staging must be re-verified.
	PreviewNeedsReobserve
	// PreviewCompensate indicates a placement error was confirmed while exact staging remained intact.
	PreviewCompensate
	// PreviewUncertain indicates an incomplete preview or staging drift during preview verification.
	PreviewUncertain
)

// PreviewDecision is the deterministic outcome of evaluating a layout preview response.
type PreviewDecision struct {
	Action  PreviewAction
	Message string
}

// DecidePreview evaluates a placement preview, optionally verified against a re-observed ClusterLayout.
func DecidePreview(preview garage.LayoutPreview, verified *garage.ClusterLayout, baseVersion int64, change garage.LayoutRoleChange) PreviewDecision {
	if preview.Error != "" {
		if verified == nil {
			return PreviewDecision{Action: PreviewNeedsReobserve, Message: preview.Error}
		}
		if verified.Version != uint64(baseVersion) || !verified.StagedExactly(change) {
			return PreviewDecision{Action: PreviewUncertain, Message: "Garage changed while the rejected placement was being verified."}
		}
		return PreviewDecision{Action: PreviewCompensate, Message: preview.Error}
	}
	if preview.NewLayout == nil {
		return PreviewDecision{Action: PreviewUncertain, Message: "Garage returned an incomplete placement preview."}
	}
	return PreviewDecision{Action: PreviewValid}
}
