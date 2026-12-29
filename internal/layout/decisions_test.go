package layout

import (
	"reflect"
	"testing"

	"github.com/artisanslopware/garage-controller/api/v1alpha1"
	"github.com/artisanslopware/garage-controller/internal/garage"
	"k8s.io/utils/ptr"
)

func TestValidateObservation(t *testing.T) {
	t.Parallel()

	role := garage.LayoutRole{ID: testNodeID, Zone: "dc1", Tags: []string{}, Capacity: ptr.To(uint64(1024))}
	for _, tc := range []struct {
		name      string
		status    garage.ClusterStatus
		node      garage.Node
		observed  garage.ClusterLayout
		wantError bool
	}{
		{
			name:     "consistent without role",
			status:   garage.ClusterStatus{LayoutVersion: 1},
			node:     garage.Node{ID: testNodeID, IsUp: true},
			observed: garage.ClusterLayout{Version: 1},
		},
		{
			name:     "consistent with role",
			status:   garage.ClusterStatus{LayoutVersion: 1},
			node:     garage.Node{ID: testNodeID, IsUp: true, Role: &role},
			observed: garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{role}},
		},
		{
			name:      "version mismatch",
			status:    garage.ClusterStatus{LayoutVersion: 2},
			node:      garage.Node{ID: testNodeID, IsUp: true},
			observed:  garage.ClusterLayout{Version: 1},
			wantError: true,
		},
		{
			name:      "status reports role absent from layout",
			status:    garage.ClusterStatus{LayoutVersion: 1},
			node:      garage.Node{ID: testNodeID, IsUp: true, Role: &role},
			observed:  garage.ClusterLayout{Version: 1},
			wantError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateObservation(tc.status, tc.node, tc.observed)
			if (err != nil) != tc.wantError {
				t.Fatalf("ValidateObservation() error = %v, wantError = %v", err, tc.wantError)
			}
		})
	}
}

func TestDecideIntent(t *testing.T) {
	t.Parallel()

	assignment := v1alpha1.GarageLayoutAssignment{ID: testNodeID, Zone: "dc1", Tags: []string{"fast"}, Capacity: 1024}
	change, err := RoleChange(assignment)
	if err != nil {
		t.Fatal(err)
	}
	otherChange := garage.LayoutRoleChange{ID: testNodeID, Zone: "dc2", Tags: []string{}, Capacity: ptr.To(uint64(2048))}
	activeRole := garage.LayoutRole{ID: testNodeID, Zone: "dc1", Tags: []string{"fast"}, Capacity: ptr.To(uint64(1024))}
	prevRole := garage.LayoutRole{ID: testNodeID, Zone: "dc0", Tags: []string{}, Capacity: ptr.To(uint64(512))}
	prevRestore := garage.LayoutRoleChange{ID: testNodeID, Zone: "dc0", Tags: []string{}, Capacity: ptr.To(uint64(512))}

	baseCtx := IntentContext{
		ResourceUID: "uid-1",
		Generation:  2,
		NodeID:      testNodeID,
		Owned:       true,
	}

	makeIntent := func(
		writer v1alpha1.GarageLayoutIntentWriter,
		action v1alpha1.GarageLayoutIntentAction,
		phase v1alpha1.GarageLayoutIntentPhase,
		baseVersion int64,
		generation int64,
	) *v1alpha1.GarageLayoutPendingIntent {
		return &v1alpha1.GarageLayoutPendingIntent{
			Writer:      writer,
			ResourceUID: "uid-1",
			Generation:  generation,
			BaseVersion: baseVersion,
			Assignment:  assignment,
			Action:      action,
			Phase:       phase,
		}
	}

	for _, tc := range []struct {
		name        string
		ctx         IntentContext
		intent      *v1alpha1.GarageLayoutPendingIntent
		observed    garage.ClusterLayout
		wantAction  IntentAction
		wantRestore *garage.LayoutRoleChange
	}{
		{
			name:       "nil intent conflicts",
			ctx:        baseCtx,
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: IntentConflict,
		},
		{
			name: "UID mismatch conflicts",
			ctx:  baseCtx,
			intent: func() *v1alpha1.GarageLayoutPendingIntent {
				i := makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2)
				i.ResourceUID = "other-uid"
				return i
			}(),
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: IntentConflict,
		},
		{
			name:       "invalid writer for non-zero base version conflicts",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterBootstrap, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: IntentConflict,
		},
		{
			name:       "unknown action conflicts",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, "Unknown", v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: IntentConflict,
		},
		{
			name:       "committed and attributable apply finalizes",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentPhaseDispatched, 1, 2),
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{activeRole}},
			wantAction: IntentCommittedAttributable,
		},
		{
			name:       "committed without apply dispatch is unattributable",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{activeRole}},
			wantAction: IntentCommittedUnattributable,
		},
		{
			name:       "committed during stage dispatch is unattributable",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterBootstrap, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhaseDispatched, 0, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{activeRole}},
			wantAction: IntentCommittedUnattributable,
		},
		{
			name:       "version changed to unrelated role",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentVersionChanged,
		},
		{
			name:       "controller compensation version change conflicts",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionCompensate, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentConflict,
		},
		{
			name:       "bootstrap compensation version change reports version changed",
			ctx:        IntentContext{ResourceUID: "uid-1", Generation: 2, NodeID: testNodeID, BootstrapOnly: true},
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterBootstrap, v1alpha1.GarageLayoutIntentActionCompensate, v1alpha1.GarageLayoutIntentPhasePrepared, 0, 2),
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentVersionChanged,
		},
		{
			name:       "empty staging with current intent dispatches stage",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentDispatchStage,
		},
		{
			name:       "empty staging with stale generation clears obsolete intent",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 1),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentClearObsolete,
		},
		{
			name:       "empty staging while deleting clears obsolete intent",
			ctx:        IntentContext{ResourceUID: "uid-1", Generation: 2, Deleting: true, NodeID: testNodeID, Owned: true},
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: IntentClearObsolete,
		},
		{
			name:       "empty staging with unowned existing role conflicts",
			ctx:        IntentContext{ResourceUID: "uid-1", Generation: 2, NodeID: testNodeID, Owned: false},
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentConflict,
		},
		{
			name:       "foreign staging conflicts",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhaseDispatched, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{otherChange}},
			wantAction: IntentConflict,
		},
		{
			name:       "exact staging before stage dispatch claimed conflicts",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction: IntentConflict,
		},
		{
			name:       "exact dispatched staging transitions to prepare apply",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhaseDispatched, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction: IntentPrepareApply,
		},
		{
			name:       "exact staging with obsolete generation begins compensation",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhaseDispatched, 1, 1),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction: IntentBeginCompensation,
		},
		{
			name:       "exact staging with apply action dispatches apply",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionApply, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction: IntentDispatchApply,
		},
		{
			name:        "compensation with exact staging derives previous role restore",
			ctx:         baseCtx,
			intent:      makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionCompensate, v1alpha1.GarageLayoutIntentPhasePrepared, 1, 2),
			observed:    garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction:  IntentDispatchCompensation,
			wantRestore: &prevRestore,
		},
		{
			name:        "bootstrap compensation with exact staging derives removal restore",
			ctx:         IntentContext{ResourceUID: "uid-1", Generation: 2, NodeID: testNodeID, BootstrapOnly: true},
			intent:      makeIntent(v1alpha1.GarageLayoutIntentWriterBootstrap, v1alpha1.GarageLayoutIntentActionCompensate, v1alpha1.GarageLayoutIntentPhasePrepared, 0, 2),
			observed:    garage.ClusterLayout{Version: 0, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction:  IntentDispatchCompensation,
			wantRestore: ptr.To(garage.RemovalChange(testNodeID)),
		},
		{
			name:       "compensation with empty staging completes",
			ctx:        baseCtx,
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterController, v1alpha1.GarageLayoutIntentActionCompensate, v1alpha1.GarageLayoutIntentPhaseDispatched, 1, 2),
			observed:   garage.ClusterLayout{Version: 1, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentCompensationComplete,
		},
		{
			name:       "bootstrap rejects active role at version zero",
			ctx:        IntentContext{ResourceUID: "uid-1", Generation: 2, NodeID: testNodeID, BootstrapOnly: true},
			intent:     makeIntent(v1alpha1.GarageLayoutIntentWriterBootstrap, v1alpha1.GarageLayoutIntentActionStage, v1alpha1.GarageLayoutIntentPhasePrepared, 0, 2),
			observed:   garage.ClusterLayout{Version: 0, Roles: []garage.LayoutRole{prevRole}},
			wantAction: IntentConflict,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := DecideIntent(tc.ctx, tc.intent, tc.observed)
			if got.Action != tc.wantAction {
				t.Fatalf("Action = %v, want %v (message=%q)", got.Action, tc.wantAction, got.Message)
			}
			if tc.wantRestore != nil && !reflect.DeepEqual(got.RestoreChange, *tc.wantRestore) {
				t.Fatalf("RestoreChange = %#v, want %#v", got.RestoreChange, *tc.wantRestore)
			}
		})
	}
}

func TestDecideApplyError(t *testing.T) {
	t.Parallel()

	assignment := v1alpha1.GarageLayoutAssignment{ID: testNodeID, Zone: "dc1", Tags: []string{}, Capacity: 1024}
	change, err := RoleChange(assignment)
	if err != nil {
		t.Fatal(err)
	}
	activeRole := garage.LayoutRole{ID: testNodeID, Zone: "dc1", Tags: []string{}, Capacity: ptr.To(uint64(1024))}
	dispatchedApply := &v1alpha1.GarageLayoutPendingIntent{
		Writer:      v1alpha1.GarageLayoutIntentWriterController,
		ResourceUID: "uid-1",
		Generation:  1,
		BaseVersion: 1,
		Assignment:  assignment,
		Action:      v1alpha1.GarageLayoutIntentActionApply,
		Phase:       v1alpha1.GarageLayoutIntentPhaseDispatched,
	}
	preparedApply := *dispatchedApply
	preparedApply.Phase = v1alpha1.GarageLayoutIntentPhasePrepared

	for _, tc := range []struct {
		name       string
		intent     *v1alpha1.GarageLayoutPendingIntent
		observed   garage.ClusterLayout
		wantAction ApplyErrorAction
	}{
		{
			name:       "attributable commit finalizes",
			intent:     dispatchedApply,
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{activeRole}},
			wantAction: ApplyErrorFinalize,
		},
		{
			name:       "unattributable commit conflicts",
			intent:     &preparedApply,
			observed:   garage.ClusterLayout{Version: 2, Roles: []garage.LayoutRole{activeRole}},
			wantAction: ApplyErrorConflict,
		},
		{
			name:       "intact staging requests preview",
			intent:     dispatchedApply,
			observed:   garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{change}},
			wantAction: ApplyErrorPreview,
		},
		{
			name:       "changed staging or version is uncertain",
			intent:     dispatchedApply,
			observed:   garage.ClusterLayout{Version: 1},
			wantAction: ApplyErrorUncertain,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := DecideApplyError(tc.intent, tc.observed)
			if got.Action != tc.wantAction {
				t.Fatalf("Action = %v, want %v (message=%q)", got.Action, tc.wantAction, got.Message)
			}
		})
	}
}

func TestDecidePreview(t *testing.T) {
	t.Parallel()

	change := garage.LayoutRoleChange{ID: testNodeID, Zone: "dc1", Tags: []string{}, Capacity: ptr.To(uint64(1024))}
	intact := garage.ClusterLayout{Version: 1, StagedRoleChanges: []garage.LayoutRoleChange{change}}
	drifted := garage.ClusterLayout{Version: 1}

	for _, tc := range []struct {
		name       string
		preview    garage.LayoutPreview
		verified   *garage.ClusterLayout
		wantAction PreviewAction
	}{
		{
			name:       "preview error before reobserve requests verification",
			preview:    garage.LayoutPreview{Error: "not enough zones"},
			wantAction: PreviewNeedsReobserve,
		},
		{
			name:       "preview error with intact staging compensates",
			preview:    garage.LayoutPreview{Error: "not enough zones"},
			verified:   &intact,
			wantAction: PreviewCompensate,
		},
		{
			name:       "preview error with drifted staging is uncertain",
			preview:    garage.LayoutPreview{Error: "not enough zones"},
			verified:   &drifted,
			wantAction: PreviewUncertain,
		},
		{
			name:       "missing newLayout is uncertain",
			preview:    garage.LayoutPreview{},
			wantAction: PreviewUncertain,
		},
		{
			name:       "valid preview succeeds",
			preview:    garage.LayoutPreview{NewLayout: &garage.ClusterLayout{Version: 2}},
			wantAction: PreviewValid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := DecidePreview(tc.preview, tc.verified, 1, change)
			if got.Action != tc.wantAction {
				t.Fatalf("Action = %v, want %v (message=%q)", got.Action, tc.wantAction, got.Message)
			}
		})
	}
}
