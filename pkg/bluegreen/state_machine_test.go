package bluegreen

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/rbgs/api/workloads/constants"
	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

func newTestStrategy() *workloadsv1alpha2.BlueGreenCoordinationStrategy {
	return &workloadsv1alpha2.BlueGreenCoordinationStrategy{
		Steps: []workloadsv1alpha2.BlueGreenStep{
			{
				NewCapacity:   intstr.FromString("10%"),
				TrafficWeight: 10,
				Pause:         &workloadsv1alpha2.BlueGreenPause{},
			},
			{
				NewCapacity:   intstr.FromString("50%"),
				TrafficWeight: 50,
				Pause: &workloadsv1alpha2.BlueGreenPause{
					Duration: &metav1.Duration{Duration: 10 * time.Minute},
				},
			},
			{
				NewCapacity:   intstr.FromString("100%"),
				TrafficWeight: 100,
			},
		},
		ScaleDownDelaySeconds: ptr.To(int32(30)),
		PromotionPolicy:       workloadsv1alpha2.ManualPromotion,
	}
}

func readyState() *RoleReadinessState {
	return &RoleReadinessState{
		NewReady:      map[string]bool{"prefill": true, "decode": true},
		OldScaledDown: map[string]bool{"prefill": true, "decode": true},
	}
}

func notReadyState() *RoleReadinessState {
	return &RoleReadinessState{
		NewReady:      map[string]bool{"prefill": false, "decode": true},
		OldScaledDown: map[string]bool{"prefill": false, "decode": false},
	}
}

func TestProcessStep_Progressing_WaitsForReady(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenProgressing,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(notReadyState(), false, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue when not ready")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenProgressing {
		t.Errorf("expected Progressing phase, got %s", status.Phase)
	}
}

func TestProcessStep_Progressing_TransitionsToScalingDown(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenProgressing,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), false, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenScalingDown {
		t.Errorf("expected ScalingDown phase, got %s", status.Phase)
	}
}

func TestProcessStep_ScalingDown_TransitionsToPaused(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenScalingDown,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenPaused {
		t.Errorf("expected Paused phase, got %s", status.Phase)
	}
	if status.PauseStartTime == nil {
		t.Error("expected PauseStartTime to be set")
	}
}

func TestProcessStep_ScalingDown_WaitsForOldGen(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenScalingDown,
	}

	notScaled := &RoleReadinessState{
		NewReady:      map[string]bool{"prefill": true, "decode": true},
		OldScaledDown: map[string]bool{"prefill": false, "decode": true},
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(notScaled, true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenScalingDown {
		t.Errorf("expected ScalingDown phase, got %s", status.Phase)
	}
}

func TestProcessStep_Paused_ManualPromotion(t *testing.T) {
	strategy := newTestStrategy()
	pauseTime := metav1.Now()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:          []string{"prefill", "decode"},
		CurrentStep:    0,
		Phase:          workloadsv1alpha2.BlueGreenPaused,
		PauseStartTime: &pauseTime,
	}

	// No promotion annotation - should stay paused
	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenPaused {
		t.Errorf("expected Paused phase, got %s", status.Phase)
	}

	// With promotion annotation to step 1
	annotations := map[string]string{
		constants.BlueGreenPromoteAnnotation: "1",
	}
	result = sc.ProcessStep(readyState(), true, time.Now(), annotations)

	if !result.Requeue {
		t.Error("expected requeue after promotion")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenProgressing {
		t.Errorf("expected Progressing phase, got %s", status.Phase)
	}
	if status.CurrentStep != 1 {
		t.Errorf("expected step 1, got %d", status.CurrentStep)
	}
}

func TestProcessStep_Paused_AutoPromotionWithDuration(t *testing.T) {
	strategy := newTestStrategy()
	pauseStart := metav1.NewTime(time.Now().Add(-11 * time.Minute))
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:          []string{"prefill", "decode"},
		CurrentStep:    1, // Step 1 has a 10-minute duration
		Phase:          workloadsv1alpha2.BlueGreenPaused,
		PauseStartTime: &pauseStart,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	// Should advance to step 2
	if status.CurrentStep != 2 {
		t.Errorf("expected step 2 after auto-promote, got %d", status.CurrentStep)
	}
	if status.Phase != workloadsv1alpha2.BlueGreenProgressing {
		t.Errorf("expected Progressing phase, got %s", status.Phase)
	}
}

func TestProcessStep_Paused_AutoPromotionNotYetElapsed(t *testing.T) {
	strategy := newTestStrategy()
	pauseStart := metav1.NewTime(time.Now().Add(-5 * time.Minute))
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:          []string{"prefill", "decode"},
		CurrentStep:    1,
		Phase:          workloadsv1alpha2.BlueGreenPaused,
		PauseStartTime: &pauseStart,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenPaused {
		t.Errorf("expected Paused phase, got %s", status.Phase)
	}
	if status.CurrentStep != 1 {
		t.Errorf("expected step 1, got %d", status.CurrentStep)
	}
	// RequeueAfter should be ~5 minutes
	if result.RequeueAfter < 4*time.Minute || result.RequeueAfter > 6*time.Minute {
		t.Errorf("expected RequeueAfter ~5min, got %v", result.RequeueAfter)
	}
}

func TestProcessStep_LastStep_NoP_Promotes(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 2, // Last step, no pause
		Phase:       workloadsv1alpha2.BlueGreenScalingDown,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenPromoting {
		t.Errorf("expected Promoting phase, got %s", status.Phase)
	}
}

func TestProcessStep_Rollback(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 1,
		Phase:       workloadsv1alpha2.BlueGreenPaused,
	}

	annotations := map[string]string{
		constants.BlueGreenRollbackAnnotation: "true",
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), annotations)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.Phase != workloadsv1alpha2.BlueGreenRollingBack {
		t.Errorf("expected RollingBack phase, got %s", status.Phase)
	}
}

func TestProcessStep_Completed(t *testing.T) {
	strategy := newTestStrategy()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:       []string{"prefill", "decode"},
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenCompleted,
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), nil)

	if !result.Done {
		t.Error("expected done for completed phase")
	}
}

func TestProcessStep_FullPromotion(t *testing.T) {
	strategy := newTestStrategy()
	pauseTime := metav1.Now()
	status := &workloadsv1alpha2.BlueGreenStatus{
		Roles:          []string{"prefill", "decode"},
		CurrentStep:    0,
		Phase:          workloadsv1alpha2.BlueGreenPaused,
		PauseStartTime: &pauseTime,
	}

	annotations := map[string]string{
		constants.BlueGreenPromoteAnnotation: "full",
	}

	sc := NewStepController(strategy, status)
	result := sc.ProcessStep(readyState(), true, time.Now(), annotations)

	if !result.Requeue {
		t.Error("expected requeue")
	}
	if status.CurrentStep != 2 {
		t.Errorf("expected step 2 (last step), got %d", status.CurrentStep)
	}
}

func TestGetPromoteTarget(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
		totalSteps int
		want       int32
	}{
		{"empty", "", 3, -1},
		{"full", "full", 3, 2},
		{"number", "1", 3, 1},
		{"invalid", "abc", 3, -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			annotations := map[string]string{}
			if tt.annotation != "" {
				annotations[constants.BlueGreenPromoteAnnotation] = tt.annotation
			}
			got := GetPromoteTarget(annotations, tt.totalSteps)
			if got != tt.want {
				t.Errorf("GetPromoteTarget() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestIsRollback(t *testing.T) {
	if IsRollback(nil) {
		t.Error("expected false for nil annotations")
	}
	if IsRollback(map[string]string{}) {
		t.Error("expected false for empty annotations")
	}
	if !IsRollback(map[string]string{constants.BlueGreenRollbackAnnotation: "true"}) {
		t.Error("expected true for rollback annotation")
	}
	if IsRollback(map[string]string{constants.BlueGreenRollbackAnnotation: "false"}) {
		t.Error("expected false for rollback=false")
	}
}

func TestRoleReadinessState(t *testing.T) {
	t.Run("AllNewReady", func(t *testing.T) {
		s := &RoleReadinessState{
			NewReady: map[string]bool{"a": true, "b": true},
		}
		if !s.AllNewReady() {
			t.Error("expected AllNewReady=true")
		}
		s.NewReady["b"] = false
		if s.AllNewReady() {
			t.Error("expected AllNewReady=false")
		}
	})

	t.Run("AllOldScaledDown", func(t *testing.T) {
		s := &RoleReadinessState{
			OldScaledDown: map[string]bool{"a": true, "b": true},
		}
		if !s.AllOldScaledDown() {
			t.Error("expected AllOldScaledDown=true")
		}
		s.OldScaledDown["a"] = false
		if s.AllOldScaledDown() {
			t.Error("expected AllOldScaledDown=false")
		}
	})

	t.Run("EmptyState", func(t *testing.T) {
		s := &RoleReadinessState{
			NewReady:      map[string]bool{},
			OldScaledDown: map[string]bool{},
		}
		if s.AllNewReady() {
			t.Error("expected AllNewReady=false for empty map")
		}
		if s.AllOldScaledDown() {
			t.Error("expected AllOldScaledDown=false for empty map")
		}
	})
}
