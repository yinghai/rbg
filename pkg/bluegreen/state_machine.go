package bluegreen

import (
	"fmt"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/rbgs/api/workloads/constants"
	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

// StepResult is the action the controller should take after processing a step.
type StepResult struct {
	// Requeue indicates the controller should requeue after RequeueAfter.
	Requeue      bool
	RequeueAfter time.Duration
	// Done indicates the blue-green rollout is complete.
	Done bool
}

// StepController manages state machine transitions for a blue-green rollout.
type StepController struct {
	strategy *workloadsv1alpha2.BlueGreenCoordinationStrategy
	status   *workloadsv1alpha2.BlueGreenStatus
}

// NewStepController creates a new StepController.
func NewStepController(
	strategy *workloadsv1alpha2.BlueGreenCoordinationStrategy,
	status *workloadsv1alpha2.BlueGreenStatus,
) *StepController {
	return &StepController{
		strategy: strategy,
		status:   status,
	}
}

// CurrentStep returns the current BlueGreenStep spec, or nil if out of bounds.
func (sc *StepController) CurrentStep() *workloadsv1alpha2.BlueGreenStep {
	idx := int(sc.status.CurrentStep)
	if idx < 0 || idx >= len(sc.strategy.Steps) {
		return nil
	}
	return &sc.strategy.Steps[idx]
}

// IsRollback checks if a rollback has been requested via annotation.
func IsRollback(annotations map[string]string) bool {
	return annotations[constants.BlueGreenRollbackAnnotation] == "true"
}

// GetPromoteTarget returns the target step from the promote annotation, or -1 if not set.
// "full" maps to the last step index.
func GetPromoteTarget(annotations map[string]string, totalSteps int) int32 {
	val, ok := annotations[constants.BlueGreenPromoteAnnotation]
	if !ok || val == "" {
		return -1
	}
	if val == "full" {
		return int32(totalSteps - 1)
	}
	n, err := strconv.ParseInt(val, 10, 32)
	if err != nil {
		return -1
	}
	return int32(n)
}

// RoleReadinessState tracks replica readiness for all roles.
type RoleReadinessState struct {
	// NewReady maps role name to whether new-gen has desired ready replicas.
	NewReady map[string]bool
	// OldScaledDown maps role name to whether old-gen has been scaled down.
	OldScaledDown map[string]bool
}

// AllNewReady returns true if all roles' new-gen replicas are ready.
func (rs *RoleReadinessState) AllNewReady() bool {
	for _, ready := range rs.NewReady {
		if !ready {
			return false
		}
	}
	return len(rs.NewReady) > 0
}

// AllOldScaledDown returns true if all roles' old-gen have been scaled down.
func (rs *RoleReadinessState) AllOldScaledDown() bool {
	for _, scaled := range rs.OldScaledDown {
		if !scaled {
			return false
		}
	}
	return len(rs.OldScaledDown) > 0
}

// ProcessStep evaluates the current state and returns the next phase transition.
// It implements the state machine described in the design doc.
func (sc *StepController) ProcessStep(
	readiness *RoleReadinessState,
	trafficUpdated bool,
	now time.Time,
	rbgAnnotations map[string]string,
) StepResult {
	// Check for rollback at any phase
	if IsRollback(rbgAnnotations) {
		sc.status.Phase = workloadsv1alpha2.BlueGreenRollingBack
		sc.status.Message = "Rollback requested"
		return StepResult{Requeue: true}
	}

	step := sc.CurrentStep()
	if step == nil {
		sc.status.Phase = workloadsv1alpha2.BlueGreenCompleted
		sc.status.Message = "All steps completed"
		return StepResult{Done: true}
	}

	switch sc.status.Phase {
	case workloadsv1alpha2.BlueGreenProgressing:
		return sc.processProgressing(readiness)

	case workloadsv1alpha2.BlueGreenPaused:
		return sc.processPaused(step, now, rbgAnnotations)

	case workloadsv1alpha2.BlueGreenScalingDown:
		return sc.processScalingDown(readiness)

	case workloadsv1alpha2.BlueGreenRollingBack:
		return sc.processRollingBack(readiness, trafficUpdated)

	case workloadsv1alpha2.BlueGreenCompleted:
		return StepResult{Done: true}

	default:
		// Treat unknown phase as Progressing
		sc.status.Phase = workloadsv1alpha2.BlueGreenProgressing
		return StepResult{Requeue: true}
	}
}

func (sc *StepController) processProgressing(readiness *RoleReadinessState) StepResult {
	if !readiness.AllNewReady() {
		sc.status.Message = "Waiting for new-gen replicas to become ready"
		return StepResult{Requeue: true, RequeueAfter: 5 * time.Second}
	}

	// New-gen is ready, move to traffic shifting (handled externally).
	// The controller will update traffic and then transition to ScalingDown.
	sc.status.Phase = workloadsv1alpha2.BlueGreenScalingDown
	sc.status.Message = "New-gen ready, shifting traffic and scaling down old-gen"
	return StepResult{Requeue: true}
}

func (sc *StepController) processScalingDown(readiness *RoleReadinessState) StepResult {
	if !readiness.AllOldScaledDown() {
		delay := int32(30)
		if sc.strategy.ScaleDownDelaySeconds != nil {
			delay = *sc.strategy.ScaleDownDelaySeconds
		}
		sc.status.Message = fmt.Sprintf("Waiting for old-gen scale down (delay: %ds)", delay)
		return StepResult{Requeue: true, RequeueAfter: time.Duration(delay) * time.Second}
	}

	step := sc.CurrentStep()
	if step != nil && step.Pause != nil {
		sc.status.Phase = workloadsv1alpha2.BlueGreenPaused
		now := metav1.Now()
		sc.status.PauseStartTime = &now
		sc.status.Message = "Paused, waiting for promotion"
		return StepResult{Requeue: true}
	}

	// No pause, advance to next step
	return sc.advanceStep()
}

func (sc *StepController) processPaused(
	step *workloadsv1alpha2.BlueGreenStep,
	now time.Time,
	rbgAnnotations map[string]string,
) StepResult {
	// Check for manual promotion
	promoteTarget := GetPromoteTarget(rbgAnnotations, len(sc.strategy.Steps))
	if promoteTarget >= 0 && promoteTarget > sc.status.CurrentStep {
		sc.status.CurrentStep = promoteTarget
		sc.status.Phase = workloadsv1alpha2.BlueGreenProgressing
		sc.status.PauseStartTime = nil
		sc.status.Message = fmt.Sprintf("Promoted to step %d", promoteTarget)
		return StepResult{Requeue: true}
	}

	// Check auto-promotion with duration
	if step.Pause != nil && step.Pause.Duration != nil && sc.status.PauseStartTime != nil {
		elapsed := now.Sub(sc.status.PauseStartTime.Time)
		if elapsed >= step.Pause.Duration.Duration {
			return sc.advanceStep()
		}
		remaining := step.Pause.Duration.Duration - elapsed
		sc.status.Message = fmt.Sprintf("Auto-promoting in %s", remaining.Round(time.Second))
		return StepResult{Requeue: true, RequeueAfter: remaining}
	}

	// Manual promotion required, just wait
	sc.status.Message = "Paused, waiting for manual promotion"
	return StepResult{Requeue: true, RequeueAfter: 30 * time.Second}
}

func (sc *StepController) processRollingBack(readiness *RoleReadinessState, trafficUpdated bool) StepResult {
	if !trafficUpdated {
		sc.status.Message = "Rolling back: shifting traffic to old-gen"
		return StepResult{Requeue: true}
	}

	// Traffic has been shifted, now we wait for new-gen to be scaled to 0
	// and old-gen to be at full capacity. The controller handles this externally.
	sc.status.Phase = workloadsv1alpha2.BlueGreenCompleted
	sc.status.Message = "Rollback completed"
	return StepResult{Done: true}
}

func (sc *StepController) advanceStep() StepResult {
	nextStep := sc.status.CurrentStep + 1
	if int(nextStep) >= len(sc.strategy.Steps) {
		// Final step completed
		sc.status.Phase = workloadsv1alpha2.BlueGreenPromoting
		sc.status.PauseStartTime = nil
		sc.status.Message = "Final step completed, promoting preview to active"
		return StepResult{Requeue: true}
	}

	sc.status.CurrentStep = nextStep
	sc.status.Phase = workloadsv1alpha2.BlueGreenProgressing
	sc.status.PauseStartTime = nil
	sc.status.Message = fmt.Sprintf("Advanced to step %d", nextStep)
	return StepResult{Requeue: true}
}
