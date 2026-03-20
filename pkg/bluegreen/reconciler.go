package bluegreen

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/rbgs/api/workloads/constants"
	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

// PreviewSuffix is appended to workload names for the preview generation.
const PreviewSuffix = "-preview"

// ReconcileResult is returned by the blue-green reconciler to communicate
// results back to the RBG controller.
type ReconcileResult struct {
	// BlueGreenRoles is the set of role names handled by blue-green, which
	// should skip the rolling update path.
	BlueGreenRoles map[string]bool
	// Requeue indicates the controller should requeue.
	Requeue      bool
	RequeueAfter time.Duration
}

// Reconciler handles blue-green deployment coordination for a set of roles.
type Reconciler struct {
	client  client.Client
	traffic *TrafficReconciler
}

// NewReconciler creates a new blue-green Reconciler.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{
		client:  c,
		traffic: NewTrafficReconciler(c),
	}
}

// ReconcileBlueGreen processes all blue-green policy rules in the CoordinatedPolicy.
// It returns the set of roles handled by blue-green (which should skip rolling update)
// and whether a requeue is needed.
func (r *Reconciler) ReconcileBlueGreen(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	policy *workloadsv1alpha2.CoordinatedPolicy,
) (*ReconcileResult, error) {
	logger := log.FromContext(ctx)
	result := &ReconcileResult{
		BlueGreenRoles: make(map[string]bool),
	}

	for i := range policy.Spec.Policies {
		rule := &policy.Spec.Policies[i]
		if rule.Strategy.BlueGreen == nil {
			continue
		}

		// Mark all roles in this rule as blue-green managed
		for _, roleName := range rule.Roles {
			result.BlueGreenRoles[roleName] = true
		}

		// Find or initialize blue-green status for this rule
		bgStatus := findOrInitBlueGreenStatus(policy, rule)

		// Detect spec change: check if revision changed for any role
		revisionChanged := r.detectRevisionChange(ctx, rbg, rule.Roles, bgStatus)

		// If no active rollout and no revision change, skip
		if bgStatus.Phase == workloadsv1alpha2.BlueGreenCompleted && !revisionChanged {
			continue
		}

		// If revision changed and not currently rolling out, start new rollout
		if revisionChanged && (bgStatus.Phase == workloadsv1alpha2.BlueGreenCompleted || bgStatus.Phase == "") {
			logger.Info("Detected revision change, starting blue-green rollout", "roles", rule.Roles)
			bgStatus.Phase = workloadsv1alpha2.BlueGreenProgressing
			bgStatus.CurrentStep = 0
			bgStatus.PauseStartTime = nil
			bgStatus.Message = "Starting blue-green rollout"
		}

		// Process the current step
		ruleResult, err := r.processRule(ctx, rbg, rule, bgStatus)
		if err != nil {
			return nil, fmt.Errorf("processing blue-green rule for roles %v: %w", rule.Roles, err)
		}

		if ruleResult.Requeue {
			result.Requeue = true
			if ruleResult.RequeueAfter > 0 && (result.RequeueAfter == 0 || ruleResult.RequeueAfter < result.RequeueAfter) {
				result.RequeueAfter = ruleResult.RequeueAfter
			}
		}
	}

	// Update the CoordinatedPolicy status
	if len(result.BlueGreenRoles) > 0 {
		if err := r.client.Status().Update(ctx, policy); err != nil {
			return nil, fmt.Errorf("updating CoordinatedPolicy status: %w", err)
		}
	}

	return result, nil
}

func (r *Reconciler) processRule(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	rule *workloadsv1alpha2.CoordinatedPolicyRule,
	bgStatus *workloadsv1alpha2.BlueGreenStatus,
) (StepResult, error) {
	logger := log.FromContext(ctx)
	strategy := rule.Strategy.BlueGreen

	// Build desired replicas map
	desiredReplicas := make(map[string]int32, len(rule.Roles))
	for _, roleName := range rule.Roles {
		for i := range rbg.Spec.Roles {
			if rbg.Spec.Roles[i].Name == roleName {
				if rbg.Spec.Roles[i].Replicas != nil {
					desiredReplicas[roleName] = *rbg.Spec.Roles[i].Replicas
				}
				break
			}
		}
	}

	sc := NewStepController(strategy, bgStatus)
	step := sc.CurrentStep()

	// Handle rollback phase
	if bgStatus.Phase == workloadsv1alpha2.BlueGreenRollingBack {
		return r.handleRollback(ctx, rbg, rule, bgStatus, desiredReplicas)
	}

	// Handle promoting phase (final step completed, cleanup)
	if bgStatus.Phase == workloadsv1alpha2.BlueGreenPromoting {
		return r.handlePromotion(ctx, rbg, rule, bgStatus)
	}

	if step == nil {
		return StepResult{Done: true}, nil
	}

	// Calculate target replicas for current step
	newReplicas, oldReplicas, err := CalculateAllRoleReplicas(rule.Roles, desiredReplicas, *step)
	if err != nil {
		return StepResult{}, fmt.Errorf("calculating replicas: %w", err)
	}

	// Ensure preview RoleInstanceSets exist with correct replica count
	if err := r.reconcilePreviewRoleInstanceSets(ctx, rbg, rule.Roles, newReplicas); err != nil {
		return StepResult{}, fmt.Errorf("reconciling preview RIS: %w", err)
	}

	// Ensure active RoleInstanceSets have correct (possibly reduced) replica count
	if err := r.reconcileActiveRoleInstanceSets(ctx, rbg, rule.Roles, oldReplicas); err != nil {
		return StepResult{}, fmt.Errorf("reconciling active RIS: %w", err)
	}

	// Collect readiness state
	readiness, err := r.collectReadiness(ctx, rbg, rule.Roles, newReplicas, oldReplicas)
	if err != nil {
		return StepResult{}, fmt.Errorf("collecting readiness: %w", err)
	}

	// Update traffic if needed (during Progressing->ScalingDown transition or ScalingDown)
	trafficUpdated := true
	if bgStatus.Phase == workloadsv1alpha2.BlueGreenScalingDown || readiness.AllNewReady() {
		if strategy.TrafficRouting != nil {
			if err := r.traffic.UpdateTrafficWeight(ctx, rbg.Namespace, strategy.TrafficRouting, step.TrafficWeight); err != nil {
				logger.Error(err, "Failed to update traffic weight")
				trafficUpdated = false
			}
		}
	}

	// Update per-role statuses
	r.updateRoleStatuses(ctx, rbg, rule.Roles, bgStatus)

	// Run state machine
	stepResult := sc.ProcessStep(readiness, trafficUpdated, time.Now(), rbg.Annotations)
	return stepResult, nil
}

func (r *Reconciler) handleRollback(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	rule *workloadsv1alpha2.CoordinatedPolicyRule,
	bgStatus *workloadsv1alpha2.BlueGreenStatus,
	desiredReplicas map[string]int32,
) (StepResult, error) {
	logger := log.FromContext(ctx)
	strategy := rule.Strategy.BlueGreen

	// Shift traffic to 0 for new-gen
	if strategy.TrafficRouting != nil {
		if err := r.traffic.UpdateTrafficWeight(ctx, rbg.Namespace, strategy.TrafficRouting, 0); err != nil {
			logger.Error(err, "Failed to shift traffic during rollback")
			return StepResult{Requeue: true, RequeueAfter: 5 * time.Second}, nil
		}
	}

	// Scale new-gen to 0
	zeroReplicas := make(map[string]int32, len(rule.Roles))
	for _, roleName := range rule.Roles {
		zeroReplicas[roleName] = 0
	}
	if err := r.reconcilePreviewRoleInstanceSets(ctx, rbg, rule.Roles, zeroReplicas); err != nil {
		return StepResult{}, fmt.Errorf("scaling down preview during rollback: %w", err)
	}

	// Scale old-gen back to full desired replicas
	if err := r.reconcileActiveRoleInstanceSets(ctx, rbg, rule.Roles, desiredReplicas); err != nil {
		return StepResult{}, fmt.Errorf("restoring active during rollback: %w", err)
	}

	// Delete preview RoleInstanceSets
	if err := r.deletePreviewRoleInstanceSets(ctx, rbg, rule.Roles); err != nil {
		return StepResult{}, fmt.Errorf("deleting preview RIS during rollback: %w", err)
	}

	// Remove rollback annotation
	if err := r.removeAnnotation(ctx, rbg, constants.BlueGreenRollbackAnnotation); err != nil {
		logger.Error(err, "Failed to remove rollback annotation")
	}

	bgStatus.Phase = workloadsv1alpha2.BlueGreenCompleted
	bgStatus.Message = "Rollback completed"
	return StepResult{Done: true}, nil
}

func (r *Reconciler) handlePromotion(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	rule *workloadsv1alpha2.CoordinatedPolicyRule,
	bgStatus *workloadsv1alpha2.BlueGreenStatus,
) (StepResult, error) {
	logger := log.FromContext(ctx)

	// Delete old-gen (active) RoleInstanceSets
	for _, roleName := range rule.Roles {
		activeRIS := &workloadsv1alpha2.RoleInstanceSet{}
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		activeName := rbg.GetWorkloadName(role)
		err := r.client.Get(ctx, types.NamespacedName{Name: activeName, Namespace: rbg.Namespace}, activeRIS)
		if err != nil {
			if client.IgnoreNotFound(err) != nil {
				return StepResult{}, err
			}
			continue
		}

		// Delete the active RIS
		if err := r.client.Delete(ctx, activeRIS); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return StepResult{}, fmt.Errorf("deleting active RIS %s: %w", activeName, err)
			}
		}
		logger.Info("Deleted old-gen RoleInstanceSet", "name", activeName)
	}

	// Rename preview to active by removing blue-green labels
	for _, roleName := range rule.Roles {
		previewRIS := &workloadsv1alpha2.RoleInstanceSet{}
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		previewName := rbg.GetWorkloadName(role) + PreviewSuffix
		err := r.client.Get(ctx, types.NamespacedName{Name: previewName, Namespace: rbg.Namespace}, previewRIS)
		if err != nil {
			if client.IgnoreNotFound(err) != nil {
				return StepResult{}, err
			}
			continue
		}

		// Remove blue-green labels
		labels := previewRIS.Labels
		delete(labels, constants.BlueGreenGenerationLabelKey)
		delete(labels, constants.BlueGreenRevisionLabelKey)
		previewRIS.Labels = labels

		if err := r.client.Update(ctx, previewRIS); err != nil {
			return StepResult{}, fmt.Errorf("updating preview RIS labels %s: %w", previewName, err)
		}
		logger.Info("Promoted preview RoleInstanceSet", "name", previewName)
	}

	// Remove promote annotation if set
	if err := r.removeAnnotation(ctx, rbg, constants.BlueGreenPromoteAnnotation); err != nil {
		logger.Error(err, "Failed to remove promote annotation")
	}

	bgStatus.Phase = workloadsv1alpha2.BlueGreenCompleted
	bgStatus.Message = "Blue-green rollout completed, preview promoted to active"
	return StepResult{Done: true}, nil
}

func (r *Reconciler) detectRevisionChange(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
	bgStatus *workloadsv1alpha2.BlueGreenStatus,
) bool {
	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		activeRIS := &workloadsv1alpha2.RoleInstanceSet{}
		activeName := rbg.GetWorkloadName(role)
		if err := r.client.Get(ctx, types.NamespacedName{Name: activeName, Namespace: rbg.Namespace}, activeRIS); err != nil {
			continue
		}

		roleHashKey := fmt.Sprintf(constants.RoleRevisionLabelKeyFmt, roleName)
		currentRevision := activeRIS.Labels[roleHashKey]

		// Compare with what the RBG controller would set
		// If the RIS has been created, check if the spec would produce a different revision
		if currentRevision != "" && bgStatus.OldRevision != "" && currentRevision != bgStatus.OldRevision {
			return true
		}

		// For initial detection: check if the RIS's current revision differs from its update revision
		if activeRIS.Status.CurrentRevision != "" && activeRIS.Status.UpdateRevision != "" &&
			activeRIS.Status.CurrentRevision != activeRIS.Status.UpdateRevision {
			return true
		}
	}
	return false
}

func (r *Reconciler) reconcilePreviewRoleInstanceSets(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
	replicas map[string]int32,
) error {
	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		previewName := rbg.GetWorkloadName(role) + PreviewSuffix
		previewRIS := &workloadsv1alpha2.RoleInstanceSet{}
		err := r.client.Get(ctx, types.NamespacedName{Name: previewName, Namespace: rbg.Namespace}, previewRIS)
		if err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
			// Preview doesn't exist yet, it will be created by the RIS reconciler extension
			continue
		}

		// Update replica count
		desired := replicas[roleName]
		if previewRIS.Spec.Replicas != nil && *previewRIS.Spec.Replicas != desired {
			previewRIS.Spec.Replicas = &desired
			if err := r.client.Update(ctx, previewRIS); err != nil {
				return fmt.Errorf("updating preview RIS %s replicas: %w", previewName, err)
			}
		}
	}
	return nil
}

func (r *Reconciler) reconcileActiveRoleInstanceSets(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
	replicas map[string]int32,
) error {
	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		activeName := rbg.GetWorkloadName(role)
		activeRIS := &workloadsv1alpha2.RoleInstanceSet{}
		err := r.client.Get(ctx, types.NamespacedName{Name: activeName, Namespace: rbg.Namespace}, activeRIS)
		if err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
			continue
		}

		// Update replica count
		desired := replicas[roleName]
		if activeRIS.Spec.Replicas != nil && *activeRIS.Spec.Replicas != desired {
			activeRIS.Spec.Replicas = &desired
			if err := r.client.Update(ctx, activeRIS); err != nil {
				return fmt.Errorf("updating active RIS %s replicas: %w", activeName, err)
			}
		}
	}
	return nil
}

func (r *Reconciler) deletePreviewRoleInstanceSets(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
) error {
	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}
		previewRIS := &workloadsv1alpha2.RoleInstanceSet{}
		previewName := rbg.GetWorkloadName(role) + PreviewSuffix
		err := r.client.Get(ctx, types.NamespacedName{Name: previewName, Namespace: rbg.Namespace}, previewRIS)
		if err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
			continue
		}
		if err := r.client.Delete(ctx, previewRIS); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("deleting preview RIS %s: %w", previewName, err)
			}
		}
	}
	return nil
}

func (r *Reconciler) collectReadiness(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
	targetNewReplicas, targetOldReplicas map[string]int32,
) (*RoleReadinessState, error) {
	state := &RoleReadinessState{
		NewReady:      make(map[string]bool, len(roles)),
		OldScaledDown: make(map[string]bool, len(roles)),
	}

	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			state.NewReady[roleName] = false
			state.OldScaledDown[roleName] = false
			continue
		}

		// Check new-gen readiness
		previewRIS := &workloadsv1alpha2.RoleInstanceSet{}
		previewName := rbg.GetWorkloadName(role) + PreviewSuffix
		err := r.client.Get(ctx, types.NamespacedName{Name: previewName, Namespace: rbg.Namespace}, previewRIS)
		if err != nil {
			state.NewReady[roleName] = false
		} else {
			targetNew := targetNewReplicas[roleName]
			state.NewReady[roleName] = previewRIS.Status.ReadyReplicas >= targetNew
		}

		// Check old-gen scaled down
		activeRIS := &workloadsv1alpha2.RoleInstanceSet{}
		activeName := rbg.GetWorkloadName(role)
		err = r.client.Get(ctx, types.NamespacedName{Name: activeName, Namespace: rbg.Namespace}, activeRIS)
		if err != nil {
			// If active doesn't exist, it's "scaled down"
			state.OldScaledDown[roleName] = true
		} else {
			targetOld := targetOldReplicas[roleName]
			state.OldScaledDown[roleName] = activeRIS.Spec.Replicas != nil && *activeRIS.Spec.Replicas <= targetOld
		}
	}

	return state, nil
}

func (r *Reconciler) updateRoleStatuses(
	ctx context.Context,
	rbg *workloadsv1alpha2.RoleBasedGroup,
	roles []string,
	bgStatus *workloadsv1alpha2.BlueGreenStatus,
) {
	bgStatus.RoleStatuses = make([]workloadsv1alpha2.BlueGreenRoleStatus, 0, len(roles))
	for _, roleName := range roles {
		role := findRole(rbg, roleName)
		if role == nil {
			continue
		}

		rs := workloadsv1alpha2.BlueGreenRoleStatus{Name: roleName}

		activeRIS := &workloadsv1alpha2.RoleInstanceSet{}
		activeName := rbg.GetWorkloadName(role)
		if err := r.client.Get(ctx, types.NamespacedName{Name: activeName, Namespace: rbg.Namespace}, activeRIS); err == nil {
			if activeRIS.Spec.Replicas != nil {
				rs.OldReplicas = *activeRIS.Spec.Replicas
			}
			rs.OldReadyReplicas = activeRIS.Status.ReadyReplicas
		}

		previewRIS := &workloadsv1alpha2.RoleInstanceSet{}
		previewName := rbg.GetWorkloadName(role) + PreviewSuffix
		if err := r.client.Get(ctx, types.NamespacedName{Name: previewName, Namespace: rbg.Namespace}, previewRIS); err == nil {
			if previewRIS.Spec.Replicas != nil {
				rs.NewReplicas = *previewRIS.Spec.Replicas
			}
			rs.NewReadyReplicas = previewRIS.Status.ReadyReplicas
		}

		bgStatus.RoleStatuses = append(bgStatus.RoleStatuses, rs)
	}
}

func (r *Reconciler) removeAnnotation(ctx context.Context, rbg *workloadsv1alpha2.RoleBasedGroup, key string) error {
	if _, ok := rbg.Annotations[key]; !ok {
		return nil
	}

	patch := client.MergeFrom(rbg.DeepCopy())
	delete(rbg.Annotations, key)
	return r.client.Patch(ctx, rbg, patch)
}

// findOrInitBlueGreenStatus finds or initializes a BlueGreenStatus for the given rule.
func findOrInitBlueGreenStatus(
	policy *workloadsv1alpha2.CoordinatedPolicy,
	rule *workloadsv1alpha2.CoordinatedPolicyRule,
) *workloadsv1alpha2.BlueGreenStatus {
	for i := range policy.Status.BlueGreenStatuses {
		s := &policy.Status.BlueGreenStatuses[i]
		if rolesMatch(s.Roles, rule.Roles) {
			return s
		}
	}

	// Initialize new status
	policy.Status.BlueGreenStatuses = append(policy.Status.BlueGreenStatuses, workloadsv1alpha2.BlueGreenStatus{
		Roles:       rule.Roles,
		CurrentStep: 0,
		Phase:       workloadsv1alpha2.BlueGreenCompleted,
	})
	return &policy.Status.BlueGreenStatuses[len(policy.Status.BlueGreenStatuses)-1]
}

func rolesMatch(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]bool, len(a))
	for _, r := range a {
		set[r] = true
	}
	for _, r := range b {
		if !set[r] {
			return false
		}
	}
	return true
}

func findRole(rbg *workloadsv1alpha2.RoleBasedGroup, name string) *workloadsv1alpha2.RoleSpec {
	for i := range rbg.Spec.Roles {
		if rbg.Spec.Roles[i].Name == name {
			return &rbg.Spec.Roles[i]
		}
	}
	return nil
}

// GetPreviewWorkloadName returns the workload name for a preview RoleInstanceSet.
func GetPreviewWorkloadName(rbg *workloadsv1alpha2.RoleBasedGroup, role *workloadsv1alpha2.RoleSpec) string {
	return rbg.GetWorkloadName(role) + PreviewSuffix
}

// IsBlueGreenManagedRole returns true if the given role is part of a blue-green coordination.
func IsBlueGreenManagedRole(policy *workloadsv1alpha2.CoordinatedPolicy, roleName string) bool {
	if policy == nil {
		return false
	}
	for _, rule := range policy.Spec.Policies {
		if rule.Strategy.BlueGreen == nil {
			continue
		}
		for _, r := range rule.Roles {
			if r == roleName {
				return true
			}
		}
	}
	return false
}

// HasActiveBlueGreenRollout returns true if there is an active (non-completed) blue-green rollout
// for any policy rule in the CoordinatedPolicy.
func HasActiveBlueGreenRollout(policy *workloadsv1alpha2.CoordinatedPolicy) bool {
	if policy == nil {
		return false
	}
	for _, s := range policy.Status.BlueGreenStatuses {
		if s.Phase != workloadsv1alpha2.BlueGreenCompleted && s.Phase != "" {
			return true
		}
	}
	return false
}

// BlueGreenCondition returns a metav1.Condition for the blue-green deployment state.
func BlueGreenCondition(active bool, message string) metav1.Condition {
	status := metav1.ConditionFalse
	reason := "NoBlueGreenRollout"
	if active {
		status = metav1.ConditionTrue
		reason = "BlueGreenRolloutActive"
	}
	return metav1.Condition{
		Type:               string(workloadsv1alpha2.RoleBasedGroupBlueGreenInProgress),
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}
