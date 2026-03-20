package bluegreen

import (
	"fmt"

	"k8s.io/apimachinery/pkg/util/intstr"

	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

// CalculateReplicas computes the new-gen and old-gen replica counts for a role
// at the given blue-green step.
func CalculateReplicas(desired int32, step workloadsv1alpha2.BlueGreenStep) (newReplicas, oldReplicas int32, err error) {
	newReplicas, err = resolveCapacity(step.NewCapacity, desired)
	if err != nil {
		return 0, 0, fmt.Errorf("resolving newCapacity: %w", err)
	}

	if step.OldCapacity != nil {
		oldReplicas, err = resolveCapacity(*step.OldCapacity, desired)
		if err != nil {
			return 0, 0, fmt.Errorf("resolving oldCapacity: %w", err)
		}
	} else {
		oldReplicas = desired - newReplicas
		if oldReplicas < 0 {
			oldReplicas = 0
		}
	}

	return newReplicas, oldReplicas, nil
}

// resolveCapacity resolves an IntOrString capacity value against the desired replica count.
// Percentages are rounded up (ceil) to ensure at least 1 replica for non-zero percentages.
func resolveCapacity(capacity intstr.IntOrString, desired int32) (int32, error) {
	switch capacity.Type {
	case intstr.Int:
		v := capacity.IntVal
		if v < 0 {
			return 0, fmt.Errorf("capacity cannot be negative: %d", v)
		}
		return v, nil
	case intstr.String:
		v, err := intstr.GetScaledValueFromIntOrPercent(&capacity, int(desired), true)
		if err != nil {
			return 0, fmt.Errorf("parsing percentage %q: %w", capacity.String(), err)
		}
		if v < 0 {
			return 0, nil
		}
		return int32(v), nil
	default:
		return 0, fmt.Errorf("unsupported capacity type: %v", capacity.Type)
	}
}

// CalculateAllRoleReplicas computes replica counts for all roles at the given step.
func CalculateAllRoleReplicas(
	roles []string,
	desiredReplicas map[string]int32,
	step workloadsv1alpha2.BlueGreenStep,
) (newReplicas, oldReplicas map[string]int32, err error) {
	newReplicas = make(map[string]int32, len(roles))
	oldReplicas = make(map[string]int32, len(roles))

	for _, role := range roles {
		desired, ok := desiredReplicas[role]
		if !ok {
			return nil, nil, fmt.Errorf("desired replicas not found for role %s", role)
		}
		nr, or, err := CalculateReplicas(desired, step)
		if err != nil {
			return nil, nil, fmt.Errorf("calculating replicas for role %s: %w", role, err)
		}
		newReplicas[role] = nr
		oldReplicas[role] = or
	}
	return newReplicas, oldReplicas, nil
}

