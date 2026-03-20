package bluegreen

import (
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

func TestCalculateReplicas(t *testing.T) {
	tests := []struct {
		name           string
		desired        int32
		step           workloadsv1alpha2.BlueGreenStep
		wantNew        int32
		wantOld        int32
		wantErr        bool
	}{
		{
			name:    "10% of 10 replicas",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("10%"),
			},
			wantNew: 1,
			wantOld: 9,
		},
		{
			name:    "10% of 10 replicas with explicit oldCapacity 100%",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("10%"),
				OldCapacity: ptrIntStr(intstr.FromString("100%")),
			},
			wantNew: 1,
			wantOld: 10,
		},
		{
			name:    "50% of 10 replicas",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("50%"),
			},
			wantNew: 5,
			wantOld: 5,
		},
		{
			name:    "100% of 10 replicas",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("100%"),
			},
			wantNew: 10,
			wantOld: 0,
		},
		{
			name:    "20% of 4 replicas rounds up to 1",
			desired: 4,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("20%"),
			},
			wantNew: 1,
			wantOld: 3,
		},
		{
			name:    "80% of 10 replicas with 20% old",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("80%"),
				OldCapacity: ptrIntStr(intstr.FromString("20%")),
			},
			wantNew: 8,
			wantOld: 2,
		},
		{
			name:    "absolute newCapacity 3",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromInt32(3),
			},
			wantNew: 3,
			wantOld: 7,
		},
		{
			name:    "absolute newCapacity 3 with absolute oldCapacity 10",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromInt32(3),
				OldCapacity: ptrIntStr(intstr.FromInt32(10)),
			},
			wantNew: 3,
			wantOld: 10,
		},
		{
			name:    "0% new capacity",
			desired: 10,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("0%"),
				OldCapacity: ptrIntStr(intstr.FromString("100%")),
			},
			wantNew: 0,
			wantOld: 10,
		},
		{
			name:    "1 replica with 50%",
			desired: 1,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("50%"),
			},
			wantNew: 1,
			wantOld: 0,
		},
		{
			name:    "0 desired replicas",
			desired: 0,
			step: workloadsv1alpha2.BlueGreenStep{
				NewCapacity: intstr.FromString("50%"),
			},
			wantNew: 0,
			wantOld: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotNew, gotOld, err := CalculateReplicas(tt.desired, tt.step)
			if (err != nil) != tt.wantErr {
				t.Errorf("CalculateReplicas() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if gotNew != tt.wantNew {
				t.Errorf("CalculateReplicas() newReplicas = %d, want %d", gotNew, tt.wantNew)
			}
			if gotOld != tt.wantOld {
				t.Errorf("CalculateReplicas() oldReplicas = %d, want %d", gotOld, tt.wantOld)
			}
		})
	}
}

func TestCalculateAllRoleReplicas(t *testing.T) {
	roles := []string{"prefill", "decode", "router"}
	desiredReplicas := map[string]int32{
		"prefill": 10,
		"decode":  10,
		"router":  4,
	}

	step := workloadsv1alpha2.BlueGreenStep{
		NewCapacity: intstr.FromString("20%"),
	}

	newReplicas, oldReplicas, err := CalculateAllRoleReplicas(roles, desiredReplicas, step)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expectedNew := map[string]int32{"prefill": 2, "decode": 2, "router": 1}
	expectedOld := map[string]int32{"prefill": 8, "decode": 8, "router": 3}

	for _, role := range roles {
		if newReplicas[role] != expectedNew[role] {
			t.Errorf("role %s: newReplicas = %d, want %d", role, newReplicas[role], expectedNew[role])
		}
		if oldReplicas[role] != expectedOld[role] {
			t.Errorf("role %s: oldReplicas = %d, want %d", role, oldReplicas[role], expectedOld[role])
		}
	}
}

func TestCalculateAllRoleReplicas_MissingRole(t *testing.T) {
	_, _, err := CalculateAllRoleReplicas(
		[]string{"missing"},
		map[string]int32{},
		workloadsv1alpha2.BlueGreenStep{NewCapacity: intstr.FromString("50%")},
	)
	if err == nil {
		t.Error("expected error for missing role")
	}
}

func ptrIntStr(v intstr.IntOrString) *intstr.IntOrString {
	return &v
}
