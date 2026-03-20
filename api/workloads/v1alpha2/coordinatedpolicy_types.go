/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// PromotionPolicyType controls how the rollout progresses between steps.
type PromotionPolicyType string

const (
	ManualPromotion PromotionPolicyType = "Manual"
	AutoPromotion   PromotionPolicyType = "Auto"
)

// BlueGreenPhase represents the current phase of a blue-green rollout.
type BlueGreenPhase string

const (
	BlueGreenProgressing BlueGreenPhase = "Progressing"
	BlueGreenPaused      BlueGreenPhase = "Paused"
	BlueGreenScalingDown BlueGreenPhase = "ScalingDown"
	BlueGreenPromoting   BlueGreenPhase = "Promoting"
	BlueGreenRollingBack BlueGreenPhase = "RollingBack"
	BlueGreenCompleted   BlueGreenPhase = "Completed"
)

// CoordinatedPolicySpec defines the desired state of CoordinatedPolicy.
type CoordinatedPolicySpec struct {
	// Policies define the coordination policies for roles.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:Required
	Policies []CoordinatedPolicyRule `json:"policies"`
}

// CoordinatedPolicyRule defines the coordination policy rule for a set of roles.
type CoordinatedPolicyRule struct {
	// Roles specifies the names of the roles that this policy applies to.
	// TODO: Add validation to detect conflicts when the same role appears in multiple policies.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:Required
	Roles []string `json:"roles"`

	// Strategy defines the coordinated strategies for the roles.
	// +kubebuilder:validation:Required
	Strategy CoordinatedPolicyStrategy `json:"strategy"`
}

// CoordinatedPolicyStrategy defines the strategy for coordinated roles.
type CoordinatedPolicyStrategy struct {
	// RollingUpdate defines the coordinated strategy for rolling updates.
	// +optional
	RollingUpdate *RollingUpdateCoordinationStrategy `json:"rollingUpdate,omitempty"`

	// Scaling defines the coordinated strategy for scaling operations.
	// +optional
	Scaling *ScalingCoordinationStrategy `json:"scaling,omitempty"`

	// BlueGreen defines the coordinated strategy for blue-green deployment.
	// Mutually exclusive with RollingUpdate.
	// +optional
	BlueGreen *BlueGreenCoordinationStrategy `json:"blueGreen,omitempty"`
}

// RollingUpdateCoordinationStrategy defines the coordination parameters for rolling updates.
type RollingUpdateCoordinationStrategy struct {
	// MaxSkew is the maximum allowed skew between the update progress of different roles.
	// Can be an absolute number (e.g., 5) or a percentage (e.g., "10%").
	// +optional
	// +kubebuilder:validation:XIntOrString
	MaxSkew *intstr.IntOrString `json:"maxSkew,omitempty"`

	// Partition indicates the ordinal at which the roles should be partitioned for updates.
	// Can be an absolute number or a percentage.
	// +optional
	// +kubebuilder:validation:XIntOrString
	Partition *intstr.IntOrString `json:"partition,omitempty"`

	// MaxUnavailable is the maximum number of replicas that can be unavailable during the update.
	// Can be an absolute number or a percentage.
	// +optional
	// +kubebuilder:validation:XIntOrString
	MaxUnavailable *intstr.IntOrString `json:"maxUnavailable,omitempty"`
}

// ScalingCoordinationStrategy defines the coordination parameters for scaling.
type ScalingCoordinationStrategy struct {
	// MaxSkew is the maximum allowed skew between the scaling progress of different roles.
	// Can be an absolute number (e.g., 5) or a percentage (e.g., "10%").
	// +optional
	// +kubebuilder:validation:XIntOrString
	MaxSkew *intstr.IntOrString `json:"maxSkew,omitempty"`

	// Progression defines the order in which replicas are scheduled during scaling.
	// +optional
	// +kubebuilder:validation:Enum={OrderScheduled,OrderReady}
	Progression ScalingProgression `json:"progression,omitempty"`
}

// ScalingProgression defines the progression type for scaling.
type ScalingProgression string

const (
	// OrderScheduledProgression scales replicas in order based on scheduled.
	OrderScheduledProgression ScalingProgression = "OrderScheduled"

	// OrderReadyProgression scales replicas in order based on readiness.
	OrderReadyProgression ScalingProgression = "OrderReady"
)

// BlueGreenCoordinationStrategy defines the coordination parameters for
// progressive blue-green deployment across roles.
type BlueGreenCoordinationStrategy struct {
	// Steps defines the progressive rollout steps.
	// Each step specifies the new-gen capacity and traffic weight.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:Required
	Steps []BlueGreenStep `json:"steps"`

	// TrafficRouting defines how traffic is shifted between old and new generations.
	// +optional
	TrafficRouting *TrafficRouting `json:"trafficRouting,omitempty"`

	// ScaleDownDelaySeconds is the time to wait after shifting traffic away
	// from old-gen before scaling it down. This allows in-flight requests to
	// complete. Default: 30.
	// +optional
	// +kubebuilder:default=30
	ScaleDownDelaySeconds *int32 `json:"scaleDownDelaySeconds,omitempty"`

	// PromotionPolicy controls how the rollout progresses between steps.
	// "Manual" requires explicit approval. "Auto" proceeds automatically.
	// Default: Manual.
	// +optional
	// +kubebuilder:validation:Enum={Manual,Auto}
	// +kubebuilder:default=Manual
	PromotionPolicy PromotionPolicyType `json:"promotionPolicy,omitempty"`
}

// BlueGreenStep defines a single step in the progressive blue-green rollout.
type BlueGreenStep struct {
	// NewCapacity is the fraction of desired replicas to run for the new
	// generation. Can be a percentage (e.g., "10%") or absolute number.
	// +kubebuilder:validation:XIntOrString
	NewCapacity intstr.IntOrString `json:"newCapacity"`

	// OldCapacity is the fraction of desired replicas to keep for the old
	// generation. Can be a percentage (e.g., "100%") or absolute number.
	// If not specified, defaults to (100% - newCapacity).
	// +optional
	// +kubebuilder:validation:XIntOrString
	OldCapacity *intstr.IntOrString `json:"oldCapacity,omitempty"`

	// TrafficWeight is the percentage of traffic to route to the new generation
	// at this step (0-100). The old generation receives (100 - trafficWeight).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	TrafficWeight int32 `json:"trafficWeight"`

	// Pause defines whether to pause at this step and how.
	// +optional
	Pause *BlueGreenPause `json:"pause,omitempty"`
}

// BlueGreenPause defines pause behavior at a blue-green step.
type BlueGreenPause struct {
	// Duration is how long to wait before auto-promoting to the next step.
	// If not set and promotionPolicy is Manual, waits indefinitely for
	// manual approval.
	// +optional
	Duration *metav1.Duration `json:"duration,omitempty"`
}

// TrafficRouting defines the traffic routing mechanism for blue-green deployment.
type TrafficRouting struct {
	// Gateway defines traffic routing via Gateway API HTTPRoute.
	// +optional
	Gateway *GatewayTrafficRouting `json:"gateway,omitempty"`

	// Istio defines traffic routing via Istio VirtualService.
	// +optional
	Istio *IstioTrafficRouting `json:"istio,omitempty"`
}

// GatewayTrafficRouting configures traffic routing via Gateway API.
type GatewayTrafficRouting struct {
	// HTTPRouteName is the name of the HTTPRoute resource to manage.
	// Must be in the same namespace as the RBG.
	// +kubebuilder:validation:Required
	HTTPRouteName string `json:"httpRouteName"`
}

// IstioTrafficRouting configures traffic routing via Istio.
type IstioTrafficRouting struct {
	// VirtualServiceName is the name of the VirtualService resource to manage.
	// Must be in the same namespace as the RBG.
	// +kubebuilder:validation:Required
	VirtualServiceName string `json:"virtualServiceName"`
}

// CoordinatedPolicyStatus defines the observed state of CoordinatedPolicy.
type CoordinatedPolicyStatus struct {
	// ObservedGeneration is the generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions track the condition of the CoordinatedPolicy.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`

	// BlueGreenStatuses tracks the current state of blue-green deployments.
	// +optional
	BlueGreenStatuses []BlueGreenStatus `json:"blueGreenStatuses,omitempty"`
}

// BlueGreenStatus tracks the state of a single blue-green rollout
// for a set of coordinated roles.
type BlueGreenStatus struct {
	// Roles lists the roles involved in this blue-green rollout.
	Roles []string `json:"roles"`

	// CurrentStep is the zero-based index of the current step.
	CurrentStep int32 `json:"currentStep"`

	// Phase is the current phase of this step.
	// +kubebuilder:validation:Enum={Progressing,Paused,ScalingDown,Promoting,RollingBack,Completed}
	Phase BlueGreenPhase `json:"phase"`

	// OldRevision is the revision hash of the old generation.
	OldRevision string `json:"oldRevision,omitempty"`

	// NewRevision is the revision hash of the new generation.
	NewRevision string `json:"newRevision,omitempty"`

	// RoleStatuses tracks per-role blue-green state.
	RoleStatuses []BlueGreenRoleStatus `json:"roleStatuses,omitempty"`

	// Message provides human-readable status information.
	// +optional
	Message string `json:"message,omitempty"`

	// PauseStartTime records when the current pause started.
	// +optional
	PauseStartTime *metav1.Time `json:"pauseStartTime,omitempty"`
}

// BlueGreenRoleStatus tracks the blue-green state for a single role.
type BlueGreenRoleStatus struct {
	// Name of the role.
	Name string `json:"name"`

	// OldReadyReplicas is the number of ready replicas in the old generation.
	OldReadyReplicas int32 `json:"oldReadyReplicas"`

	// OldReplicas is the current replica count of the old generation.
	OldReplicas int32 `json:"oldReplicas"`

	// NewReadyReplicas is the number of ready replicas in the new generation.
	NewReadyReplicas int32 `json:"newReadyReplicas"`

	// NewReplicas is the current replica count of the new generation.
	NewReplicas int32 `json:"newReplicas"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="AGE",type="date",JSONPath=".metadata.creationTimestamp"
// +kubebuilder:resource:shortName={cpolicy}

// CoordinatedPolicy is the Schema for the coordinatedpolicies API.
// It defines coordination policies for rolling updates and scaling across multiple roles.
type CoordinatedPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CoordinatedPolicySpec   `json:"spec,omitempty"`
	Status CoordinatedPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CoordinatedPolicyList contains a list of CoordinatedPolicy.
type CoordinatedPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CoordinatedPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&CoordinatedPolicy{}, &CoordinatedPolicyList{})
}
