# KEP-XX: Progressive Blue-Green Deployment for RoleBasedGroup

## Table of Contents

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
  - [API Changes](#api-changes)
  - [Controller Logic](#controller-logic)
  - [Traffic Routing Integration](#traffic-routing-integration)
  - [Rollback](#rollback)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Dual-Generation RoleInstanceSet Management](#dual-generation-roleinstanceset-management)
  - [Step Controller State Machine](#step-controller-state-machine)
  - [Service and Traffic Management](#service-and-traffic-management)
  - [Discovery ConfigMap Handling](#discovery-configmap-handling)
  - [Gang Scheduling Integration](#gang-scheduling-integration)
  - [Interaction with Existing Features](#interaction-with-existing-features)
- [Examples](#examples)
- [Test Plan](#test-plan)
- [Graduation Criteria](#graduation-criteria)
- [Implementation History](#implementation-history)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

This KEP proposes adding progressive blue-green deployment support to the
RoleBasedGroup (RBG) controller. Unlike rolling updates which modify instances
in-place, blue-green deployment creates a **second generation** of all
coordinated roles simultaneously and progressively shifts capacity and traffic
from the old generation to the new one. This eliminates cross-version
compatibility issues during updates, because at any point a request is served
by either an all-v1 stack or an all-v2 stack, never a mix.

The feature is implemented as a new `BlueGreen` strategy type in
`CoordinatedPolicy`, keeping the RBG spec focused on desired state while the
rollout strategy lives in the separate policy resource.

## Motivation

In PD-disaggregated LLM inference services, multiple roles (prefill, decode,
router) communicate via internal protocols (KV cache transfer, RDMA,
disaggregated scheduling metadata). When these protocols change across
versions, rolling updates create a window where new-version instances of one
role must talk to old-version instances of another, causing failures.

The existing `CoordinatedPolicy` with `maxSkew` mitigates this by keeping roles
in lockstep during rolling updates, but it has a fundamental limitation: **it
only coordinates roles that have pending spec changes**. If only one role is
updated, or if the protocol change is not backward compatible even within the
maxSkew window, rolling updates are insufficient.

Blue-green deployment solves this by ensuring that:
1. The new version of **all roles** is deployed as a complete, isolated stack
2. Traffic is only shifted to the new stack after all roles are verified ready
3. No request ever crosses the version boundary

### Goals

1. Support progressive blue-green deployment at the group level, coordinating
   all roles in a single atomic rollout
2. Minimize GPU resource overhead by scaling up new-gen and scaling down old-gen
   proportionally (progressive migration)
3. Integrate with Gateway API (HTTPRoute) and Istio (VirtualService) for
   traffic splitting
4. Support pause/resume and manual approval gates between steps
5. Support instant rollback by shifting traffic back to old-gen
6. Maintain backward compatibility -- existing RBGs without BlueGreen policy
   continue to work unchanged

### Non-Goals

1. Implementing blue-green across multiple RoleBasedGroups or RoleBasedGroupSets
2. Supporting blue-green for non-RoleInstanceSet workload types (Deployment,
   StatefulSet, LWS) in the initial version
3. Automated canary analysis (error rate, latency checks) -- users can integrate
   external tools like Flagger for this
4. Blue-green at the individual role level -- this feature is group-level only

## Proposal

### User Stories

#### Story 1: Breaking Protocol Change

As a platform engineer, I need to update the KV cache transfer protocol between
prefill and decode engines. The new protocol is not backward compatible. I want
to deploy the new version of all roles (prefill, decode, router) as a complete
stack, validate it with 10% of traffic, then progressively shift all traffic to
the new version while scaling down the old one.

#### Story 2: Resource-Efficient Blue-Green

As a cluster operator managing 10 prefill + 10 decode + 4 router instances on
expensive GPU nodes, I cannot afford to run two full copies simultaneously.
I want to progressively scale up the new version while scaling down the old
version, maintaining approximately 100% total capacity throughout the migration.

#### Story 3: Instant Rollback

As an SRE, after shifting 50% of traffic to the new version, I discover
increased error rates. I want to instantly roll back by shifting all traffic
to the old version without waiting for pods to restart or recreate.

### API Changes

#### CoordinatedPolicy: New BlueGreen Strategy

```go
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

type PromotionPolicyType string

const (
    ManualPromotion PromotionPolicyType = "Manual"
    AutoPromotion   PromotionPolicyType = "Auto"
)

// BlueGreenStep defines a single step in the progressive blue-green rollout.
type BlueGreenStep struct {
    // NewCapacity is the fraction of desired replicas to run for the new
    // generation. Can be a percentage (e.g., "10%") or absolute number.
    // +kubebuilder:validation:XIntOrString
    NewCapacity intstr.IntOrString `json:"newCapacity"`

    // OldCapacity is the fraction of desired replicas to keep for the old
    // generation. Can be a percentage (e.g., "100%") or absolute number.
    // If not specified, defaults to (100% - newCapacity).
    // Setting both newCapacity and oldCapacity to >50% allows a brief
    // capacity surge during the transition.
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
```

#### CoordinatedPolicy Status: BlueGreen State

```go
type CoordinatedPolicyStatus struct {
    ObservedGeneration int64              `json:"observedGeneration,omitempty"`
    Conditions         []metav1.Condition `json:"conditions,omitempty"`

    // BlueGreenStatus tracks the current state of blue-green deployments.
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

type BlueGreenPhase string

const (
    BlueGreenProgressing BlueGreenPhase = "Progressing"
    BlueGreenPaused      BlueGreenPhase = "Paused"
    BlueGreenScalingDown BlueGreenPhase = "ScalingDown"
    BlueGreenPromoting   BlueGreenPhase = "Promoting"
    BlueGreenRollingBack BlueGreenPhase = "RollingBack"
    BlueGreenCompleted   BlueGreenPhase = "Completed"
)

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
```

#### RBG Status: New Condition

```go
const (
    // RoleBasedGroupBlueGreenInProgress means rbg is performing a blue-green deployment.
    RoleBasedGroupBlueGreenInProgress RoleBasedGroupConditionType = "BlueGreenInProgress"
)
```

#### Annotations for Manual Promotion/Rollback

```go
const (
    // BlueGreenPromoteAnnotation triggers promotion to the next step.
    // Set value to the target step number (e.g., "2") or "full" to complete.
    BlueGreenPromoteAnnotation = "rbg.workloads.x-k8s.io/blue-green-promote"

    // BlueGreenRollbackAnnotation triggers rollback to old generation.
    // Set value to "true" to initiate rollback.
    BlueGreenRollbackAnnotation = "rbg.workloads.x-k8s.io/blue-green-rollback"
)
```

### Controller Logic

The blue-green controller logic is added as a new reconciliation path in the
RBG controller, activated when a `CoordinatedPolicy` contains a `BlueGreen`
strategy.

#### Reconciliation Flow

```
handleCoordinationStrategies()
  │
  ├── For each policy rule with BlueGreen strategy:
  │     │
  │     ├── 1. Detect spec change (new revision != current revision for any role)
  │     │      If no change and no active rollout → skip
  │     │
  │     ├── 2. Create/update new-gen RoleInstanceSets
  │     │      Name: {rbg}-{role}-green (or {rbg}-{role}-blue if green is current)
  │     │      Replicas: calculated from current step's newCapacity
  │     │      Labels: blue-green-generation=new, blue-green-revision={hash}
  │     │
  │     ├── 3. Wait for new-gen to be ready
  │     │      All roles' new-gen must have readyReplicas >= desired
  │     │
  │     ├── 4. Update traffic routing
  │     │      Patch HTTPRoute/VirtualService with current step's trafficWeight
  │     │
  │     ├── 5. Scale down old-gen (after scaleDownDelaySeconds)
  │     │      Old-gen replicas = calculated from current step's oldCapacity
  │     │
  │     ├── 6. Check pause condition
  │     │      If step has pause → set phase=Paused, wait for promotion
  │     │      If auto-promote and duration elapsed → advance to next step
  │     │
  │     └── 7. If final step completed:
  │            Delete old-gen RoleInstanceSets
  │            Rename new-gen to primary name
  │            Clean up blue-green labels
  │            Set phase=Completed
  │
  └── Return coordination outputs (skip rolling update for these roles)
```

#### Key Design Decisions

**D1: Two RoleInstanceSets per role during rollout**

During a blue-green rollout, each coordinated role has two RoleInstanceSets:
- `{rbg}-{role}` -- the old generation (current active)
- `{rbg}-{role}-preview` -- the new generation (being rolled out)

After the rollout completes, the preview becomes the active and the old one is
deleted. The naming convention avoids the blue/green alternation complexity.

**D2: Order of operations -- scale up before traffic shift before scale down**

At each step, the controller follows a strict order:
1. Scale up new-gen to the step's `newCapacity`
2. Wait for new-gen pods to be ready
3. Shift traffic to the step's `trafficWeight`
4. Wait `scaleDownDelaySeconds` for in-flight requests to drain
5. Scale down old-gen to the step's `oldCapacity`

This ensures total serving capacity never drops below what's needed.

**D3: All roles move together**

The controller does not advance to the next step until **all roles** in the
coordination group have their new-gen replicas ready. This prevents the scenario
where the router shifts to v2 but prefill/decode v2 pods are not yet available.

**D4: Dependencies are respected**

When creating new-gen RoleInstanceSets, the controller respects role
dependencies. If decode depends on prefill, new-gen prefill is created first
and must be ready before new-gen decode is created. The router (which typically
depends on both) is created last.

### Traffic Routing Integration

The RBG controller manages traffic routing through two supported mechanisms:

#### Gateway API (HTTPRoute)

The controller patches an existing `HTTPRoute` resource to update backend
weights. The user creates the HTTPRoute initially; the controller only modifies
the `backendRefs[].weight` fields.

```yaml
# User creates this HTTPRoute
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: my-inference
spec:
  parentRefs:
  - name: my-gateway
  rules:
  - backendRefs:
    - name: my-inference-router        # old-gen service
      port: 8000
      weight: 100
    - name: my-inference-router-preview # new-gen service (initially weight=0)
      port: 8000
      weight: 0
```

The controller updates weights at each step:
```yaml
# After step 1 (trafficWeight: 10):
backendRefs:
- name: my-inference-router
  weight: 90
- name: my-inference-router-preview
  weight: 10
```

#### Istio VirtualService

Similar pattern -- the controller patches the VirtualService's route weights.

#### Service Management

For each role with `servicePorts` defined, the controller creates two Services
during a blue-green rollout:

- `{rbg}-{role}` -- selects old-gen pods (via `blue-green-generation: active` label)
- `{rbg}-{role}-preview` -- selects new-gen pods (via `blue-green-generation: preview` label)

After rollout completes, the active service's selector is updated to point to
the new-gen pods, and the preview service is deleted.

**Note:** Traffic routing configuration is only required for the **externally
facing role** (typically the router). Internal roles (prefill, decode) don't
need traffic splitting because the new-gen router already points to new-gen
prefill/decode via the discovery ConfigMap.

### Rollback

Rollback is triggered by setting the `BlueGreenRollbackAnnotation` on the RBG:

```bash
kubectl annotate rbg my-inference \
  rbg.workloads.x-k8s.io/blue-green-rollback=true
```

The rollback process:
1. Set traffic weight to 0 for new-gen (instant traffic shift)
2. Scale new-gen to 0
3. Scale old-gen back to full desired replicas
4. Delete new-gen RoleInstanceSets
5. Remove rollback annotation
6. Set phase to Completed

Rollback is nearly instant because old-gen pods are still running.

### Risks and Mitigations

1. **Resource overhead during transition**
   - Risk: Running two sets of GPU pods is expensive
   - Mitigation: Progressive steps allow scaling down old-gen proportionally.
     The `oldCapacity` field lets users control the total resource usage at
     each step. Example: newCapacity=20%, oldCapacity=80% maintains ~100% total.

2. **Service discovery inconsistency**
   - Risk: New-gen router discovers old-gen prefill/decode via shared ConfigMap
   - Mitigation: Each generation gets its own discovery ConfigMap with
     generation-scoped addresses. New-gen pods only see new-gen peers.

3. **Gang scheduling conflicts**
   - Risk: New-gen PodGroup might compete with old-gen for GPU resources
   - Mitigation: New-gen PodGroup has MinMember proportional to the current
     step's capacity, not the full desired size.

4. **Partial failure during transition**
   - Risk: New-gen pods fail to start, leaving the system in a mixed state
   - Mitigation: The controller never shifts traffic until new-gen is fully
     ready. Old-gen continues serving all traffic. Users can rollback at any
     time.

5. **Controller restart during rollout**
   - Risk: Rollout state is lost
   - Mitigation: All state is persisted in `CoordinatedPolicyStatus` and
     RoleInstanceSet labels. The controller reconstructs state from these on
     restart.

## Design Details

### Dual-Generation RoleInstanceSet Management

Each role gets a "preview" RoleInstanceSet during blue-green rollout:

```
Active RoleInstanceSet:  {rbg}-{role}
Preview RoleInstanceSet: {rbg}-{role}-preview
```

Both are owned by the RBG (OwnerReference). Labels distinguish them:

```yaml
labels:
  rolebasedgroup.workloads.x-k8s.io/name: my-inference
  rolebasedgroup.workloads.x-k8s.io/role: prefill
  rolebasedgroup.workloads.x-k8s.io/blue-green-generation: active  # or "preview"
  rolebasedgroup.workloads.x-k8s.io/blue-green-revision: abc123
```

The `RoleInstanceSetReconciler` is extended:
- `constructPreviewRoleInstanceSet()` creates the preview RIS from the new RBG
  spec with the desired replica count from the current step
- `getActiveRoleInstanceSet()` returns the currently active RIS
- `cleanupPreviewRoleInstanceSet()` deletes the preview after rollout completes
- `promotePreviewToActive()` swaps labels and names after rollout

#### Replica Calculation

For a step with `newCapacity: "20%"` and a role with `replicas: 10`:
- New-gen replicas = ceil(10 * 0.20) = 2
- Old-gen replicas = (if oldCapacity not set) 10 - 2 = 8
- Old-gen replicas = (if oldCapacity: "100%") 10 (capacity surge allowed)

### Step Controller State Machine

```
                    ┌──────────────┐
                    │  No Rollout  │
                    │  (Idle)      │
                    └──────┬───────┘
                           │ spec change detected
                           ▼
                    ┌──────────────┐
              ┌────►│ Progressing  │◄───── promote to next step
              │     │ (Step N)     │
              │     └──────┬───────┘
              │            │ new-gen ready for all roles
              │            ▼
              │     ┌──────────────┐
              │     │ Traffic      │
              │     │ Shifting     │
              │     └──────┬───────┘
              │            │ traffic updated
              │            ▼
              │     ┌──────────────┐
              │     │ Scaling Down │
              │     │ Old Gen      │
              │     └──────┬───────┘
              │            │ old-gen scaled & drain delay elapsed
              │            ▼
              │     ┌──────────────┐     timeout/   ┌──────────────┐
              │     │   Paused     │────promote────►│  Next Step   │
              │     │   (if pause) │                │  or Complete │
              │     └──────┬───────┘                └──────────────┘
              │            │
              │            │ rollback annotation
              │            ▼
              │     ┌──────────────┐
              │     │ Rolling Back │
              │     └──────┬───────┘
              │            │ rollback complete
              │            ▼
              │     ┌──────────────┐
              └─────│  Completed   │
                    └──────────────┘
```

Each reconciliation loop processes one sub-step (scale up, check ready, shift
traffic, scale down, check pause). This ensures the controller is non-blocking
and works correctly with the controller-runtime event-driven model. The
controller requeues itself until the current step is complete.

### Service and Traffic Management

#### Headless Services (Internal Discovery)

For roles using RoleInstanceSet with servicePorts, the existing
`ServiceReconciler` already creates headless services. During blue-green:

- Active headless service: `s-{rbg}-{role}` (existing, serves old-gen)
- Preview headless service: `s-{rbg}-{role}-preview` (new, serves new-gen)

This ensures DNS-based discovery in the ConfigMap routes within a generation.

#### ClusterIP Services (Traffic Routing Target)

When `trafficRouting` is configured, the controller creates/manages ClusterIP
services for the externally-facing role (router):

- `{rbg}-{role}` -- selects old-gen pods
- `{rbg}-{role}-preview` -- selects new-gen pods

These services are referenced as backends in the HTTPRoute/VirtualService.

### Discovery ConfigMap Handling

The discovery ConfigMap (`/etc/rbg/config.yaml`) needs special handling during
blue-green rollout to ensure new-gen pods only discover new-gen peers:

**Option A (recommended): Generation-scoped ConfigMaps**

Create separate ConfigMaps per generation:
- `{rbg}-discovery` -- active generation addresses
- `{rbg}-discovery-preview` -- preview generation addresses

New-gen RoleInstanceSets mount the preview ConfigMap. This requires the
`config_builder.go` to accept a generation qualifier when building addresses.

**Option B: Label-based discovery**

If using Patio/engine runtime for pod registration (as in the sglang-pd example),
the discovery sidecar filters by generation label. This requires no ConfigMap
changes but depends on the engine runtime supporting label-based filtering.

### Gang Scheduling Integration

During blue-green rollout, each generation gets its own PodGroup:

- Active PodGroup: `{rbg}` (existing, MinMember = sum of old-gen replicas)
- Preview PodGroup: `{rbg}-preview` (new, MinMember = sum of new-gen replicas)

The `PodGroupManager.ReconcilePodGroup()` is extended to accept a generation
qualifier. The preview PodGroup's MinMember is based on the current step's
newCapacity across all coordinated roles, not the full desired size.

This ensures the scheduler can find resources for the small initial new-gen
batch without needing to reserve the full cluster.

### Interaction with Existing Features

| Feature | Behavior During Blue-Green |
|---------|---------------------------|
| Rolling Update | Disabled for roles in a BlueGreen coordination group |
| CoordinatedPolicy Scaling | Operates on the active generation only; preview generation scaling is controlled by the blue-green steps |
| Dependencies | Respected when creating new-gen RoleInstanceSets (dependent roles wait for their dependencies' new-gen to be ready) |
| In-place Update | Not used during blue-green (separate pods are created) |
| HPA / ScalingAdapter | Operates on the active generation; preview generation uses fixed replica counts from steps |
| Revision Tracking | Both generations have distinct ControllerRevision entries |

### RBAC Requirements

The controller needs additional RBAC permissions for:

```yaml
# Gateway API
- apiGroups: ["gateway.networking.k8s.io"]
  resources: ["httproutes"]
  verbs: ["get", "list", "watch", "patch"]

# Istio (optional)
- apiGroups: ["networking.istio.io"]
  resources: ["virtualservices"]
  verbs: ["get", "list", "watch", "patch"]
```

## Examples

### Example 1: Progressive Blue-Green with 4-Step Rollout

```yaml
apiVersion: workloads.x-k8s.io/v1alpha2
kind: RoleBasedGroup
metadata:
  name: sglang-pd
spec:
  roles:
  - name: prefill
    replicas: 10
    standalonePattern:
      template:
        spec:
          containers:
          - name: sglang-prefill
            image: lmsysorg/sglang:v0.6.0  # new version
            command: ["python3", "-m", "sglang.launch_server", "--disaggregation-mode", "prefill"]
            resources:
              limits:
                nvidia.com/gpu: "2"
  - name: decode
    replicas: 10
    standalonePattern:
      template:
        spec:
          containers:
          - name: sglang-decode
            image: lmsysorg/sglang:v0.6.0  # new version
            command: ["python3", "-m", "sglang.launch_server", "--disaggregation-mode", "decode"]
            resources:
              limits:
                nvidia.com/gpu: "2"
  - name: router
    replicas: 4
    servicePorts:
    - port: 8000
      targetPort: 8000
    standalonePattern:
      template:
        spec:
          containers:
          - name: router
            image: lmsysorg/sglang-router:v0.3.0  # new version
---
apiVersion: workloads.x-k8s.io/v1alpha2
kind: CoordinatedPolicy
metadata:
  name: sglang-pd   # same name as RBG
spec:
  policies:
  - roles: [prefill, decode, router]
    strategy:
      blueGreen:
        promotionPolicy: Manual
        scaleDownDelaySeconds: 30
        trafficRouting:
          gateway:
            httpRouteName: sglang-pd-route
        steps:
        # Step 0: Deploy 10% new-gen, keep 100% old-gen (capacity surge)
        - newCapacity: "10%"
          oldCapacity: "100%"
          trafficWeight: 10
          pause: {}   # wait for manual approval
        # Step 1: Scale to 50/50
        - newCapacity: "50%"
          oldCapacity: "50%"
          trafficWeight: 50
          pause:
            duration: 10m  # auto-proceed after 10 minutes
        # Step 2: Scale to 80/20
        - newCapacity: "80%"
          oldCapacity: "20%"
          trafficWeight: 80
          pause: {}   # wait for manual approval
        # Step 3: Full cutover
        - newCapacity: "100%"
          oldCapacity: "0%"
          trafficWeight: 100
---
# User-managed HTTPRoute
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: sglang-pd-route
spec:
  parentRefs:
  - name: inference-gateway
  rules:
  - backendRefs:
    - name: sglang-pd-router
      port: 8000
      weight: 100
    - name: sglang-pd-router-preview
      port: 8000
      weight: 0
```

**Rollout progression:**

```
Step 0 (newCapacity=10%, oldCapacity=100%, traffic=10):
  Prefill:  old=10/10 ready, new=1/1 ready
  Decode:   old=10/10 ready, new=1/1 ready
  Router:   old=4/4 ready,   new=1/1 ready
  Traffic:  90% → old router, 10% → new router
  Status:   Paused (waiting for manual approval)

  kubectl annotate rbg sglang-pd rbg.workloads.x-k8s.io/blue-green-promote=1

Step 1 (newCapacity=50%, oldCapacity=50%, traffic=50):
  Prefill:  old=5/5 ready, new=5/5 ready
  Decode:   old=5/5 ready, new=5/5 ready
  Router:   old=2/2 ready, new=2/2 ready
  Traffic:  50% → old router, 50% → new router
  Status:   Paused (auto-proceeds after 10 minutes)

Step 2 (newCapacity=80%, oldCapacity=20%, traffic=80):
  Prefill:  old=2/2 ready, new=8/8 ready
  Decode:   old=2/2 ready, new=8/8 ready
  Router:   old=1/1 ready, new=3/3 ready
  Traffic:  20% → old router, 80% → new router
  Status:   Paused (waiting for manual approval)

  kubectl annotate rbg sglang-pd rbg.workloads.x-k8s.io/blue-green-promote=3

Step 3 (newCapacity=100%, oldCapacity=0%, traffic=100):
  Prefill:  old=deleted, new=10/10 ready → promoted to active
  Decode:   old=deleted, new=10/10 ready → promoted to active
  Router:   old=deleted, new=4/4 ready  → promoted to active
  Traffic:  100% → (now active) router
  Status:   Completed
```

### Example 2: Rollback at Step 1

```bash
# At any point during the rollout:
kubectl annotate rbg sglang-pd \
  rbg.workloads.x-k8s.io/blue-green-rollback=true

# Result:
#   Traffic: 100% → old router (instant)
#   New-gen: scaled to 0, then deleted
#   Old-gen: scaled back to full replicas
#   Status: Completed (rolled back)
```

### Example 3: Simple Full Blue-Green (No Progressive Steps)

```yaml
apiVersion: workloads.x-k8s.io/v1alpha2
kind: CoordinatedPolicy
metadata:
  name: simple-bg
spec:
  policies:
  - roles: [prefill, decode, router]
    strategy:
      blueGreen:
        promotionPolicy: Manual
        trafficRouting:
          gateway:
            httpRouteName: my-route
        steps:
        # Single step: deploy full new-gen, then switch
        - newCapacity: "100%"
          oldCapacity: "100%"   # keep old running during validation
          trafficWeight: 100
          pause: {}
        # After approval, old-gen is cleaned up automatically
```

## Test Plan

### Unit Tests

- BlueGreen step replica calculation (percentage rounding, absolute values)
- State machine transitions (all valid transitions, invalid transition rejection)
- Traffic weight calculation and HTTPRoute/VirtualService patch generation
- Rollback logic
- Integration with dependency manager (creation order)
- Generation-scoped discovery ConfigMap building

### Integration Tests (envtest)

- Full blue-green lifecycle: create → step through → complete
- Rollback at each step
- Controller restart recovery (state reconstruction from labels/status)
- Concurrent rolling update and blue-green (different policy rules)
- Edge cases: 1 replica role, 0% capacity step, immediate full cutover

### E2E Tests

- Deploy a multi-role RBG with blue-green CoordinatedPolicy
- Execute progressive rollout with manual promotion
- Verify traffic isolation (requests don't cross version boundary)
- Verify rollback restores full traffic to old-gen
- Verify GPU resource usage stays within expected bounds during transition

## Graduation Criteria

### Alpha

- Core blue-green lifecycle implemented (create preview, scale, promote, cleanup)
- Gateway API HTTPRoute integration
- Manual promotion via annotation
- Unit and integration tests
- Documentation and examples

### Beta

- Istio VirtualService integration
- Auto-promotion with duration-based pause
- Metrics: `rbg_blue_green_step`, `rbg_blue_green_phase`, `rbg_blue_green_traffic_weight`
- E2E tests
- Gang scheduling integration for preview PodGroup

### GA

- Proven stability in production
- Complete documentation and best practices
- Automated canary analysis hook (webhook for external analysis tools)

## Implementation History

- 2026-03-19: KEP created

## Alternatives

### Alternative 1: Blue-Green in RBG Spec (Not CoordinatedPolicy)

Add `BlueGreen` as a `RolloutStrategyType` in the RBG's `RolloutStrategy`.

**Rejected because:**
- Blue-green is inherently a cross-role concern, not a per-role setting
- Putting it in CoordinatedPolicy is consistent with how rolling update
  coordination already works
- Keeps the RBG spec focused on desired state, not rollout mechanics

### Alternative 2: External Rollout Controller (Argo Rollouts)

Use Argo Rollouts to manage the blue-green deployment externally.

**Rejected because:**
- Argo Rollouts operates on individual Deployments, not RBG groups
- It doesn't understand role dependencies or group topology
- Cannot coordinate gang scheduling across generations
- Cannot manage generation-scoped discovery ConfigMaps

### Alternative 3: RBG-level Revision with Single RoleInstanceSet

Instead of creating a second RoleInstanceSet, use ControllerRevision-based
canary within a single RoleInstanceSet (similar to StatefulSet partition).

**Rejected because:**
- This is what rolling updates already do -- it doesn't solve the cross-version
  compatibility problem
- Cannot provide traffic isolation between versions
- Cannot support instant rollback
