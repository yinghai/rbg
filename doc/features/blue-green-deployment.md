# Blue-Green Deployment

Blue-green deployment creates a **second generation** of all coordinated roles simultaneously and
progressively shifts capacity and traffic from the old generation to the new one. Unlike rolling
updates, no request ever crosses the version boundary -- at any point traffic is served by either
an all-v1 stack or an all-v2 stack.

This is particularly useful for PD-disaggregated LLM inference services where protocol changes
between prefill, decode, and router are not backward compatible.

## When to Use Blue-Green vs Rolling Update

| Scenario | Strategy |
|----------|----------|
| Container image bump, backward-compatible protocol | Rolling Update |
| Breaking protocol change across roles (e.g., KV cache format) | Blue-Green |
| Need instant rollback without waiting for pod restarts | Blue-Green |
| Want traffic isolation between versions during validation | Blue-Green |
| Single-role update with no cross-role dependencies | Rolling Update |

## Prerequisites

- RBG using `RoleInstanceSet` workload type (blue-green is not supported for Deployment, StatefulSet, or LWS workloads in the initial version)
- A `CoordinatedPolicy` CR with the same name and namespace as the RBG
- (Optional) Gateway API `HTTPRoute` or Istio `VirtualService` for traffic splitting

## Quick Start

### 1. Create the RBG and CoordinatedPolicy

```yaml
apiVersion: workloads.x-k8s.io/v1alpha2
kind: RoleBasedGroup
metadata:
  name: my-inference
spec:
  roles:
  - name: prefill
    replicas: 10
    standalonePattern:
      template:
        spec:
          containers:
          - name: prefill
            image: my-registry/prefill:v1.0
            resources:
              limits:
                nvidia.com/gpu: "2"
  - name: decode
    replicas: 10
    standalonePattern:
      template:
        spec:
          containers:
          - name: decode
            image: my-registry/decode:v1.0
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
            image: my-registry/router:v1.0
---
apiVersion: workloads.x-k8s.io/v1alpha2
kind: CoordinatedPolicy
metadata:
  name: my-inference   # must match the RBG name
spec:
  policies:
  - roles: [prefill, decode, router]
    strategy:
      blueGreen:
        promotionPolicy: Manual
        scaleDownDelaySeconds: 30
        trafficRouting:
          gateway:
            httpRouteName: my-inference-route
        steps:
        - newCapacity: "10%"
          oldCapacity: "100%"
          trafficWeight: 10
          pause: {}
        - newCapacity: "50%"
          oldCapacity: "50%"
          trafficWeight: 50
          pause:
            duration: 10m
        - newCapacity: "100%"
          oldCapacity: "0%"
          trafficWeight: 100
```

### 2. Create the HTTPRoute

The RBG controller manages the `weight` fields on the HTTPRoute -- you create the route
with both old-gen and new-gen service backends:

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: my-inference-route
spec:
  parentRefs:
  - name: inference-gateway
  rules:
  - backendRefs:
    - name: my-inference-router           # old-gen service
      port: 8000
      weight: 100
    - name: my-inference-router-preview   # new-gen service (weight=0 initially)
      port: 8000
      weight: 0
```

### 3. Trigger a rollout by updating the RBG spec

```bash
kubectl patch rbg my-inference --type='json' -p='[
  {"op": "replace", "path": "/spec/roles/0/standalonePattern/template/spec/containers/0/image", "value": "my-registry/prefill:v2.0"},
  {"op": "replace", "path": "/spec/roles/1/standalonePattern/template/spec/containers/0/image", "value": "my-registry/decode:v2.0"},
  {"op": "replace", "path": "/spec/roles/2/standalonePattern/template/spec/containers/0/image", "value": "my-registry/router:v2.0"}
]'
```

The controller detects the spec change and starts the blue-green rollout at step 0.

## Monitoring Rollout Progress

### Check the CoordinatedPolicy status

```bash
kubectl get cpolicy my-inference -o jsonpath='{.status.blueGreenStatuses[0]}' | jq .
```

Example output:

```json
{
  "roles": ["prefill", "decode", "router"],
  "currentStep": 0,
  "phase": "Paused",
  "message": "Paused, waiting for manual promotion",
  "roleStatuses": [
    {"name": "prefill", "oldReplicas": 10, "oldReadyReplicas": 10, "newReplicas": 1, "newReadyReplicas": 1},
    {"name": "decode",  "oldReplicas": 10, "oldReadyReplicas": 10, "newReplicas": 1, "newReadyReplicas": 1},
    {"name": "router",  "oldReplicas": 4,  "oldReadyReplicas": 4,  "newReplicas": 1, "newReadyReplicas": 1}
  ],
  "pauseStartTime": "2026-03-20T10:30:00Z"
}
```

### Check the RBG condition

```bash
kubectl get rbg my-inference -o jsonpath='{.status.conditions}' | jq '.[] | select(.type=="BlueGreenInProgress")'
```

### List both active and preview RoleInstanceSets

```bash
kubectl get ris -l rbg.workloads.x-k8s.io/group-name=my-inference
```

During a rollout you will see both the active and preview RoleInstanceSets:

```
NAME                          REPLICAS   READY   AGE
my-inference-prefill          10         10      1h
my-inference-prefill-preview  1          1       5m
my-inference-decode           10         10      1h
my-inference-decode-preview   1          1       5m
my-inference-router           4          4       1h
my-inference-router-preview   1          1       5m
```

## Promoting to the Next Step

### Manual promotion

Promote to a specific step by setting the promote annotation:

```bash
# Promote to step 1
kubectl annotate rbg my-inference \
  rbg.workloads.x-k8s.io/blue-green-promote=1

# Promote to step 2
kubectl annotate rbg my-inference \
  rbg.workloads.x-k8s.io/blue-green-promote=2 --overwrite

# Promote to the final step (complete the rollout)
kubectl annotate rbg my-inference \
  rbg.workloads.x-k8s.io/blue-green-promote=full --overwrite
```

The annotation value is the **target step index** (zero-based). Setting it to `full` jumps
to the last step.

After promotion, the controller:

1. Scales up new-gen replicas to the target step's `newCapacity`
2. Waits for all new-gen pods to be ready across all roles
3. Updates traffic weights on the HTTPRoute / VirtualService
4. Waits `scaleDownDelaySeconds` for in-flight requests to drain
5. Scales down old-gen replicas to the target step's `oldCapacity`
6. If the step has a `pause` field, enters the `Paused` phase again

### Auto-promotion with duration

If a step specifies `pause.duration`, the controller automatically promotes to the next step
after the duration elapses. This is useful for soak testing:

```yaml
steps:
- newCapacity: "50%"
  trafficWeight: 50
  pause:
    duration: 10m   # auto-promote after 10 minutes
```

An empty `pause: {}` (no duration) always waits for manual promotion, regardless of the
`promotionPolicy` setting.

## Rollback

Rollback can be triggered at **any point** during a blue-green rollout. It is nearly instant
because old-gen pods are still running.

```bash
kubectl annotate rbg my-inference \
  rbg.workloads.x-k8s.io/blue-green-rollback=true
```

The rollback process:

1. Traffic weight is set to 0% for new-gen (instant -- all traffic goes to old-gen)
2. New-gen replicas are scaled to 0
3. Old-gen replicas are restored to the full desired count
4. Preview RoleInstanceSets are deleted
5. The rollback annotation is removed automatically
6. Phase is set to `Completed`

### Rollback vs re-deploy

After a rollback, the RBG spec still contains the new image versions. To deploy again,
either:

- Update the spec to a different version (triggers a new rollout), or
- Remove and re-apply the CoordinatedPolicy to reset the rollout state

## Configuration Reference

### BlueGreenCoordinationStrategy

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `steps` | `[]BlueGreenStep` | (required) | Progressive rollout steps |
| `trafficRouting` | `TrafficRouting` | nil | Traffic routing mechanism |
| `scaleDownDelaySeconds` | `int32` | 30 | Drain delay before scaling down old-gen |
| `promotionPolicy` | `Manual` or `Auto` | `Manual` | How steps advance |

### BlueGreenStep

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `newCapacity` | IntOrString | (required) | Fraction of desired replicas for new-gen. `"10%"` or `3` |
| `oldCapacity` | IntOrString | `100% - newCapacity` | Fraction of desired replicas for old-gen |
| `trafficWeight` | int32 (0-100) | (required) | Percent of traffic to new-gen |
| `pause` | `BlueGreenPause` | nil | If set, pause at this step |

### BlueGreenPause

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `duration` | `metav1.Duration` | nil | Auto-promote after this duration. If nil, waits for manual promotion |

### TrafficRouting

| Field | Type | Description |
|-------|------|-------------|
| `gateway.httpRouteName` | string | Name of the Gateway API HTTPRoute to manage |
| `istio.virtualServiceName` | string | Name of the Istio VirtualService to manage |

### Annotations

| Annotation | Value | Description |
|------------|-------|-------------|
| `rbg.workloads.x-k8s.io/blue-green-promote` | step index or `"full"` | Trigger promotion to a specific step |
| `rbg.workloads.x-k8s.io/blue-green-rollback` | `"true"` | Trigger rollback to old-gen |

### Labels (on RoleInstanceSets)

| Label | Values | Description |
|-------|--------|-------------|
| `rbg.workloads.x-k8s.io/blue-green-generation` | `active` / `preview` | Distinguishes old-gen and new-gen |
| `rbg.workloads.x-k8s.io/blue-green-revision` | revision hash | Revision hash for the generation |

### Rollout Phases

| Phase | Description |
|-------|-------------|
| `Progressing` | Scaling up new-gen, waiting for pods to be ready |
| `ScalingDown` | Traffic shifted, scaling down old-gen |
| `Paused` | Waiting for manual promotion or auto-promotion timer |
| `Promoting` | Final step completed, promoting preview to active |
| `RollingBack` | Rollback in progress |
| `Completed` | Rollout finished (or rolled back) |

## Resource Efficiency with Progressive Steps

Running two full copies of a GPU workload is expensive. Use progressive steps to maintain
approximately 100% total capacity throughout the migration:

```yaml
steps:
# Step 0: 10% new + 100% old = 110% total (brief surge for validation)
- newCapacity: "10%"
  oldCapacity: "100%"
  trafficWeight: 10
  pause: {}

# Step 1: 50% new + 50% old = 100% total
- newCapacity: "50%"
  oldCapacity: "50%"
  trafficWeight: 50
  pause: {}

# Step 2: 80% new + 20% old = 100% total
- newCapacity: "80%"
  oldCapacity: "20%"
  trafficWeight: 80
  pause: {}

# Step 3: 100% new + 0% old = 100% total
- newCapacity: "100%"
  oldCapacity: "0%"
  trafficWeight: 100
```

For a deployment with 10 prefill + 10 decode + 4 router:

| Step | Prefill (old/new) | Decode (old/new) | Router (old/new) | Traffic |
|------|-------------------|------------------|------------------|---------|
| 0 | 10/1 | 10/1 | 4/1 | 10% new |
| 1 | 5/5 | 5/5 | 2/2 | 50% new |
| 2 | 2/8 | 2/8 | 1/3 | 80% new |
| 3 | 0/10 | 0/10 | 0/4 | 100% new |

## Walkthrough: Full Blue-Green Lifecycle

```
                 +-----------+
                 |  v1 (10)  |  all traffic
                 +-----------+
                       |
              Update image to v2
                       |
                       v
    Step 0: +--------+  +--------+
            | v1 (10)|  | v2 (1) |  10% traffic to v2
            +--------+  +--------+
                       |
            kubectl annotate ... promote=1
                       |
                       v
    Step 1: +--------+  +--------+
            | v1 (5) |  | v2 (5) |  50% traffic to v2
            +--------+  +--------+
                       |
              (auto-promote after 10m)
                       |
                       v
    Step 2: +--------+  +--------+
            | v1 (2) |  | v2 (8) |  80% traffic to v2
            +--------+  +--------+
                       |
            kubectl annotate ... promote=full
                       |
                       v
    Step 3: +--------+  +--------+
            |  gone  |  | v2(10) |  100% traffic to v2
            +--------+  +--------+
                       |
                  Completed
                       |
                       v
                 +-----------+
                 |  v2 (10)  |  all traffic (v2 is now active)
                 +-----------+
```

## Interaction with Other Features

| Feature | Behavior During Blue-Green |
|---------|---------------------------|
| Rolling Update | Disabled for roles in a BlueGreen coordination group |
| CoordinatedPolicy Scaling | Operates on the active generation only |
| Dependencies | Respected when creating new-gen RoleInstanceSets |
| In-place Update | Not used (separate pods are created for new-gen) |
| HPA / ScalingAdapter | Operates on the active generation |
| Gang Scheduling | Each generation gets its own PodGroup |
