package bluegreen

import (
	"context"
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	workloadsv1alpha2 "sigs.k8s.io/rbgs/api/workloads/v1alpha2"
)

// TrafficReconciler manages traffic routing updates for blue-green deployments.
type TrafficReconciler struct {
	client client.Client
}

// NewTrafficReconciler creates a new TrafficReconciler.
func NewTrafficReconciler(c client.Client) *TrafficReconciler {
	return &TrafficReconciler{client: c}
}

// UpdateTrafficWeight updates the traffic routing resource to reflect the desired weight split.
// newWeight is the percentage of traffic for the new (preview) generation (0-100).
func (tr *TrafficReconciler) UpdateTrafficWeight(
	ctx context.Context,
	namespace string,
	routing *workloadsv1alpha2.TrafficRouting,
	newWeight int32,
) error {
	if routing == nil {
		return nil
	}

	oldWeight := int64(100 - newWeight)
	nw := int64(newWeight)

	if routing.Gateway != nil {
		return tr.updateHTTPRouteWeight(ctx, namespace, routing.Gateway.HTTPRouteName, oldWeight, nw)
	}
	if routing.Istio != nil {
		return tr.updateVirtualServiceWeight(ctx, namespace, routing.Istio.VirtualServiceName, oldWeight, nw)
	}
	return nil
}

func (tr *TrafficReconciler) updateHTTPRouteWeight(
	ctx context.Context,
	namespace, name string,
	oldWeight, newWeight int64,
) error {
	httpRoute := &unstructured.Unstructured{}
	httpRoute.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "gateway.networking.k8s.io",
		Version: "v1",
		Kind:    "HTTPRoute",
	})

	if err := tr.client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, httpRoute); err != nil {
		return fmt.Errorf("getting HTTPRoute %s/%s: %w", namespace, name, err)
	}

	rules, found, err := unstructured.NestedSlice(httpRoute.Object, "spec", "rules")
	if err != nil || !found || len(rules) == 0 {
		return fmt.Errorf("HTTPRoute %s/%s has no rules", namespace, name)
	}

	for i, rule := range rules {
		ruleMap, ok := rule.(map[string]interface{})
		if !ok {
			continue
		}
		backendRefs, found, err := unstructured.NestedSlice(ruleMap, "backendRefs")
		if err != nil || !found || len(backendRefs) < 2 {
			continue
		}

		// Update weights: first backend = old-gen, second backend = new-gen
		for j, ref := range backendRefs {
			refMap, ok := ref.(map[string]interface{})
			if !ok {
				continue
			}
			switch j {
			case 0:
				refMap["weight"] = oldWeight
			case 1:
				refMap["weight"] = newWeight
			}
			backendRefs[j] = refMap
		}

		if err := unstructured.SetNestedSlice(ruleMap, backendRefs, "backendRefs"); err != nil {
			return fmt.Errorf("setting backendRefs: %w", err)
		}
		rules[i] = ruleMap
	}

	if err := unstructured.SetNestedSlice(httpRoute.Object, rules, "spec", "rules"); err != nil {
		return fmt.Errorf("setting rules: %w", err)
	}

	return tr.client.Update(ctx, httpRoute)
}

func (tr *TrafficReconciler) updateVirtualServiceWeight(
	ctx context.Context,
	namespace, name string,
	oldWeight, newWeight int64,
) error {
	vs := &unstructured.Unstructured{}
	vs.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "networking.istio.io",
		Version: "v1beta1",
		Kind:    "VirtualService",
	})

	if err := tr.client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, vs); err != nil {
		return fmt.Errorf("getting VirtualService %s/%s: %w", namespace, name, err)
	}

	http, found, err := unstructured.NestedSlice(vs.Object, "spec", "http")
	if err != nil || !found || len(http) == 0 {
		return fmt.Errorf("VirtualService %s/%s has no http routes", namespace, name)
	}

	for i, route := range http {
		routeMap, ok := route.(map[string]interface{})
		if !ok {
			continue
		}
		routeDests, found, err := unstructured.NestedSlice(routeMap, "route")
		if err != nil || !found || len(routeDests) < 2 {
			continue
		}

		for j, dest := range routeDests {
			destMap, ok := dest.(map[string]interface{})
			if !ok {
				continue
			}
			switch j {
			case 0:
				destMap["weight"] = oldWeight
			case 1:
				destMap["weight"] = newWeight
			}
			routeDests[j] = destMap
		}

		if err := unstructured.SetNestedSlice(routeMap, routeDests, "route"); err != nil {
			return fmt.Errorf("setting route destinations: %w", err)
		}
		http[i] = routeMap
	}

	if err := unstructured.SetNestedSlice(vs.Object, http, "spec", "http"); err != nil {
		return fmt.Errorf("setting http routes: %w", err)
	}

	return tr.client.Update(ctx, vs)
}

// GetCurrentTrafficWeight reads the current new-gen weight from the traffic routing resource.
func (tr *TrafficReconciler) GetCurrentTrafficWeight(
	ctx context.Context,
	namespace string,
	routing *workloadsv1alpha2.TrafficRouting,
) (int32, error) {
	if routing == nil {
		return 0, nil
	}

	if routing.Gateway != nil {
		return tr.getHTTPRouteNewWeight(ctx, namespace, routing.Gateway.HTTPRouteName)
	}
	if routing.Istio != nil {
		return tr.getVirtualServiceNewWeight(ctx, namespace, routing.Istio.VirtualServiceName)
	}
	return 0, nil
}

func (tr *TrafficReconciler) getHTTPRouteNewWeight(ctx context.Context, namespace, name string) (int32, error) {
	httpRoute := &unstructured.Unstructured{}
	httpRoute.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "gateway.networking.k8s.io",
		Version: "v1",
		Kind:    "HTTPRoute",
	})

	if err := tr.client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, httpRoute); err != nil {
		return 0, err
	}

	rules, found, err := unstructured.NestedSlice(httpRoute.Object, "spec", "rules")
	if err != nil || !found || len(rules) == 0 {
		return 0, nil
	}

	ruleMap, ok := rules[0].(map[string]interface{})
	if !ok {
		return 0, nil
	}
	backendRefs, found, err := unstructured.NestedSlice(ruleMap, "backendRefs")
	if err != nil || !found || len(backendRefs) < 2 {
		return 0, nil
	}

	// Second backend = new-gen
	refMap, ok := backendRefs[1].(map[string]interface{})
	if !ok {
		return 0, nil
	}
	weight, err := getInt64(refMap, "weight")
	if err != nil {
		return 0, nil
	}
	return int32(weight), nil
}

func (tr *TrafficReconciler) getVirtualServiceNewWeight(ctx context.Context, namespace, name string) (int32, error) {
	vs := &unstructured.Unstructured{}
	vs.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "networking.istio.io",
		Version: "v1beta1",
		Kind:    "VirtualService",
	})

	if err := tr.client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, vs); err != nil {
		return 0, err
	}

	http, found, err := unstructured.NestedSlice(vs.Object, "spec", "http")
	if err != nil || !found || len(http) == 0 {
		return 0, nil
	}

	routeMap, ok := http[0].(map[string]interface{})
	if !ok {
		return 0, nil
	}
	routeDests, found, err := unstructured.NestedSlice(routeMap, "route")
	if err != nil || !found || len(routeDests) < 2 {
		return 0, nil
	}

	destMap, ok := routeDests[1].(map[string]interface{})
	if !ok {
		return 0, nil
	}
	weight, err := getInt64(destMap, "weight")
	if err != nil {
		return 0, nil
	}
	return int32(weight), nil
}

func getInt64(m map[string]interface{}, key string) (int64, error) {
	val, ok := m[key]
	if !ok {
		return 0, fmt.Errorf("key %s not found", key)
	}
	switch v := val.(type) {
	case int64:
		return v, nil
	case float64:
		return int64(v), nil
	case json.Number:
		return v.Int64()
	default:
		return 0, fmt.Errorf("unsupported type %T for key %s", val, key)
	}
}
