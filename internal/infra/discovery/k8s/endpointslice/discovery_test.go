package endpointslice

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestExtractTargetsUsesHostnameAndReadyCondition(t *testing.T) {
	ready := true
	portName := "grpc"
	port := int32(50052)

	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "vms-engine"},
		Ports: []discoveryv1.EndpointPort{{
			Name: &portName,
			Port: &port,
		}},
		Endpoints: []discoveryv1.Endpoint{
			{
				Hostname:  ptr("vms-engine-0"),
				Addresses: []string{"10.0.0.10"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: &ready,
				},
				TargetRef: &corev1.ObjectReference{Name: "vms-engine-0"},
			},
			{
				Hostname:  ptr("vms-engine-1"),
				Addresses: []string{"10.0.0.11"},
				Conditions: discoveryv1.EndpointConditions{
					Ready: ptr(false),
				},
				TargetRef: &corev1.ObjectReference{Name: "vms-engine-1"},
			},
		},
	}

	targets := extractTargets(slice, "vms", "vms-engine-headless", "grpc", "cluster.local", map[string]struct{}{})
	if len(targets) != 1 {
		t.Fatalf("len(targets)=%d want 1", len(targets))
	}
	if targets[0].EngineID != "vms-engine-0" {
		t.Fatalf("EngineID=%q", targets[0].EngineID)
	}
	if targets[0].Addr != "vms-engine-0.vms-engine-headless.vms.svc.cluster.local:50052" {
		t.Fatalf("Addr=%q", targets[0].Addr)
	}
}

func ptr[T any](value T) *T { return &value }
