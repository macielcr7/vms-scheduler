package endpointslice

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	routingservice "github.com/macielcr7/vms-scheduler/internal/application/service/routing"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

const defaultClusterDomain = "cluster.local"

type Discovery struct {
	informer    cache.SharedIndexInformer
	clusterName string
	namespace   string
	serviceName string
	portName    string

	mu      sync.RWMutex
	targets []routingservice.EngineTarget
}

func New(ctx context.Context, namespace, serviceName, portName string, resync time.Duration) (*Discovery, error) {
	cfg, err := buildRestConfig()
	if err != nil {
		return nil, err
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	return NewWithClient(ctx, clientset, namespace, serviceName, portName, resync), nil
}

func NewWithClient(ctx context.Context, clientset kubernetes.Interface, namespace, serviceName, portName string, resync time.Duration) *Discovery {
	if namespace == "" {
		namespace = "default"
	}
	if portName == "" {
		portName = "grpc"
	}

	tweak := func(opts *metav1.ListOptions) {
		opts.LabelSelector = labels.Set{
			discoveryv1.LabelServiceName: serviceName,
		}.AsSelector().String()
		opts.FieldSelector = fields.Everything().String()
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		clientset,
		resync,
		informers.WithNamespace(namespace),
		informers.WithTweakListOptions(tweak),
	)
	informer := factory.Discovery().V1().EndpointSlices().Informer()

	d := &Discovery{
		informer:    informer,
		clusterName: clusterDomain(),
		namespace:   namespace,
		serviceName: serviceName,
		portName:    portName,
	}
	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(any) { d.rebuildTargets() },
		UpdateFunc: func(any, any) {
			d.rebuildTargets()
		},
		DeleteFunc: func(any) { d.rebuildTargets() },
	})

	go informer.Run(ctx.Done())
	go func() {
		if cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
			d.rebuildTargets()
		}
	}()

	return d
}

func (d *Discovery) ListReady(context.Context) ([]routingservice.EngineTarget, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]routingservice.EngineTarget, len(d.targets))
	copy(out, d.targets)
	return out, nil
}

func (d *Discovery) rebuildTargets() {
	items := d.informer.GetStore().List()
	targets := make([]routingservice.EngineTarget, 0)
	seen := make(map[string]struct{})

	for _, item := range items {
		slice, ok := item.(*discoveryv1.EndpointSlice)
		if !ok || slice == nil {
			continue
		}
		targets = append(targets, extractTargets(slice, d.namespace, d.serviceName, d.portName, d.clusterName, seen)...)
	}

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].EngineID < targets[j].EngineID
	})

	d.mu.Lock()
	d.targets = targets
	d.mu.Unlock()
}

func extractTargets(slice *discoveryv1.EndpointSlice, namespace, serviceName, portName, clusterName string, seen map[string]struct{}) []routingservice.EngineTarget {
	port, ok := extractPort(slice.Ports, portName)
	if !ok || port == 0 {
		return nil
	}

	out := make([]routingservice.EngineTarget, 0)
	for _, endpoint := range slice.Endpoints {
		if endpoint.Conditions.Ready != nil && !*endpoint.Conditions.Ready {
			continue
		}
		if len(endpoint.Addresses) == 0 {
			continue
		}

		engineID, podName := endpointIdentity(endpoint)
		if engineID == "" {
			engineID = endpoint.Addresses[0]
		}
		if _, exists := seen[engineID]; exists {
			continue
		}

		addr := endpointAddress(endpoint, namespace, serviceName, clusterName, port)
		if addr == "" {
			continue
		}

		target := routingservice.EngineTarget{
			EngineID: engineID,
			Addr:     addr,
			PodName:  podName,
		}
		if endpoint.Zone != nil {
			target.Zone = strings.TrimSpace(*endpoint.Zone)
		}

		seen[engineID] = struct{}{}
		out = append(out, target)
	}

	return out
}

func extractPort(ports []discoveryv1.EndpointPort, portName string) (int32, bool) {
	for _, port := range ports {
		if port.Port == nil {
			continue
		}
		if port.Name != nil && *port.Name == portName {
			return *port.Port, true
		}
	}
	for _, port := range ports {
		if port.Port != nil {
			return *port.Port, true
		}
	}
	return 0, false
}

func endpointIdentity(endpoint discoveryv1.Endpoint) (engineID, podName string) {
	if endpoint.Hostname != nil && strings.TrimSpace(*endpoint.Hostname) != "" {
		name := strings.TrimSpace(*endpoint.Hostname)
		return name, name
	}
	if endpoint.TargetRef != nil && strings.TrimSpace(endpoint.TargetRef.Name) != "" {
		name := strings.TrimSpace(endpoint.TargetRef.Name)
		return name, name
	}
	return "", ""
}

func endpointAddress(endpoint discoveryv1.Endpoint, namespace, serviceName, clusterName string, port int32) string {
	if endpoint.Hostname != nil && strings.TrimSpace(*endpoint.Hostname) != "" {
		return fmt.Sprintf("%s.%s.%s.svc.%s:%d", strings.TrimSpace(*endpoint.Hostname), serviceName, namespace, clusterName, port)
	}
	if endpoint.TargetRef != nil && strings.TrimSpace(endpoint.TargetRef.Name) != "" {
		return fmt.Sprintf("%s.%s.%s.svc.%s:%d", strings.TrimSpace(endpoint.TargetRef.Name), serviceName, namespace, clusterName, port)
	}
	if len(endpoint.Addresses) == 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", endpoint.Addresses[0], port)
}

func buildRestConfig() (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	kubeconfig := strings.TrimSpace(os.Getenv("KUBECONFIG"))
	if kubeconfig == "" {
		return nil, fmt.Errorf("kubernetes config not available")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("build kubeconfig: %w", err)
	}
	return cfg, nil
}

func clusterDomain() string {
	value := strings.TrimSpace(os.Getenv("CLUSTER_DOMAIN"))
	if value == "" {
		return defaultClusterDomain
	}
	return value
}

var _ routingservice.EngineDirectory = (*Discovery)(nil)
