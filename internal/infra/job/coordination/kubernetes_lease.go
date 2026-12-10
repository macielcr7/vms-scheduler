package coordination

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/macielcr7/vms-scheduler/internal/config"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type KubernetesLeaseElection struct {
	logger        *slog.Logger
	leaseName     string
	namespace     string
	identity      string
	leaseDuration time.Duration
	renewDeadline time.Duration
	retryPeriod   time.Duration
	clientset     kubernetes.Interface
}

func NewKubernetesLeaseElection(cfg config.Config, logger *slog.Logger) (*KubernetesLeaseElection, error) {
	return NewKubernetesLeaseElectionForName(cfg, logger, cfg.LeaseName)
}

func NewKubernetesLeaseElectionForName(cfg config.Config, logger *slog.Logger, leaseName string) (*KubernetesLeaseElection, error) {
	restConfig, err := buildRestConfig()
	if err != nil {
		return nil, err
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	identity, err := schedulerIdentity(cfg.PodName)
	if err != nil {
		return nil, err
	}

	namespace := strings.TrimSpace(cfg.PodNamespace)
	if namespace == "" {
		namespace = "default"
	}

	return &KubernetesLeaseElection{
		logger:        useLogger(logger),
		leaseName:     normalizeLeaseName(leaseName),
		namespace:     namespace,
		identity:      identity,
		leaseDuration: cfg.LeaseDuration,
		renewDeadline: cfg.LeaseRenewDeadline,
		retryPeriod:   cfg.LeaseRetryPeriod,
		clientset:     clientset,
	}, nil
}

var invalidLeaseChars = regexp.MustCompile(`[^a-z0-9-]+`)

func JobLeaseName(base, job string) string {
	base = normalizeLeaseName(base)
	job = strings.ToLower(strings.TrimSpace(job))
	job = strings.ReplaceAll(job, "_", "-")
	job = invalidLeaseChars.ReplaceAllString(job, "-")
	job = strings.Trim(job, "-")
	if job == "" {
		job = "job"
	}
	leaseName := base + "-" + job
	if len(leaseName) > 253 {
		return leaseName[:253]
	}
	return leaseName
}

func normalizeLeaseName(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.ReplaceAll(value, "_", "-")
	value = invalidLeaseChars.ReplaceAllString(value, "-")
	value = strings.Trim(value, "-")
	if value == "" {
		return "vms-scheduler-jobs"
	}
	if len(value) > 253 {
		return value[:253]
	}
	return value
}

func (e *KubernetesLeaseElection) Run(ctx context.Context, onLeading func(context.Context) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      e.leaseName,
			Namespace: e.namespace,
		},
		Client: e.clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: e.identity,
		},
		Labels: map[string]string{
			"app": "vms-scheduler",
		},
	}

	var started atomic.Bool
	errCh := make(chan error, 1)

	leaderelection.RunOrDie(runCtx, leaderelection.LeaderElectionConfig{
		Lock:            lock,
		Name:            e.leaseName,
		LeaseDuration:   e.leaseDuration,
		RenewDeadline:   e.renewDeadline,
		RetryPeriod:     e.retryPeriod,
		ReleaseOnCancel: true,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leadCtx context.Context) {
				started.Store(true)
				e.logger.Info("scheduler leadership acquired",
					"event", "SCHEDULER_LEASE_ACQUIRED",
					"lease_name", e.leaseName,
					"namespace", e.namespace,
					"identity", e.identity,
				)
				if err := onLeading(leadCtx); err != nil && leadCtx.Err() == nil {
					select {
					case errCh <- err:
					default:
					}
					cancel()
				}
			},
			OnStoppedLeading: func() {
				if started.Load() {
					e.logger.Warn("scheduler leadership stopped",
						"event", "SCHEDULER_LEASE_RELEASED",
						"lease_name", e.leaseName,
						"namespace", e.namespace,
						"identity", e.identity,
					)
					return
				}
				e.logger.Info("scheduler leadership not acquired before stop",
					"event", "SCHEDULER_LEASE_STANDBY_STOPPED",
					"lease_name", e.leaseName,
					"namespace", e.namespace,
					"identity", e.identity,
				)
			},
			OnNewLeader: func(identity string) {
				identity = strings.TrimSpace(identity)
				if identity == "" || identity == e.identity {
					return
				}
				e.logger.Info("scheduler observed leader",
					"event", "SCHEDULER_LEASE_OBSERVED_LEADER",
					"lease_name", e.leaseName,
					"namespace", e.namespace,
					"identity", e.identity,
					"leader_identity", identity,
				)
			},
		},
	})

	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func schedulerIdentity(podName string) (string, error) {
	if value := strings.TrimSpace(podName); value != "" {
		return value, nil
	}
	value, err := os.Hostname()
	if err != nil {
		return "", fmt.Errorf("resolve scheduler identity: %w", err)
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("resolve scheduler identity: empty hostname")
	}
	return value, nil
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

var _ Election = (*KubernetesLeaseElection)(nil)
