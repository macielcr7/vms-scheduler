package coordination

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"
)

func TestJobLeaseName(t *testing.T) {
	got := JobLeaseName("VMS_SCHEDULER_JOBS", "reconcile_conversion")
	want := "vms-scheduler-jobs-reconcile-conversion"
	if got != want {
		t.Fatalf("JobLeaseName() = %q, want %q", got, want)
	}
}

func TestLeaseHandoffWaitsForLeaderDrain(t *testing.T) {
	client := fake.NewSimpleClientset()
	first := testLeaseElection(client, "first")
	second := testLeaseElection(client, "second")
	started := make(chan struct{})
	draining := make(chan struct{})
	finish := make(chan struct{})
	finishDrain := sync.OnceFunc(func() { close(finish) })
	t.Cleanup(finishDrain)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- first.Run(firstCtx, func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(draining)
			<-finish
			return ctx.Err()
		})
	}()
	awaitLeadership(t, started)
	cancelFirst()
	awaitLeadership(t, draining)

	secondCtx, cancelSecond := context.WithCancel(t.Context())
	defer cancelSecond()
	secondStarted := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- second.Run(secondCtx, func(ctx context.Context) error {
			close(secondStarted)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-secondStarted:
		t.Fatal("the second replica started while the first was draining")
	case err := <-firstDone:
		t.Fatalf("the first election returned before its callback: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	lease, err := client.CoordinationV1().Leases(first.namespace).Get(t.Context(), first.leaseName, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != first.identity {
		t.Fatalf("the draining leader lost its reservation: %v, %v", lease, err)
	}
	finishDrain()
	checkElectionExit(t, firstDone)
	awaitLeadership(t, secondStarted)
	cancelSecond()
	checkElectionExit(t, secondDone)
}

func TestLeaseRenewalFailureCancelsWorkAndLeavesLeaseToExpire(t *testing.T) {
	client := fake.NewSimpleClientset()
	leader := testLeaseElection(client, "leader")
	var denied atomic.Bool
	var cleared atomic.Bool
	client.PrependReactor("update", "leases", func(action kubetesting.Action) (bool, runtime.Object, error) {
		lease := action.(kubetesting.UpdateAction).GetObject().(*coordinationv1.Lease)
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" {
			cleared.Store(true)
		}
		if denied.Load() {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, lease.Name, errors.New("renewal denied"))
		}
		return false, nil, nil
	})
	started := make(chan struct{})
	canceled := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- leader.Run(t.Context(), func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return ctx.Err()
		})
	}()
	awaitLeadership(t, started)
	denied.Store(true)
	awaitLeadership(t, canceled)
	checkElectionExit(t, done)
	if cleared.Load() {
		t.Fatal("the election attempted to clear a lease after renewal failed")
	}
}

func testLeaseElection(client *fake.Clientset, identity string) *KubernetesLeaseElection {
	return &KubernetesLeaseElection{
		logger: slog.Default(), leaseName: "scheduler", namespace: "default", identity: identity,
		leaseDuration: 3 * time.Second, renewDeadline: 600 * time.Millisecond, retryPeriod: 80 * time.Millisecond,
		clientset: client,
	}
}

func awaitLeadership(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("leadership signal timed out")
	}
}

func checkElectionExit(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("election did not stop")
	}
}
