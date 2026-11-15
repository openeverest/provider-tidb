package provider

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller/validationtest"

	tidbcorev1 "github.com/pingcap/tidb-operator/api/v2/core/v1alpha1"

	"github.com/openeverest/provider-tidb/internal/common"
)

const (
	providerSpecPath = "../../charts/provider-tidb/generated/provider-spec.yaml"
	instanceFixture  = "../../examples/instance-simple.yaml"
)

func stoppedInstance(stopped bool) *corev1alpha1.Instance {
	in := testInstance("8.5.2")
	if stopped {
		in.Spec.Lifecycle = &corev1alpha1.InstanceLifecycleSpec{
			RunPolicy: corev1alpha1.InstanceLifecycleRunPolicyStopped,
		}
	} else {
		in.Spec.Lifecycle = &corev1alpha1.InstanceLifecycleSpec{
			RunPolicy: corev1alpha1.InstanceLifecycleRunPolicyRunning,
		}
	}
	return in
}

// The suspend action is rendered only while a stop is requested, so on start
// server-side apply removes it and TiDB Operator starts the pods.
func TestApplyStop(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   *corev1alpha1.Instance
		want bool
	}{
		{name: "not requested", in: testInstance("8.5.2")},
		{name: "stopped", in: stoppedInstance(true), want: true},
		{name: "running", in: stoppedInstance(false)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &tidbcorev1.Cluster{}
			applyStop(validationContext(t, tt.in), cluster)
			got := cluster.Spec.SuspendAction != nil && cluster.Spec.SuspendAction.SuspendCompute
			if got != tt.want {
				t.Errorf("suspendCompute = %v, want %v", got, tt.want)
			}
		})
	}
}

func suspendingCluster(status metav1.ConditionStatus, observed int64) *tidbcorev1.Cluster {
	cluster := testCluster()
	cluster.Generation = 2
	cluster.Spec.SuspendAction = &tidbcorev1.SuspendAction{SuspendCompute: true}
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type: tidbcorev1.ClusterCondSuspended, Status: status, ObservedGeneration: observed,
		Reason: tidbcorev1.ClusterSuspendReason, Message: "Cluster is suspending",
	})
	return cluster
}

func tiproxyGroup(suspended bool) *tidbcorev1.TiProxyGroup {
	group := &tidbcorev1.TiProxyGroup{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: testNamespace}}
	status := metav1.ConditionFalse
	if suspended {
		status = metav1.ConditionTrue
	}
	group.Status.Conditions = []metav1.Condition{{Type: tidbcorev1.CondSuspended, Status: status, Reason: tidbcorev1.ReasonSuspending}}
	return group
}

func TestStatusWhileStopped(t *testing.T) {
	notApplied := testCluster()
	for _, tt := range []struct {
		name    string
		objs    []client.Object
		reason  string
		message string
	}{
		{name: "no cluster", reason: corev1alpha1.ReasonStopping},
		{name: "action not applied yet", objs: []client.Object{notApplied}, reason: corev1alpha1.ReasonStopping},
		{name: "condition not observed yet", objs: []client.Object{suspendingCluster(metav1.ConditionTrue, 1)},
			reason: corev1alpha1.ReasonStopping},
		{name: "pods stopping", objs: []client.Object{suspendingCluster(metav1.ConditionFalse, 2)},
			reason: corev1alpha1.ReasonStopping, message: "TiDB Operator: Cluster is suspending"},
		{name: "stopped", objs: []client.Object{suspendingCluster(metav1.ConditionTrue, 2)},
			reason: corev1alpha1.ReasonStopped},
		{name: "tiproxy still running", objs: []client.Object{suspendingCluster(metav1.ConditionTrue, 2), tiproxyGroup(false)},
			reason: corev1alpha1.ReasonStopping, message: "waiting for the TiProxy pods to stop"},
		{name: "tiproxy stopped", objs: []client.Object{suspendingCluster(metav1.ConditionTrue, 2), tiproxyGroup(true)},
			reason: corev1alpha1.ReasonStopped},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := StatusTiDB(validationContext(t, stoppedInstance(true), tt.objs...))
			if err != nil {
				t.Fatal(err)
			}
			if got.Reason != tt.reason || (tt.message != "" && got.Message != tt.message) {
				t.Errorf("status = %+v, want reason %s message %q", got, tt.reason, tt.message)
			}
		})
	}
}

// The runtime rejects other spec changes in the update that stops or starts an
// Instance and while it is stopped, once the Provider declares stop support.
func TestValidateStop(t *testing.T) {
	v := validationtest.New(t, New(), providerSpecPath)
	stop := func(stopped bool) func(*corev1alpha1.Instance) {
		return func(in *corev1alpha1.Instance) {
			policy := corev1alpha1.InstanceLifecycleRunPolicyRunning
			if stopped {
				policy = corev1alpha1.InstanceLifecycleRunPolicyStopped
			}
			in.Spec.Lifecycle = &corev1alpha1.InstanceLifecycleSpec{RunPolicy: policy}
		}
	}
	scaleTiDB := func(in *corev1alpha1.Instance) {
		tidb := in.Spec.Components[common.ComponentTiDB]
		tidb.Replicas = ptr.To(*tidb.Replicas + 1)
		in.Spec.Components[common.ComponentTiDB] = tidb
	}
	type change = []func(*corev1alpha1.Instance)
	for _, tt := range []struct {
		name    string
		old     change
		updated change
		wantErr bool
	}{
		{name: "stop", updated: change{stop(true)}},
		{name: "stop with another change", updated: change{stop(true), scaleTiDB}, wantErr: true},
		{name: "change while stopped", old: change{stop(true)}, updated: change{scaleTiDB}, wantErr: true},
		{name: "start", old: change{stop(true)}, updated: change{stop(false)}},
		{name: "start with another change", old: change{stop(true)}, updated: change{stop(false), scaleTiDB}, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := validationtest.Load(t, instanceFixture)
			for _, f := range tt.old {
				f(old)
			}
			if got := v.Run(old, nil); len(got.Errors) > 0 {
				t.Fatalf("fixture is invalid: %v", got.Errors)
			}
			updated := old.DeepCopy()
			for _, f := range tt.updated {
				f(updated)
			}
			if got := v.Run(updated, old); (len(got.Errors) > 0) != tt.wantErr {
				t.Errorf("errors = %v, want error: %v", got.Errors, tt.wantErr)
			}
		})
	}
}
