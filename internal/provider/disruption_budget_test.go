package provider

import (
	"context"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	tidbcorev1 "github.com/pingcap/tidb-operator/api/v2/core/v1alpha1"

	"github.com/openeverest/provider-tidb/internal/common"
)

func TestBuildPodDisruptionBudget(t *testing.T) {
	in := testInstance(testVersion)
	c := controller.NewContext(context.Background(), fake.NewClientBuilder().Build(), in, common.ProviderName)

	zero, one, two, five := int32(0), int32(1), int32(2), int32(5)
	tests := []struct {
		name      string
		component string
		replicas  *int32
		enabled   bool
		want      bool
	}{
		{name: "zero replicas", component: common.ComponentTiProxy, replicas: &zero, enabled: true},
		{name: "one replica", component: common.ComponentTiDB, replicas: &one, enabled: true},
		{name: "two replicas", component: common.ComponentTiDB, replicas: &two, enabled: true, want: true},
		{name: "five replicas", component: common.ComponentTiKV, replicas: &five, enabled: true, want: true},
		{name: "disabled component", component: common.ComponentTiFlash, replicas: &five, enabled: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := in.Spec.Components[tt.component]
			spec.Replicas = tt.replicas
			pdb, wanted := buildPodDisruptionBudget(c, componentReplicas{
				name: tt.component, spec: spec, fallback: 3, enabled: tt.enabled,
			})
			if wanted != tt.want {
				t.Fatalf("wanted = %v, want %v", wanted, tt.want)
			}
			if !wanted {
				return
			}
			if pdb.Name != podDisruptionBudgetName(in.Name, tt.component) {
				t.Errorf("name = %q, want %q", pdb.Name, podDisruptionBudgetName(in.Name, tt.component))
			}
			if pdb.Spec.MinAvailable == nil || int32(pdb.Spec.MinAvailable.IntValue()) != *tt.replicas-1 {
				t.Errorf("minAvailable = %v, want %d", pdb.Spec.MinAvailable, *tt.replicas-1)
			}
			selector := pdb.Spec.Selector.MatchLabels
			if selector[tidbcorev1.LabelKeyCluster] != in.Name || selector[controller.ComponentLabel] != tt.component {
				t.Errorf("selector = %v, want cluster %q component %q", selector, in.Name, tt.component)
			}
		})
	}
}

func TestPodDisruptionBudgetAppliesWhenComponentUsesDefaultReplicas(t *testing.T) {
	in := testInstance(testVersion)
	tidb := in.Spec.Components[common.ComponentTiDB]
	tidb.Replicas = nil
	in.Spec.Components[common.ComponentTiDB] = tidb
	c := controller.NewContext(context.Background(), fake.NewClientBuilder().Build(), in, common.ProviderName)

	pdb, wanted := buildPodDisruptionBudget(c, componentReplicas{
		name: common.ComponentTiDB, spec: tidb, fallback: defaultTiDBReplicas, enabled: true,
	})
	if !wanted {
		t.Fatal("default two-replica TiDB has no disruption budget")
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 1 {
		t.Errorf("minAvailable = %v, want 1", pdb.Spec.MinAvailable)
	}
}
