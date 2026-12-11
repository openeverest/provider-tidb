package provider

import (
	"fmt"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	tidbcorev1 "github.com/pingcap/tidb-operator/api/v2/core/v1alpha1"

	"github.com/openeverest/provider-tidb/internal/common"
)

const disruptionBudgetSuffix = "-pdb"

type componentReplicas struct {
	name     string
	spec     corev1alpha1.ComponentSpec
	fallback int32
	enabled  bool
}

// syncPodDisruptionBudgets lets voluntary disruptions evict at most one pod
// of each replicated component at a time. Single-replica and disabled
// components deliberately have no PDB: otherwise their only pod could never
// be drained. The rolling update logic of TiDB Operator remains responsible
// for its own replacements and ordering.
func syncPodDisruptionBudgets(c *controller.Context, owner *tidbcorev1.Cluster) error {
	components := c.Instance().Spec.Components
	tiflash, tiflashEnabled := enabledTiFlash(components)
	tiproxy, tiproxyEnabled := enabledTiProxy(components)
	for _, component := range []componentReplicas{
		{name: common.ComponentPD, spec: components[common.ComponentPD], fallback: defaultPDReplicas, enabled: true},
		{name: common.ComponentTiKV, spec: components[common.ComponentTiKV], fallback: defaultTiKVReplicas, enabled: true},
		{name: common.ComponentTiDB, spec: components[common.ComponentTiDB], fallback: defaultTiDBReplicas, enabled: true},
		{name: common.ComponentTiFlash, spec: tiflash, fallback: defaultTiFlashReplicas, enabled: tiflashEnabled},
		{name: common.ComponentTiProxy, spec: tiproxy, fallback: defaultTiProxyReplicas, enabled: tiproxyEnabled},
	} {
		pdb, wanted := buildPodDisruptionBudget(c, component)
		if wanted {
			if err := applyOwnedByCluster(c, owner, pdb); err != nil {
				return fmt.Errorf("apply %s disruption budget: %w", component.name, err)
			}
			continue
		}
		existing := &policyv1.PodDisruptionBudget{}
		found, err := c.Exists(existing, podDisruptionBudgetName(c.Name(), component.name))
		if err != nil {
			return fmt.Errorf("get %s disruption budget: %w", component.name, err)
		}
		if found {
			if err := client.IgnoreNotFound(c.Delete(existing)); err != nil {
				return fmt.Errorf("delete %s disruption budget: %w", component.name, err)
			}
		}
	}
	return nil
}

func podDisruptionBudgetName(instance, component string) string {
	return instance + "-" + component + disruptionBudgetSuffix
}

func buildPodDisruptionBudget(c *controller.Context, component componentReplicas) (*policyv1.PodDisruptionBudget, bool) {
	replicas := int32(0)
	if component.enabled {
		replicas = *replicasOrDefault(component.spec.Replicas, component.fallback)
	}
	if replicas < 2 {
		return nil, false
	}
	labels := c.PodLabels(component.name)
	labels[tidbcorev1.LabelKeyCluster] = c.Name()
	minAvailable := intstr.FromInt32(replicas - 1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podDisruptionBudgetName(c.Name(), component.name),
			Namespace: c.Namespace(),
			Labels:    labels,
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector:     &metav1.LabelSelector{MatchLabels: labels},
		},
	}, true
}
