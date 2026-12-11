package provider

import (
	"bytes"

	"github.com/BurntSushi/toml"

	tidbcorev1 "github.com/pingcap/tidb-operator/api/v2/core/v1alpha1"
)

const pdLocationLabelsAnnotation = "tidb.openeverest.io/pd-location-labels"

var defaultPDLocationLabels = []string{"region", "zone", "host"}

// addPDLocationLabels lets PD learn failure domains from TiDB Operator, which
// copies the corresponding node labels onto TiKV stores. The Cluster records
// whether this behavior was enabled at creation so provider upgrades do not
// rewrite the PD config of existing Instances.
func addPDLocationLabels(cluster *tidbcorev1.Cluster, group *tidbcorev1.PDGroup) {
	labels := splitNames(cluster.Annotations[pdLocationLabelsAnnotation])
	if len(labels) == 0 || hasPDLocationLabels(string(group.Spec.Template.Spec.Config)) {
		return
	}
	group.Spec.Template.Spec.Config = tidbcorev1.ConfigFile(withPDLocationLabels(string(group.Spec.Template.Spec.Config), labels))
}

func hasPDLocationLabels(config string) bool {
	var cfg map[string]any
	if _, err := toml.Decode(config, &cfg); err != nil {
		return false
	}
	return hasKey(cfg, []string{"replication", "location-labels"})
}

func withPDLocationLabels(config string, labels []string) string {
	cfg := map[string]any{}
	if _, err := toml.Decode(config, &cfg); err != nil {
		return config
	}
	replication, ok := cfg["replication"].(map[string]any)
	if !ok {
		if _, exists := cfg["replication"]; exists {
			return config
		}
		replication = map[string]any{}
		cfg["replication"] = replication
	}
	replication["location-labels"] = labels

	var out bytes.Buffer
	encoder := toml.NewEncoder(&out)
	encoder.Indent = ""
	if err := encoder.Encode(cfg); err != nil {
		return config
	}
	return out.String()
}
