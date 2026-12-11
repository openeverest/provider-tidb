package provider

import (
	"strings"
	"testing"

	"github.com/BurntSushi/toml"

	tidbcorev1 "github.com/pingcap/tidb-operator/api/v2/core/v1alpha1"
)

func pdLocationLabels(t *testing.T, config string) []string {
	t.Helper()
	var decoded struct {
		Replication struct {
			Labels []string `toml:"location-labels"`
		} `toml:"replication"`
	}
	if _, err := toml.Decode(config, &decoded); err != nil {
		t.Fatalf("decode PD config: %v", err)
	}
	return decoded.Replication.Labels
}

func TestClusterRecordsPDLocationLabelsForNewInstancesOnly(t *testing.T) {
	c, _ := tlsContext(t, tlsMode("disabled"))
	cluster, err := buildCluster(c)
	if err != nil {
		t.Fatal(err)
	}
	if got := cluster.Annotations[pdLocationLabelsAnnotation]; got != strings.Join(defaultPDLocationLabels, ",") {
		t.Errorf("new cluster location labels = %q, want %q", got, strings.Join(defaultPDLocationLabels, ","))
	}

	existing := testCluster()
	c, _ = tlsContext(t, tlsMode("disabled"), existing)
	cluster, err = buildCluster(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cluster.Annotations[pdLocationLabelsAnnotation]; ok {
		t.Errorf("existing cluster without location labels gained annotation %v", cluster.Annotations)
	}
}

func TestAddPDLocationLabels(t *testing.T) {
	annotated := testCluster()
	annotated.Annotations = map[string]string{
		pdLocationLabelsAnnotation: strings.Join(defaultPDLocationLabels, ","),
	}
	tests := []struct {
		name    string
		cluster *tidbcorev1.Cluster
		config  string
		want    []string
	}{
		{
			name:    "new cluster gets the topology labels",
			cluster: annotated,
			config:  "[replication]\nmax-replicas = 1\n",
			want:    defaultPDLocationLabels,
		},
		{
			name:    "user labels win",
			cluster: annotated,
			config:  "[replication]\nlocation-labels = [\"rack\"]\n",
			want:    []string{"rack"},
		},
		{
			name:    "existing cluster is not changed",
			cluster: testCluster(),
			config:  "[replication]\nmax-replicas = 1\n",
		},
		{
			name:    "invalid user config is left to PD",
			cluster: annotated,
			config:  "[replication\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			group := &tidbcorev1.PDGroup{}
			group.Spec.Template.Spec.Config = tidbcorev1.ConfigFile(tt.config)
			addPDLocationLabels(tt.cluster, group)
			if tt.name == "invalid user config is left to PD" {
				if got := string(group.Spec.Template.Spec.Config); got != tt.config {
					t.Errorf("config = %q, want invalid input unchanged %q", got, tt.config)
				}
				return
			}
			got := pdLocationLabels(t, string(group.Spec.Template.Spec.Config))
			if strings.Join(got, ",") != strings.Join(tt.want, ",") {
				t.Errorf("location labels = %v, want %v", got, tt.want)
			}
		})
	}
}
