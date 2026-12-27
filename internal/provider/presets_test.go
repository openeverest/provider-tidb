package provider

import (
	"fmt"
	"os"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"

	corev1alpha1 "github.com/openeverest/openeverest/api/v2/core/v1alpha1"
)

// TestPresetsPinDefaultVersion keeps the chart's presets on the default version
// bundle: the UI shows an Instance's version from spec.version, which a preset
// fills in only when it pins one.
func TestPresetsPinDefaultVersion(t *testing.T) {
	var generated struct {
		Spec corev1alpha1.ProviderSpec `json:"spec"`
	}
	readYAML(t, "../../charts/provider-tidb/generated/provider-spec.yaml", &generated)
	var values struct {
		Presets []struct {
			Name string                                 `json:"name"`
			Spec corev1alpha1.ClusterInstancePresetSpec `json:"spec"`
		} `json:"presets"`
	}
	readYAML(t, "../../charts/provider-tidb/values.yaml", &values)

	want := generated.Spec.DefaultVersion
	if want == "" || len(values.Presets) == 0 {
		t.Fatalf("default version %q, %d presets: expected both to be set", want, len(values.Presets))
	}
	for _, p := range values.Presets {
		if p.Spec.Version != want {
			t.Errorf("preset %q pins version %q, want the default bundle %q", p.Name, p.Spec.Version, want)
		}
	}
}

// TestDefaultsAreNotDeprecated keeps new instances off deprecated versions:
// deprecated entries exist only for instances already running them.
func TestDefaultsAreNotDeprecated(t *testing.T) {
	var generated struct {
		Spec corev1alpha1.ProviderSpec `json:"spec"`
	}
	readYAML(t, "../../charts/provider-tidb/generated/provider-spec.yaml", &generated)
	spec := generated.Spec

	deprecated := func(typeName, version string) bool {
		for _, v := range spec.ComponentTypes[typeName].Versions {
			if v.Version == version {
				return v.Stage == corev1alpha1.ComponentVersionStageDeprecated
			}
		}
		t.Errorf("component type %q has no version %q", typeName, version)
		return false
	}
	for name, ct := range spec.ComponentTypes {
		if deprecated(name, ct.DefaultVersion) {
			t.Errorf("component type %q defaults to deprecated version %q", name, ct.DefaultVersion)
		}
	}
	var found bool
	for _, b := range spec.Versions {
		if b.Name != spec.DefaultVersion {
			continue
		}
		found = true
		for comp, version := range b.Components {
			if deprecated(spec.Components[comp].Type, version) {
				t.Errorf("default bundle %q pins %s to deprecated version %q", b.Name, comp, version)
			}
		}
	}
	if !found {
		t.Errorf("default bundle %q is not in the catalog", spec.DefaultVersion)
	}
}

func TestHAPresetsSpreadReplicatedComponents(t *testing.T) {
	var values struct {
		Presets []struct {
			Name string                                 `json:"name"`
			Spec corev1alpha1.ClusterInstancePresetSpec `json:"spec"`
		} `json:"presets"`
	}
	readYAML(t, "../../charts/provider-tidb/values.yaml", &values)

	for _, preset := range values.Presets {
		if preset.Name != "standard" && preset.Name != "analytics" {
			continue
		}
		for component, spec := range preset.Spec.Components {
			policy := spec.SchedulingPolicy
			if policy == nil || policy.TopologySpreadConstraints == nil {
				t.Errorf("preset %s component %s has no topology spread policy", preset.Name, component)
				continue
			}
			byKey := make(map[string]corev1.TopologySpreadConstraint)
			for _, constraint := range *policy.TopologySpreadConstraints {
				byKey[constraint.TopologyKey] = constraint
			}
			host, ok := byKey[corev1.LabelHostname]
			if !ok || host.MaxSkew != 1 {
				t.Errorf("preset %s component %s host spread = %+v, want maxSkew 1", preset.Name, component, host)
			}
			zone, ok := byKey[corev1.LabelTopologyZone]
			if !ok || zone.MaxSkew != 1 || zone.WhenUnsatisfiable != corev1.ScheduleAnyway {
				t.Errorf("preset %s component %s zone spread = %+v, want best-effort maxSkew 1", preset.Name, component, zone)
			}
			if component == "pd" || component == "tikv" || component == "tiflash" {
				if host.WhenUnsatisfiable != corev1.DoNotSchedule {
					t.Errorf("preset %s stateful component %s host spread = %+v, want DoNotSchedule", preset.Name, component, host)
				}
			}
		}
	}
}

func TestTiKVUIMemoryDefaultsPassValidation(t *testing.T) {
	var generated struct {
		Spec struct {
			UISchema map[string]any `json:"uiSchema"`
		} `json:"spec"`
	}
	readYAML(t, "../../charts/provider-tidb/generated/provider-spec.yaml", &generated)

	const path = "spec.components.tikv.resources.limits.memory"
	var field map[string]any
	var walk func(any)
	walk = func(node any) {
		switch n := node.(type) {
		case map[string]any:
			if n["path"] == path {
				field = n
				return
			}
			for _, value := range n {
				walk(value)
			}
		case []any:
			for _, value := range n {
				walk(value)
			}
		}
	}
	walk(generated.Spec.UISchema)
	if field == nil {
		t.Fatalf("UI schema has no field at %s", path)
	}

	params, ok := field["fieldParams"].(map[string]any)
	if !ok {
		t.Fatalf("%s has no fieldParams", path)
	}
	validation, ok := field["validation"].(map[string]any)
	if !ok {
		t.Fatalf("%s has no validation", path)
	}
	for name, value := range map[string]any{
		"default": params["defaultValue"],
		"minimum": validation["min"],
	} {
		number, ok := value.(float64)
		if !ok {
			t.Fatalf("%s %s = %#v, want a number", path, name, value)
		}
		quantity, err := resource.ParseQuantity(strconv.FormatFloat(number, 'f', -1, 64) + "Gi")
		if err != nil {
			t.Fatalf("parsing %s %s: %v", path, name, err)
		}

		instance := testInstance("8.5.2")
		tikv := instance.Spec.Components["tikv"]
		tikv.Resources = &corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: quantity},
		}
		instance.Spec.Components["tikv"] = tikv
		if err := validateAll(validationContext(t, instance, testProvider())); err != nil {
			t.Errorf("%s %s %s does not pass provider validation: %v", path, name, quantity.String(), err)
		}
	}

	defaultValue := params["defaultValue"].(float64)
	minimum := validation["min"].(float64)
	if defaultValue < minimum {
		t.Errorf("%s default %s is below minimum %s", path, fmt.Sprint(defaultValue), fmt.Sprint(minimum))
	}
}

func readYAML(t *testing.T, path string, out any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	if err := yaml.Unmarshal(data, out); err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
}
