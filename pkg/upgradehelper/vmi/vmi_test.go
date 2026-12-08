package vmi

import (
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubevirtv1 "kubevirt.io/api/core/v1"
)

func TestGetAllNonLiveMigratableVMINames(t *testing.T) {
	tests := []struct {
		name     string
		vmis     []*kubevirtv1.VirtualMachineInstance
		nodes    []*corev1.Node
		expected []string
		// clusterEvictionStrategy is the KubeVirt CR default; nil in a case means LiveMigrateIfPossible
		clusterEvictionStrategy *kubevirtv1.EvictionStrategy
		noClusterDefault        bool
	}{
		{
			name: "single non-witness node, all VMs non-migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{ObjectMeta: metav1.ObjectMeta{Name: "vm1", Namespace: "default"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "vm2", Namespace: "default"}},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
			},
			expected: []string{"default/vm1", "default/vm2"},
		},
		{
			name: "single non-witness node with witness nodes, all VMs non-migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{ObjectMeta: metav1.ObjectMeta{Name: "vm1", Namespace: "default"}},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "witness1", Labels: map[string]string{witnessNodeLabelKey: "true"}}},
			},
			expected: []string{"default/vm1"},
		},
		{
			name: "multi-node, VM with node selector is non-migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-ns", Namespace: "default"},
					Spec: kubevirtv1.VirtualMachineInstanceSpec{
						NodeSelector: map[string]string{"kubernetes.io/hostname": "node1"},
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
			},
			expected: []string{"default/vm-ns"},
		},
		{
			name: "multi-node, VM with host devices is non-migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-pci", Namespace: "default"},
					Spec: kubevirtv1.VirtualMachineInstanceSpec{
						Domain: kubevirtv1.DomainSpec{
							Devices: kubevirtv1.Devices{
								HostDevices: []kubevirtv1.HostDevice{{Name: "gpu", DeviceName: "nvidia.com/A100"}},
							},
						},
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
			},
			expected: []string{"default/vm-pci"},
		},
		{
			name: "multi-node, VM with empty (non-nil) host devices is migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-empty-hd", Namespace: "default"},
					Spec: kubevirtv1.VirtualMachineInstanceSpec{
						Domain: kubevirtv1.DomainSpec{
							Devices: kubevirtv1.Devices{
								HostDevices: []kubevirtv1.HostDevice{},
							},
						},
					},
					Status: kubevirtv1.VirtualMachineInstanceStatus{
						NodeName: "node1",
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
			},
			expected: nil,
		},
		{
			name: "multi-node, VM with no restrictions is migratable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-ok", Namespace: "default"},
					Status: kubevirtv1.VirtualMachineInstanceStatus{
						NodeName: "node1",
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
			},
			expected: nil,
		},
		{
			name: "multi-node, VM with node affinity restricting to current node only",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-affinity", Namespace: "default"},
					Spec: kubevirtv1.VirtualMachineInstanceSpec{
						Affinity: &corev1.Affinity{
							NodeAffinity: &corev1.NodeAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
									NodeSelectorTerms: []corev1.NodeSelectorTerm{
										{
											MatchExpressions: []corev1.NodeSelectorRequirement{
												{
													Key:      "kubernetes.io/hostname",
													Operator: corev1.NodeSelectorOpIn,
													Values:   []string{"node1"},
												},
											},
										},
									},
								},
							},
						},
					},
					Status: kubevirtv1.VirtualMachineInstanceStatus{
						NodeName: "node1",
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1", Labels: map[string]string{"kubernetes.io/hostname": "node1"}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2", Labels: map[string]string{"kubernetes.io/hostname": "node2"}}},
			},
			expected: []string{"default/vm-affinity"},
		},
		{
			name: "multi-node, all other nodes unschedulable",
			vmis: []*kubevirtv1.VirtualMachineInstance{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "vm-unsched", Namespace: "default"},
					Status: kubevirtv1.VirtualMachineInstanceStatus{
						NodeName: "node1",
					},
				},
			},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}, Spec: corev1.NodeSpec{Unschedulable: true}},
			},
			expected: []string{"default/vm-unsched"},
		},
		{
			name:  "eviction strategy decides whether KubeVirt evacuates the VMI",
			nodes: twoNodes(),
			vmis: []*kubevirtv1.VirtualMachineInstance{
				evictionTestVMI("live-migrate", evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrate), ""),
				evictionTestVMI("if-possible",
					evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrateIfPossible), corev1.ConditionTrue),
				evictionTestVMI("none", evictionStrategyPtr(kubevirtv1.EvictionStrategyNone), corev1.ConditionTrue),
				evictionTestVMI("external", evictionStrategyPtr(kubevirtv1.EvictionStrategyExternal), corev1.ConditionTrue),
			},
			expected: []string{"default/none", "default/external"},
		},
		{
			name:             "unset eviction strategy and no cluster default resolves to None",
			nodes:            twoNodes(),
			vmis:             []*kubevirtv1.VirtualMachineInstance{evictionTestVMI("unset", nil, corev1.ConditionTrue)},
			noClusterDefault: true,
			expected:         []string{"default/unset"},
		},
		{
			name:  "unset eviction strategy uses the cluster default",
			nodes: twoNodes(),
			vmis: []*kubevirtv1.VirtualMachineInstance{
				evictionTestVMI("unset", nil, corev1.ConditionTrue),
				evictionTestVMI("own-none", evictionStrategyPtr(kubevirtv1.EvictionStrategyNone), corev1.ConditionTrue),
			},
			clusterEvictionStrategy: evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrate),
			expected:                []string{"default/own-none"},
		},
		{
			name:  "VMI reporting LiveMigratable=False is not evacuated",
			nodes: twoNodes(),
			vmis: []*kubevirtv1.VirtualMachineInstance{
				evictionTestVMI("if-possible-rwo",
					evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrateIfPossible), corev1.ConditionFalse),
				evictionTestVMI("live-migrate-rwo",
					evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrate), corev1.ConditionFalse),
			},
			expected: []string{"default/if-possible-rwo", "default/live-migrate-rwo"},
		},
		{
			name: "no VMIs",
			vmis: []*kubevirtv1.VirtualMachineInstance{},
			nodes: []*corev1.Node{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
			},
			expected: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clusterEvictionStrategy := tc.clusterEvictionStrategy
			if clusterEvictionStrategy == nil && !tc.noClusterDefault {
				clusterEvictionStrategy = evictionStrategyPtr(kubevirtv1.EvictionStrategyLiveMigrateIfPossible)
			}
			result, err := GetAllNonLiveMigratableVMINames(logr.Discard(), tc.vmis, tc.nodes, clusterEvictionStrategy)
			assert.NoError(t, err)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func evictionStrategyPtr(strategy kubevirtv1.EvictionStrategy) *kubevirtv1.EvictionStrategy {
	return &strategy
}

func twoNodes() []*corev1.Node {
	return []*corev1.Node{
		{ObjectMeta: metav1.ObjectMeta{Name: "node1"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "node2"}},
	}
}

// evictionTestVMI returns a VMI on node1 with the given eviction strategy and, if liveMigratable is
// not empty, a LiveMigratable condition with that status.
func evictionTestVMI(
	name string,
	strategy *kubevirtv1.EvictionStrategy,
	liveMigratable corev1.ConditionStatus,
) *kubevirtv1.VirtualMachineInstance {
	vmi := &kubevirtv1.VirtualMachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name},
		Spec:       kubevirtv1.VirtualMachineInstanceSpec{EvictionStrategy: strategy},
		Status:     kubevirtv1.VirtualMachineInstanceStatus{NodeName: "node1"},
	}
	if liveMigratable != "" {
		vmi.Status.Conditions = []kubevirtv1.VirtualMachineInstanceCondition{
			{Type: kubevirtv1.VirtualMachineInstanceIsMigratable, Status: liveMigratable, Reason: "DisksNotLiveMigratable"},
		}
	}
	return vmi
}
