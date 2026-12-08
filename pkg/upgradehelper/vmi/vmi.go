package vmi

import (
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	schedulingcorev1 "k8s.io/component-helpers/scheduling/corev1"
	kubevirtv1 "kubevirt.io/api/core/v1"
)

const (
	witnessNodeLabelKey = "node-role.harvesterhci.io/witness"
)

// GetAllNonLiveMigratableVMINames returns the namespaced names (namespace/name) of VMIs
// that will not be moved off their node by live migration when the node is drained, so they
// have to be shut down instead. clusterEvictionStrategy is the cluster-wide eviction strategy
// from the KubeVirt CR (spec.configuration.evictionStrategy); it applies to VMIs that do not
// set their own. This is a reimplementation of the upstream
// harvester/harvester/pkg/util/virtualmachineinstance.GetAllNonLiveMigratableVMINames.
func GetAllNonLiveMigratableVMINames(
	log logr.Logger,
	vmis []*kubevirtv1.VirtualMachineInstance, nodes []*corev1.Node,
	clusterEvictionStrategy *kubevirtv1.EvictionStrategy,
) ([]string, error) {
	var nonLiveMigratableVMINames []string

	nonWitnessNodes := excludeWitnessNodes(nodes)

	// If there is only one node, all VMs are non-migratable
	if len(nonWitnessNodes) == 1 {
		for _, vmi := range vmis {
			vmiNamespacedName := fmt.Sprintf("%s/%s", vmi.Namespace, vmi.Name)
			nonLiveMigratableVMINames = append(nonLiveMigratableVMINames, vmiNamespacedName)
		}
		return nonLiveMigratableVMINames, nil
	}

	for _, vmi := range vmis {
		vmiNamespacedName := fmt.Sprintf("%s/%s", vmi.Namespace, vmi.Name)

		// Node selectors
		if vmi.Spec.NodeSelector != nil {
			log.Info("VMI considered non-live migratable due to node selectors", "vmi", vmiNamespacedName)
			nonLiveMigratableVMINames = append(nonLiveMigratableVMINames, vmiNamespacedName)
			continue
		}

		// PCIe devices
		// Starting from Harvester v1.8.0, vGPU is moved to HostDevices, so we only need to check HostDevices here
		if len(vmi.Spec.Domain.Devices.HostDevices) != 0 {
			log.Info("VMI considered non-live migratable due to pcie, usb or vgpu devices", "vmi", vmiNamespacedName)
			nonLiveMigratableVMINames = append(nonLiveMigratableVMINames, vmiNamespacedName)
			continue
		}

		// Node affinities
		migratable, err := migratableByNodeAffinity(vmi, nonWitnessNodes)
		if err != nil {
			return nonLiveMigratableVMINames, err
		}
		if !migratable {
			log.Info("VMI considered non-live migratable due to node affinities", "vmi", vmiNamespacedName)
			nonLiveMigratableVMINames = append(nonLiveMigratableVMINames, vmiNamespacedName)
			continue
		}

		// KubeVirt only evacuates a VMI from a drained node when its eviction strategy asks for
		// live migration and the VMI is live-migratable. Any other VMI stays on the node and
		// blocks the drain.
		if reason := notEvacuatedReason(vmi, clusterEvictionStrategy); reason != "" {
			log.Info("VMI considered non-live migratable as KubeVirt will not evacuate it",
				"vmi", vmiNamespacedName, "reason", reason)
			nonLiveMigratableVMINames = append(nonLiveMigratableVMINames, vmiNamespacedName)
			continue
		}
	}

	return nonLiveMigratableVMINames, nil
}

// notEvacuatedReason returns why KubeVirt will not live-migrate the VMI away from a drained node,
// or an empty string if it will. It follows KubeVirt's evacuation controller: the VMI's eviction
// strategy (falling back to the cluster-wide one, then None) must be LiveMigrate or
// LiveMigrateIfPossible, and the VMI must not report LiveMigratable=False.
func notEvacuatedReason(
	vmi *kubevirtv1.VirtualMachineInstance,
	clusterEvictionStrategy *kubevirtv1.EvictionStrategy,
) string {
	strategy := kubevirtv1.EvictionStrategyNone
	if vmi.Spec.EvictionStrategy != nil {
		strategy = *vmi.Spec.EvictionStrategy
	} else if clusterEvictionStrategy != nil {
		strategy = *clusterEvictionStrategy
	}

	if strategy != kubevirtv1.EvictionStrategyLiveMigrate && strategy != kubevirtv1.EvictionStrategyLiveMigrateIfPossible {
		return fmt.Sprintf("eviction strategy is %s", strategy)
	}

	for _, cond := range vmi.Status.Conditions {
		if cond.Type == kubevirtv1.VirtualMachineInstanceIsMigratable && cond.Status == corev1.ConditionFalse {
			return fmt.Sprintf("LiveMigratable condition is False (reason: %s)", cond.Reason)
		}
	}

	return ""
}

func excludeWitnessNodes(nodes []*corev1.Node) []*corev1.Node {
	nonWitnessNodes := make([]*corev1.Node, 0, len(nodes))
	for _, node := range nodes {
		if _, ok := node.Labels[witnessNodeLabelKey]; !ok {
			nonWitnessNodes = append(nonWitnessNodes, node)
		}
	}
	return nonWitnessNodes
}

func migratableByNodeAffinity(vmi *kubevirtv1.VirtualMachineInstance, nodes []*corev1.Node) (bool, error) {
	migratabilityMap := make(map[string]bool, len(nodes)-1)
	for _, node := range nodes {
		// Skip the node the VM currently run on
		if vmi.Status.NodeName == node.Name {
			continue
		}

		migratabilityMap[node.Name] = true

		if node.Spec.Unschedulable {
			migratabilityMap[node.Name] = false
			continue
		}

		affinity := vmi.Spec.Affinity
		if affinity != nil && affinity.NodeAffinity != nil &&
			affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			nodeSelectorTerms := vmi.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution

			var err error
			migratabilityMap[node.Name], err = schedulingcorev1.MatchNodeSelectorTerms(node, nodeSelectorTerms)
			if err != nil {
				return false, err
			}
		}
	}

	var migratable bool
	for _, isMigratable := range migratabilityMap {
		if isMigratable {
			migratable = true
			break
		}
	}

	return migratable, nil
}
