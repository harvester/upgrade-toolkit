package upgradeplan

import (
	"context"

	"github.com/go-logr/logr"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	controlPlaneLabels = map[string]string{
		harvesterManagedLabel: valueTrue,
		ETCDRoleLabelKey:      valueTrue,
	}
)

// ControlPlaneUpgradePhase handles control plane upgrades via SUC plans
type ControlPlaneUpgradePhase struct {
	*PhaseDeps
}

func NewControlPlaneUpgradePhase(deps *PhaseDeps) *ControlPlaneUpgradePhase {
	return &ControlPlaneUpgradePhase{PhaseDeps: deps}
}

func (p *ControlPlaneUpgradePhase) Run(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	log := logr.FromContextOrDiscard(ctx)
	log.V(1).Info("handle controlplane upgrade")

	nodeSelector := metav1.LabelSelector{
		MatchLabels: controlPlaneLabels,
	}

	sucPlans := GenerateUpgradePlans(upgradePlan, ControlPlaneComponent, nodeSelector, p.PlanServiceAccount)

	log.V(4).Info("generated SUC plans", "plans", sucPlans)

	// reconcile SUCPlans and create them if they are not applied
	// if a plan fails then the phase will be marked as failed in this reconciliation
	message, failed, err := ReconcileSUCPlans(ctx, sucPlans, log, upgradePlan, p.Client, p.Scheme)
	if err != nil {
		return ctrl.Result{}, err
	}

	if failed {
		log.V(1).Info("control plane upgrade failed", "message", message)
		updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseFailed, message)
	}

	// reconcile and ensure all nodes are upgraded
	// for this we verify that all control plane nodes have the OS upgrade applied
	// this can be done by verifying the node labels
	return ctrl.Result{}, VerifyNodeUpgradeStatus(ctx, upgradePlan, log, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(controlPlaneLabels),
	}, p.Client, managementv1beta1.UpgradePlanControlPlaneUpgraded)
}

func (p *ControlPlaneUpgradePhase) Name() string {
	return "control-plane-upgrade"
}

// PreRun mimics disabling of manual intervention for specific nodes
// by ensuring nodes specified in the PauseNodes section are not upgraded
// until user removes the plan disable label from the node
func (p *ControlPlaneUpgradePhase) PreRun(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	log := logr.FromContextOrDiscard(ctx)
	log.V(1).Info("pre-run controlplane upgrade", "pauseNodes", upgradePlan.Spec.NodeUpgradeOption.PauseNodes)
	return ctrl.Result{}, FilterNodesForPause(ctx, upgradePlan, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(controlPlaneLabels),
	}, p.Client, ControlPlaneComponent)
}
