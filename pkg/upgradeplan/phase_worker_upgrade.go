package upgradeplan

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	workerLabels = map[string]string{
		harvesterManagedLabel: valueTrue,
	}
)

// WorkerUpgradePhase handles worker node upgrades via chaining of SUC plans
type WorkerUpgradePhase struct {
	*PhaseDeps
}

func NewWorkerUpgradePhase(deps *PhaseDeps) *WorkerUpgradePhase {
	return &WorkerUpgradePhase{PhaseDeps: deps}
}

func (p *WorkerUpgradePhase) Run(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	log := logr.FromContextOrDiscard(ctx)
	log.V(1).Info("handle worker node upgrade")

	nodeSelector := metav1.LabelSelector{
		MatchLabels: workerLabels,
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      ETCDRoleLabelKey,
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   []string{valueTrue},
			},
		},
	}

	// filter out only worker nodes, if none are present then mark the phase as completed
	selector, err := metav1.LabelSelectorAsSelector(&nodeSelector)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error converting nodeSelectors while matching worker nodes %v", err)
	}

	// list worker nodes
	nodeList := &corev1.NodeList{}
	if err := p.Client.List(ctx, nodeList, &client.ListOptions{
		LabelSelector: selector,
	}); err != nil {
		return ctrl.Result{}, err
	}
	if len(nodeList.Items) == 0 {
		updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanWorkerUpgraded,
			"no worker nodes found, skipping phase")
		return ctrl.Result{}, nil
	}
	sucPlans := GenerateUpgradePlans(upgradePlan, WorkerComponent, nodeSelector, p.PlanServiceAccount)

	log.V(4).Info("generated SUC plans", "plans", sucPlans)

	// reconcile SUCPlans and create them if they are not applied
	// if a plan fails then the phase will be marked as failed in this reconciliation
	message, failed, err := ReconcileSUCPlans(ctx, sucPlans, log, upgradePlan, p.Client, p.Scheme)
	if err != nil {
		return ctrl.Result{}, err
	}

	if failed {
		log.V(1).Info("worker upgrade failed", "message", message)
		updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseFailed, message)
	}

	// reconcile and ensure all nodes are upgraded
	// for this we verify that all control plane nodes have the OS upgrade applied
	// this can be done by verifying the node labels
	return ctrl.Result{}, VerifyNodeUpgradeStatus(ctx, upgradePlan, log, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(workerLabels),
	}, p.Client, managementv1beta1.UpgradePlanWorkerUpgraded)
}

func (p *WorkerUpgradePhase) Name() string {
	return "worker-upgrade"
}

func (p *WorkerUpgradePhase) PreRun(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	log := logr.FromContextOrDiscard(ctx)
	log.V(1).Info("pre-run worker upgrade", "pauseNodes", upgradePlan.Spec.NodeUpgradeOption.PauseNodes)
	nodeSelector := metav1.LabelSelector{
		MatchLabels: workerLabels,
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      ETCDRoleLabelKey,
				Operator: metav1.LabelSelectorOpNotIn,
				Values:   []string{valueTrue},
			},
		},
	}
	selector, err := metav1.LabelSelectorAsSelector(&nodeSelector)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error converting nodeSelectors while matching worker nodes during pre-run: %v", err)
	}

	return ctrl.Result{}, FilterNodesForPause(ctx, upgradePlan, &client.ListOptions{
		LabelSelector: selector,
	}, p.Client, WorkerComponent)

}
