package upgradeplan

import (
	"context"
	"fmt"
	"reflect"

	"slices"

	"github.com/go-logr/logr"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	upgradev1 "github.com/rancher/system-upgrade-controller/pkg/apis/upgrade.cattle.io/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	ControlPlaneCompoent = "controlplane"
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
	//fetch suc configmap to identify kubectl image in use
	cm := &corev1.ConfigMap{}
	err := p.Client.Get(ctx, client.ObjectKey{Name: SUCConfigMap, Namespace: cattleSystemNamespace}, cm)
	if err != nil {
		p.Log.Error(err, "failed to get SUC configmap")
		return ctrl.Result{}, err
	}

	kubectlImage, ok := cm.Data[SUCConfigMapKubectlImageKey]
	if !ok {
		return ctrl.Result{}, fmt.Errorf("kubectl image not found")
	}

	nodeSelector := metav1.LabelSelector{
		MatchLabels: controlPlaneLabels,
	}

	sucPlans := GenerateUpgradePlans(upgradePlan, ControlPlaneCompoent, nodeSelector, p.PlanServiceAccount, kubectlImage)

	log.V(4).Info("generated SUC plans", "plans", sucPlans)

	// reconcile SUCPlans and create them if they are not applied
	// if a plan fails then the phase will be marked as failed in this reconciliation
	message, failed, err := p.reconcileSUCPlans(ctx, sucPlans, log, upgradePlan)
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
	return ctrl.Result{}, p.verifyNodeUpgradeStatus(ctx, upgradePlan, log)
}

func (p *ControlPlaneUpgradePhase) Name() string {
	return "control-plane-upgrade"
}

// PreRun mimics disabling of manual intervention for specific nodes
// by ensuring nodes specified in the PauseNodes section are not upgraded
// until user removes the plan disable label from the node
func (p *ControlPlaneUpgradePhase) PreRun(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	// label nodes to skip plan via node specific plan labels
	nodeList := &corev1.NodeList{}
	err := p.Client.List(ctx, nodeList, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(controlPlaneLabels),
	})

	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error listing nodes during pre-run ofcontrolplane upgrade phase %v", err)
	}

	// filter nodes to identify if we have any in scope nodes to label
	// to block plan application
	filterNodes := []corev1.Node{}
	for _, v := range nodeList.Items {
		if slices.Contains(upgradePlan.Spec.NodeUpgradeOption.PauseNodes, v.Name) {
			filterNodes = append(filterNodes, v)
		}
	}

	// disable plan on a per node basis
	// hold this node
	// kubectl label node worker-3 plan.upgrade.cattle.io/<plan-name>=disabled --overwrite
	// release it (the node becomes eligible on the next sync)
	// kubectl label node worker-3 plan.upgrade.cattle.io/<plan-name>-
	planName := GeneratePlanName(upgradePlan, ControlPlaneCompoent)
	for _, node := range filterNodes {
		nodeCopy := node.DeepCopy()
		nodeCopy.Labels[fmt.Sprintf("%s/%s", PlanUpgradePrefix, planName)] = "disabled"
		if !reflect.DeepEqual(nodeCopy.Labels, node.Labels) {
			err := p.Client.Update(ctx, nodeCopy)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("error updating controlplane node during pre-run phase %v", err)
			}
		}
	}
	return ctrl.Result{}, nil
}

// verifyNodeUpgradeStatus checks if all nodes have upgrade applied via completion labels and ensures that upgrade object is accordingly
// update to ensure upgrade has completed successfully
func (p *ControlPlaneUpgradePhase) verifyNodeUpgradeStatus(ctx context.Context, upgradePlan *managementv1beta1.UpgradePlan, log logr.Logger) error {
	nodeList := &corev1.NodeList{}
	err := p.Client.List(ctx, nodeList, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(controlPlaneLabels),
	})
	if err != nil {
		return fmt.Errorf("error listing nodes during ControlPlaneUpgradePhase in verifyNodeUpgradeStatus %v", err)
	}

	// ensure all nodes have the right label marking completion of OS upgrade
	var notCompleted []string
	for _, node := range nodeList.Items {
		if node.Labels[OSUpgradeCompletedLabel] != "true" {
			log.V(1).Info("node not completed", "node", node.Name)
			notCompleted = append(notCompleted, node.Name)
		}
	}
	if len(notCompleted) > 0 {
		// log list of node completed nodes
		// we just return nil for now
		// the node controller will update the upgrade object status when the node completes OS upgrade
		// that will trigger reconcile of the upgrade object and we will recheck again
		log.V(1).Info("nodes not completed", "nodes", notCompleted)
		return nil
	}
	updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanControlPlaneUpgraded, "")
	return nil
}

// verify if plan already exists, if not create one
// if one is found, verify if the plan has not failed and return
// accordingly so upgradeplan can be marked as failed if needed
func (p *ControlPlaneUpgradePhase) reconcileSUCPlans(ctx context.Context, plans []*upgradev1.Plan, log logr.Logger, upgradePlan *managementv1beta1.UpgradePlan) (string, bool, error) {
	returnMessage := ""
	failed := false
	for _, up := range plans {
		nn := types.NamespacedName{
			Namespace: cattleSystemNamespace,
			Name:      up.Name,
		}

		upgradeObj, _, err := GetOrCreate(
			ctx, p.Client, p.Scheme, nn,
			func() *upgradev1.Plan { return &upgradev1.Plan{} },
			func() *upgradev1.Plan { return up },
			upgradePlan,
		)
		if err != nil {
			log.Error(err, "error reconciling SUC plan", "plan", up.Name)
			returnMessage = fmt.Sprintf("error reconciling plan %s: %v", up.Name, err)
			return returnMessage, failed, err
		}

		// verify if upgradeObj status indicates plan has failed
		if isAnyPlanJobFailed(upgradeObj) {
			log.V(1).Info("detected a plan failure during reconcileSUCPlans", "plan", upgradeObj.Name)
			returnMessage = fmt.Sprintf("plan %s failed", up.Name)
			failed = true
			return returnMessage, failed, nil
		}
	}

	return returnMessage, failed, nil
}
