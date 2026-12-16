package upgradeplan

import (
	"context"

	"github.com/go-logr/logr"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	ControlPlaneCompoent = "controlplane"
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
	// fetch suc configmap to identify kubectl image in use
	/*cm := &corev1.ConfigMap{}
	err := p.Client.Get(ctx, client.ObjectKey{Name: SUCConfigMap, Namespace: cattleSystemNamespace}, cm)
	if err != nil {
		p.Log.Error(err, "failed to get SUC configmap")
		return ctrl.Result{}, err
	}

	kubectlImage, ok := cm.Data[SUCConfigMapKubectlImageKey]
	if !ok {
		return ctrl.Result{}, fmt.Errorf("kubectl image not found")
	}

	sucPlans := GeneratePlanName(upgradePlan, ControlPlaneCompoent, labels.Everything)*/
	return ctrl.Result{}, nil
}

func (p *ControlPlaneUpgradePhase) Name() string {
	return "control-plane-upgrade"
}

func (p *ControlPlaneUpgradePhase) PreRun(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	return ctrl.Result{}, nil
}
