package upgradeplan

import (
	"context"

	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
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
	return ctrl.Result{}, nil
}

func (p *WorkerUpgradePhase) Name() string {
	return "worker-upgrade"
}

func (p *WorkerUpgradePhase) PreRun(ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan) (ctrl.Result, error) {
	return ctrl.Result{}, nil
}
