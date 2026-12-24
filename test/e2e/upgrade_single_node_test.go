package e2e

import (
	"context"
	"fmt"
	"time"

	harvesterv1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	"github.com/harvester/harvester/pkg/settings"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	"github.com/harvester/upgrade-toolkit/pkg/upgradeplan"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

var _ = Describe("Upgrade Single Node Cluster", Ordered, func() {
	clusterName := "upgrade-toolkit-single-node-test-e2e"
	var cancel context.CancelFunc
	var mgrDone chan error

	version := &harvesterv1.Version{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "master-head",
			Namespace: "harvester-system",
		},
		Spec: harvesterv1.VersionSpec{
			ISOURL: "https://releases.rancher.com/harvester/master/harvester-master-amd64.iso",
		},
	}
	upgrade := &managementv1beta1.UpgradePlan{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hvst-upgrade-1",
			Namespace: "harvester-system",
			Annotations: map[string]string{
				upgradeplan.AnnotationUpgradeToolkitImage: repoImage,
				upgradeplan.AnnotationRepoScript:          "nginx -g 'daemon off;'",
			},
		},
		Spec: managementv1beta1.UpgradePlanSpec{
			Upgrade: ptr.To(string(repoVersion)),
			Version: ptr.To(version.Name),
		},
	}

	versionSetting := &harvesterv1.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: settings.ServerVersionSettingName,
		},
		Default: "v1.10.0",
		Value:   "v1.10.0",
	}

	serviceAccount := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "harvester",
			Namespace: "harvester-system",
		},
	}

	BeforeAll(func() {
		cancel, mgrDone = startUpgradeScenario(clusterName, "test/config/kind-single-node.yaml",
			upgrade, version, versionSetting, serviceAccount)
	})

	AfterAll(func() {
		stopUpgradeScenario(clusterName, cancel, mgrDone)
	})

	SetDefaultEventuallyTimeout(5 * time.Minute)
	SetDefaultEventuallyPollingInterval(10 * time.Second)

	Context("successful single node upgrade", func() {
		It("single nodes will upgrade", func() {
			By("waiting for upgrade to be marked single node upgrade", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					if upgradePlanObj.Status.SingleNode != nil {
						return nil
					}
					return fmt.Errorf("waiting for upgrade status to reflect single node upgrade")
				}).Should(Succeed())
			})

			By("waiting for upgrade to be marked complete", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					if upgradePlanObj.Status.CurrentPhase == managementv1beta1.UpgradePlanPhaseSucceeded {
						return nil
					}
					return fmt.Errorf("waiting for upgrade current phase to reach %s", managementv1beta1.UpgradePlanPhaseSucceeded)
				}).Should(Succeed())
			})
		})
	})
})
