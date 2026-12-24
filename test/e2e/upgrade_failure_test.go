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
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = Describe("Upgrade Failure tests", Ordered, func() {
	clusterName := "upgrade-toolkit-failure-test-e2e"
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
			Name:      "failure-hvst-upgrade-1",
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
		cancel, mgrDone = startUpgradeScenario(clusterName, "", upgrade, version, versionSetting, serviceAccount)
	})

	AfterAll(func() {
		stopUpgradeScenario(clusterName, cancel, mgrDone)
	})

	SetDefaultEventuallyTimeout(5 * time.Minute)
	SetDefaultEventuallyPollingInterval(10 * time.Second)

	Context("failed upgrade", func() {
		It("will fail upgrade ", func() {
			By("ensuring upgrade is marked as failed", func() {
				Eventually(func() error {
					upgradeObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, client.ObjectKey{Name: upgrade.Name, Namespace: upgrade.Namespace}, upgradeObj)
					if err != nil {
						return err
					}
					if upgradeObj.Status.CurrentPhase != managementv1beta1.UpgradePlanPhaseFailed {
						return fmt.Errorf("upgrade not failed")
					}
					GinkgoWriter.Printf("upgrade failure reason: %v", upgradeObj.Status)
					return nil
				}).Should(Succeed())
			})
		})

		It("one of the nodes should have state PreDrainFailed ", func() {
			By("ensuring upgrade is marked as failed", func() {
				Eventually(func() error {
					upgradeObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, client.ObjectKey{Name: upgrade.Name, Namespace: upgrade.Namespace}, upgradeObj)
					if err != nil {
						return err
					}
					for node, nodeStatus := range upgradeObj.Status.NodeUpgradeStatuses {
						if nodeStatus.State == managementv1beta1.NodeStatePreDrainFailed {
							GinkgoWriter.Printf("node %s failed pre-drain", node)
							return nil
						}
					}
					return fmt.Errorf("no node in PreDrainFailed")
				}).Should(Succeed())
			})
		})
	})
})
