package e2e

// suite of upgrade plan tests to ensure upgrades work correctly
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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

var _ = Describe("Upgrade tests", Ordered, func() {
	clusterName := "upgrade-toolkit-test-e2e"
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
		cancel, mgrDone = startUpgradeScenario(clusterName, "", upgrade, version, versionSetting, serviceAccount)
	})

	AfterAll(func() {
		stopUpgradeScenario(clusterName, cancel, mgrDone)
	})

	SetDefaultEventuallyTimeout(5 * time.Minute)
	SetDefaultEventuallyPollingInterval(10 * time.Second)
	Context("basic upgrade", func() {
		It("create upgrade plan", func() {
			By("waiting for upgrade virtualmachineimage to be created", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanPhaseISODownloading {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanPhaseISODownloading)
				}).Should(Succeed())

			})
			By("waiting for upgrade virtualmachineimage to be created", func() {
				Eventually(func() error {
					vmImageObject := &harvesterv1.VirtualMachineImage{}
					// upgrade is a cluster scoped object
					key := types.NamespacedName{Name: fmt.Sprintf("%s-iso", upgrade.Name), Namespace: "harvester-system"}
					err := k8sClient.Get(ctx, key, vmImageObject)
					if err != nil {
						return err
					}
					if !harvesterv1.ImageImported.IsTrue(vmImageObject) {
						return fmt.Errorf("waiting for vmimage %s to be ready", vmImageObject.Name)
					}
					GinkgoWriter.Println("vmimage ready")
					return nil
				}).Should(Succeed())
			})
			By("wait for deployment to be ready", func() {
				Eventually(func() error {
					deploy := &appsv1.Deployment{}
					key := types.NamespacedName{Name: fmt.Sprintf("%s-repo", upgrade.Name), Namespace: namespace}
					err := k8sClient.Get(ctx, key, deploy)
					if err != nil {
						return fmt.Errorf("error fetching upgrade repo")
					}
					// wait for repo to be ready
					if deploy.Status.ReadyReplicas == 0 {
						return fmt.Errorf("waiting for repo deployment to be ready")
					}
					return nil
				}).Should(Succeed())
			})

			By("wait for metadata to be populated", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanPhaseMetadataPopulated {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanPhaseMetadataPopulated)
				}).Should(Succeed())
			})

			By("wait for images to be preloaded", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanPhaseImagePreloaded {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanPhaseImagePreloaded)
				}).Should(Succeed())
			})

			By("wait for images to be preloaded", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanPhaseImagePreloaded {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanPhaseImagePreloaded)
				}).Should(Succeed())
			})

			// ensure upgradeplan has reached stage UpgradePlanControlPlaneUpgrading
			By("wait for control plane upgrade", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanControlPlaneUpgrading {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanControlPlaneUpgrading)
				}).Should(Succeed())
			})

			// ensure upgradeplan has reached stage UpgradePlanControlPlaneUpgraded
			By("wait for control plane upgrade", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanControlPlaneUpgraded {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanControlPlaneUpgraded)
				}).Should(Succeed())
			})

			// ensure upgradeplan has reached stage UpgradePlanWorkerUpgraded
			By("wait for worker upgrade", func() {
				Eventually(func() error {
					upgradePlanObj := &managementv1beta1.UpgradePlan{}
					err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradePlanObj)
					if err != nil {
						return err
					}

					for _, v := range upgradePlanObj.Status.PhaseTransitionTimestamps {
						if v.Phase == managementv1beta1.UpgradePlanWorkerUpgraded {
							return nil
						}
					}
					return fmt.Errorf("waiting for phase %s to be set", managementv1beta1.UpgradePlanWorkerUpgraded)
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
