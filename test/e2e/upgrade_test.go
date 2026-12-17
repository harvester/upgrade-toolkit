package e2e

// suite of upgrade plan tests to ensure upgrades work correctly
import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"time"

	harvesterv1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	"github.com/harvester/harvester/pkg/settings"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	"github.com/harvester/upgrade-toolkit/pkg/upgradeplan"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = FDescribe("Upgrade tests", Ordered, func() {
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

	var server *httptest.Server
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
		// run controllers in a error group to ensure
		// before suite can exit and allow execution of tests
		By("setting up objects for testing", func() {
			for _, obj := range []client.Object{upgrade, version, versionSetting, serviceAccount} {
				Expect(client.IgnoreNotFound(k8sClient.Create(ctx, obj))).To(Succeed())
			}
		})

		// setup httptest server to serve harvester-release.yaml
		By("starting test server", func() {
			listener, err := net.Listen("tcp", ":10000")
			Expect(err).ToNot(HaveOccurred())
			fs := http.FileServer(http.Dir("test/images/deployment"))
			mux := http.NewServeMux()
			mux.Handle("/harvester-iso/", http.StripPrefix("/harvester-iso/", fs))
			server = httptest.NewUnstartedServer(mux)
			server.Listener = listener
			server.Start()
			DeferCleanup(server.Close)
		})

		var mgrCtx context.Context
		mgrCtx, cancel = context.WithCancel(ctx)
		mgrDone = make(chan error, 1)
		go func() {
			defer GinkgoRecover()
			mgrDone <- setupManager(mgrCtx, scheme) // pass ctx in, use it for mgr.Start
		}()
	})

	AfterAll(func() {
		// Use a fresh context so cleanup still works if the suite ctx was cancelled.
		cctx, c := context.WithCancel(ctx)
		defer c()
		for _, obj := range []client.Object{upgrade, version, versionSetting, serviceAccount} {
			Expect(client.IgnoreNotFound(k8sClient.Delete(cctx, obj))).To(Succeed())
		}

		// currently upgrade will block since we need SUC cleanup plan logic
		// so for now we remove finalizers from upgrade object to ensure cleanup
		Eventually(func() error {
			upgradeObj := &managementv1beta1.UpgradePlan{}
			err := k8sClient.Get(ctx, types.NamespacedName{Name: upgrade.Name}, upgradeObj)
			if err != nil {
				return err
			}
			upgradeObj.Finalizers = nil
			return k8sClient.Update(ctx, upgradeObj)
		}).Should(Succeed())

		// wait till clean for upgrade object has completed before stopping controller
		Eventually(func() error {
			obj := &managementv1beta1.UpgradePlan{}
			if err := k8sClient.Get(cctx, types.NamespacedName{Name: upgrade.Name}, obj); err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				return err
			}
			return fmt.Errorf("waiting for upgrade object to be GCd")
		}).Should(Succeed())

		cancel()
		Eventually(mgrDone).Should(Receive())
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)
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
					err := k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("%s-iso", upgrade.Name), Namespace: "harvester-system"}, vmImageObject)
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
					err := k8sClient.Get(ctx, types.NamespacedName{Name: fmt.Sprintf("%s-repo", upgrade.Name), Namespace: namespace}, deploy)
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

			// ensure nodes have the os upgrade completion label setup
			// because of daisy chaining of plans, this will only be setup when the last plan
			// to trigger OS upgrade is completed
			By("wait for node to have OS upgrade completion label", func() {
				Eventually(func() error {
					nodeList := &corev1.NodeList{}
					err := k8sClient.List(ctx, nodeList)
					if err != nil {
						return err
					}
					var pendingNodes []string
					for _, node := range nodeList.Items {
						if _, ok := node.Labels[upgradeplan.OSUpgradeCompletedLabel]; !ok {
							pendingNodes = append(pendingNodes, node.Name)
						}
						if len(pendingNodes) == 0 {
							return nil
						}
					}
					return fmt.Errorf("waiting for node OS upgrade label to be completed on nodes %v", pendingNodes)
				}).Should(Succeed())
			})

			By("waiting for a while to review status", func() {
				time.Sleep(120 * time.Second)
			})
		})
	})
})
