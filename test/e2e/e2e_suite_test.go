/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	harvesterv1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	"github.com/harvester/upgrade-toolkit/internal/controller"
	"github.com/harvester/upgrade-toolkit/test/fakecontrollers"
	"github.com/harvester/upgrade-toolkit/test/utils"
	lhv1beta2 "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	upgradev1 "github.com/rancher/system-upgrade-controller/pkg/apis/upgrade.cattle.io/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	kubevirtv1 "kubevirt.io/api/core/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

var (
	// projectImage is the name of the image which will be build and loaded
	// with the code source changes to be tested.
	projectImage = "rancher/harvester-upgrade-toolkit:main-head"
	scheme       *runtime.Scheme
	config       *rest.Config
	ctx          context.Context
	setupLog     = logf.Log.WithName("setup")
	k8sClient    client.Client
)

const (
	repoImage   = "nginx-image"
	repoVersion = "dev"
)

// TestE2E runs the end-to-end (e2e) test suite for the project. These tests execute in an isolated,
// temporary environment to validate project changes with the purpose of being used in CI jobs.
// The default setup requires Kind and builds/loads the Manager Docker image locally.
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting upgrade-toolkit integration test suite\n")
	RunSpecs(t, "e2e suite")
}

var _ = BeforeSuite(func() {
	ctx = ctrl.SetupSignalHandler()
})

var _ = AfterSuite(func() {
})

func setupManager(ctx context.Context, scheme *runtime.Scheme) error {
	mgr, err := ctrl.NewManager(config, ctrl.Options{
		Controller: ctrlconfig.Controller{
			SkipNameValidation: ptr.To(true),
		},
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{
				"harvester-system": {},
				"cattle-system":    {},
				"kube-system":      {},
				"fleet-local":      {},
				"longhorn-system":  {},
			},
			ByObject: map[client.Object]cache.ByObject{
				&harvesterv1.VirtualMachineBackup{}:  {Namespaces: map[string]cache.Config{cache.AllNamespaces: {}}},
				&harvesterv1.ScheduleVMBackup{}:      {Namespaces: map[string]cache.Config{cache.AllNamespaces: {}}},
				&harvesterv1.Addon{}:                 {Namespaces: map[string]cache.Config{cache.AllNamespaces: {}}},
				&kubevirtv1.VirtualMachineInstance{}: {Namespaces: map[string]cache.Config{cache.AllNamespaces: {}}},
				&discoveryv1.EndpointSlice{}: {
					Namespaces: map[string]cache.Config{"default": {}, "harvester-system": {}},
				},
			},
		},
		Scheme: scheme,
	})

	if err != nil {
		return err
	}
	jobServiceAccount := "harvester"
	planServiceAccount := "system-upgrade-controller"

	if err := (&controller.UpgradePlanReconciler{
		Client:             mgr.GetClient(),
		Scheme:             mgr.GetScheme(),
		Log:                logf.FromContext(ctx).WithName("upgrade-plan-controller"),
		JobServiceAccount:  jobServiceAccount,
		PlanServiceAccount: planServiceAccount,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "UpgradePlan")
		return err
	}
	if err := (&controller.JobReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		Log:    logf.FromContext(ctx).WithName("job-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Job")
		return err
	}

	if err := (&controller.NodeReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Node")
		return err
	}

	if err := (&fakecontrollers.VMImageReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		Log:    logf.FromContext(ctx).WithName("fake-vmimage-controller"),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "fake-vmimage")
		return err
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		return err
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		return err
	}

	return nil
}

// startUpgradeScenario provisions a kind cluster for an upgrade scenario, creates the
// seed objects, starts the release test server and runs the controller manager in the
// background. The returned cancel func and channel are consumed by stopUpgradeScenario.
func startUpgradeScenario(clusterName, configFile string, objs ...client.Object) (context.CancelFunc, chan error) {
	SetupCluster(clusterName, configFile)

	By("setting up objects for testing", func() {
		for _, obj := range objs {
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
		server := httptest.NewUnstartedServer(mux)
		server.Listener = listener
		server.Start()
		DeferCleanup(server.Close)
	})

	mgrCtx, cancel := context.WithCancel(ctx)
	mgrDone := make(chan error, 1)
	go func() {
		defer GinkgoRecover()
		mgrDone <- setupManager(mgrCtx, scheme) // pass ctx in, use it for mgr.Start
	}()
	return cancel, mgrDone
}

// stopUpgradeScenario stops the controller manager started by startUpgradeScenario
// and tears down the kind cluster.
func stopUpgradeScenario(clusterName string, cancel context.CancelFunc, mgrDone chan error) {
	cancel()
	Eventually(mgrDone).Should(Receive())
	CleanupCluster(clusterName)
}

func SetupCluster(clusterName, configFile string) {
	By("setting up cluster")
	commandArgs := []string{"setup-test-e2e", "KIND_CLUSTER=" + clusterName}
	// configFile refers to name of kind config file available in test/config
	// this can be used to simulate different cluster setup scenarios
	// default value is test/config/kind-config.yaml which is passed
	// via Makefile target defaults
	if configFile != "" {
		commandArgs = append(commandArgs, "CONFIG_FILE="+configFile)
	}
	cmd := exec.Command("make", commandArgs...)
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to setup kind cluster")

	By("building the manager(Operator) image")
	cmd = exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", projectImage))
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager(Operator) image")

	// TODO(user): If you want to change the e2e test vendor from Kind, ensure the image is
	// built and available before running the tests. Also, remove the following block.
	By("loading the manager(Operator) image on Kind")
	err = utils.LoadImageToKindClusterWithName(projectImage, clusterName)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager(Operator) image into Kind")

	By("building the repo image")
	cmd = exec.Command("make", "repo-e2e-image-build",
		fmt.Sprintf("UPGRADE_REPO_E2E_IMG=%s", repoImage),
		fmt.Sprintf("UPGRADE_REPO_E2E_VERSION=%s", repoVersion))
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the repo image")

	By("loading the repo image on Kind")
	err = utils.LoadImageToKindClusterWithName(fmt.Sprintf("%s:%s", repoImage, repoVersion), clusterName)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the repo image into Kind")

	By("creating manager namespace")
	cmd = exec.Command("kubectl", "create", "ns", namespace)
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

	By("installing suc components")
	cmd = exec.Command("kubectl", "apply", "-f", "test/manifests/suc.yaml")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to apply SUC manifest")

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	// if you want to change the loading rules (which files in which order), you can do so here

	configOverrides := &clientcmd.ConfigOverrides{}
	// if you want to change override values or bind them to flags, there are methods to help you

	kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides)
	config, err = kubeConfig.ClientConfig()
	Expect(err).NotTo(HaveOccurred(), "Failed to load rest config")

	// setup CRDs
	By("installing external stub CRDs required by the controller")
	err = utils.InstallHarvesterCRDs(ctx, config)
	Expect(err).NotTo(HaveOccurred(), "Failed to install Harvester CRDs")

	By("installing CRDs")
	cmd = exec.Command("make", "install")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

	By("waiting for CRDs to be established")
	cmd = exec.Command("kubectl", "wait", "--for=condition=Established", "crd", "--all", "--timeout=60s")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "CRDs not established")

	// register runtime schemas
	scheme = runtime.NewScheme()
	utilruntime.Must(harvesterv1.AddToScheme(scheme))
	utilruntime.Must(kubevirtv1.AddToScheme(scheme))
	utilruntime.Must(discoveryv1.AddToScheme(scheme))
	utilruntime.Must(upgradev1.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(appsv1.AddToScheme(scheme))
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(clusterv1.AddToScheme(scheme))
	utilruntime.Must(lhv1beta2.AddToScheme(scheme))
	utilruntime.Must(managementv1beta1.AddToScheme(scheme))

	// setup logging
	opts := zap.Options{
		Development: true,
		DestWriter:  GinkgoWriter,
	}
	logf.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	k8sClient, err = client.New(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	// to ensure preflifght checks pass we need to annotate nodes
	err = utils.SetupRKE2NodeAnnotations(ctx, k8sClient)
	Expect(err).NotTo(HaveOccurred())
}

func CleanupCluster(clusterName string) {
	cmd := exec.Command("make", "cleanup-test-e2e", "KIND_CLUSTER="+clusterName)
	_, _ = utils.Run(cmd)
}
