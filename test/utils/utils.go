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

package utils

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"

	harvesterv1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	"github.com/harvester/harvester/pkg/util/crd"
	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
	. "github.com/onsi/ginkgo/v2" // nolint:revive,staticcheck
	provisioningv1 "github.com/rancher/rancher/pkg/apis/provisioning.cattle.io/v1"
	sucv1 "github.com/rancher/system-upgrade-controller/pkg/apis/upgrade.cattle.io/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	defaultKindBinary   = "kind"
	defaultKindCluster  = "kind"
	defaultDockerBinary = "docker"
)

// Run executes the provided command within this context
func Run(cmd *exec.Cmd) (string, error) {
	dir, _ := GetProjectDir()
	cmd.Dir = dir

	if err := os.Chdir(cmd.Dir); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "chdir dir: %q\n", err)
	}

	cmd.Env = append(os.Environ(), "GO111MODULE=on")
	command := strings.Join(cmd.Args, " ")
	_, _ = fmt.Fprintf(GinkgoWriter, "running: %q\n", command)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%q failed with error %q: %w", command, string(output), err)
	}

	return string(output), nil
}

// LoadImageToKindClusterWithName loads a local docker image to the kind cluster
func LoadImageToKindClusterWithName(name string) error {
	cluster := defaultKindCluster
	if v, ok := os.LookupEnv("KIND_CLUSTER"); ok {
		cluster = v
	}
	kindOptions := []string{"load", "docker-image", name, "--name", cluster}
	kindBinary := defaultKindBinary
	if v, ok := os.LookupEnv("KIND"); ok {
		kindBinary = v
	}
	cmd := exec.Command(kindBinary, kindOptions...)
	_, err := Run(cmd)
	return err
}

// GetNonEmptyLines converts given command output string into individual objects
// according to line breakers, and ignores the empty elements in it.
func GetNonEmptyLines(output string) []string {
	var res []string
	elements := strings.Split(output, "\n")
	for _, element := range elements {
		if element != "" {
			res = append(res, element)
		}
	}

	return res
}

// GetProjectDir will return the directory where the project is
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return wd, fmt.Errorf("failed to get current working directory: %w", err)
	}
	wd = strings.ReplaceAll(wd, "/test/e2e", "")
	return wd, nil
}

// UncommentCode searches for target in the file and remove the comment prefix
// of the target content. The target content may span multiple lines.
func UncommentCode(filename, target, prefix string) error {
	// false positive
	// nolint:gosec
	content, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("failed to read file %q: %w", filename, err)
	}
	strContent := string(content)

	idx := strings.Index(strContent, target)
	if idx < 0 {
		return fmt.Errorf("unable to find the code %q to be uncomment", target)
	}

	out := new(bytes.Buffer)
	_, err = out.Write(content[:idx])
	if err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	scanner := bufio.NewScanner(bytes.NewBufferString(target))
	if !scanner.Scan() {
		return nil
	}
	for {
		if _, err = out.WriteString(strings.TrimPrefix(scanner.Text(), prefix)); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
		// Avoid writing a newline in case the previous line was the last in target.
		if !scanner.Scan() {
			break
		}
		if _, err = out.WriteString("\n"); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
	}

	if _, err = out.Write(content[idx+len(target):]); err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	// false positive
	// nolint:gosec
	if err = os.WriteFile(filename, out.Bytes(), 0644); err != nil {
		return fmt.Errorf("failed to write file %q: %w", filename, err)
	}

	return nil
}

// BuildImage builds a docker image from the given directory and version
// and this can be then used during upgrade testing by loading it into kind
func BuildImage(directory string, version string) error {
	dockerBinary := defaultDockerBinary
	if v, ok := os.LookupEnv("DOCKER"); ok {
		dockerBinary = v
	}
	cmd := exec.Command(dockerBinary, "build", "-t", version, directory)
	_, err := Run(cmd)
	return err
}

func BuildUpgradeImage(version string) error {
	return BuildImage("test/images/upgrade", version)
}

func BuildDeploymentImage(version string) error {
	return BuildImage("test/images/deployment", version)
}

// InstallHarvesterCRDs installs the CRDs for Harvester
// for our testing only the following CRDs are currently needed
// vmimages
// settings
// cluster.provisioning (can be removed as part of decoupling work)
func InstallHarvesterCRDs(ctx context.Context, restConfig *rest.Config) error {
	factory, err := crd.NewFactoryFromClient(ctx, restConfig)
	if err != nil {
		return err
	}
	return factory.
		BatchCreateCRDsIfNotExisted(
			crd.NonNamespacedFromGV(harvesterv1.SchemeGroupVersion, "Setting", harvesterv1.Setting{}),
		).
		BatchCreateCRDsIfNotExisted(
			crd.FromGV(harvesterv1.SchemeGroupVersion, "VirtualMachineImage", harvesterv1.VirtualMachineImage{}),
			crd.FromGV(harvesterv1.SchemeGroupVersion, "VirtualMachineBackup", harvesterv1.VirtualMachineBackup{}),
			crd.FromGV(provisioningv1.SchemeGroupVersion, "Cluster", provisioningv1.Cluster{}),
			crd.FromGV(harvesterv1.SchemeGroupVersion, "ScheduleVMBackup", harvesterv1.ScheduleVMBackup{}),
			crd.FromGV(harvesterv1.SchemeGroupVersion, "Addon", harvesterv1.Addon{}).WithStatus(),
			crd.FromGV(harvesterv1.SchemeGroupVersion, "Version", harvesterv1.Version{}).WithStatus(),
			crd.FromGV(kubevirtv1.SchemeGroupVersion, "VirtualMachineInstance", kubevirtv1.VirtualMachineInstance{}),
			crd.FromGV(sucv1.SchemeGroupVersion, "Plan", sucv1.Plan{}),
		).
		BatchWait()
}

func SetupRKE2NodeAnnotations(ctx context.Context, k8sClient client.Client) error {
	nodeList := &corev1.NodeList{}
	err := k8sClient.List(ctx, nodeList)
	if err != nil {
		return fmt.Errorf("error listing nodes: %w", err)
	}
	// for each node fetch the address and apply the annotation rke2.io/internal-ip
	// also add the harvesterhci.io/managed label to ensure repo can be created
	for _, node := range nodeList.Items {
		node.Annotations["rke2.io/internal-ip"] = node.Status.Addresses[0].Address
		node.Labels["harvesterhci.io/managed"] = "true"
		// apply etcd label if node is controlplane as rke2 applies this for etcd nodes
		// this is needed to ensure test env can mimic rke2 behaviour
		if _, ok := node.Labels["node-role.kubernetes.io/control-plane"]; ok {
			node.Labels["node-role.kubernetes.io/etcd"] = "true"
		}
		err = k8sClient.Update(ctx, &node)
		if err != nil {
			return err
		}
	}

	return nil
}

func SetupKindAnonymousKubeletAccess(ctx context.Context, k8sClient client.Client) error {
	/*clusterRole := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kind-anonymous-kubelet",
		},
	}*/
	return nil
}

func PhaseExists(upgradePlan *managementv1beta1.UpgradePlan, phase managementv1beta1.UpgradePlanPhase) bool {
	for _, v := range upgradePlan.Status.PhaseTransitionTimestamps {
		if v.Phase == phase {
			return true
		}
	}
	return false
}
