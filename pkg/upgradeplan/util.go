package upgradeplan

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	harvesterv1beta1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	buildversion "github.com/harvester/upgrade-toolkit/pkg/version"
	upgradev1 "github.com/rancher/system-upgrade-controller/pkg/apis/upgrade.cattle.io/v1"
	"github.com/rancher/wrangler/v3/pkg/name"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
)

const (
	harvesterSystemNamespace       = "harvester-system"
	cattleSystemNamespace          = "cattle-system"
	kubeSystemNamespace            = "kube-system"
	serverVersionSettingName       = "server-version"
	longhornStaticStorageClassName = "longhorn-static"

	harvesterManagedLabel = "harvesterhci.io/managed"
	witnessNodeRoleLabel  = "node-role.harvesterhci.io/witness"
	serviceNameLabel      = "kubernetes.io/service-name"
	imageComponent        = "iso"
	repoComponent         = "repo"

	defaultTTLSecondsAfterFinished = 604800 // 7 days

	upgradeToolkitImage                    = "rancher/harvester-upgrade-toolkit"
	PlanUpgradePrefix                      = "plan.upgrade.cattle.io/"
	PreDrainCompletedLabel                 = PlanUpgradePrefix + "pre-drain-completed"
	RKE2UpgradeCompletedLabel              = PlanUpgradePrefix + "rke2-upgrade-completed"
	OSUpgradeCompletedLabel                = PlanUpgradePrefix + "os-upgrade-completed"
	UpgradeCompleted                       = PlanUpgradePrefix + "upgrade-completed"
	SUCConfigMap                           = "system-upgrade-controller-config"
	SUCConfigMapKubectlImageKey            = "SYSTEM_UPGRADE_JOB_KUBECTL_IMAGE"
	PreDrainJobType                        = "pre-drain"
	PostDrainJobType                       = "post-drain"
	RKE2UpgradeJobType                     = "rke2-upgrade"
	shutdownVMOnMigrationFailureAnnotation = "harvesterhci.io/shutdown-vm-on-migration-failure"
	ETCDRoleLabelKey                       = "node-role.kubernetes.io/etcd"
	WorkerRoleLabelKey                     = "node-role.kubernetes.io/worker"
	PlanNameLabelKey                       = "harvesterhci.io/upgradeplan-name"
)

// Version helpers

func getUpgradeVersion(upgradePlan *managementv1beta1.UpgradePlan) string {
	if upgradePlan == nil {
		return "nonexistent"
	}

	if upgradePlan.Spec.Upgrade != nil {
		return *upgradePlan.Spec.Upgrade
	}

	if upgradePlan.Status.ReleaseMetadata != nil && upgradePlan.Status.ReleaseMetadata.Harvester != "" {
		return upgradePlan.Status.ReleaseMetadata.Harvester
	}

	return buildversion.Version
}

func getUpgradeToolkitImage(upgradePlan *managementv1beta1.UpgradePlan) string {
	if upgradePlan != nil {
		if image, ok := upgradePlan.Annotations[AnnotationUpgradeToolkitImage]; ok && image != "" {
			return image
		}
	}
	return upgradeToolkitImage
}

// getRepoScript only exists to simplify integration tests for upgrade-toolkit.
// it checks the annotation for repo script and overrides the default repo script
func getRepoScript(upgradePlan *managementv1beta1.UpgradePlan) string {
	if val, ok := upgradePlan.Annotations[AnnotationRepoScript]; ok && val != "" {
		return val
	}
	return repoScript
}

// pvcNameFromISOImageID returns the PVC name for a given ISOImageID.
// The PVC backing a VirtualMachineImage shares the VMImage's name
// and is always created in the harvester-system namespace.
func pvcNameFromISOImageID(isoImageID string) string {
	return isoImageID
}

func sanitizedVersion(version string) string {
	return strings.Replace(version, "+", "-", 1)
}

func getKubernetesVersion(upgradePlan *managementv1beta1.UpgradePlan) string {
	if upgradePlan != nil && upgradePlan.Status.ReleaseMetadata != nil {
		return sanitizedVersion(upgradePlan.Status.ReleaseMetadata.Kubernetes)
	}
	return ""
}

// Toleration helpers

func getDefaultTolerations() []corev1.Toleration {
	return []corev1.Toleration{
		{
			Key:      corev1.TaintNodeUnschedulable,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
		{
			Key:      corev1.TaintNodeUnreachable,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoExecute,
		},
		{
			Key:      "node-role.kubernetes.io/control-plane",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoExecute,
		},
		{
			Key:      "node-role.kubernetes.io/etcd",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoExecute,
		},
		{
			Key:      "kubernetes.io/arch",
			Operator: corev1.TolerationOpEqual,
			Effect:   corev1.TaintEffectNoSchedule,
			Value:    "amd64",
		},
		{
			Key:      "kubernetes.io/arch",
			Operator: corev1.TolerationOpEqual,
			Effect:   corev1.TaintEffectNoSchedule,
			Value:    "arm64",
		},
		{
			Key:      "kubernetes.io/arch",
			Operator: corev1.TolerationOpEqual,
			Effect:   corev1.TaintEffectNoSchedule,
			Value:    "arm",
		},
		{
			Key:      "kubevirt.io/drain",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
		{
			Key:      "CriticalAddonsOnly",
			Operator: corev1.TolerationOpExists,
		},
	}
}

// Phase and status helpers

func updateProgressingPhase(
	upgradePlan *managementv1beta1.UpgradePlan,
	phase managementv1beta1.UpgradePlanPhase,
	message string,
) {
	upgradePlan.Status.CurrentPhase = phase

	if !upgradePlan.ConditionExists(managementv1beta1.UpgradePlanProgressing) {
		upgradePlan.SetCondition(managementv1beta1.UpgradePlanProgressing, metav1.ConditionTrue, string(phase), message)
	} else {
		cond := upgradePlan.LookupCondition(managementv1beta1.UpgradePlanProgressing)
		upgradePlan.SetCondition(managementv1beta1.UpgradePlanProgressing, cond.Status, string(phase), message)
	}
}

func isTerminalPhase(phase managementv1beta1.UpgradePlanPhase) bool {
	return phase == managementv1beta1.UpgradePlanPhaseSucceeded ||
		phase == managementv1beta1.UpgradePlanPhaseFailed
}

// FindConflictingUpgrade returns the name of the first UpgradePlan (other than
// currentName) that has Progressing=True, or "" if none is found.
func FindConflictingUpgrade(ctx context.Context, c client.Reader, currentName string) (string, error) {
	var upgradePlanList managementv1beta1.UpgradePlanList
	if err := c.List(ctx, &upgradePlanList); err != nil {
		return "", fmt.Errorf("failed to list UpgradePlans: %w", err)
	}
	for _, existing := range upgradePlanList.Items {
		if existing.Name == currentName {
			continue
		}
		if existing.ConditionTrue(managementv1beta1.UpgradePlanProgressing) {
			return existing.Name, nil
		}
	}
	return "", nil
}

// Resource readiness checks

func IsVirtualMachineImageFinished(vmImage *harvesterv1beta1.VirtualMachineImage) (finished, success bool) {
	for _, condition := range vmImage.Status.Conditions {
		if condition.Type == harvesterv1beta1.ImageImported && condition.Status == corev1.ConditionTrue {
			finished, success = true, true
			return
		}
		if condition.Type == harvesterv1beta1.ImageImported && condition.Status == corev1.ConditionFalse {
			finished, success = true, false
			return
		}
		if condition.Type == harvesterv1beta1.ImageRetryLimitExceeded && condition.Status == corev1.ConditionTrue {
			finished, success = true, false
			return
		}
	}
	return
}

func isDeploymentReady(deploy *appsv1.Deployment) bool {
	if deploy.Spec.Replicas == nil {
		return false
	}
	return deploy.Status.AvailableReplicas >= *deploy.Spec.Replicas
}

func isServiceReady(ctx context.Context, c client.Client, svc *corev1.Service) bool {
	if svc.Spec.ClusterIP == "" {
		return false
	}
	return isAnyEndpointReady(ctx, c, svc)
}

func isAnyEndpointReady(ctx context.Context, c client.Client, svc *corev1.Service) bool {
	var epsList discoveryv1.EndpointSliceList
	if err := c.List(ctx, &epsList,
		client.InNamespace(svc.Namespace),
		client.MatchingLabels{serviceNameLabel: svc.Name},
	); err != nil {
		return false
	}

	for _, eps := range epsList.Items {
		for _, ep := range eps.Endpoints {
			if ep.Conditions.Ready != nil && *ep.Conditions.Ready {
				return true
			}
		}
	}

	return false
}

func isJobFinished(job *batchv1.Job) (finished, success bool) {
	for _, condition := range job.Status.Conditions {
		if condition.Type == batchv1.JobComplete && condition.Status == corev1.ConditionTrue {
			finished, success = true, true
			return
		}
		if condition.Type == batchv1.JobFailed && condition.Status == corev1.ConditionTrue {
			finished, success = true, false
			return
		}
	}
	return
}

func isPlanFinished(plan *upgradev1.Plan) bool {
	for _, condition := range plan.Status.Conditions {
		if condition.Type == string(upgradev1.PlanComplete) && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func isAnyPlanJobFailed(plan *upgradev1.Plan) bool {
	for _, condition := range plan.Status.Conditions {
		if condition.Type == string(upgradev1.PlanComplete) &&
			condition.Status == corev1.ConditionFalse &&
			condition.Reason == "JobFailed" {
			return true
		}
	}
	return false
}

func isTerminalState(status managementv1beta1.NodeUpgradeStatus) bool {
	return status.State == managementv1beta1.NodeStatePostDrained ||
		status.State == managementv1beta1.NodeStateSingleNodeUpgraded
}

// ShouldPauseNode returns true if the given node should be paused based on
// the UpgradePlan's NodeUpgradeOption.PauseNodes list.
func ShouldPauseNode(up *managementv1beta1.UpgradePlan, nodeName string) bool {
	opt := up.Spec.NodeUpgradeOption
	if opt == nil {
		return false
	}
	for _, n := range opt.PauseNodes {
		if n == nodeName {
			return true
		}
	}
	return false
}

// ReconcileJobSuspend patches the Job's spec.suspend field if it differs from the desired state.
func ReconcileJobSuspend(ctx context.Context, c client.Client, job *batchv1.Job, suspend bool) error {
	currentlySuspended := job.Spec.Suspend != nil && *job.Spec.Suspend
	if currentlySuspended == suspend {
		return nil
	}
	patch := client.MergeFrom(job.DeepCopy())
	job.Spec.Suspend = ptr.To(suspend)
	return c.Patch(ctx, job, patch)
}

func IsNodeUpgradeFailure(status managementv1beta1.NodeUpgradeStatus) bool {
	switch status.State {
	case managementv1beta1.NodeStatePreDrainFailed,
		managementv1beta1.NodeStatePostDrainFailed,
		managementv1beta1.NodeStateSingleNodeUpgradeFailed:
		return true
	}
	return false
}

func IsNodeUpgradePaused(status managementv1beta1.NodeUpgradeStatus) bool {
	return status.State == managementv1beta1.NodeStateUpgradePaused
}

// ConstructNodeJob builds a Job for node-upgrade operations (pre-drain, post-drain,
// or single-node-upgrade). It runs upgrade_node.sh with jobType as the argument.
func ConstructNodeJob(
	upgradePlan *managementv1beta1.UpgradePlan,
	nodeName, jobName, jobType, serviceAccountName string,
	suspend bool,
) *batchv1.Job {
	envVars := []corev1.EnvVar{
		{
			Name:  "HARVESTER_UPGRADEPLAN_NAME",
			Value: upgradePlan.Name,
		},
		{
			Name:  "HARVESTER_UPGRADE_NODE_NAME",
			Value: nodeName,
		},
	}

	if jobType == JobTypePostDrain || jobType == JobTypeSingleNodeUpgrade {
		envVars = append(envVars,
			corev1.EnvVar{
				Name: "HARVESTER_UPGRADE_POD_NAME",
				ValueFrom: &corev1.EnvVarSource{
					FieldRef: &corev1.ObjectFieldSelector{
						FieldPath: "metadata.name",
					},
				},
			},
		)
	}

	var suspendPtr *bool
	if suspend {
		suspendPtr = ptr.To(true)
	}

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: harvesterSystemNamespace,
			Labels: map[string]string{
				HarvesterUpgradePlanLabel:      upgradePlan.Name,
				HarvesterUpgradeComponentLabel: NodeComponent,
				HarvesterJobTypeLabel:          jobType,
				HarvesterUpgradeNodeLabel:      nodeName,
			},
		},
		Spec: batchv1.JobSpec{
			Suspend:                 suspendPtr,
			TTLSecondsAfterFinished: ptr.To[int32](defaultTTLSecondsAfterFinished),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						HarvesterUpgradePlanLabel:      upgradePlan.Name,
						HarvesterUpgradeComponentLabel: NodeComponent,
						HarvesterJobTypeLabel:          jobType,
						HarvesterUpgradeNodeLabel:      nodeName,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyNever,
					NodeName:           nodeName,
					ServiceAccountName: serviceAccountName,
					HostPID:            true,
					Tolerations:        getDefaultTolerations(),
					Containers: []corev1.Container{
						{
							Name:    "apply",
							Image:   fmt.Sprintf("%s:%s", getUpgradeToolkitImage(upgradePlan), getUpgradeVersion(upgradePlan)),
							Command: []string{"upgrade_node.sh"},
							Args:    []string{jobType},
							Env:     envVars,
							SecurityContext: &corev1.SecurityContext{
								Privileged: ptr.To(true),
								RunAsUser:  ptr.To(int64(0)),
							},
							VolumeMounts: []corev1.VolumeMount{
								{
									Name:      "host-root",
									MountPath: "/host",
								},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "host-root",
							VolumeSource: corev1.VolumeSource{
								HostPath: &corev1.HostPathVolumeSource{
									Path: "/",
								},
							},
						},
					},
				},
			},
		},
	}
}

// Generic resource helpers

func createOwnedAndFetch[T client.Object](
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	obj T,
) (T, error) {
	if err := controllerutil.SetControllerReference(owner, obj, scheme); err != nil {
		var zero T
		return zero, err
	}
	if err := c.Create(ctx, obj, &client.CreateOptions{}); err != nil {
		var zero T
		return zero, err
	}
	nn := types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	if err := c.Get(ctx, nn, obj); err != nil {
		var zero T
		return zero, err
	}
	return obj, nil
}

// GetOrCreate fetches the object at nn. If it does not exist, it creates it
// using build(), sets owner as the controller reference, and re-fetches it.
// The returned bool is true when the object was newly created.
func GetOrCreate[T client.Object](
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	nn types.NamespacedName,
	newObj func() T,
	build func() T,
	owner client.Object,
) (T, bool, error) {
	obj := newObj()
	if err := c.Get(ctx, nn, obj); err != nil {
		if apierrors.IsNotFound(err) {
			created, err := createOwnedAndFetch(ctx, c, scheme, owner, build())
			return created, err == nil, err
		}
		var zero T
		return zero, false, err
	}
	return obj, false, nil
}

// constructPlan builds a generic system-upgrade-controller Plan resource.
func constructPlan(
	upgradePlanName, componentName string,
	concurrency int,
	nodeSelector *metav1.LabelSelector,
	maintenance bool,
	prepare *upgradev1.ContainerSpec,
	container *upgradev1.ContainerSpec,
	version, serviceAccountName string,
) *upgradev1.Plan {
	planName := name.SafeConcatName(upgradePlanName, componentName)

	plan := &upgradev1.Plan{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				HarvesterUpgradePlanLabel:      upgradePlanName,
				HarvesterUpgradeComponentLabel: componentName,
			},
			Name:      planName,
			Namespace: cattleSystemNamespace,
		},
		Spec: upgradev1.PlanSpec{
			Concurrency:           int64(concurrency),
			JobActiveDeadlineSecs: ptr.To[int64](0),
			NodeSelector:          nodeSelector,
			ServiceAccountName:    serviceAccountName,
			Tolerations:           getDefaultTolerations(),
			Prepare:               prepare,
			Upgrade:               container,
			Version:               version,
		},
	}

	if maintenance {
		plan.Spec.Cordon = true
		plan.Spec.Drain = &upgradev1.DrainSpec{
			Force: true,
		}
	}

	return plan
}

// listManagedNodes returns all nodes labeled with harvesterManagedLabel=true.
func listManagedNodes(ctx context.Context, c client.Reader) ([]corev1.Node, error) {
	var nodeList corev1.NodeList
	if err := c.List(ctx, &nodeList, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(labels.Set{
			harvesterManagedLabel: valueTrue,
		}),
	}); err != nil {
		return nil, err
	}
	return nodeList.Items, nil
}

// countManagedNodes returns the number of nodes labeled with harvesterManagedLabel=true.
func countManagedNodes(ctx context.Context, c client.Reader) (int, error) {
	nodes, err := listManagedNodes(ctx, c)
	if err != nil {
		return 0, err
	}
	return len(nodes), nil
}

// IsWitnessNode returns true if the node has the witness role label.
func IsWitnessNode(node *corev1.Node) bool {
	_, ok := node.Labels[witnessNodeRoleLabel]
	return ok
}

// IsRestoreVMEnabled returns true if the UpgradePlan has restoreVM enabled.
func IsRestoreVMEnabled(up *managementv1beta1.UpgradePlan) bool {
	return up.Spec.RestoreVM != nil && *up.Spec.RestoreVM
}

// ConstructRestoreVMJob builds a Job that runs the restore-vm CLI command on a specific node.
func ConstructRestoreVMJob(
	upgradePlan *managementv1beta1.UpgradePlan,
	nodeName, jobName, serviceAccountName string,
) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: harvesterSystemNamespace,
			Labels: map[string]string{
				HarvesterUpgradePlanLabel:      upgradePlan.Name,
				HarvesterUpgradeComponentLabel: NodeComponent,
				HarvesterJobTypeLabel:          JobTypeRestoreVM,
				HarvesterUpgradeNodeLabel:      nodeName,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            ptr.To[int32](3),
			TTLSecondsAfterFinished: ptr.To[int32](defaultTTLSecondsAfterFinished),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						HarvesterUpgradePlanLabel:      upgradePlan.Name,
						HarvesterUpgradeComponentLabel: NodeComponent,
						HarvesterJobTypeLabel:          JobTypeRestoreVM,
						HarvesterUpgradeNodeLabel:      nodeName,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyNever,
					NodeName:           nodeName,
					ServiceAccountName: serviceAccountName,
					Tolerations:        getDefaultTolerations(),
					Containers: []corev1.Container{
						{
							Name:    "restore-vm",
							Image:   fmt.Sprintf("%s:%s", getUpgradeToolkitImage(upgradePlan), getUpgradeVersion(upgradePlan)),
							Command: []string{"upgrade-toolkit"},
							Args:    []string{"restore-vm", "--node", nodeName, "--upgrade", upgradePlan.Name},
						},
					},
				},
			},
		},
	}
}

// Skip-manifest Plan helpers

var manifestsToSkip = []string{"rke2-multus.yaml"}

const skipManifestScript = `#!/usr/bin/env sh
set -e

HOST_DIR="${HOST_DIR:-/host}"
MANIFESTS_DIR="$HOST_DIR/var/lib/rancher/rke2/server/manifests"

if [ -z "$MANIFESTS" ]; then
  echo "No manifests specified, nothing to do"
  exit 0
fi

if [ ! -d "$MANIFESTS_DIR" ]; then
  echo "Manifests directory $MANIFESTS_DIR does not exist, skipping"
  exit 0
fi

for manifest in $MANIFESTS; do
  skip_file="$MANIFESTS_DIR/${manifest}.skip"
  case "$SKIP_ACTION" in
    apply)
      echo "Creating skip file: $skip_file"
      touch "$skip_file"
      ;;
    remove)
      echo "Removing skip file: $skip_file"
      rm -vf "$skip_file"
      ;;
    *)
      echo "Unknown SKIP_ACTION: $SKIP_ACTION (must be 'apply' or 'remove')"
      exit 1
      ;;
  esac
done
`

func constructSkipManifestPlan(
	upgradePlan *managementv1beta1.UpgradePlan,
	manifests []string,
	skip bool,
	nodeCount int,
	serviceAccountName string,
) *upgradev1.Plan {
	action, component := "remove", SkipManifestsRemoveComponent
	if skip {
		action, component = "apply", SkipManifestsApplyComponent
	}

	selector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			harvesterManagedLabel: valueTrue,
		},
	}
	container := &upgradev1.ContainerSpec{
		Image:   getUpgradeToolkitImage(upgradePlan),
		Command: []string{"sh", "-c", skipManifestScript},
		Env: []corev1.EnvVar{
			{Name: "MANIFESTS", Value: strings.Join(manifests, " ")},
			{Name: "SKIP_ACTION", Value: action},
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(true),
			RunAsUser:  ptr.To(int64(0)),
		},
	}
	version := getUpgradeVersion(upgradePlan)

	plan := constructPlan(
		upgradePlan.Name, component, nodeCount, selector,
		false, nil, container, version, serviceAccountName,
	)

	plan.Spec.Tolerations = append(plan.Spec.Tolerations,
		corev1.Toleration{
			Key:      corev1.TaintNodeNotReady,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
		corev1.Toleration{
			Key:      "node.kubernetes.io/network-unavailable",
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		},
	)

	return plan
}

func ensureSkipManifestPlanCompleted(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	upgradePlan *managementv1beta1.UpgradePlan,
	skip bool,
	serviceAccountName string,
	nodeCount int,
) (waiting bool, failed bool, err error) {
	component := SkipManifestsRemoveComponent
	if skip {
		component = SkipManifestsApplyComponent
	}
	nn := types.NamespacedName{
		Namespace: cattleSystemNamespace,
		Name:      name.SafeConcatName(upgradePlan.Name, component),
	}

	plan, _, err := GetOrCreate(
		ctx, c, scheme, nn,
		func() *upgradev1.Plan { return &upgradev1.Plan{} },
		func() *upgradev1.Plan {
			return constructSkipManifestPlan(upgradePlan, manifestsToSkip, skip, nodeCount, serviceAccountName)
		},
		upgradePlan,
	)
	if err != nil {
		return false, false, err
	}

	if isPlanFinished(plan) {
		return false, false, nil
	}
	if isAnyPlanJobFailed(plan) {
		return false, true, nil
	}

	return true, false, nil
}

// RemoveSkipManifests creates an SUC Plan to remove .skip files from all
// managed nodes if skip manifests were previously applied. It returns
// (true, nil) when the Plan exists but has not completed yet.
func RemoveSkipManifests(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	upgradePlan *managementv1beta1.UpgradePlan,
	serviceAccountName string,
) (bool, error) {
	if upgradePlan.Status.SingleNode != nil {
		return false, nil
	}
	nodeCount, err := countManagedNodes(ctx, c)
	if err != nil {
		return false, err
	}
	if nodeCount == 0 {
		return false, nil
	}

	waiting, failed, err := ensureSkipManifestPlanCompleted(
		ctx, c, scheme, upgradePlan, false, serviceAccountName, nodeCount,
	)
	if err != nil {
		return false, err
	}
	if failed {
		return false, fmt.Errorf("skip-manifest remove plan job(s) failed")
	}
	return waiting, nil
}

// resolveImagePreloadConcurrency computes the effective SUC plan concurrency.
// It returns:
// - (concurrency, false) for normal operation
// - (0, true) when image preloading should be skipped entirely
func resolveImagePreloadConcurrency(opt *managementv1beta1.ImagePreloadOption, nodeCount int) (int, bool) {
	if opt == nil || opt.Concurrency == nil || *opt.Concurrency == 0 {
		return nodeCount, false
	}
	c := *opt.Concurrency
	if c < 0 {
		return 0, true
	}
	if c > nodeCount {
		return nodeCount, false
	}
	return c, false
}

func GeneratePlanName(upgradePlan *managementv1beta1.UpgradePlan, component string) string {
	return name.SafeConcatName(upgradePlan.Name, component)
}

// GenerateUpgradePlans will render chained SUC plans needed to trigger RKE2 and OS upgrades
func GenerateUpgradePlans(upgradePlan *managementv1beta1.UpgradePlan, component string, nodeSelector metav1.LabelSelector, planServiceAccount string, kubectlImage string) []*upgradev1.Plan {
	rke2LabelSelector := nodeSelector.DeepCopy()
	rke2LabelSelector.MatchLabels[PreDrainCompletedLabel] = "true"

	osLabelSelector := nodeSelector.DeepCopy()
	osLabelSelector.MatchLabels[RKE2UpgradeCompletedLabel] = "true"

	planLabel := PlanUpgradePrefix + component
	return []*upgradev1.Plan{
		{ // plan to trigger pre-drain of nodes
			// node controller watches the label PredDrainCompletedLabel
			// to update upgradeplan status
			ObjectMeta: metav1.ObjectMeta{
				Name:      GeneratePlanName(upgradePlan, component) + "-drain",
				Namespace: cattleSystemNamespace,
				Labels: map[string]string{
					planLabel:        "true",
					PlanNameLabelKey: upgradePlan.Name,
				},
			},
			Spec: upgradev1.PlanSpec{
				NodeSelector:          &nodeSelector,
				Concurrency:           1,
				JobActiveDeadlineSecs: ptr.To(int64(0)),
				ServiceAccountName:    planServiceAccount,
				Version:               *upgradePlan.Spec.Version,
				Exclusive:             true,
				// prepare runs the pre-drain script
				Prepare: &upgradev1.ContainerSpec{
					Image:   fmt.Sprintf("%s:%s", getUpgradeToolkitImage(upgradePlan), getUpgradeVersion(upgradePlan)),
					Command: []string{"do_upgrade_node.sh"},
					Args:    []string{PreDrainJobType},
					// prepare will run pre-drain script
				},
				// Upgrade runs the actual kubectl drain command
				Upgrade: &upgradev1.ContainerSpec{
					Image: kubectlImage,
					// exclude SUC job pods (including this one) from the drain, mirroring SUC's built-in drain
					Args: []string{"drain", "$(SYSTEM_UPGRADE_NODE_NAME)", "--pod-selector", "!upgrade.cattle.io/controller", "--ignore-daemonsets", "--delete-emptydir-data", "--force"},
					Env: []corev1.EnvVar{
						{
							Name:  "HARVESTER_UPGRADEPLAN_NAME",
							Value: upgradePlan.Name,
						},
						{
							Name:  "HARVESTER_UPGRADE_NODE_NAME",
							Value: "$(SYSTEM_UPGRADE_NODE_NAME)",
						},
						{
							Name:  "HARVESTER_SHUTDOWN_VM_ON_MIGRATION_FAILURE",
							Value: strconv.FormatBool(upgradePlan.Annotations[shutdownVMOnMigrationFailureAnnotation] == "true"),
						},
						{
							Name: "HARVESTER_UPGRADE_POD_NAME",
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{
									FieldPath: "metadata.name",
								},
							},
						},
					},
					SecurityContext: &corev1.SecurityContext{
						RunAsUser: ptr.To(int64(0)),
					},
				},
				PostCompleteLabels: map[string]string{
					PreDrainCompletedLabel: "true",
				},
				Tolerations: []corev1.Toleration{
					{
						Key:      "node.kubernetes.io/unschedulable",
						Operator: corev1.TolerationOpExists,
						Effect:   corev1.TaintEffectNoSchedule,
					},
				},
			},
		},
		{
			// node controller watches the label RKE2UpgradeCompletedLabel label
			// to update upgradeplan status
			ObjectMeta: metav1.ObjectMeta{
				Name:      GeneratePlanName(upgradePlan, component) + "-rke2-upgrade",
				Namespace: cattleSystemNamespace,
				Labels: map[string]string{
					planLabel:        "true",
					PlanNameLabelKey: upgradePlan.Name,
				},
			},
			Spec: upgradev1.PlanSpec{
				NodeSelector:          rke2LabelSelector,
				Concurrency:           1,
				JobActiveDeadlineSecs: ptr.To(int64(0)),
				ServiceAccountName:    planServiceAccount,
				Version:               *upgradePlan.Spec.Version,
				Exclusive:             true,
				// Upgrade runs the actual rancherd rke2 upgrade command
				// plan status already contains target RKE2 version which is passed
				// via environment variables
				Upgrade: &upgradev1.ContainerSpec{
					Image:   fmt.Sprintf("%s:%s", getUpgradeToolkitImage(upgradePlan), getUpgradeVersion(upgradePlan)),
					Command: []string{"do_upgrade_node.sh"},
					Args:    []string{RKE2UpgradeJobType},
					Env: []corev1.EnvVar{
						{
							Name:  "HARVESTER_UPGRADEPLAN_NAME",
							Value: upgradePlan.Name,
						},
						{
							Name:  "HARVESTER_UPGRADE_NODE_NAME",
							Value: "$(SYSTEM_UPGRADE_NODE_NAME)",
						},
						{
							Name: "HARVESTER_UPGRADE_POD_NAME",
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{
									FieldPath: "metadata.name",
								},
							},
						},
						{
							Name:  "HARVESTER_RKE2_VERSION",
							Value: upgradePlan.Status.ReleaseMetadata.Kubernetes,
						},
					},
					SecurityContext: &corev1.SecurityContext{
						RunAsUser: ptr.To(int64(0)),
					},
				},
				PostCompleteLabels: map[string]string{
					RKE2UpgradeCompletedLabel: "true",
				},
				Tolerations: []corev1.Toleration{
					{
						Key:      "node.kubernetes.io/unschedulable",
						Operator: corev1.TolerationOpExists,
						Effect:   corev1.TaintEffectNoSchedule,
					},
				},
			},
		},
		{
			// node controller watches the label OSUpgradeCompletedLabel label
			// to update upgradeplan status
			ObjectMeta: metav1.ObjectMeta{
				Name:      GeneratePlanName(upgradePlan, component) + "-os-upgrade",
				Namespace: cattleSystemNamespace,
				Labels: map[string]string{
					planLabel:        "true",
					PlanNameLabelKey: upgradePlan.Name,
				},
			},
			Spec: upgradev1.PlanSpec{
				NodeSelector:          osLabelSelector,
				Concurrency:           1,
				JobActiveDeadlineSecs: ptr.To(int64(0)),
				ServiceAccountName:    planServiceAccount,
				Version:               *upgradePlan.Spec.Version,
				Exclusive:             true,
				// Upgrade runs the actual rancherd rke2 upgrade command
				// plan status already contains target RKE2 version which is passed
				// via environment variables
				Upgrade: &upgradev1.ContainerSpec{
					Image:   fmt.Sprintf("%s:%s", getUpgradeToolkitImage(upgradePlan), getUpgradeVersion(upgradePlan)),
					Command: []string{"do_upgrade_node.sh"},
					Args:    []string{PostDrainJobType},
					Env: []corev1.EnvVar{
						{
							Name:  "HARVESTER_UPGRADEPLAN_NAME",
							Value: upgradePlan.Name,
						},
						{
							Name:  "HARVESTER_UPGRADE_NODE_NAME",
							Value: "$(SYSTEM_UPGRADE_NODE_NAME)",
						},
						{
							Name: "HARVESTER_UPGRADE_POD_NAME",
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{
									FieldPath: "metadata.name",
								},
							},
						},
						{
							Name:  "HARVESTER_RKE2_VERSION",
							Value: upgradePlan.Status.ReleaseMetadata.Kubernetes,
						},
					},
					SecurityContext: &corev1.SecurityContext{
						RunAsUser: ptr.To(int64(0)),
					},
				},
				PostCompleteLabels: map[string]string{
					OSUpgradeCompletedLabel: "true",
				},
				Tolerations: []corev1.Toleration{
					{
						Key:      "node.kubernetes.io/unschedulable",
						Operator: corev1.TolerationOpExists,
						Effect:   corev1.TaintEffectNoSchedule,
					},
				},
			},
		},
		{
			// node controller watches the label OSUpgradeCompletedLabel label
			// to update upgradeplan status
			ObjectMeta: metav1.ObjectMeta{
				Name:      GeneratePlanName(upgradePlan, component) + "-uncordon",
				Namespace: cattleSystemNamespace,
				Labels: map[string]string{
					planLabel:        "true",
					PlanNameLabelKey: upgradePlan.Name,
				},
			},
			Spec: upgradev1.PlanSpec{
				NodeSelector:          osLabelSelector,
				Concurrency:           1,
				JobActiveDeadlineSecs: ptr.To(int64(0)),
				ServiceAccountName:    planServiceAccount,
				Version:               *upgradePlan.Spec.Version,
				Exclusive:             true,
				// Upgrade runs the actual rancherd rke2 upgrade command
				// plan status already contains target RKE2 version which is passed
				// via environment variables
				Upgrade: &upgradev1.ContainerSpec{
					Image: kubectlImage,
					// exclude SUC job pods (including this one) from the drain, mirroring SUC's built-in drain
					Args: []string{"uncordon", "$(SYSTEM_UPGRADE_NODE_NAME)"},
					Env: []corev1.EnvVar{
						{
							Name:  "HARVESTER_UPGRADEPLAN_NAME",
							Value: upgradePlan.Name,
						},
						{
							Name:  "HARVESTER_UPGRADE_NODE_NAME",
							Value: "$(SYSTEM_UPGRADE_NODE_NAME)",
						},
						{
							Name:  "HARVESTER_SHUTDOWN_VM_ON_MIGRATION_FAILURE",
							Value: strconv.FormatBool(upgradePlan.Annotations[shutdownVMOnMigrationFailureAnnotation] == "true"),
						},
						{
							Name: "HARVESTER_UPGRADE_POD_NAME",
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{
									FieldPath: "metadata.name",
								},
							},
						},
					},
					SecurityContext: &corev1.SecurityContext{
						RunAsUser: ptr.To(int64(0)),
					},
				},
				Tolerations: []corev1.Toleration{
					{
						Key:      "node.kubernetes.io/unschedulable",
						Operator: corev1.TolerationOpExists,
						Effect:   corev1.TaintEffectNoSchedule,
					},
				},
			},
		},
	}
}

func LabelNodes(ctx context.Context, nodes []*corev1.Node, upgradePlan *managementv1beta1.UpgradePlan, component string, client client.Client) error {
	planName := GeneratePlanName(upgradePlan, component)
	label := PlanUpgradePrefix + planName

	for _, node := range nodes {
		nodeCopy := node.DeepCopy()
		nodeCopy.Labels[label] = "disabled"
		if !reflect.DeepEqual(node.Labels, nodeCopy.Labels) {
			if err := client.Update(ctx, nodeCopy); err != nil {
				return err
			}
		}
	}
	return nil
}
