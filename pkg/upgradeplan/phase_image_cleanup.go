package upgradeplan

import (
	"context"
	"reflect"

	"github.com/go-logr/logr"

	"net/http"
	"strings"
	"time"

	upgradev1 "github.com/rancher/system-upgrade-controller/pkg/apis/upgrade.cattle.io/v1"
	"github.com/rancher/wrangler/v3/pkg/name"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"

	managementv1beta1 "github.com/harvester/upgrade-toolkit/api/v1beta1"
)

const (
	currentVersion     = "current"
	imageCleanupScript = `#!/usr/bin/env sh
HOST_DIR="${HOST_DIR:-/host}"
export CONTAINER_RUNTIME_ENDPOINT=unix:///$HOST_DIR/run/k3s/containerd/containerd.sock
export CONTAINERD_ADDRESS=$HOST_DIR/run/k3s/containerd/containerd.sock
CRICTL="$HOST_DIR/$(readlink $HOST_DIR/var/lib/rancher/rke2/bin)/crictl"
if [ -z "$CRICTL" ]; then
    echo "Failed to locate host crictl binary."
    exit 0
fi
for img in $IMAGES; do
    echo "Removing image: $img"
    "$CRICTL" rmi "$img" || echo "  Warning: failed to remove $img (non-fatal)"
done
`
)

// ImageCleanupPhase purges stale container images from all nodes via a
// system-upgrade-controller Plan. It compares the image lists of the previous
// and current versions to determine which images are no longer needed.
type ImageCleanupPhase struct {
	*PhaseDeps
}

func NewImageCleanupPhase(deps *PhaseDeps) *ImageCleanupPhase {
	return &ImageCleanupPhase{PhaseDeps: deps}
}

func (p *ImageCleanupPhase) Name() string { return "ImageCleanup" }

func (p *ImageCleanupPhase) Run(
	ctx context.Context,
	upgradePlan *managementv1beta1.UpgradePlan,
) (ctrl.Result, error) {
	log := logr.FromContextOrDiscard(ctx)
	log.V(1).Info("handle image cleanup")

	// ensure plan labels are removed from nodes
	// this is needed to ensure subsequent plans run correctly
	// in case upgradeplan name is reused and for some weird
	// edge case the node labels match
	nodeList := &corev1.NodeList{}
	if err := p.Client.List(ctx, nodeList); err != nil {
		return ctrl.Result{}, err
	}

	// remove node labels //
	for _, node := range nodeList.Items {
		nodeCopy := node.DeepCopy()
		for k := range nodeCopy.Labels {
			if strings.Contains(k, PlanUpgradePrefix) {
				delete(node.Labels, k)
			}
		}
		if !reflect.DeepEqual(node, nodeCopy) {
			log.V(1).Info("cleaning up plan labels from node", "node", node.Name)
			if err := p.Client.Update(ctx, nodeCopy); err != nil {
				log.Error(err, "failed to update node")
			}
		}
	}

	plan, err := p.getOrCreatePlanForImageCleanup(ctx, upgradePlan)
	if err != nil {
		if IsImageListNotFound(err) {
			log.V(1).Info("image list not found, skipping image cleanup", "error", err.Error())
			p.RecordEvent(upgradePlan, corev1.EventTypeWarning, "ImageCleanupSkipped",
				"Image list not available in upgrade repository; skipping stale image cleanup",
			)
			updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseCleanedUp, "")
			return ctrl.Result{}, nil
		}
		log.Error(err, "unable to get or create image-cleanup plan")
		return ctrl.Result{}, err
	}

	// Plan may be nil when there are no images to clean up.
	if plan == nil {
		log.V(1).Info("no stale images to clean up, skipping")
		updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseCleanedUp, "")
		return ctrl.Result{}, nil
	}

	if !isPlanFinished(plan) {
		if isAnyPlanJobFailed(plan) {
			log.V(0).Info("image-cleanup plan job failed")
			updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseFailed, "image-cleanup plan job(s) failed")
			return ctrl.Result{}, nil
		}

		log.V(1).Info("image-cleanup plan running")
		updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseCleaningUp, "")
		return ctrl.Result{}, nil
	}

	updateProgressingPhase(upgradePlan, managementv1beta1.UpgradePlanPhaseCleanedUp, "")
	return ctrl.Result{}, nil
}

func (p *ImageCleanupPhase) getOrCreatePlanForImageCleanup(
	ctx context.Context,
	up *managementv1beta1.UpgradePlan,
) (*upgradev1.Plan, error) {
	log := logr.FromContextOrDiscard(ctx)
	nn := types.NamespacedName{
		Namespace: cattleSystemNamespace,
		Name:      name.SafeConcatName(up.Name, ImageCleanupComponent),
	}

	// Check if the Plan already exists before computing the diff (avoid
	// re-fetching image lists on every reconcile).
	existing := &upgradev1.Plan{}
	if err := p.Client.Get(ctx, nn, existing); err == nil {
		return existing, nil
	}

	// Plan does not exist yet — compute the image diff.
	imagesToPurge, err := p.computeImageDiff(ctx, up)
	if err != nil {
		return nil, err
	}
	if len(imagesToPurge) == 0 {
		return nil, nil
	}

	log.V(1).Info("creating image-cleanup plan", "imageCount", len(imagesToPurge))

	obj, _, err := GetOrCreate(
		ctx, p.Client, p.Scheme, nn,
		func() *upgradev1.Plan { return &upgradev1.Plan{} },
		func() *upgradev1.Plan {
			return constructPlanForImageCleanup(up, imagesToPurge, p.PlanServiceAccount)
		},
		up,
	)
	return obj, err
}

func (p *ImageCleanupPhase) computeImageDiff(
	ctx context.Context,
	up *managementv1beta1.UpgradePlan,
) ([]string, error) {
	if up.Status.PreviousVersion == nil {
		return nil, nil
	}

	baseURL := repoBaseURL(up.Name)
	httpClient := &http.Client{Timeout: 30 * time.Second}

	previousVersion := *up.Status.PreviousVersion

	previousImages, err := fetchImageList(ctx, httpClient, baseURL, previousVersion)
	if err != nil {
		return nil, err
	}

	currentImages, err := fetchImageList(ctx, httpClient, baseURL, currentVersion)
	if err != nil {
		return nil, err
	}

	diff := imagesDiff(previousImages, currentImages)
	return filterRetainedImages(diff), nil
}

func constructPlanForImageCleanup(
	upgradePlan *managementv1beta1.UpgradePlan,
	imagesToPurge []string,
	serviceAccountName string,
) *upgradev1.Plan {
	selector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			harvesterManagedLabel: valueTrue,
		},
	}
	container := &upgradev1.ContainerSpec{
		Image:   getUpgradeToolkitImage(upgradePlan),
		Command: []string{"sh", "-c", imageCleanupScript},
		Env: []corev1.EnvVar{
			{
				Name:  "IMAGES",
				Value: strings.Join(imagesToPurge, " "),
			},
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(true),
			RunAsUser:  ptr.To(int64(0)),
		},
	}
	version := getUpgradeVersion(upgradePlan)

	return constructPlan(
		upgradePlan.Name, ImageCleanupComponent, 1, selector,
		false, nil, container, version, serviceAccountName,
	)
}
