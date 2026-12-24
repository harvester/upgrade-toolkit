package upgradeplan

import "time"

const (
	RequeueAfterDuration = 1 * time.Second
	HttpGetRetryInterval = 10 * time.Second

	HarvesterSystemNamespace = harvesterSystemNamespace
	LonghornSystemNamespace  = "longhorn-system"

	AnnotationPrefix         = "management.harvesterhci.io"
	LabelPrefix              = AnnotationPrefix
	UpstreamAnnotationPrefix = "harvesterhci.io"
	SUCLabelPrefix           = "upgrade.cattle.io"

	// Longhorn replica replenishment wait interval management
	LonghornSettingReplicaReplenishment          = "replica-replenishment-wait-interval"
	AnnotationReplicaReplenishmentOriginal       = AnnotationPrefix + "/" + LonghornSettingReplicaReplenishment
	ExtendedReplicaReplenishmentWaitInterval int = 1800

	// Descheduler addon management during node upgrade
	DeschedulerAddonName            = "descheduler"
	DeschedulerAddonNamespace       = "kube-system"
	AnnotationDeschedulerWasEnabled = AnnotationPrefix + "/descheduler-was-enabled"

	// Skip-manifest tracking during node upgrade
	AnnotationSkipManifestsApplied = AnnotationPrefix + "/skip-rke2-manifests-applied"

	HarvesterUpgradeImageAnnotation = UpstreamAnnotationPrefix + "/" + "os-upgrade-image"

	HarvesterUpgradePlanLabel = LabelPrefix + "/" + "upgrade-plan"

	HarvesterUpgradeComponentLabel = LabelPrefix + "/" + "upgrade-component"
	PrepareComponent               = "image-preload"
	ClusterComponent               = "cluster-upgrade"
	ControlPlaneComponent          = "controlplane"
	WorkerComponent                = "worker"
	NodeComponent                  = "node-upgrade"
	ImageCleanupComponent          = "image-cleanup"
	SkipManifestsApplyComponent    = "apply-skip-rke2-manifests"
	SkipManifestsRemoveComponent   = "remove-skip-rke2-manifests"

	// Label on image-preload Jobs set by SUC
	SUCNodeLabel = SUCLabelPrefix + "/" + "node"

	// Rancher V2 Provisioning
	FleetLocalNamespace = "fleet-local"
	LocalClusterName    = "local"

	// KubeVirt workload update management
	HarvesterManagedChartName                = "harvester"
	KubeVirtObjectName                       = "kubevirt"
	KubeVirtWorkloadUpdateMethodsJSONPointer = "/spec/workloadUpdateStrategy/workloadUpdateMethods"
	kubeVirtKind                             = "KubeVirt"

	// Env var / container names used in generated SUC plans and jobs
	upgradePlanNameEnv = "HARVESTER_UPGRADEPLAN_NAME"
	applyContainerName = "apply"

	// Annotations on machine-plan Secrets set by Rancher
	RKE2PreDrainAnnotation  = "rke.cattle.io/pre-drain"
	RKE2PostDrainAnnotation = "rke.cattle.io/post-drain"

	// Annotations set by us to signal hook completion to Rancher
	PreHookAnnotation  = AnnotationPrefix + "/" + "pre-hook"
	PostHookAnnotation = AnnotationPrefix + "/" + "post-hook"

	// Annotation on Node objects to track expected OS version during reboot
	PendingOSImageAnnotation = AnnotationPrefix + "/" + "pendingOSImage"

	// Labels for node-upgrade Jobs
	HarvesterUpgradeNodeLabel = LabelPrefix + "/" + "node"
	HarvesterJobTypeLabel     = LabelPrefix + "/" + "job-type"
	JobTypePreDrain           = "pre-drain"
	JobTypePostDrain          = "post-drain"
	JobTypeSingleNodeUpgrade  = "single-node-upgrade"
	JobTypeRestoreVM          = "restore-vm"
	// Finalizer for UpgradePlan cleanup on deletion
	UpgradePlanFinalizer = AnnotationPrefix + "/" + "upgradeplan-cleanup"

	// Annotation to allow deletion of a progressing UpgradePlan (two-step safeguard)
	AnnotationAllowDeletion = AnnotationPrefix + "/" + "allow-deletion"

	// Annotation to skip webhook validation entirely
	AnnotationSkipWebhook = AnnotationPrefix + "/" + "skip-webhook"

	// Annotation to skip single-replica detached volume check
	AnnotationSkipSingleReplicaDetachedVol = AnnotationPrefix + "/" + "skip-single-replica-detached-vol"

	// Annotation to skip garbage collection threshold check during upgrade
	AnnotationSkipGCThresholdCheck = AnnotationPrefix + "/" + "skip-garbage-collection-threshold-check"

	// Annotation to override the upgrade-toolkit image (repo+name, not tag)
	AnnotationUpgradeToolkitImage = AnnotationPrefix + "/" + "upgrade-toolkit-image"

	// Annotation to set minimum certificate expiration days before upgrade
	AnnotationMinCertsExpirationInDay = AnnotationPrefix + "/" + "min-certs-expiration-in-day"

	// RKE2 internal IP annotation on nodes
	RKE2InternalIPAnnotation = "rke2.io/internal-ip"

	// Machine-plan Secret
	MachinePlanSecretType   = "rke.cattle.io/machine-plan"
	MachinePlanMachineLabel = "rke.cattle.io/machine-name"

	// Common label/annotation values
	valueTrue = "true"

	// Annotation to define custom repo script on the upgrade plan object.
	// this is useful for faking setup in e2e tests
	AnnotationRepoScript = AnnotationPrefix + "/" + "repo-script"
)
