package fakecontrollers

import (
	"context"

	"github.com/go-logr/logr"
	harvesterv1 "github.com/harvester/harvester/pkg/apis/harvesterhci.io/v1beta1"
	"github.com/harvester/upgrade-toolkit/pkg/upgradeplan"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	types "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// fake vmimage controller for tests

// JobReconciler reconciles a Job object
type VMImageReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Log    logr.Logger
}

// SetupWithManager sets up the controller with the Manager.
func (r *VMImageReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&harvesterv1.VirtualMachineImage{}).
		Named("vmimage").
		Complete(r)
}

// reconcile vmImage
func (r *VMImageReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// reconcile just marks VMImage object as ready
	vmImageObj := &harvesterv1.VirtualMachineImage{}
	if err := r.Get(ctx, req.NamespacedName, vmImageObj); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// ignore vm images about to be deleted
	if vmImageObj.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	if harvesterv1.ImageImported.IsTrue(vmImageObj) {
		return ctrl.Result{}, nil
	}

	harvesterv1.ImageImported.True(vmImageObj)

	err := r.Update(ctx, vmImageObj)
	if err != nil {
		return ctrl.Result{}, err
	}

	// check and create if PVC is needed
	pvc, err := r.generatePVC(vmImageObj)
	if err != nil {
		return ctrl.Result{}, err
	}
	// checkOrCreate PVC

	pvcKey := types.NamespacedName{Name: pvc.Name, Namespace: pvc.Namespace}
	_, _, err = upgradeplan.GetOrCreate(context.TODO(), r.Client, r.Scheme, pvcKey,
		func() *corev1.PersistentVolumeClaim { return &corev1.PersistentVolumeClaim{} },
		func() *corev1.PersistentVolumeClaim { return pvc },
		vmImageObj)
	return ctrl.Result{}, err
}

func (r *VMImageReconciler) generatePVC(
	vmImageObj *harvesterv1.VirtualMachineImage,
) (*corev1.PersistentVolumeClaim, error) {
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      vmImageObj.Name,
			Namespace: "harvester-system",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("100Mi"),
				},
			},
		},
	}
	if err := ctrl.SetControllerReference(vmImageObj, pvc, r.Scheme); err != nil {
		return nil, err
	}
	return pvc, nil
}
