/*
Copyright The etcd-operator Authors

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

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

const (
	// ReasonPodMissing indicates one or more Ready, non-terminating EtcdMembers have no Pod.
	ReasonPodMissing = "PodMissing"

	defaultHealthMonitorReconciliationTimeout = 1 * time.Minute
)

// EtcdHealthMonitorReconciler continuously observes cluster health for each
// EtcdHealthMonitor CR and updates its Status on health transitions.
type EtcdHealthMonitorReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// MaxConcurrentReconciles is the maximum number of concurrent Reconciles.
	// Values <= 0 fall back to the controller-runtime default (1).
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=operator.etcd.io,resources=etcdhealthmonitors,verbs=get;list;watch
// +kubebuilder:rbac:groups=operator.etcd.io,resources=etcdhealthmonitors/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operator.etcd.io,resources=etcdclusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=operator.etcd.io,resources=etcdmembers,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch

// Reconcile checks whether every non-terminating EtcdMember owned by the
// target EtcdCluster has a Pod, updates EtcdHealthMonitor.Status only when it
// changes, and requeues after Spec.MonitorInterval.
func (r *EtcdHealthMonitorReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	healthMon := &ecv1alpha1.EtcdHealthMonitor{}
	if err := r.Get(ctx, req.NamespacedName, healthMon); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if healthMon.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	ec := &ecv1alpha1.EtcdCluster{}
	if err := r.Get(ctx, types.NamespacedName{Name: healthMon.Spec.ClusterName, Namespace: healthMon.Namespace}, ec); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if ec.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	members, err := listOwnedMembers(ctx, r.Client, ec)
	if err != nil {
		return ctrl.Result{}, err
	}
	pods, err := listOwnedPods(ctx, r.Client, ec, members)
	if err != nil {
		return ctrl.Result{}, err
	}

	missingPods := findMissingMemberPods(members, pods)

	newStatus := ecv1alpha1.EtcdHealthMonitorStatus{
		Healthy:            true,
		LastTransitionTime: healthMon.Status.LastTransitionTime,
	}
	if len(missingPods) > 0 {
		newStatus.Healthy = false
		newStatus.Reason = ReasonPodMissing
		newStatus.Message = fmt.Sprintf("the following pods are missing: %s", strings.Join(missingPods, ", "))
	}

	if newStatus.LastTransitionTime == nil || newStatus.Healthy != healthMon.Status.Healthy {
		now := metav1.Now()
		newStatus.LastTransitionTime = &now
	}

	if !equality.Semantic.DeepEqual(healthMon.Status, newStatus) {
		healthMon.Status = newStatus
		if err := r.Status().Update(ctx, healthMon); err != nil {
			return ctrl.Result{}, err
		}
		logger.Info("Updated EtcdHealthMonitor status",
			"healthy", newStatus.Healthy,
			"reason", newStatus.Reason,
			"message", newStatus.Message)
	}

	return ctrl.Result{RequeueAfter: healthMon.Spec.MonitorInterval.Duration}, nil
}

// findMissingMemberPods returns the names of Ready, non-terminating
// EtcdMembers that do not have their pod.
func findMissingMemberPods(members []ecv1alpha1.EtcdMember, pods []*corev1.Pod) []string {
	var missing []string
	for i := range members {
		if members[i].DeletionTimestamp != nil || members[i].Status.Phase != ecv1alpha1.EtcdMemberReady {
			continue
		}
		if !slices.ContainsFunc(pods, func(p *corev1.Pod) bool { return p.Name == members[i].Name }) {
			missing = append(missing, members[i].Name)
		}
	}
	return missing
}

// SetupWithManager sets up the controller with the Manager.
func (r *EtcdHealthMonitorReconciler) SetupWithManager(mgr ctrl.Manager) error {
	opts := ctrlcontroller.Options{ReconciliationTimeout: defaultHealthMonitorReconciliationTimeout}
	if r.MaxConcurrentReconciles > 0 {
		opts.MaxConcurrentReconciles = r.MaxConcurrentReconciles
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&ecv1alpha1.EtcdHealthMonitor{}).
		WithOptions(opts).
		Complete(r)
}
