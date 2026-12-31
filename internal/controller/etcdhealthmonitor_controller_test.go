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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
)

func TestEtcdHealthMonitorReconcile(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	const (
		clusterName = "etcd"
		namespace   = "default"
		clusterUID  = types.UID("cluster-uid-1")
	)

	beforeDeleteTime := metav1.NewTime(time.Now().Add(-5 * time.Minute).Truncate(time.Second))
	deletingTime := metav1.NewTime(time.Now().Truncate(time.Second))

	makeCluster := func(deleting bool) *ecv1alpha1.EtcdCluster {
		ec := &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName,
				Namespace: namespace,
				UID:       clusterUID,
			},
			Spec: ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
		}
		if deleting {
			ec.DeletionTimestamp = &deletingTime
			ec.Finalizers = []string{clusterCleanupFinalizer}
		}
		return ec
	}

	makeMonitor := func(interval time.Duration, status ecv1alpha1.EtcdHealthMonitorStatus, deleting bool) *ecv1alpha1.EtcdHealthMonitor {
		hm := &ecv1alpha1.EtcdHealthMonitor{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName,
				Namespace: namespace,
				Labels:    clusterNameLabels(clusterName),
			},
			Spec: ecv1alpha1.EtcdHealthMonitorSpec{
				ClusterName:     clusterName,
				MonitorInterval: metav1.Duration{Duration: interval},
			},
			Status: status,
		}
		if deleting {
			hm.DeletionTimestamp = &deletingTime
			hm.Finalizers = []string{"test.etcd.io/finalizer"}
		}
		return hm
	}

	makeMember := func(ordinal int, deleting bool) *ecv1alpha1.EtcdMember {
		name := fmt.Sprintf("%s-%d", clusterName, ordinal)
		m := &ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				Labels:    clusterNameLabels(clusterName),
				UID:       types.UID("member-uid-" + name),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       clusterName,
					UID:        clusterUID,
					Controller: new(true),
				}},
			},
			Spec: ecv1alpha1.EtcdMemberSpec{
				ClusterName: clusterName,
				Ordinal:     ordinal,
				Version:     testEtcdVersion,
			},
			Status: ecv1alpha1.EtcdMemberStatus{
				Phase: ecv1alpha1.EtcdMemberReady,
			},
		}
		if deleting {
			m.DeletionTimestamp = &deletingTime
			m.Finalizers = []string{memberCleanupFinalizer}
		}
		return m
	}

	makePod := func(ordinal int) *corev1.Pod {
		name := fmt.Sprintf("%s-%d", clusterName, ordinal)
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespace,
				Labels:    clusterNameLabels(clusterName),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdMember",
					Name:       name,
					UID:        types.UID("member-uid-" + name),
					Controller: new(true),
				}},
			},
		}
	}

	const (
		beingDeleted    = true
		notBeingDeleted = false
	)

	tests := []struct {
		name                   string
		monitor                *ecv1alpha1.EtcdHealthMonitor
		cluster                *ecv1alpha1.EtcdCluster
		members                []*ecv1alpha1.EtcdMember
		pods                   []*corev1.Pod
		wantRequeueAfter       time.Duration
		wantStatusUpdate       bool
		wantHealthy            bool
		wantReason             string
		wantMessage            string
		wantTransitionChanged  bool
		skipStatusVerification bool
	}{
		{
			name:                   "monitor not found stops polling",
			monitor:                nil,
			cluster:                makeCluster(notBeingDeleted),
			wantRequeueAfter:       0,
			wantStatusUpdate:       false,
			skipStatusVerification: true,
		},
		{
			name:                   "deleting monitor stops polling",
			monitor:                makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{}, beingDeleted),
			cluster:                makeCluster(notBeingDeleted),
			wantRequeueAfter:       0,
			wantStatusUpdate:       false,
			skipStatusVerification: true,
		},
		{
			name:                   "owning cluster not found stops polling",
			monitor:                makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{}, notBeingDeleted),
			cluster:                nil,
			wantRequeueAfter:       0,
			wantStatusUpdate:       false,
			skipStatusVerification: true,
		},
		{
			name:                   "deleting owning cluster stops polling",
			monitor:                makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{}, notBeingDeleted),
			cluster:                makeCluster(beingDeleted),
			wantRequeueAfter:       0,
			wantStatusUpdate:       false,
			skipStatusVerification: true,
		},
		{
			name:                  "all owned members have pods sets Healthy true",
			monitor:               makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), makeMember(2, notBeingDeleted)},
			pods:                  []*corev1.Pod{makePod(0), makePod(1), makePod(2)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      true,
			wantHealthy:           true,
			wantTransitionChanged: true,
		},
		{
			name: "steady-state healthy skips status update and preserves LastTransitionTime",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            true,
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), makeMember(2, notBeingDeleted)},
			pods:                  []*corev1.Pod{makePod(0), makePod(1), makePod(2)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      false,
			wantHealthy:           true,
			wantTransitionChanged: false,
		},
		{
			name: "single missing pod makes unhealthy with reason set to PodMissing",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            true,
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), makeMember(2, notBeingDeleted)},
			pods:                  []*corev1.Pod{makePod(0), makePod(2)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      true,
			wantHealthy:           false,
			wantReason:            ReasonPodMissing,
			wantMessage:           "the following pods are missing: etcd-1",
			wantTransitionChanged: true,
		},
		{
			name: "multiple missing pods detected",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            true,
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(2, notBeingDeleted), makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted)},
			pods:                  []*corev1.Pod{makePod(1)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      true,
			wantHealthy:           false,
			wantReason:            ReasonPodMissing,
			wantMessage:           "the following pods are missing: etcd-0, etcd-2",
			wantTransitionChanged: true,
		},
		{
			name: "recreated pod transitions back to Healthy",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            false,
				Reason:             ReasonPodMissing,
				Message:            "the following pods are missing: etcd-1",
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), makeMember(2, notBeingDeleted)},
			pods:                  []*corev1.Pod{makePod(0), makePod(1), makePod(2)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      true,
			wantHealthy:           true,
			wantTransitionChanged: true,
		},
		{
			name: "terminating member without pod is ignored",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            true,
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster:               makeCluster(notBeingDeleted),
			members:               []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), makeMember(2, beingDeleted)},
			pods:                  []*corev1.Pod{makePod(0), makePod(1)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      false,
			wantHealthy:           true,
			wantTransitionChanged: false,
		},
		{
			name: "non-Ready member without pod is ignored",
			monitor: makeMonitor(15*time.Second, ecv1alpha1.EtcdHealthMonitorStatus{
				Healthy:            true,
				LastTransitionTime: &beforeDeleteTime,
			}, notBeingDeleted),
			cluster: makeCluster(notBeingDeleted),
			members: func() []*ecv1alpha1.EtcdMember {
				m2 := makeMember(2, notBeingDeleted)
				m2.Status.Phase = ecv1alpha1.EtcdMemberProvisioning
				return []*ecv1alpha1.EtcdMember{makeMember(0, notBeingDeleted), makeMember(1, notBeingDeleted), m2}
			}(),
			pods:                  []*corev1.Pod{makePod(0), makePod(1)},
			wantRequeueAfter:      15 * time.Second,
			wantStatusUpdate:      false,
			wantHealthy:           true,
			wantTransitionChanged: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			var objs []client.Object
			if tt.monitor != nil {
				objs = append(objs, tt.monitor)
			}
			if tt.cluster != nil {
				objs = append(objs, tt.cluster)
			}
			for _, m := range tt.members {
				objs = append(objs, m)
			}
			for _, p := range tt.pods {
				objs = append(objs, p)
			}

			var statusUpdated bool
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&ecv1alpha1.EtcdHealthMonitor{}).
				WithObjects(objs...).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						statusUpdated = true
						return c.SubResource(subResourceName).Update(ctx, obj, opts...)
					},
				}).
				Build()

			r := &EtcdHealthMonitorReconciler{Client: fakeClient, Scheme: scheme}
			res, err := r.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: clusterName, Namespace: namespace},
			})
			require.NoError(t, err)
			assert.Equal(t, tt.wantRequeueAfter, res.RequeueAfter)
			assert.Equal(t, tt.wantStatusUpdate, statusUpdated)

			if tt.skipStatusVerification {
				return
			}

			got := &ecv1alpha1.EtcdHealthMonitor{}
			require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: clusterName, Namespace: namespace}, got))
			assert.Equal(t, tt.wantHealthy, got.Status.Healthy)
			assert.Equal(t, tt.wantReason, got.Status.Reason)
			assert.Equal(t, tt.wantMessage, got.Status.Message)
			require.NotNil(t, got.Status.LastTransitionTime)
			if tt.wantTransitionChanged {
				assert.True(t, got.Status.LastTransitionTime.After(beforeDeleteTime.Time),
					"expected LastTransitionTime (%v) to advance past %v", got.Status.LastTransitionTime.Time, beforeDeleteTime.Time)
			} else {
				assert.True(t, got.Status.LastTransitionTime.Equal(&beforeDeleteTime),
					"expected LastTransitionTime (%v) to stay %v", got.Status.LastTransitionTime.Time, beforeDeleteTime.Time)
			}
		})
	}
}
