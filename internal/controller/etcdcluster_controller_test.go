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
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestFetchAndValidateState verifies the fetchAndValidateState helper across
// a range of conditions (missing cluster, no pods, pods owned via their
// EtcdMember by this cluster, and pods owned via a member of a different
// cluster).
func TestFetchAndValidateState(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	// helper to build a minimal EtcdMember together with its Pod (controlled
	// by that member), running a specific etcd image tag. The member's
	// controller reference points at an EtcdCluster with the given UID.
	memberAndPod := func(clusterName, namespace, clusterUID, imageTag string) (*ecv1alpha1.EtcdMember, *corev1.Pod) {
		member := &ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-0",
				Namespace: namespace,
				Labels:    clusterNameLabels(clusterName),
				UID:       types.UID("member-" + clusterName + "-0"),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       clusterName,
					UID:        types.UID(clusterUID),
					Controller: new(true),
				}},
			},
			Spec: ecv1alpha1.EtcdMemberSpec{ClusterName: clusterName, Ordinal: 0},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-0",
				Namespace: namespace,
				Labels:    clusterNameLabels(clusterName),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdMember",
					Name:       member.Name,
					UID:        member.UID,
					Controller: new(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "etcd", Image: "gcr.io/etcd-development/etcd:" + imageTag},
				},
			},
		}
		return member, pod
	}
	ownedMember, ownedPod := memberAndPod("etcd", "default", "2", testEtcdVersion)
	foreignMember, foreignPod := memberAndPod("etcd", "default", "other-uid", testEtcdVersion)

	cases := []struct {
		name    string
		req     ctrl.Request
		ec      *ecv1alpha1.EtcdCluster
		members []*ecv1alpha1.EtcdMember
		pods    []*corev1.Pod
		assert  func(t *testing.T, state *reconcileState, res ctrl.Result, err error)
	}{
		{
			name: "EtcdCluster Not Found",
			req:  ctrl.Request{NamespacedName: types.NamespacedName{Name: "etcd", Namespace: "default"}},
			assert: func(t *testing.T, state *reconcileState, res ctrl.Result, err error) {
				assert.Nil(t, state)
				assert.NoError(t, err)
				assert.Equal(t, ctrl.Result{}, res)
			},
		},
		{
			name: "No Pods Found",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
				Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
			},
			req: ctrl.Request{NamespacedName: types.NamespacedName{Name: "etcd", Namespace: "default"}},
			assert: func(t *testing.T, state *reconcileState, res ctrl.Result, err error) {
				require.NotNil(t, state)
				assert.Equal(t, "etcd", state.cluster.Name)
				assert.Empty(t, state.pods)
				assert.NoError(t, err)
				assert.Equal(t, ctrl.Result{}, res)
			},
		},
		{
			name: "Pod Exists and Owned",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "2"},
				Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
			},
			members: []*ecv1alpha1.EtcdMember{ownedMember},
			pods:    []*corev1.Pod{ownedPod},
			req:     ctrl.Request{NamespacedName: types.NamespacedName{Name: "etcd", Namespace: "default"}},
			assert: func(t *testing.T, state *reconcileState, res ctrl.Result, err error) {
				require.NotNil(t, state)
				assert.Equal(t, "etcd", state.cluster.Name)
				assert.Len(t, state.pods, 1)
				assert.NoError(t, err)
				assert.Equal(t, ctrl.Result{}, res)
			},
		},
		{
			name: "Pod Not Owned By This Cluster Is Ignored",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "3"},
				Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
			},
			// The Pod's controlling member belongs to a different cluster
			// (UID mismatch) → filtered out by listOwnedPods.
			members: []*ecv1alpha1.EtcdMember{foreignMember},
			pods:    []*corev1.Pod{foreignPod},
			req:     ctrl.Request{NamespacedName: types.NamespacedName{Name: "etcd", Namespace: "default"}},
			assert: func(t *testing.T, state *reconcileState, res ctrl.Result, err error) {
				require.NotNil(t, state)
				assert.Empty(t, state.pods)
				assert.NoError(t, err)
				assert.Equal(t, ctrl.Result{}, res)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()

			objs := []client.Object{}
			if tc.ec != nil {
				objs = append(objs, tc.ec)
			}
			for _, member := range tc.members {
				objs = append(objs, member)
			}
			for _, pod := range tc.pods {
				objs = append(objs, pod)
			}

			builder := fake.NewClientBuilder().WithScheme(scheme)
			if len(objs) > 0 {
				builder.WithObjects(objs...)
			}
			fakeClient := builder.Build()
			r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

			state, res, err := r.fetchAndValidateState(ctx, tc.req)
			tc.assert(t, state, res, err)
		})
	}
}

// TestValidateUpgradeVersion verifies the upgrade-path validation,
// which checks the desired version in EtcdCluster.Spec against the version
// currently running in the first pod's image tag.
func TestValidateUpgradeVersion(t *testing.T) {
	// helper to build a minimal pod with a specific etcd image tag.
	podWithImage := func(imageTag string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd-0", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "etcd", Image: "gcr.io/etcd-development/etcd:" + imageTag},
				},
			},
		}
	}

	cases := []struct {
		name    string
		version string
		pods    []*corev1.Pod
		assert  func(t *testing.T, err error)
	}{
		{
			name:    "No pods yet is a no-op",
			version: "3.5.17",
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name:    "Valid upgrade path",
			version: "3.6.17",
			pods:    []*corev1.Pod{podWithImage("3.5.17")},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name:    "Cannot parse pod image tag",
			version: "3.6.17",
			pods:    []*corev1.Pod{podWithImage("")},
			assert: func(t *testing.T, err error) {
				// Image has no ":" so version can't be extracted; treated as a no-op.
				assert.NoError(t, err)
			},
		},
		{
			name:    "Invalid upgrade path",
			version: "3.7.1",
			pods:    []*corev1.Pod{podWithImage("3.5.17")},
			assert: func(t *testing.T, err error) {
				assert.Error(t, err)
			},
		},
		{
			name:    "Downgrades are unsupported",
			version: "3.5.1",
			pods:    []*corev1.Pod{podWithImage("3.6.10")},
			assert: func(t *testing.T, err error) {
				assert.Error(t, err)
			},
		},
		{
			name:    "Upgrade with non-semver versions",
			version: "foo",
			pods:    []*corev1.Pod{podWithImage("bar")},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name:    "Equal tags are a no-op even if they are not semver",
			version: "bar",
			pods:    []*corev1.Pod{podWithImage("bar")},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
	}

	r := &EtcdClusterReconciler{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			state := &reconcileState{
				cluster: &ecv1alpha1.EtcdCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default"},
					Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: tc.version},
				},
				pods: tc.pods,
			}
			err := r.validateUpgradeVersion(ctx, state)
			tc.assert(t, err)
		})
	}
}

// TestValidateStorageSpec verifies validateStorageSpec's accessModes,
// volumeSizeRequest, and volumeSizeLimit checks.
func TestValidateStorageSpec(t *testing.T) {
	cases := []struct {
		name    string
		storage *ecv1alpha1.StorageSpec
		assert  func(t *testing.T, err error)
	}{
		{
			name: "nil StorageSpec is a no-op",
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "Valid ReadWriteOnce",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Gi"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "Empty AccessModes defaults to ReadWriteOnce",
			storage: &ecv1alpha1.StorageSpec{
				VolumeSizeRequest: resource.MustParse("1Gi"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "Valid ReadWriteMany",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteMany,
				VolumeSizeRequest: resource.MustParse("1Gi"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "ReadOnlyMany is rejected",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadOnlyMany,
				VolumeSizeRequest: resource.MustParse("1Gi"),
			},
			assert: func(t *testing.T, err error) {
				assert.Error(t, err)
			},
		},
		{
			name: "VolumeSizeRequest below 1Mi is rejected",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("512Ki"),
			},
			assert: func(t *testing.T, err error) {
				assert.Error(t, err)
			},
		},
		{
			name: "VolumeSizeRequest exactly 1Mi is accepted",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Mi"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "Zero VolumeSizeLimit means no limit",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Gi"),
				VolumeSizeLimit:   resource.MustParse("0"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
		{
			name: "VolumeSizeLimit below VolumeSizeRequest is rejected",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Gi"),
				VolumeSizeLimit:   resource.MustParse("512Mi"),
			},
			assert: func(t *testing.T, err error) {
				assert.Error(t, err)
			},
		},
		{
			name: "VolumeSizeLimit equal to VolumeSizeRequest is accepted",
			storage: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Gi"),
				VolumeSizeLimit:   resource.MustParse("1Gi"),
			},
			assert: func(t *testing.T, err error) {
				assert.NoError(t, err)
			},
		},
	}

	r := &EtcdClusterReconciler{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ec := &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default"},
				Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, StorageSpec: tc.storage},
			}
			err := r.validateStorageSpec(t.Context(), ec)
			tc.assert(t, err)
		})
	}
}

// TestEnsureClusterPrereqs verifies the cert/TLS-config/headless-Service
// setup that runs unconditionally every reconcile, independent of members.
func TestEnsureClusterPrereqs(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "etcd",
			Namespace: "default",
			UID:       "1",
		},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:    3,
			Version: testEtcdVersion,
		},
	}

	t.Run("Creates headless Service when missing", func(t *testing.T) {
		ctx := t.Context()
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec}

		err := r.ensureClusterPrereqs(ctx, state)
		assert.NoError(t, err)

		svc := &corev1.Service{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: ec.Namespace}, svc))
		assert.Equal(t, "None", svc.Spec.ClusterIP)
	})

	t.Run("No-op when Service already exists", func(t *testing.T) {
		ctx := t.Context()
		svc := &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: ec.Name, Namespace: ec.Namespace},
			Spec:       corev1.ServiceSpec{ClusterIP: "None"},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec, svc).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec}

		err := r.ensureClusterPrereqs(ctx, state)
		assert.NoError(t, err)
	})
}

// TestScaleCluster verifies that scaling only changes the desired set of
// EtcdMember objects. Provisioning is owned by reconcileEtcdMember and must
// never run from this policy-level helper.
func TestScaleCluster(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "etcd",
			Namespace: "default",
			UID:       "1",
		},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:    3,
			Version: testEtcdVersion,
		},
	}

	t.Run("`scaleCluster` creates exactly one Pending member without a Pod", func(t *testing.T) {
		ctx := t.Context()
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(ec).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec}

		res, err := r.scaleCluster(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		member := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-0", Namespace: ec.Namespace}, member))
		assert.Equal(t, 0, member.Spec.Ordinal)
		assert.Equal(t, ecv1alpha1.EtcdMemberPending, member.Status.Phase)
		assert.Contains(t, member.Finalizers, memberCleanupFinalizer)
		require.Len(t, member.OwnerReferences, 1)
		assert.Equal(t, ec.Name, member.OwnerReferences[0].Name)
		assert.Equal(t, ec.Name, member.Labels[ClusterNameLabel])

		members := &ecv1alpha1.EtcdMemberList{}
		require.NoError(t, fakeClient.List(ctx, members, client.InNamespace(ec.Namespace)))
		assert.Len(t, members.Items, 1)

		pod := &corev1.Pod{}
		err = fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-0", Namespace: ec.Namespace}, pod)
		assert.True(t, apierrors.IsNotFound(err), "scaleCluster must not provision the bootstrap Pod")
	})

	t.Run("One ready member — creates EtcdMember shell only, no Pod", func(t *testing.T) {
		ctx := t.Context()
		member0 := &ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "etcd-0",
				Namespace:  ec.Namespace,
				Finalizers: []string{memberCleanupFinalizer},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       ec.Name,
					UID:        ec.UID,
					Controller: new(true),
				}},
			},
			Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(ec, member0).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec, members: []ecv1alpha1.EtcdMember{*member0}}

		res, err := r.scaleCluster(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		member := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, member))
		assert.Equal(t, 1, member.Spec.Ordinal)
		assert.Equal(t, ecv1alpha1.EtcdMemberPending, member.Status.Phase)

		// No Pod should have been created for the non-bootstrap ordinal.
		pod := &corev1.Pod{}
		err = fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, pod)
		assert.True(t, apierrors.IsNotFound(err))
	})

	t.Run("At desired size — no-op", func(t *testing.T) {
		ctx := t.Context()
		ec3 := ec.DeepCopy()
		members := make([]ecv1alpha1.EtcdMember, 0, 3)
		for i := range 3 {
			members = append(members, ecv1alpha1.EtcdMember{
				Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: i, Version: ec.Spec.Version},
				Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
			})
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec3).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec3, members: members}

		res, err := r.scaleCluster(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{}, res)
	})

	t.Run("Over desired size — scale-in deletes the highest ordinal", func(t *testing.T) {
		ctx := t.Context()
		ec1 := ec.DeepCopy()
		ec1.Spec.Size = 1
		members := make([]ecv1alpha1.EtcdMember, 0, 2)
		objs := make([]client.Object, 0, 3)
		objs = append(objs, ec1)
		for i := range 2 {
			m := &ecv1alpha1.EtcdMember{
				ObjectMeta: metav1.ObjectMeta{Name: etcdMemberName(ec1.Name, i), Namespace: ec1.Namespace},
				Spec:       ecv1alpha1.EtcdMemberSpec{ClusterName: ec1.Name, Ordinal: i, Version: ec1.Spec.Version},
				Status:     ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
			}
			members = append(members, *m)
			objs = append(objs, m)
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec1, members: members}

		res, err := r.scaleCluster(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		remaining := &ecv1alpha1.EtcdMemberList{}
		require.NoError(t, fakeClient.List(ctx, remaining, client.InNamespace(ec1.Namespace)))
		require.Len(t, remaining.Items, 1)
		assert.Equal(t, 0, remaining.Items[0].Spec.Ordinal)
	})
}

// TestDispatch verifies §4.9's priority order: each item either claims the
// loop or falls through to the next, and a higher-priority item wins even
// though most of the actions behind it are still M2 TODO no-ops.
func TestDispatch(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	baseCluster := func() *ecv1alpha1.EtcdCluster {
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
			Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
		}
	}

	t.Run("Terminating member stops the loop before scale-out is attempted", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		now := metav1.Now()
		terminating := ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "etcd-0",
				Namespace:         ec.Namespace,
				DeletionTimestamp: &now,
				Finalizers:        []string{memberCleanupFinalizer},
			},
			Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberTerminating},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec, &terminating).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{
			cluster:        ec,
			members:        []ecv1alpha1.EtcdMember{terminating},
			memberListResp: &clientv3.MemberListResponse{},
		}

		res, err := r.dispatch(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		// The interim finalizer-removal workaround (step 7) lets the
		// Terminating member actually disappear, and scale-out must not
		// have run in the same call to replace it.
		list := &ecv1alpha1.EtcdMemberList{}
		require.NoError(t, fakeClient.List(ctx, list, client.InNamespace(ec.Namespace)))
		assert.Empty(t, list.Items)
	})

	t.Run("Terminating member claims the loop before a Recreating member is continued", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		now := metav1.Now()
		terminating := ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "etcd-0",
				Namespace:         ec.Namespace,
				DeletionTimestamp: &now,
				Finalizers:        []string{memberCleanupFinalizer},
			},
			Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberTerminating},
		}
		recreating := createMemberWithPhase(ec, 1, ecv1alpha1.EtcdMemberRecreating)

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec, &terminating, recreating).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{
			cluster:        ec,
			members:        []ecv1alpha1.EtcdMember{terminating, *recreating},
			memberListResp: &clientv3.MemberListResponse{},
			health:         &etcdutils.ClusterHealth{Healthy: true},
		}

		_, err := r.dispatch(ctx, state)
		require.NoError(t, err)

		err = fakeClient.Get(ctx, client.ObjectKeyFromObject(&terminating), &ecv1alpha1.EtcdMember{})
		assert.True(t, apierrors.IsNotFound(err), "a healthy cluster must clean up the Terminating member first")
	})

	t.Run("CORRUPT alarm claims the loop before a Recreating member is continued", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		recreating := createMemberWithPhase(ec, 0, ecv1alpha1.EtcdMemberRecreating)
		corrupted := createMemberWithPhase(ec, 1, ecv1alpha1.EtcdMemberReady)

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(ec, recreating, corrupted).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		_, peerURL := peerEndpointForOrdinalIndex(ec, "", 1)
		state := &reconcileState{
			cluster: ec,
			members: []ecv1alpha1.EtcdMember{*recreating, *corrupted},
			memberListResp: &clientv3.MemberListResponse{Members: []*etcdserverpb.Member{
				{ID: 2, Name: corrupted.Name, PeerURLs: []string{peerURL}},
			}},
			health: &etcdutils.ClusterHealth{Alarms: []*etcdserverpb.AlarmMember{
				{MemberID: 2, Alarm: etcdserverpb.AlarmType_CORRUPT},
			}},
		}

		// Without Pods the removal fails, after the member was marked Replacing.
		_, err := r.dispatch(ctx, state)
		require.ErrorContains(t, err, "failed to remove the etcd node")

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(corrupted), got))
		assert.Equal(t, ecv1alpha1.EtcdMemberReplacing, got.Status.Phase)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(recreating), got))
		assert.Equal(t, ecv1alpha1.EtcdMemberRecreating, got.Status.Phase)
		pods := &corev1.PodList{}
		require.NoError(t, fakeClient.List(ctx, pods))
		assert.Empty(t, pods.Items, "the Recreating member must not get a new Pod in the same loop")
	})

	t.Run("Settled cluster returns without a requeue", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{
			cluster: ec,
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, EtcdClusterHash(ec, "")),
				makeConfigDriftPod(ec, 1, EtcdClusterHash(ec, "")),
				makeConfigDriftPod(ec, 2, EtcdClusterHash(ec, "")),
			},
			health: &etcdutils.ClusterHealth{Healthy: true},
		}

		res, err := r.dispatch(ctx, state)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{}, res)
	})

	t.Run("Ready member whose Pod was deleted gets it recreated", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		members := createReadyMembers(ec, 3)

		objs := make([]client.Object, 0, 1+len(members))
		objs = append(objs, ec)
		for i := range members {
			objs = append(objs, &members[i])
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(objs...).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		// etcd-1's Pod is gone; the other two keep theirs, so the cluster
		// still has quorum.
		state := &reconcileState{
			cluster: ec,
			members: members,
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, EtcdClusterHash(ec, "")),
				makeConfigDriftPod(ec, 2, EtcdClusterHash(ec, "")),
			},
			health: &etcdutils.ClusterHealth{Healthy: true},
		}

		res, err := r.dispatch(ctx, state)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, got))
		assert.Equal(t, ecv1alpha1.EtcdMemberRecreating, got.Status.Phase)

		pod := &corev1.Pod{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, pod),
			"the missing Pod must be recreated in the same loop")
		assert.Equal(t, string(etcdClusterStateExisting), envVarsToMap(pod)["ETCD_INITIAL_CLUSTER_STATE"],
			"a member rejoining an existing cluster must not bootstrap a new one")
	})

	t.Run("Ready member whose Pod was deleted waits while the cluster is unhealthy", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		members := createReadyMembers(ec, 3)

		objs := make([]client.Object, 0, 1+len(members))
		objs = append(objs, ec)
		for i := range members {
			objs = append(objs, &members[i])
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdCluster{}, &ecv1alpha1.EtcdMember{}).
			WithObjects(objs...).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		state := &reconcileState{
			cluster: ec,
			members: members,
			pods:    []*corev1.Pod{makeConfigDriftPod(ec, 0, EtcdClusterHash(ec, ""))},
			health:  &etcdutils.ClusterHealth{Healthy: false},
		}

		res, err := r.dispatch(ctx, state)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		// A lost-quorum cluster is a human's call (§4.8): the member stays
		// Ready, no Pod is created, and the loop reached step 7 instead.
		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, got))
		assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase)
		pods := &corev1.PodList{}
		require.NoError(t, fakeClient.List(ctx, pods, client.InNamespace(ec.Namespace)))
		assert.Empty(t, pods.Items)
		assert.Contains(t, nextEvent(r), reasonClusterUnhealthy)
	})

	t.Run("Ready member whose etcd endpoint is unhealthy gets its Pod recreated", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		members := createReadyMembers(ec, 3)

		objs := make([]client.Object, 0, 1+2*len(members))
		objs = append(objs, ec)
		pods := make([]*corev1.Pod, 0, len(members))
		for i := range members {
			objs = append(objs, &members[i])
			pod, err := buildMemberPod(ec, &members[i], "", etcdClusterStateExisting, "", scheme)
			require.NoError(t, err)
			pods = append(pods, pod)
			objs = append(objs, pod)
		}
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(objs...).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme, Recorder: events.NewFakeRecorder(10)}
		// Every Pod is there, but etcd-1's endpoint answers unhealthy, so the
		// cluster still has quorum while that one member has to be repaired.
		health := &etcdutils.ClusterHealth{Healthy: true, Members: map[string]etcdutils.EpHealth{
			"etcd-0": {Name: "etcd-0", Health: true},
			"etcd-1": {Name: "etcd-1", Health: false},
			"etcd-2": {Name: "etcd-2", Health: true},
		}}
		state := &reconcileState{cluster: ec, members: members, pods: pods, health: health}

		res, err := r.dispatch(ctx, state)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, got))
		assert.Equal(t, ecv1alpha1.EtcdMemberRecreating, got.Status.Phase)

		// The ladder deletes the unhealthy Pod; the next reconcile creates it
		// again, so only the two healthy members keep theirs for now.
		podList := &corev1.PodList{}
		require.NoError(t, fakeClient.List(ctx, podList, client.InNamespace(ec.Namespace)))
		names := make([]string, 0, len(podList.Items))
		for i := range podList.Items {
			names = append(names, podList.Items[i].Name)
		}
		assert.ElementsMatch(t, []string{"etcd-0", "etcd-2"}, names)

		// The healthy members are untouched.
		for _, name := range []string{"etcd-0", "etcd-2"} {
			require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: name, Namespace: ec.Namespace}, got))
			assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase, "member %s phase", name)
		}
	})
	t.Run("Not-ready member stops the loop before scale-out is attempted", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		pending := ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd-0", Namespace: ec.Namespace},
			Spec:       ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			Status:     ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberPending},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(ec, &pending).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec, members: []ecv1alpha1.EtcdMember{pending}}

		res, err := r.dispatch(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		list := &ecv1alpha1.EtcdMemberList{}
		require.NoError(t, fakeClient.List(ctx, list, client.InNamespace(ec.Namespace)))
		require.Len(t, list.Items, 1)
		assert.Equal(t, ecv1alpha1.EtcdMemberProvisioning, list.Items[0].Status.Phase)
	})

	t.Run("Falls through to scale-out when everything is Ready", func(t *testing.T) {
		ctx := t.Context()
		ec := baseCluster()
		ready := ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "etcd-0",
				Namespace: ec.Namespace,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       ec.Name,
					UID:        ec.UID,
					Controller: new(true),
				}},
			},
			Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(ec, &ready).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		// The Ready member keeps its Pod: a Ready member without one is
		// repaired by step 6 and never reaches scale-out (#560).
		state := &reconcileState{
			cluster: ec,
			members: []ecv1alpha1.EtcdMember{ready},
			pods:    []*corev1.Pod{makeConfigDriftPod(ec, 0, EtcdClusterHash(ec, ""))},
			health:  &etcdutils.ClusterHealth{Healthy: true},
		}

		res, err := r.dispatch(ctx, state)
		assert.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		// Scale-out should have created ordinal 1's EtcdMember shell.
		member := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-1", Namespace: ec.Namespace}, member))
		assert.Equal(t, 1, member.Spec.Ordinal)
	})
}

func TestGapAwareScaleOutCreatesLowestMissingOrdinal(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	clusterUID := types.UID("cluster-uid")
	cluster := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: clusterUID},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
	}
	readyMember := func(ordinal int) ecv1alpha1.EtcdMember {
		return ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      etcdMemberName(cluster.Name, ordinal),
				Namespace: cluster.Namespace,
			},
			Spec: ecv1alpha1.EtcdMemberSpec{
				ClusterName: cluster.Name,
				Ordinal:     ordinal,
				Version:     cluster.Spec.Version,
			},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
		}
	}
	member0 := readyMember(0)
	member2 := readyMember(2)
	pod0 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: member0.Name, Namespace: cluster.Namespace}}
	pod2 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: member2.Name, Namespace: cluster.Namespace}}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
		WithObjects(cluster, &member0, &member2, pod0, pod2).
		Build()
	reconciler := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
	state := &reconcileState{
		cluster: cluster,
		members: []ecv1alpha1.EtcdMember{member0, member2},
		pods:    []*corev1.Pod{pod0, pod2},
	}

	result, err := reconciler.scaleCluster(t.Context(), state)
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, result)
	target := &ecv1alpha1.EtcdMember{}
	require.NoError(t, fakeClient.Get(t.Context(), client.ObjectKey{
		Name: "etcd-1", Namespace: cluster.Namespace,
	}, target))
	require.Len(t, target.OwnerReferences, 1)
	require.Equal(t, clusterUID, target.OwnerReferences[0].UID)
	assert.Equal(t, 1, target.Spec.Ordinal)

	// First lifecycle pass durably enters Provisioning.
	state.members = []ecv1alpha1.EtcdMember{member0, *target, member2}
	result, err = reconciler.reconcileEtcdMember(t.Context(), state, target)
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, result)
	assert.Equal(t, ecv1alpha1.EtcdMemberProvisioning, target.Status.Phase)
}

// TestReconcilePaused verifies requirement 15's pause gate: Spec.Paused
// skips dispatch (so no scale-out/EtcdMember mutation happens) but the
// cluster-prereqs and always-on-refresh phases ahead of it in Reconcile
// still run, since dispatch is no longer where Paused is checked (moved out
// per reconcile_loop_v0.3.0.png's dedicated "Pause Reconciliation" box).
func TestReconcilePaused(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion, Paused: true},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&ecv1alpha1.EtcdCluster{}).
		WithObjects(ec).
		Build()
	r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

	res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: ec.Name, Namespace: ec.Namespace}})
	assert.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

	// Dispatch (scale-out included) must not have run: no EtcdMember got
	// created towards Spec.Size, even though there are zero today.
	members := &ecv1alpha1.EtcdMemberList{}
	require.NoError(t, fakeClient.List(t.Context(), members, client.InNamespace(ec.Namespace)))
	assert.Empty(t, members.Items)

	// Cluster prerequisites (ahead of the Pause check) must still have run.
	svc := &corev1.Service{}
	assert.NoError(t, fakeClient.Get(t.Context(), client.ObjectKey{Name: ec.Name, Namespace: ec.Namespace}, svc))
}

// TestEnsureClusterFinalizer verifies clusterCleanupFinalizer gets added
// exactly once.
func TestEnsureClusterFinalizer(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = ecv1alpha1.AddToScheme(scheme)

	t.Run("Adds the finalizer when missing", func(t *testing.T) {
		ctx := t.Context()
		ec := &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default"},
			Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec}

		require.NoError(t, r.ensureClusterFinalizer(ctx, state))

		got := &ecv1alpha1.EtcdCluster{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd", Namespace: "default"}, got))
		assert.Equal(t, []string{clusterCleanupFinalizer}, got.Finalizers)
	})

	t.Run("No-op when already present", func(t *testing.T) {
		ctx := t.Context()
		ec := &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", Finalizers: []string{clusterCleanupFinalizer}},
			Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec}

		require.NoError(t, r.ensureClusterFinalizer(ctx, state))
		assert.Equal(t, []string{clusterCleanupFinalizer}, ec.Finalizers)
	})
}

func TestFindConfigDriftingPod(t *testing.T) {
	const expectedHash = "abc123def456"
	const differentHash = "fed654cba321"

	makePod := func(name, annotationHash string) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
			},
		}
		if annotationHash != "" {
			p.Annotations = map[string]string{HashMetadataKey: annotationHash}
		}
		return p
	}

	tests := []struct {
		name           string
		pods           []*corev1.Pod
		expectedHash   string
		expectedResult *corev1.Pod // nil means no drifted pod found
	}{
		{
			name:           "no pods returns nil",
			pods:           nil,
			expectedHash:   expectedHash,
			expectedResult: nil,
		},
		{
			name:           "empty slice returns nil",
			pods:           []*corev1.Pod{},
			expectedHash:   expectedHash,
			expectedResult: nil,
		},
		{
			name: "all pods matching expected hash returns nil",
			pods: []*corev1.Pod{
				makePod("etcd-0", expectedHash),
				makePod("etcd-1", expectedHash),
				makePod("etcd-2", expectedHash),
			},
			expectedHash:   expectedHash,
			expectedResult: nil,
		},
		{
			name: "highest ordinal drifted pod is returned",
			pods: []*corev1.Pod{
				makePod("etcd-0", expectedHash),
				makePod("etcd-1", expectedHash),
				makePod("etcd-2", differentHash), // highest ordinal drifted
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-2", differentHash),
		},
		{
			name: "middle ordinal drifted pod is returned when higher matches",
			pods: []*corev1.Pod{
				makePod("etcd-0", expectedHash),
				makePod("etcd-1", differentHash), // middle ordinal drifted
				makePod("etcd-2", expectedHash),
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-1", differentHash),
		},
		{
			name: "lowest ordinal drifted pod is returned when all higher match",
			pods: []*corev1.Pod{
				makePod("etcd-0", differentHash), // lowest ordinal drifted
				makePod("etcd-1", expectedHash),
				makePod("etcd-2", expectedHash),
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-0", differentHash),
		},
		{
			name: "multiple drifted pods - highest ordinal wins",
			pods: []*corev1.Pod{
				makePod("etcd-0", differentHash),
				makePod("etcd-1", differentHash),
				makePod("etcd-2", differentHash),
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-2", differentHash),
		},
		{
			name: "pod without annotation is treated as drifted",
			pods: []*corev1.Pod{
				makePod("etcd-0", expectedHash),
				makePod("etcd-1", ""), // missing annotation
				makePod("etcd-2", expectedHash),
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-1", ""),
		},
		{
			name: "single pod matching returns nil",
			pods: []*corev1.Pod{
				makePod("etcd-0", expectedHash),
			},
			expectedHash:   expectedHash,
			expectedResult: nil,
		},
		{
			name: "single pod not matching returns that pod",
			pods: []*corev1.Pod{
				makePod("etcd-0", differentHash),
			},
			expectedHash:   expectedHash,
			expectedResult: makePod("etcd-0", differentHash),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := findConfigDriftingPod(tt.pods, tt.expectedHash)
			if tt.expectedResult == nil {
				assert.Nil(t, result, "expected no drifted pod")
			} else {
				require.NotNil(t, result, "expected drifted pod")
				assert.Equal(t, tt.expectedResult.Name, result.Name)
				// Also verify annotations match
				if tt.expectedResult.Annotations == nil {
					assert.Nil(t, result.Annotations)
				} else {
					assert.Equal(t, tt.expectedResult.Annotations[HashMetadataKey], result.Annotations[HashMetadataKey])
				}
			}
		})
	}
}

func TestUpdateConfig(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
	}
	expectedHash := EtcdClusterHash(ec, "")
	staleHash := "stale-hash-000001"

	// Cluster of size 1 for single-node tests
	ecSize1 := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
	}
	expectedHashSize1 := EtcdClusterHash(ecSize1, "")

	tests := []struct {
		name           string
		pods           []*corev1.Pod
		members        []ecv1alpha1.EtcdMember
		health         *etcdutils.ClusterHealth
		expectedResult ctrl.Result
		wantRecreating []int
	}{
		{
			name: "no drifted pods is a no-op",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, expectedHash),
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 2),
			expectedResult: ctrl.Result{},
			wantRecreating: nil,
		},
		{
			name: "marks the matching member Recreating and requeues",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash), // middle ordinal drifted
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 2),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{1},
		},
		{
			name: "highest ordinal drifted pod is the one recreated",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, staleHash),
				makeConfigDriftPod(ec, 1, staleHash), // leader drifter
				makeConfigDriftPod(ec, 2, staleHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 1),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{2},
		},
		{
			name: "pod with nil annotations is treated as drift",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, ""), // nil annotations
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 2),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{1},
		},
		{
			name: "drifted pod with no matching member is a no-op",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash),
			},
			// no EtcdMember exists for ordinal 1, so there is nothing to update
			members:        []ecv1alpha1.EtcdMember{createReadyMembers(ec, 3)[0]},
			health:         createClusterHealthWithLeader(ec, 3, 0),
			expectedResult: ctrl.Result{},
			wantRecreating: nil,
		},
		{
			name: "defers a leader drifter when a lower-ordinal member also drifts",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 2),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{1},
		},
		{
			name: "recreates the leader when it is the only drifted pod",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, expectedHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			members:        createReadyMembers(ec, 3),
			health:         createClusterHealthWithLeader(ec, 3, 2),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{2},
		},
		{
			name: "size 1 - no drifted pods is a no-op",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ecSize1, 0, expectedHashSize1),
			},
			members:        createReadyMembers(ecSize1, 1),
			health:         createClusterHealthWithLeader(ecSize1, 1, 0),
			expectedResult: ctrl.Result{},
			wantRecreating: nil,
		},
		{
			name: "size 1 - single drifted pod marks the only member Recreating",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ecSize1, 0, staleHash),
			},
			members:        createReadyMembers(ecSize1, 1),
			health:         createClusterHealthWithLeader(ecSize1, 1, 0),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{0},
		},
		{
			name: "size 1 - single pod with nil annotations is treated as drift",
			pods: []*corev1.Pod{
				makeConfigDriftPod(ecSize1, 0, ""),
			},
			members:        createReadyMembers(ecSize1, 1),
			health:         createClusterHealthWithLeader(ecSize1, 1, 0),
			expectedResult: ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: []int{0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()

			objs := make([]client.Object, 0, len(tt.members))
			for i := range tt.members {
				objs = append(objs, &tt.members[i])
			}
			r := &EtcdClusterReconciler{
				Client: fake.NewClientBuilder().
					WithScheme(scheme).
					WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
					WithObjects(objs...).
					Build(),
				Scheme: scheme,
			}

			state := &reconcileState{
				cluster: ec,
				members: tt.members,
				pods:    tt.pods,
				health:  tt.health,
			}

			res, err := r.updateConfig(ctx, state)
			assert.NoError(t, err)
			assert.Equal(t, tt.expectedResult, res)

			for i := range tt.members {
				m := &ecv1alpha1.EtcdMember{}
				require.NoError(t, r.Get(ctx, client.ObjectKey{Name: tt.members[i].Name, Namespace: ec.Namespace}, m))
				want := ecv1alpha1.EtcdMemberReady
				if slices.Contains(tt.wantRecreating, tt.members[i].Spec.Ordinal) {
					want = ecv1alpha1.EtcdMemberRecreating
				}
				assert.Equal(t, want, m.Status.Phase, "member %s phase", m.Name)
			}
		})
	}
}

func createMemberWithPhase(ec *ecv1alpha1.EtcdCluster, ordinal int, phase ecv1alpha1.EtcdMemberPhase) *ecv1alpha1.EtcdMember {
	m := testMemberForCluster(ec, ordinal)
	m.Status.Phase = phase
	return m
}

func makeConfigDriftPod(ec *ecv1alpha1.EtcdCluster, ordinal int, hash string) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      etcdMemberName(ec.Name, ordinal),
			Namespace: ec.Namespace,
		},
	}
	if hash != "" {
		p.Annotations = map[string]string{HashMetadataKey: hash}
	}
	return p
}

func createReadyMembers(ec *ecv1alpha1.EtcdCluster, count int) []ecv1alpha1.EtcdMember {
	members := make([]ecv1alpha1.EtcdMember, 0, count)
	for ordinal := range count {
		members = append(members, *createMemberWithPhase(ec, ordinal, ecv1alpha1.EtcdMemberReady))
	}
	return members
}

func createClusterHealthWithLeader(ec *ecv1alpha1.EtcdCluster, size, leaderOrdinal int) *etcdutils.ClusterHealth {
	leaderID := uint64(leaderOrdinal)
	members := make(map[string]etcdutils.EpHealth, size)
	for ordinal := range size {
		name := etcdMemberName(ec.Name, ordinal)
		members[name] = etcdutils.EpHealth{
			Name: name,
			Status: &clientv3.StatusResponse{
				Header: &etcdserverpb.ResponseHeader{MemberId: uint64(ordinal)},
				Leader: leaderID,
			},
		}
	}
	return &etcdutils.ClusterHealth{
		Healthy: true,
		Members: members,
	}
}

// TestFinalizeCluster verifies ordered Kubernetes delete requests without
// waiting for resource disappearance or consulting the etcd cluster, and
// that the cluster's shared TLS certificate Secrets are deleted before the
// cluster's own finalizer is released (design doc §4.13).
func TestFinalizeCluster(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	terminatingCluster := func() *ecv1alpha1.EtcdCluster {
		now := metav1.Now()
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "etcd",
				Namespace:         "default",
				UID:               types.UID("cluster-uid"),
				DeletionTimestamp: &now,
				Finalizers:        []string{clusterCleanupFinalizer},
			},
			Spec: ecv1alpha1.EtcdClusterSpec{Size: 1, Version: testEtcdVersion},
		}
	}

	memberFor := func(ec *ecv1alpha1.EtcdCluster, ordinal int) *ecv1alpha1.EtcdMember {
		return &ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:       etcdMemberName(ec.Name, ordinal),
				Namespace:  ec.Namespace,
				UID:        types.UID(etcdMemberName(ec.Name, ordinal) + "-uid"),
				Finalizers: []string{memberCleanupFinalizer},
			},
			Spec: ecv1alpha1.EtcdMemberSpec{
				ClusterName: ec.Name,
				Ordinal:     ordinal,
				Version:     ec.Spec.Version,
			},
		}
	}

	// memberResources builds a member's owned Pod and PVC. No finalizers are
	// attached, so Delete fully removes them and IsNotFound is the right
	// post-condition.
	memberResources := func(member *ecv1alpha1.EtcdMember) (*corev1.Pod, *corev1.PersistentVolumeClaim) {
		owner := *metav1.NewControllerRef(member, ecv1alpha1.GroupVersion.WithKind("EtcdMember"))
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: member.Name, Namespace: member.Namespace, OwnerReferences: []metav1.OwnerReference{owner},
		}}
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: pvcNameForMember(member.Name), Namespace: member.Namespace, OwnerReferences: []metav1.OwnerReference{owner},
		}}
		return pod, pvc
	}

	t.Run("Deletes every member's Pod and PVC before clearing its finalizer", func(t *testing.T) {
		ctx := t.Context()
		ec := terminatingCluster()
		member0, member1 := memberFor(ec, 0), memberFor(ec, 1)
		pod0, pvc0 := memberResources(member0)
		pod1, pvc1 := memberResources(member1)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(ec, member0, member1, pod0, pvc0, pod1, pvc1).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec, members: []ecv1alpha1.EtcdMember{*member0, *member1}}

		res, err := r.finalizeCluster(ctx, state)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

		// Each member and its owned Pod and PVC are gone; the cluster's own
		// finalizer stays because finalizeCluster releases it only after
		// every member has been removed.
		for _, obj := range []client.Object{member0, member1, pod0, pvc0, pod1, pvc1} {
			assert.True(t, apierrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)),
				"expected %T %q to be deleted", obj, obj.GetName())
		}
		gotCluster := &ecv1alpha1.EtcdCluster{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(ec), gotCluster))
		assert.Contains(t, gotCluster.Finalizers, clusterCleanupFinalizer)
	})

	t.Run("Missing Pod and PVC do not block member finalization", func(t *testing.T) {
		ctx := t.Context()
		ec := terminatingCluster()
		member := memberFor(ec, 0)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ec, member).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
		state := &reconcileState{cluster: ec, members: []ecv1alpha1.EtcdMember{*member}}

		_, err := r.finalizeCluster(ctx, state)
		require.NoError(t, err)
		assert.True(t, apierrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(member), &ecv1alpha1.EtcdMember{})))
		// A stale snapshot of an already deleted member is also harmless.
		_, err = r.finalizeCluster(ctx, state)
		require.NoError(t, err)
	})

	// TODO: add coverage for resource deletion failures (Pod delete error,
	// PVC delete error). Such an error must stop the per-member cleanup loop
	// before clearing the member's finalizer and before moving to the next
	// member, and the cleanup must recover on the next reconcile. See PR #506
	// review thread.

	t.Run("Deletes Secrets before releasing the cluster finalizer", func(t *testing.T) {
		ctx := t.Context()
		ec := terminatingCluster()
		// Exercise the cert-provider path; the default "auto" provider
		// removes Secrets directly, which is what we verify below.
		ec.Spec.TLS = &ecv1alpha1.TLSCertificate{}
		owner := *metav1.NewControllerRef(ec, ecv1alpha1.GroupVersion.WithKind("EtcdCluster"))
		secrets := make([]client.Object, 0, 3)
		for _, name := range []string{getClientCertName(ec.Name), getServerCertName(ec.Name), getPeerCertName(ec.Name)} {
			secrets = append(secrets, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: ec.Namespace, OwnerReferences: []metav1.OwnerReference{owner},
			}})
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append([]client.Object{ec}, secrets...)...).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		res, err := r.finalizeCluster(ctx, &reconcileState{cluster: ec})
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{}, res)
		// The fake client does not run GC, so the only way Secrets disappear
		// is if finalizeCluster explicitly deletes them.
		assert.True(t, apierrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(ec), &ecv1alpha1.EtcdCluster{})))
		for _, secret := range secrets {
			assert.True(t, apierrors.IsNotFound(fakeClient.Get(ctx, client.ObjectKeyFromObject(secret), &corev1.Secret{})))
		}
	})
}

// TestUpgradeCluster verifies that upgradeCluster picks the correct member,
// updates its Spec.Version, and sets Phase=Recreating on it — and that it is
// a no-op when all members are already at the desired version.
func TestUpgradeCluster(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	const targetVersion = "v3.5.33"
	const oldVersion = "v3.5.32"

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:          3,
			Version:       targetVersion,
			ImageRegistry: "gcr.io/etcd-development/etcd",
		},
	}

	// makeMember builds an EtcdMember owned by ec with the given ordinal and version.
	makeMember := func(ordinal int, version string) *ecv1alpha1.EtcdMember {
		return &ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      etcdMemberName(ec.Name, ordinal),
				Namespace: ec.Namespace,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       ec.Name,
					UID:        ec.UID,
					Controller: new(true),
				}},
			},
			Spec:   ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: ordinal, Version: version},
			Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
		}
	}

	// makeHealth builds a ClusterHealth snapshot. entries maps pod name → [memberID, leaderID].
	makeHealth := func(entries map[string][2]uint64) *etcdutils.ClusterHealth {
		members := make(map[string]etcdutils.EpHealth, len(entries))
		for name, ids := range entries {
			members[name] = etcdutils.EpHealth{
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{MemberId: ids[0]},
					Leader: ids[1],
				},
			}
		}
		return &etcdutils.ClusterHealth{Healthy: true, Members: members}
	}

	healthInfoWithLeader := func(leaderPod string) *etcdutils.ClusterHealth {
		ids := map[string]uint64{"etcd-0": 10, "etcd-1": 20, "etcd-2": 30}
		leaderID := ids[leaderPod]
		entries := make(map[string][2]uint64, len(ids))
		for name, memberID := range ids {
			entries[name] = [2]uint64{memberID, leaderID}
		}
		return makeHealth(entries)
	}

	tests := []struct {
		name           string
		memberVersions [3]string // versions for ordinals 0, 1, 2
		health         *etcdutils.ClusterHealth
		wantResult     ctrl.Result
		wantRecreating string   // pod name expected to be Phase=Recreating; "" means no-op
		wantUntouched  []string // pod names that must remain Ready at their original version
	}{
		{
			name:           "all members already at target version — no-op",
			memberVersions: [3]string{targetVersion, targetVersion, targetVersion},
			health:         nil,
			wantResult:     ctrl.Result{},
			wantRecreating: "",
		},
		{
			name:           "highest-ordinal non-leader picked when no health info",
			memberVersions: [3]string{oldVersion, oldVersion, oldVersion},
			health:         nil,
			wantResult:     ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: "etcd-2",
			wantUntouched:  []string{"etcd-0", "etcd-1"},
		},
		{
			name:           "leader deferred — highest non-leader picked instead",
			memberVersions: [3]string{oldVersion, oldVersion, oldVersion},
			health:         healthInfoWithLeader("etcd-2"),
			wantResult:     ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: "etcd-1",
			wantUntouched:  []string{"etcd-2"},
		},
		{
			name:           "only the leader needs upgrading — leader picked as last resort",
			memberVersions: [3]string{targetVersion, targetVersion, oldVersion},
			health:         healthInfoWithLeader("etcd-2"),
			wantResult:     ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: "etcd-2",
			wantUntouched:  []string{"etcd-0", "etcd-1"},
		},
		{
			name:           "mid-ordinal leader skipped, already-upgraded member skipped — lower ordinal member picked",
			memberVersions: [3]string{oldVersion, oldVersion, targetVersion},
			health:         healthInfoWithLeader("etcd-1"),
			wantResult:     ctrl.Result{RequeueAfter: requeueDuration},
			wantRecreating: "etcd-0",
			wantUntouched:  []string{"etcd-1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			members := [3]*ecv1alpha1.EtcdMember{
				makeMember(0, tt.memberVersions[0]),
				makeMember(1, tt.memberVersions[1]),
				makeMember(2, tt.memberVersions[2]),
			}

			fakeClient := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
				WithObjects(ec, members[0], members[1], members[2]).Build()
			r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
			state := &reconcileState{
				cluster: ec,
				members: []ecv1alpha1.EtcdMember{*members[0], *members[1], *members[2]},
				health:  tt.health,
			}

			res, err := r.upgradeCluster(ctx, state)
			assert.NoError(t, err)
			assert.Equal(t, tt.wantResult, res)

			if tt.wantRecreating == "" {
				// No-op: all members must remain Ready and unmodified.
				for _, m := range members {
					got := &ecv1alpha1.EtcdMember{}
					require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: m.Name, Namespace: m.Namespace}, got))
					assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase)
				}
				return
			}

			// The target member must have Spec.Version updated and Phase=Recreating.
			got := &ecv1alpha1.EtcdMember{}
			require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: tt.wantRecreating, Namespace: ec.Namespace}, got))
			assert.Equal(t, targetVersion, got.Spec.Version, "Spec.Version must be updated to target")
			assert.Equal(t, ecv1alpha1.EtcdMemberRecreating, got.Status.Phase, "Phase must be Recreating")

			// Untouched members must remain Ready at their original version.
			for _, name := range tt.wantUntouched {
				var originalVersion string
				for _, m := range members {
					if m.Name == name {
						originalVersion = m.Spec.Version
						break
					}
				}
				got := &ecv1alpha1.EtcdMember{}
				require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: name, Namespace: ec.Namespace}, got))
				assert.Equal(t, originalVersion, got.Spec.Version)
				assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase)
			}
		})
	}
}

// TestServiceDNSDomainPlumbsThroughBuildMemberPod verifies that the
// value held in EtcdClusterReconciler.ServiceDNSDomain is what ends up in
// the Pod's --advertise-* URLs. This is the controller-level wiring check
// that guarantees the flag actually flows into the Pod template, separate
// from the unit test on buildMemberPod alone.
func TestServiceDNSDomainPlumbsThroughBuildMemberPod(t *testing.T) {
	tests := []struct {
		name       string
		domain     string
		wantPeer   string
		wantClient string
	}{
		{
			name:       "empty domain uses short form",
			domain:     "",
			wantPeer:   "http://$(POD_NAME).example.$(POD_NAMESPACE).svc:2380",
			wantClient: "http://$(POD_NAME).example.$(POD_NAMESPACE).svc:2379",
		},
		{
			name:       "custom domain uses full form",
			domain:     "corp.local",
			wantPeer:   "http://$(POD_NAME).example.$(POD_NAMESPACE).svc.corp.local:2380",
			wantClient: "http://$(POD_NAME).example.$(POD_NAMESPACE).svc.corp.local:2379",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, ecv1alpha1.AddToScheme(scheme))
			r := &EtcdClusterReconciler{Scheme: scheme, ServiceDNSDomain: tt.domain}
			ec := &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "example", Namespace: "default", UID: "abc"},
				Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
			}
			member := &ecv1alpha1.EtcdMember{
				ObjectMeta: metav1.ObjectMeta{Name: "example-0", Namespace: ec.Namespace},
				Spec:       ecv1alpha1.EtcdMemberSpec{ClusterName: ec.Name, Ordinal: 0, Version: ec.Spec.Version},
			}
			pod, err := buildMemberPod(ec, member, r.ServiceDNSDomain, etcdClusterStateNew, "ignored", scheme)
			require.NoError(t, err)
			args := ""
			for _, a := range pod.Spec.Containers[0].Args {
				args += a + "\n"
			}
			assert.Contains(t, args, "--initial-advertise-peer-urls="+tt.wantPeer)
			assert.Contains(t, args, "--advertise-client-urls="+tt.wantClient)
		})
	}
}

func TestEnsureHealthMonitor(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	const (
		clusterName = "etcd"
		namespace   = "default"
		clusterUID  = types.UID("cluster-uid-1")
	)

	ownedMonitor := func(interval time.Duration, labels map[string]string) *ecv1alpha1.EtcdHealthMonitor {
		return &ecv1alpha1.EtcdHealthMonitor{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName,
				Namespace: namespace,
				Labels:    labels,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         ecv1alpha1.GroupVersion.String(),
					Kind:               "EtcdCluster",
					Name:               clusterName,
					UID:                clusterUID,
					Controller:         new(true),
					BlockOwnerDeletion: new(true),
				}},
			},
			Spec: ecv1alpha1.EtcdHealthMonitorSpec{
				ClusterName:     clusterName,
				MonitorInterval: metav1.Duration{Duration: interval},
			},
		}
	}

	tests := []struct {
		name                  string
		reconcilerInterval    time.Duration
		clusterInterval       *metav1.Duration
		existingHealthMonitor *ecv1alpha1.EtcdHealthMonitor
		wantErr               bool
		wantCreateCalls       int
		wantUpdateCalls       int
		wantInterval          time.Duration
		wantLabels            map[string]string
	}{
		{
			name:                  "creates with fallback DefaultMonitorInterval when both reconciler and cluster are unset",
			existingHealthMonitor: nil,
			wantCreateCalls:       1,
			wantInterval:          DefaultMonitorInterval,
			wantLabels:            clusterNameLabels(clusterName),
		},
		{
			name:                  "creates with reconciler CLI default interval when cluster spec is unset",
			reconcilerInterval:    25 * time.Second,
			existingHealthMonitor: nil,
			wantCreateCalls:       1,
			wantInterval:          25 * time.Second,
			wantLabels:            clusterNameLabels(clusterName),
		},
		{
			name:                  "creates with custom MonitorInterval overriding reconciler default",
			reconcilerInterval:    25 * time.Second,
			clusterInterval:       &metav1.Duration{Duration: 15 * time.Second},
			existingHealthMonitor: nil,
			wantCreateCalls:       1,
			wantInterval:          15 * time.Second,
			wantLabels:            clusterNameLabels(clusterName),
		},
		{
			name:                  "no-op when existing EtcdHealthMonitor already matches",
			clusterInterval:       &metav1.Duration{Duration: 20 * time.Second},
			existingHealthMonitor: ownedMonitor(20*time.Second, clusterNameLabels(clusterName)),
			wantInterval:          20 * time.Second,
			wantLabels:            clusterNameLabels(clusterName),
		},
		{
			name:            "syncs updated MonitorInterval and preserves extra labels",
			clusterInterval: &metav1.Duration{Duration: 45 * time.Second},
			existingHealthMonitor: ownedMonitor(20*time.Second, map[string]string{
				ClusterNameLabel: clusterName,
				"custom":         "keep-me",
			}),
			wantUpdateCalls: 1,
			wantInterval:    45 * time.Second,
			wantLabels: map[string]string{
				ClusterNameLabel: clusterName,
				"custom":         "keep-me",
			},
		},
		{
			name: "errors when controlled by another cluster",
			existingHealthMonitor: &ecv1alpha1.EtcdHealthMonitor{
				ObjectMeta: metav1.ObjectMeta{
					Name:      clusterName,
					Namespace: namespace,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: ecv1alpha1.GroupVersion.String(),
						Kind:       "EtcdCluster",
						Name:       "other-cluster",
						UID:        types.UID("other-uid"),
						Controller: new(true),
					}},
				},
				Spec: ecv1alpha1.EtcdHealthMonitorSpec{
					ClusterName:     "other-cluster",
					MonitorInterval: metav1.Duration{Duration: DefaultMonitorInterval},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ec := &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      clusterName,
					Namespace: namespace,
					UID:       clusterUID,
				},
				Spec: ecv1alpha1.EtcdClusterSpec{
					Size:            3,
					Version:         testEtcdVersion,
					MonitorInterval: tt.clusterInterval,
				},
			}

			objs := []client.Object{ec}
			if tt.existingHealthMonitor != nil {
				objs = append(objs, tt.existingHealthMonitor)
			}

			var createCalls, updateCalls int
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objs...).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						createCalls++
						return c.Create(ctx, obj, opts...)
					},
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						updateCalls++
						return c.Update(ctx, obj, opts...)
					},
				}).
				Build()
			r := &EtcdClusterReconciler{
				Client:          fakeClient,
				Scheme:          scheme,
				MonitorInterval: tt.reconcilerInterval,
			}

			err := r.ensureHealthMonitor(ctx, ec)
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, 0, createCalls)
				assert.Equal(t, 0, updateCalls)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantCreateCalls, createCalls)
			assert.Equal(t, tt.wantUpdateCalls, updateCalls)

			got := &ecv1alpha1.EtcdHealthMonitor{}
			require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: ec.Name, Namespace: ec.Namespace}, got))
			assert.Equal(t, ec.Name, got.Spec.ClusterName)
			assert.Equal(t, tt.wantInterval, got.Spec.MonitorInterval.Duration)
			assert.Equal(t, tt.wantLabels, got.Labels)

			owner := metav1.GetControllerOf(got)
			require.NotNil(t, owner)
			assert.Equal(t, ecv1alpha1.GroupVersion.String(), owner.APIVersion)
			assert.Equal(t, "EtcdCluster", owner.Kind)
			assert.Equal(t, ec.Name, owner.Name)
			assert.Equal(t, ec.UID, owner.UID)
			require.NotNil(t, owner.BlockOwnerDeletion)
			assert.True(t, *owner.BlockOwnerDeletion)
		})
	}
}
