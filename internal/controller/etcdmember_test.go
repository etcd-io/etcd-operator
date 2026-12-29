// Copyright The etcd-operator Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestNextOrdinal(t *testing.T) {
	tests := []struct {
		name string
		list []int
		want int
	}{
		{
			name: "Missing pod-1 (gap in the middle)",
			list: []int{0, 2},
			want: 1,
		},
		{
			name: "Missing pod-0 (gap at the start)",
			list: []int{1, 2},
			want: 0,
		},
		{
			name: "Contiguous, no gap: next is max+1",
			list: []int{0, 1},
			want: 2,
		},
		{
			name: "Out-of-bounds numbers, lowest gap still wins",
			list: []int{0, 3, 9},
			want: 1,
		},
		{
			name: "Empty cluster state",
			list: []int{},
			want: 0,
		},
		{
			name: "Input list arrives completely unsorted",
			list: []int{2, 0},
			want: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := nextOrdinal(tt.list)
			assert.Equal(t, tt.want, got, "nextOrdinal(%v) should return %d", tt.list, tt.want)
		})
	}
}

func TestAllReady(t *testing.T) {
	ready := ecv1alpha1.EtcdMember{Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady}}
	pending := ecv1alpha1.EtcdMember{Status: ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberPending}}

	assert.True(t, allReady(nil), "zero members should be vacuously ready")
	assert.True(t, allReady([]ecv1alpha1.EtcdMember{ready, ready}))
	assert.False(t, allReady([]ecv1alpha1.EtcdMember{ready, pending}))
}

func TestListOwnedMembers(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "default", UID: "cluster-uid"},
	}
	foreign := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "other-cluster", Namespace: ec.Namespace, UID: "foreign-uid"},
	}
	makeMember := func(cluster *ecv1alpha1.EtcdCluster, ordinal int, labelCluster string) ecv1alpha1.EtcdMember {
		return ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:      etcdMemberName(labelCluster, ordinal),
				Namespace: cluster.Namespace,
				Labels:    map[string]string{ClusterNameLabel: labelCluster},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: ecv1alpha1.GroupVersion.String(),
					Kind:       "EtcdCluster",
					Name:       cluster.Name,
					UID:        cluster.UID,
					Controller: new(true),
				}},
			},
			Spec: ecv1alpha1.EtcdMemberSpec{ClusterName: cluster.Name, Ordinal: ordinal},
		}
	}
	member0 := makeMember(ec, 0, ec.Name)
	member2 := makeMember(ec, 2, ec.Name)
	otherMember := makeMember(foreign, 0, foreign.Name)
	// Carries this cluster's selected label but is controlled by a foreign
	// cluster: the selector lets it through, the ownership check must not.
	spoofed := makeMember(foreign, 1, ec.Name)

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(ec, foreign, &member0, &member2, &otherMember, &spoofed).
		Build()

	members, err := listOwnedMembers(t.Context(), fakeClient, ec)
	require.NoError(t, err)
	require.Len(t, members, 2)
	assert.Equal(t, "my-cluster-0", members[0].Name)
	assert.Equal(t, "my-cluster-2", members[1].Name)
}

func TestPickMemberToUpgrade(t *testing.T) {
	// member builds an EtcdMember. isLeader is intentionally NOT set on
	// Status — leadership is now determined from the live healthInfo map.
	member := func(ordinal int, version string) ecv1alpha1.EtcdMember {
		return ecv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{Name: etcdMemberName("etcd", ordinal)},
			Spec:       ecv1alpha1.EtcdMemberSpec{Ordinal: ordinal, Version: version},
			Status:     ecv1alpha1.EtcdMemberStatus{Phase: ecv1alpha1.EtcdMemberReady},
		}
	}

	// epHealth builds an EpHealth entry that marks a member as leader or not
	// by setting Header.MemberId == Leader (leader) or a different value (follower).
	epHealth := func(memberID uint64, leaderID uint64) etcdutils.EpHealth {
		return etcdutils.EpHealth{
			Health: true,
			Status: &clientv3.StatusResponse{
				Header: &etcdserverpb.ResponseHeader{MemberId: memberID},
				Leader: leaderID,
			},
		}
	}

	tests := []struct {
		name          string
		members       []ecv1alpha1.EtcdMember
		healthInfo    map[string]etcdutils.EpHealth
		targetVersion string
		wantName      string // "" means expect nil
	}{
		{
			name:          "all members already at target — returns nil",
			members:       []ecv1alpha1.EtcdMember{member(0, "v3.5.33"), member(1, "v3.5.33")},
			healthInfo:    nil,
			targetVersion: "v3.5.33",
			wantName:      "",
		},
		{
			name:          "single member on old version — picked",
			members:       []ecv1alpha1.EtcdMember{member(0, "v3.5.32")},
			healthInfo:    nil,
			targetVersion: "v3.5.33",
			wantName:      "etcd-0",
		},
		{
			name: "prefers highest ordinal non-leader first",
			members: []ecv1alpha1.EtcdMember{
				member(0, "v3.5.32"),
				member(1, "v3.5.32"),
				member(2, "v3.5.32"),
			},
			healthInfo:    nil, // no leader known — all treated as non-leader
			targetVersion: "v3.5.33",
			wantName:      "etcd-2",
		},
		{
			name: "skips leader from live health, picks highest non-leader",
			members: []ecv1alpha1.EtcdMember{
				member(0, "v3.5.32"),
				member(1, "v3.5.32"),
				member(2, "v3.5.32"), // leader according to live health
			},
			healthInfo: map[string]etcdutils.EpHealth{
				"etcd-0": epHealth(10, 30), // follower (id=10, leader=30)
				"etcd-1": epHealth(20, 30), // follower (id=20, leader=30)
				"etcd-2": epHealth(30, 30), // leader  (id=30, leader=30)
			},
			targetVersion: "v3.5.33",
			wantName:      "etcd-1",
		},
		{
			name: "only the leader needs upgrading — picks leader as last resort",
			members: []ecv1alpha1.EtcdMember{
				member(0, "v3.5.33"),
				member(1, "v3.5.33"),
				member(2, "v3.5.32"), // leader, still on old version
			},
			healthInfo: map[string]etcdutils.EpHealth{
				"etcd-0": epHealth(10, 30),
				"etcd-1": epHealth(20, 30),
				"etcd-2": epHealth(30, 30), // leader
			},
			targetVersion: "v3.5.33",
			wantName:      "etcd-2",
		},
		{
			name: "nil health entry Status — treated as non-leader",
			members: []ecv1alpha1.EtcdMember{
				member(0, "v3.5.32"),
				member(1, "v3.5.32"),
				member(2, "v3.5.32"),
			},
			healthInfo: map[string]etcdutils.EpHealth{
				"etcd-2": {Health: false, Status: nil}, // status unavailable
			},
			targetVersion: "v3.5.33",
			wantName:      "etcd-2", // not deferred: nil Status means leader unknown, findLeaderName returns ""
		},
		{
			name: "skips members already at target version",
			members: []ecv1alpha1.EtcdMember{
				member(0, "v3.5.32"),
				member(1, "v3.5.33"), // already upgraded
				member(2, "v3.5.33"), // already upgraded
			},
			healthInfo:    nil,
			targetVersion: "v3.5.33",
			wantName:      "etcd-0",
		},
		{
			name:          "empty member list — returns nil",
			members:       []ecv1alpha1.EtcdMember{},
			healthInfo:    nil,
			targetVersion: "v3.5.33",
			wantName:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pickMemberToUpgrade(tt.members, tt.healthInfo, tt.targetVersion)
			if tt.wantName == "" {
				assert.Nil(t, got)
			} else {
				require.NotNil(t, got)
				assert.Equal(t, tt.wantName, got.Name)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Terminating cleanup (§4.6): cleanupEtcdMember / removeEtcdNode /
// deleteMemberPod / deleteMemberPVC
// ---------------------------------------------------------------------------

// leaveTestCluster is the fixture cluster for the leave tests: three members
// with per-member (ReadWriteOnce) storage.
func leaveTestCluster() *ecv1alpha1.EtcdCluster {
	return &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:    3,
			Version: testEtcdVersion,
			StorageSpec: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				VolumeSizeRequest: resource.MustParse("1Gi"),
			},
		},
	}
}

func leaveTestMember(ordinal int) *ecv1alpha1.EtcdMember {
	return &ecv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: etcdMemberName("etcd", ordinal), Namespace: "default"},
		Spec:       ecv1alpha1.EtcdMemberSpec{ClusterName: "etcd", Ordinal: ordinal, Version: testEtcdVersion},
	}
}

func leaveTestPod(ordinal int) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: memberPodName("etcd", ordinal), Namespace: "default"}}
}

func leaveTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, ecv1alpha1.AddToScheme(scheme))
	return scheme
}

func TestDeleteMemberPod(t *testing.T) {
	t.Run("Deletes the member Pod", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		pod := leaveTestPod(2)

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPod(ctx, member, []*corev1.Pod{pod})
		require.NoError(t, err)
		assert.True(t, deleted)
		assert.Error(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{}),
			"Pod found in the reconcile snapshot should be deleted")
	})

	t.Run("Returns false when the Pod is absent from the snapshot", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		otherPod := leaveTestPod(1)

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(otherPod).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPod(ctx, member, []*corev1.Pod{otherPod})
		require.NoError(t, err)
		assert.False(t, deleted)
		assert.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(otherPod), &corev1.Pod{}))
	})

	t.Run("Treats a stale snapshot as already deleted", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		pod := leaveTestPod(2)

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPod(ctx, member, []*corev1.Pod{pod})
		require.NoError(t, err)
		assert.False(t, deleted)
	})

	t.Run("Returns non-NotFound delete errors", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		pod := leaveTestPod(2)
		deleteErr := errors.New("delete failed")

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					return deleteErr
				},
			}).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPod(ctx, member, []*corev1.Pod{pod})
		assert.False(t, deleted)
		assert.ErrorIs(t, err, deleteErr)
	})
}

func TestDeleteMemberPVC(t *testing.T) {
	t.Run("Deletes the member PVC", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name:      pvcNameForMember(memberPodName(member.Spec.ClusterName, member.Spec.Ordinal)),
			Namespace: member.Namespace,
		}}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pvc).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPVC(ctx, member)
		require.NoError(t, err)
		assert.True(t, deleted)
		assert.Error(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{}))
	})

	t.Run("Returns false when the PVC does not exist", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPVC(ctx, member)
		require.NoError(t, err)
		assert.False(t, deleted)
	})

	t.Run("Returns non-NotFound delete errors", func(t *testing.T) {
		scheme := leaveTestScheme(t)
		ctx := t.Context()
		member := leaveTestMember(2)
		deleteErr := errors.New("delete failed")

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
					return deleteErr
				},
			}).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		deleted, err := r.deleteMemberPVC(ctx, member)
		assert.False(t, deleted)
		assert.ErrorIs(t, err, deleteErr)
	})
}

func TestRemoveEtcdNode(t *testing.T) {
	_, peerURL2 := peerEndpointForOrdinalIndex(leaveTestCluster(), "", 2)

	t.Run("No membership snapshot returns an error", func(t *testing.T) {
		state := &reconcileState{cluster: leaveTestCluster(), memberListResp: nil}
		assert.EqualError(t, removeEtcdNode(state, leaveTestMember(2)),
			"etcd cluster is highly likely unhealthy due to an empty MemberList response")
	})

	t.Run("Member already absent from the membership — no-op", func(t *testing.T) {
		state := &reconcileState{
			cluster: leaveTestCluster(),
			memberListResp: &clientv3.MemberListResponse{Members: []*etcdserverpb.Member{
				{ID: 100, Name: "etcd-0", PeerURLs: []string{"http://etcd-0:2380"}},
			}},
		}
		assert.NoError(t, removeEtcdNode(state, leaveTestMember(2)),
			"already-removed (or never-registered) must not trigger a RemoveMember dial")
	})

	// The matching-and-RemoveMember branch needs a real etcd; it is covered
	// live by e2e TestScaling (scale-in removes members from the cluster's
	// own membership), with the ordinal-derived peer URL it matches on
	// asserted here against the snapshot shape.
	t.Run("Snapshot entry carries the ordinal-derived peer URL", func(t *testing.T) {
		state := &reconcileState{
			cluster: leaveTestCluster(),
			memberListResp: &clientv3.MemberListResponse{Members: []*etcdserverpb.Member{
				{ID: 222, Name: "etcd-2", PeerURLs: []string{peerURL2}},
			}},
		}
		found := false
		for _, m := range state.memberListResp.Members {
			for _, u := range m.PeerURLs {
				if u == peerURL2 {
					found = true
				}
			}
		}
		assert.True(t, found, "the leave match key is the deterministic peer URL")
	})
}

// TestCleanupEtcdMember drives the Terminating leave across two calls: the
// first deletes the Pod and requeues; the second deletes the PVC and releases
// the member's finalizer.
func TestCleanupEtcdMember(t *testing.T) {
	scheme := leaveTestScheme(t)
	ctx := t.Context()
	ec := leaveTestCluster()
	now := metav1.Now()
	member := leaveTestMember(2)
	member.DeletionTimestamp = &now
	member.Finalizers = []string{memberCleanupFinalizer}
	member.Status.Phase = ecv1alpha1.EtcdMemberTerminating
	pod := leaveTestPod(2)
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcNameForMember(pod.Name), Namespace: ec.Namespace},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(ec, member, pod, pvc).
		Build()
	r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
	state := &reconcileState{
		cluster:        ec,
		pods:           []*corev1.Pod{pod},
		memberListResp: &clientv3.MemberListResponse{},
	}

	res, err := r.cleanupEtcdMember(ctx, state, member)
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

	assert.Error(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: ec.Namespace, Name: pod.Name}, &corev1.Pod{}))
	assert.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: ec.Namespace, Name: pvc.Name}, &corev1.PersistentVolumeClaim{}))
	assert.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: ec.Namespace, Name: member.Name}, &ecv1alpha1.EtcdMember{}))

	state.pods = nil
	res, err = r.cleanupEtcdMember(ctx, state, member)
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)

	assert.Error(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: ec.Namespace, Name: pvc.Name}, &corev1.PersistentVolumeClaim{}))

	// Finalizer released after both resources are gone.
	assert.Error(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: ec.Namespace, Name: member.Name}, &ecv1alpha1.EtcdMember{}))
}

// TestReplaceEtcdMember verifies that replacement waits for complete Pod/PVC
// deletion, retains the member finalizer, and resumes directly in Provisioning.
func TestReplaceEtcdMember(t *testing.T) {
	ctx := t.Context()
	scheme := leaveTestScheme(t)
	ec := leaveTestCluster()
	member := leaveTestMember(2)
	member.Status.Phase = ecv1alpha1.EtcdMemberReplacing
	member.Finalizers = []string{memberCleanupFinalizer}
	pod := leaveTestPod(2)
	pod.Finalizers = []string{"test.etcd.io/hold"}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: pvcNameForMember(pod.Name), Namespace: ec.Namespace,
		Finalizers: []string{"test.etcd.io/hold"},
	}}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
		WithObjects(ec, member, pod, pvc).Build()
	r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
	state := &reconcileState{
		cluster: ec, pods: []*corev1.Pod{pod},
		// Resume after the old etcd identity has been removed.
		memberListResp: &clientv3.MemberListResponse{},
	}
	assertReplacing := func() {
		t.Helper()
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(member), member))
		assert.Equal(t, ecv1alpha1.EtcdMemberReplacing, member.Status.Phase)
		assert.Equal(t, []string{memberCleanupFinalizer}, member.Finalizers)
	}

	// Repeated passes must wait for the Pod and leave the PVC untouched.
	for range 2 {
		res, err := r.replaceEtcdMember(ctx, state, member)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(pod), pod))
		assert.NotNil(t, pod.DeletionTimestamp)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(pvc), pvc))
		assert.Nil(t, pvc.DeletionTimestamp)
		assertReplacing()
	}
	pod.Finalizers = nil
	require.NoError(t, fakeClient.Update(ctx, pod))
	state.pods = nil

	// Once the Pod is gone, a terminating PVC still blocks provisioning.
	for range 2 {
		res, err := r.replaceEtcdMember(ctx, state, member)
		require.NoError(t, err)
		assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(pvc), pvc))
		assert.NotNil(t, pvc.DeletionTimestamp)
		assertReplacing()
	}
	pvc.Finalizers = nil
	require.NoError(t, fakeClient.Update(ctx, pvc))

	// Exercise phase dispatch after cleanup completes. It must persist
	// Provisioning and requeue without creating resources in this pass.
	res, err := r.reconcileEtcdMember(ctx, state, member)
	require.NoError(t, err)
	assert.Equal(t, ctrl.Result{RequeueAfter: requeueDuration}, res)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(member), member))
	assert.Equal(t, ecv1alpha1.EtcdMemberProvisioning, member.Status.Phase)
	assert.Equal(t, []string{memberCleanupFinalizer}, member.Finalizers)
	assert.Nil(t, member.DeletionTimestamp)
	assert.Zero(t, member.Status.RecreateCount)
	assert.Equal(t, leaveTestMember(2).Spec, member.Spec)
	pods := &corev1.PodList{}
	require.NoError(t, fakeClient.List(ctx, pods))
	assert.Empty(t, pods.Items)
	pvcs := &corev1.PersistentVolumeClaimList{}
	require.NoError(t, fakeClient.List(ctx, pvcs))
	assert.Empty(t, pvcs.Items)
}

// TestHandleCorruptAlarm runs without Pods, so every etcd call fails fast and the error shows the step reached.
func TestHandleCorruptAlarm(t *testing.T) {
	scheme := leaveTestScheme(t)
	ready, replacing := ecv1alpha1.EtcdMemberReady, ecv1alpha1.EtcdMemberReplacing
	corrupt := func(id uint64) []*etcdserverpb.AlarmMember {
		return []*etcdserverpb.AlarmMember{{MemberID: id, Alarm: etcdserverpb.AlarmType_CORRUPT}}
	}

	tests := []struct {
		name   string
		alarms []*etcdserverpb.AlarmMember
		// mutate adjusts the default state: three Ready members with etcd IDs 10+ordinal.
		mutate     func(s *reconcileState)
		wantErr    string // empty means no error and a zero Result
		wantPhases []ecv1alpha1.EtcdMemberPhase
	}{
		{
			name:       "No CORRUPT alarm does not claim the loop",
			alarms:     []*etcdserverpb.AlarmMember{{MemberID: 11, Alarm: etcdserverpb.AlarmType_NOSPACE}},
			wantPhases: []ecv1alpha1.EtcdMemberPhase{ready, ready, ready},
		},
		{
			name:       "Alarm with member ID 0 returns an error",
			alarms:     corrupt(0),
			wantErr:    "the MemberID is 0",
			wantPhases: []ecv1alpha1.EtcdMemberPhase{ready, ready, ready},
		},
		{
			name:       "Missing MemberList response returns an error",
			alarms:     corrupt(11),
			mutate:     func(s *reconcileState) { s.memberListResp = nil },
			wantErr:    "without a MemberList response",
			wantPhases: []ecv1alpha1.EtcdMemberPhase{ready, ready, ready},
		},
		{
			name:   "Corrupted member is marked Replacing before it is removed",
			alarms: corrupt(11),
			mutate: func(s *reconcileState) {
				s.members[1].Status.Phase = ecv1alpha1.EtcdMemberRecreating
				s.members[1].Status.RecreateCount = 2
			},
			wantErr:    `failed to remove the etcd node for EtcdMember "etcd-1"`,
			wantPhases: []ecv1alpha1.EtcdMemberPhase{ready, replacing, ready},
		},
		{
			name:       "Alarm of a member no longer in the membership is just disarmed",
			alarms:     corrupt(42),
			wantErr:    "failed to disarm the CORRUPT alarm of etcd member 2a",
			wantPhases: []ecv1alpha1.EtcdMemberPhase{ready, ready, ready},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			ec := leaveTestCluster()
			state := &reconcileState{
				cluster:        ec,
				memberListResp: &clientv3.MemberListResponse{},
				health:         &etcdutils.ClusterHealth{Healthy: true, Alarms: tt.alarms},
			}
			for ordinal := range 3 {
				member := leaveTestMember(ordinal)
				member.Status.Phase = ready
				state.members = append(state.members, *member)
				name, peerURL := peerEndpointForOrdinalIndex(ec, "", ordinal)
				state.memberListResp.Members = append(state.memberListResp.Members,
					&etcdserverpb.Member{ID: uint64(10 + ordinal), Name: name, PeerURLs: []string{peerURL}})
			}
			if tt.mutate != nil {
				tt.mutate(state)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&ecv1alpha1.EtcdMember{})
			for i := range state.members {
				builder = builder.WithObjects(state.members[i].DeepCopy())
			}
			r := &EtcdClusterReconciler{Client: builder.Build(), Scheme: scheme}

			res, err := r.handleCorruptAlarm(ctx, state)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assert.True(t, res.IsZero())
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			for ordinal, phase := range tt.wantPhases {
				member := leaveTestMember(ordinal)
				require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(member), member))
				assert.Equal(t, phase, member.Status.Phase, "phase of %s", member.Name)
				if phase == replacing {
					assert.Zero(t, member.Status.RecreateCount, "RecreateCount of %s", member.Name)
				}
			}
		})
	}
}

// TestMarkMemberTerminating verifies the Phase write before the leave runs,
// and that a repeated call is a no-op.
func TestMarkMemberTerminating(t *testing.T) {
	scheme := leaveTestScheme(t)
	ctx := t.Context()
	member := leaveTestMember(0)
	member.Status.Phase = ecv1alpha1.EtcdMemberReady

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
		WithObjects(member).
		Build()
	r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

	require.NoError(t, r.markMemberTerminating(ctx, member))
	got := &ecv1alpha1.EtcdMember{}
	require.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, got))
	assert.Equal(t, ecv1alpha1.EtcdMemberTerminating, got.Status.Phase)

	// Already Terminating: no error, no write needed.
	assert.NoError(t, r.markMemberTerminating(ctx, member))
}

func TestMarkMemberRecreating(t *testing.T) {
	scheme := leaveTestScheme(t)

	t.Run("sets Phase=Recreating and keeps RecreateCount", func(t *testing.T) {
		ctx := t.Context()
		member := leaveTestMember(0)
		member.Status.Phase = ecv1alpha1.EtcdMemberReady
		member.Status.RecreateCount = 2

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(member).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		require.NoError(t, r.markMemberRecreating(ctx, member))

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(member), got))
		assert.Equal(t, ecv1alpha1.EtcdMemberRecreating, got.Status.Phase)
		assert.Equal(t, int32(2), got.Status.RecreateCount, "the recreate budget must survive the transition")
	})

	t.Run("Already Recreating member needs no write", func(t *testing.T) {
		ctx := t.Context()
		member := leaveTestMember(0)
		member.Status.Phase = ecv1alpha1.EtcdMemberRecreating

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(member).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
					return errors.New("must not write")
				},
			}).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		assert.NoError(t, r.markMemberRecreating(ctx, member))
	})
}

func TestPickUnhealthyReadyMember(t *testing.T) {
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
	}
	now := metav1.Now()

	member := func(ordinal int, phase ecv1alpha1.EtcdMemberPhase) ecv1alpha1.EtcdMember {
		m := leaveTestMember(ordinal)
		m.Status.Phase = phase
		return *m
	}
	deletingMember := func(ordinal int, phase ecv1alpha1.EtcdMemberPhase) ecv1alpha1.EtcdMember {
		m := member(ordinal, phase)
		m.DeletionTimestamp = &now
		m.Finalizers = []string{memberCleanupFinalizer}
		return m
	}
	deletingPod := func(ordinal int) *corev1.Pod {
		p := leaveTestPod(ordinal)
		p.DeletionTimestamp = &now
		p.Finalizers = []string{"kubernetes"}
		return p
	}
	// health reports each listed ordinal's endpoint as healthy or not; an
	// ordinal left out has no entry in the report at all.
	health := func(byOrdinal map[int]bool) *etcdutils.ClusterHealth {
		members := make(map[string]etcdutils.EpHealth, len(byOrdinal))
		for ordinal, healthy := range byOrdinal {
			name := etcdMemberName(ec.Name, ordinal)
			members[name] = etcdutils.EpHealth{Name: name, Health: healthy}
		}
		return &etcdutils.ClusterHealth{Healthy: true, Members: members}
	}
	// healthWithLeader is the same report, with leaderOrdinal reporting
	// itself as the leader the way findLeaderName reads it.
	healthWithLeader := func(byOrdinal map[int]bool, leaderOrdinal int) *etcdutils.ClusterHealth {
		h := health(byOrdinal)
		for ordinal := range byOrdinal {
			name := etcdMemberName(ec.Name, ordinal)
			ep := h.Members[name]
			ep.Status = &clientv3.StatusResponse{
				Header: &etcdserverpb.ResponseHeader{MemberId: uint64(ordinal)},
				Leader: uint64(leaderOrdinal),
			}
			h.Members[name] = ep
		}
		return h
	}

	tests := []struct {
		name    string
		members []ecv1alpha1.EtcdMember
		pods    []*corev1.Pod
		health  *etcdutils.ClusterHealth
		want    string // member name, "" for nil
	}{
		{
			name:    "Ready member with a healthy Pod is left alone",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			pods:    []*corev1.Pod{leaveTestPod(0)},
			health:  health(map[int]bool{0: true}),
			want:    "",
		},
		{
			name:    "Ready member whose Pod is gone needs recreation",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			health:  health(map[int]bool{}),
			want:    "etcd-0",
		},
		{
			name:    "Ready member whose Pod is terminating needs recreation",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			pods:    []*corev1.Pod{deletingPod(0)},
			health:  health(map[int]bool{0: true}),
			want:    "etcd-0",
		},
		{
			name:    "Ready member whose etcd endpoint is unhealthy needs repair",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			pods:    []*corev1.Pod{leaveTestPod(0)},
			health:  health(map[int]bool{0: false}),
			want:    "etcd-0",
		},
		{
			name:    "Ready member missing from the health report is left alone",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			pods:    []*corev1.Pod{leaveTestPod(0)},
			health:  health(map[int]bool{}),
			want:    "",
		},
		{
			name:    "no health report at all leaves a Ready member with its Pod alone",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReady)},
			pods:    []*corev1.Pod{leaveTestPod(0)},
			want:    "",
		},
		{
			name: "lowest ordinal wins",
			members: []ecv1alpha1.EtcdMember{
				member(0, ecv1alpha1.EtcdMemberReady),
				member(1, ecv1alpha1.EtcdMemberReady),
				member(2, ecv1alpha1.EtcdMemberReady),
			},
			pods:   []*corev1.Pod{leaveTestPod(0), leaveTestPod(1), leaveTestPod(2)},
			health: health(map[int]bool{0: true, 1: false, 2: false}),
			want:   "etcd-1",
		},
		{
			name: "the leader is repaired last",
			members: []ecv1alpha1.EtcdMember{
				member(0, ecv1alpha1.EtcdMemberReady),
				member(1, ecv1alpha1.EtcdMemberReady),
				member(2, ecv1alpha1.EtcdMemberReady),
			},
			pods:   []*corev1.Pod{leaveTestPod(0), leaveTestPod(1), leaveTestPod(2)},
			health: healthWithLeader(map[int]bool{0: false, 1: true, 2: false}, 0),
			want:   "etcd-2",
		},
		{
			name: "the leader is repaired when it is the only candidate",
			members: []ecv1alpha1.EtcdMember{
				member(0, ecv1alpha1.EtcdMemberReady),
				member(1, ecv1alpha1.EtcdMemberReady),
			},
			pods:   []*corev1.Pod{leaveTestPod(0), leaveTestPod(1)},
			health: healthWithLeader(map[int]bool{0: false, 1: true}, 0),
			want:   "etcd-0",
		},
		{
			name:    "Pending member without a Pod is left to provisioning",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberPending)},
			want:    "",
		},
		{
			name:    "Provisioning member without a Pod is left to provisioning",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberProvisioning)},
			want:    "",
		},
		{
			name:    "Recreating member is already being repaired",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberRecreating)},
			pods:    []*corev1.Pod{leaveTestPod(0)},
			health:  health(map[int]bool{0: false}),
			want:    "",
		},
		{
			name:    "Replacing member is deliberately without a Pod",
			members: []ecv1alpha1.EtcdMember{member(0, ecv1alpha1.EtcdMemberReplacing)},
			want:    "",
		},
		{
			name:    "member being deleted is never recreated",
			members: []ecv1alpha1.EtcdMember{deletingMember(0, ecv1alpha1.EtcdMemberReady)},
			want:    "",
		},
		{
			name: "a member being deleted does not hide a later one",
			members: []ecv1alpha1.EtcdMember{
				deletingMember(0, ecv1alpha1.EtcdMemberReady),
				member(1, ecv1alpha1.EtcdMemberReady),
			},
			want: "etcd-1",
		},
		{
			name:    "no members at all",
			members: nil,
			want:    "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := &reconcileState{cluster: ec, members: tt.members, pods: tt.pods, health: tt.health}
			got := pickUnhealthyReadyMember(state)
			if tt.want == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tt.want, got.Name)
		})
	}
}

func TestPickMemberToUpdate(t *testing.T) {
	expectedHash := "abc123def456"
	staleHash := "fed654cba321"
	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "etcd", Namespace: "default", UID: "1"},
		Spec:       ecv1alpha1.EtcdClusterSpec{Size: 3, Version: testEtcdVersion},
	}

	// healthWithLeader returns the EpHealth map with the given ordinal as leader.
	healthWithLeader := func(leaderOrdinal int) map[string]etcdutils.EpHealth {
		return createClusterHealthWithLeader(ec, 3, leaderOrdinal).Members
	}

	tests := []struct {
		name    string
		members []ecv1alpha1.EtcdMember
		pods    []*corev1.Pod
		health  map[string]etcdutils.EpHealth
		want    *ecv1alpha1.EtcdMember
	}{
		{
			name:    "no pods returns nil",
			members: createReadyMembers(ec, 3),
			want:    nil,
		},
		{
			name:    "all pods matching expected hash returns nil",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, expectedHash),
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			want: nil,
		},
		{
			name:    "highest ordinal drifted pod returns its member",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, expectedHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			want: &createReadyMembers(ec, 3)[2],
		},
		{
			name:    "middle ordinal drifted pod is picked when higher matches",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash),
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			want: &createReadyMembers(ec, 3)[1],
		},
		{
			name:    "pod without annotation is treated as drift",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, ""), // no annotation
				makeConfigDriftPod(ec, 2, expectedHash),
			},
			want: &createReadyMembers(ec, 3)[1],
		},
		{
			name:    "skips the leader when another member is also drifted",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			health: healthWithLeader(2),
			want:   &createReadyMembers(ec, 3)[1],
		},
		{
			name:    "returns the leader when it is the only drifted pod",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, expectedHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			health: healthWithLeader(2),
			want:   &createReadyMembers(ec, 3)[2],
		},
		{
			name:    "unknown leader does not defer the highest drifted pod",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, staleHash),
				makeConfigDriftPod(ec, 1, staleHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			want: &createReadyMembers(ec, 3)[2],
		},
		{
			name:    "a drifted pod above the leader is not deferred",
			members: createReadyMembers(ec, 3),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, staleHash),
				makeConfigDriftPod(ec, 1, staleHash),
				makeConfigDriftPod(ec, 2, staleHash),
			},
			health: healthWithLeader(0),
			want:   &createReadyMembers(ec, 3)[2],
		},
		{
			name:    "drifted pod with no matching member returns nil",
			members: createReadyMembers(ec, 1),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
				makeConfigDriftPod(ec, 1, staleHash),
			},
			health: healthWithLeader(0),
			want:   nil,
		},
		{
			name:    "single matching pod returns nil",
			members: createReadyMembers(ec, 1),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, expectedHash),
			},
			health: healthWithLeader(0),
			want:   nil,
		},
		{
			name:    "single drifted pod returns the only member",
			members: createReadyMembers(ec, 1),
			pods: []*corev1.Pod{
				makeConfigDriftPod(ec, 0, staleHash),
			},
			health: healthWithLeader(0),
			want:   &createReadyMembers(ec, 1)[0],
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pickMemberToUpdate(tt.members, tt.pods, expectedHash, tt.health)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestMarkMemberReady(t *testing.T) {
	scheme := leaveTestScheme(t)

	makeMember := func(phase ecv1alpha1.EtcdMemberPhase, recreateCount int32) *ecv1alpha1.EtcdMember {
		m := leaveTestMember(0)
		m.Status.Phase = phase
		m.Status.RecreateCount = recreateCount
		return m
	}

	t.Run("sets Phase=Ready and resets RecreateCount to zero", func(t *testing.T) {
		ctx := t.Context()
		member := makeMember(ecv1alpha1.EtcdMemberRecreating, 2)

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(member).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		require.NoError(t, r.markMemberReady(ctx, member))

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(member), got))
		assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase)
		assert.Equal(t, int32(0), got.Status.RecreateCount)
	})

	t.Run("Already Ready member stays Ready with zero RecreateCount", func(t *testing.T) {
		ctx := t.Context()
		member := makeMember(ecv1alpha1.EtcdMemberReady, 0)

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&ecv1alpha1.EtcdMember{}).
			WithObjects(member).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		require.NoError(t, r.markMemberReady(ctx, member))

		got := &ecv1alpha1.EtcdMember{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(member), got))
		assert.Equal(t, ecv1alpha1.EtcdMemberReady, got.Status.Phase)
		assert.Equal(t, int32(0), got.Status.RecreateCount)
	})

	t.Run("propagates client errors", func(t *testing.T) {
		ctx := t.Context()
		member := makeMember(ecv1alpha1.EtcdMemberRecreating, 1)
		updateErr := errors.New("status update failed")

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(member).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
					return updateErr
				},
			}).
			Build()
		r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}

		err := r.markMemberReady(ctx, member)
		assert.ErrorIs(t, err, updateErr)
	})
}
