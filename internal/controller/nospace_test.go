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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func noSpaceAlarm(memberID uint64) *etcdserverpb.AlarmMember {
	return &etcdserverpb.AlarmMember{MemberID: memberID, Alarm: etcdserverpb.AlarmType_NOSPACE}
}

func corruptAlarm(memberID uint64) *etcdserverpb.AlarmMember {
	return &etcdserverpb.AlarmMember{MemberID: memberID, Alarm: etcdserverpb.AlarmType_CORRUPT}
}

// memberStatus returns the health of member ordinal with the given revision
// and db size. Member IDs are ordinal+1, and member 0 is the leader.
func memberStatus(ordinal int, revision, dbSize int64) etcdutils.EpHealth {
	return etcdutils.EpHealth{
		Name:   memberPodName("etcd", ordinal),
		Health: true,
		Status: &clientv3.StatusResponse{
			Header: &etcdserverpb.ResponseHeader{MemberId: uint64(ordinal + 1), Revision: revision},
			Leader: 1,
			DbSize: dbSize,
		},
	}
}

// threeMembers returns the health of members 0 to 2, all with the given
// revision and db size.
func threeMembers(revision, dbSize int64) []etcdutils.EpHealth {
	return []etcdutils.EpHealth{
		memberStatus(0, revision, dbSize),
		memberStatus(1, revision, dbSize),
		memberStatus(2, revision, dbSize),
	}
}

// healthReport returns a healthy report of members with the given alarms.
func healthReport(alarms []*etcdserverpb.AlarmMember, members ...etcdutils.EpHealth) *etcdutils.ClusterHealth {
	health := &etcdutils.ClusterHealth{Healthy: true, Members: map[string]etcdutils.EpHealth{}, Alarms: alarms}
	for _, m := range members {
		health.Members[m.Name] = m
	}
	return health
}

// membersDefraggedAt returns one member per entry of defragTime, with ordinals
// from 0 and defragTime as their LastDefragTime.
func membersDefraggedAt(defragTime ...*metav1.Time) []ecv1alpha1.EtcdMember {
	members := make([]ecv1alpha1.EtcdMember, 0, len(defragTime))
	for ordinal, t := range defragTime {
		m := leaveTestMember(ordinal)
		m.Status.LastDefragTime = t
		members = append(members, *m)
	}
	return members
}

func timeAgo(d time.Duration) *metav1.Time {
	t := metav1.NewTime(time.Now().Add(-d).Truncate(time.Second))
	return &t
}

func TestNoSpaceAlarms(t *testing.T) {
	nospace1, corrupt2, nospace3 := noSpaceAlarm(1), corruptAlarm(2), noSpaceAlarm(3)

	tests := []struct {
		name   string
		alarms []*etcdserverpb.AlarmMember
		want   []*etcdserverpb.AlarmMember
	}{
		{name: "Returns nothing without alarms"},
		{name: "Returns nothing without a NOSPACE alarm", alarms: []*etcdserverpb.AlarmMember{corrupt2}},
		{
			name:   "Keeps only the NOSPACE alarms, in order",
			alarms: []*etcdserverpb.AlarmMember{nospace1, corrupt2, nospace3},
			want:   []*etcdserverpb.AlarmMember{nospace1, nospace3},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, noSpaceAlarms(tt.alarms))
		})
	}
}

func TestCurrentRevision(t *testing.T) {
	tests := []struct {
		name    string
		health  *etcdutils.ClusterHealth
		want    int64
		wantErr bool
	}{
		{
			name:   "Returns the highest revision any member reported",
			health: healthReport(nil, memberStatus(0, 10, 0), memberStatus(1, 42, 0), memberStatus(2, 7, 0)),
			want:   42,
		},
		{
			name: "Skips members without a status or header",
			health: healthReport(nil,
				etcdutils.EpHealth{Name: "etcd-0"},
				etcdutils.EpHealth{Name: "etcd-1", Status: &clientv3.StatusResponse{}},
				memberStatus(2, 5, 0)),
			want: 5,
		},
		{name: "Fails without a health report", wantErr: true},
		{
			name:    "Fails when no member reported a revision",
			health:  healthReport(nil, etcdutils.EpHealth{Name: "etcd-0"}),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := currentRevision(tt.health)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestMostRecentDefragTime(t *testing.T) {
	hourAgo, minuteAgo := timeAgo(time.Hour), timeAgo(time.Minute)

	tests := []struct {
		name    string
		members []ecv1alpha1.EtcdMember
		want    *metav1.Time
	}{
		{name: "Returns nil without members"},
		{name: "Returns nil when no member was defragmented", members: membersDefraggedAt(nil, nil)},
		{
			name:    "Returns the latest LastDefragTime",
			members: membersDefraggedAt(hourAgo, nil, minuteAgo),
			want:    minuteAgo,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, mostRecentDefragTime(tt.members))
		})
	}
}

func TestPickMemberToDefragment(t *testing.T) {
	cycleStarted := time.Now().Add(-time.Hour)
	before := timeAgo(2 * time.Hour)
	after := timeAgo(time.Minute)

	tests := []struct {
		name       string
		defragTime []*metav1.Time // LastDefragTime of members 0 to 2
		leader     string
		want       string // name of the picked member, "" for nil
	}{
		{
			name:       "Picks the lowest ordinal non-leader",
			defragTime: []*metav1.Time{nil, nil, nil},
			leader:     "etcd-0",
			want:       "etcd-1",
		},
		{
			name:       "Skips members already defragmented this cycle",
			defragTime: []*metav1.Time{nil, after, nil},
			leader:     "etcd-0",
			want:       "etcd-2",
		},
		{
			name:       "Redoes members defragmented before the cycle started",
			defragTime: []*metav1.Time{after, before, after},
			leader:     "etcd-2",
			want:       "etcd-1",
		},
		{
			name:       "Picks the leader last",
			defragTime: []*metav1.Time{nil, after, after},
			leader:     "etcd-0",
			want:       "etcd-0",
		},
		{
			name:       "Picks in ordinal order without a known leader",
			defragTime: []*metav1.Time{nil, nil, nil},
			leader:     "",
			want:       "etcd-0",
		},
		{
			name:       "Returns nil when every member was defragmented this cycle",
			defragTime: []*metav1.Time{after, after, after},
			leader:     "etcd-1",
			want:       "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pickMemberToDefragment(membersDefraggedAt(tt.defragTime...), tt.leader, cycleStarted)
			if tt.want == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tt.want, got.Name)
		})
	}
}

func TestDbSizesUnderQuota(t *testing.T) {
	const limit = 900 // 90% of --quota-backend-bytes=1000

	tests := []struct {
		name   string
		health *etcdutils.ClusterHealth
		want   bool
	}{
		{
			name:   "True when every member is below the limit",
			health: healthReport(nil, threeMembers(100, limit-1)...),
			want:   true,
		},
		{
			name: "False when a member is at the limit",
			health: healthReport(nil,
				memberStatus(0, 100, limit-1), memberStatus(1, 100, limit-1), memberStatus(2, 100, limit)),
		},
		{
			name:   "False when a member has no health entry",
			health: healthReport(nil, memberStatus(0, 100, 100), memberStatus(2, 100, 100)),
		},
		{
			name: "False when a member has no status",
			health: healthReport(nil,
				memberStatus(0, 100, 100), etcdutils.EpHealth{Name: "etcd-1"}, memberStatus(2, 100, 100)),
		},
		{name: "False without a health report"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := leaveTestCluster()
			cluster.Spec.EtcdOptions = []string{"--quota-backend-bytes=1000"}
			members := []ecv1alpha1.EtcdMember{*leaveTestMember(0), *leaveTestMember(1), *leaveTestMember(2)}
			s := &reconcileState{cluster: cluster, members: members, health: tt.health}
			assert.Equal(t, tt.want, dbSizesUnderQuota(s))
		})
	}
}

// TestHandleNoSpaceAlarm covers the steps of the NOSPACE cycle that don't call
// etcd. Compact, Defragment and AlarmDisarm need a live cluster and are
// covered by test/e2e/nospace_test.go.
func TestHandleNoSpaceAlarm(t *testing.T) {
	nospace := []*etcdserverpb.AlarmMember{noSpaceAlarm(1)}
	requeue := ctrl.Result{RequeueAfter: requeueDuration}
	// cycle returns a remediation cycle in phase that started an hour ago.
	cycle := func(phase ecv1alpha1.NoSpaceRemediationPhase) *ecv1alpha1.NoSpaceRemediationStatus {
		return &ecv1alpha1.NoSpaceRemediationStatus{Phase: phase, CycleStarted: *timeAgo(time.Hour)}
	}

	tests := []struct {
		name        string
		remediation *ecv1alpha1.NoSpaceRemediationStatus // stored before the call
		// setup adjusts the default fixture: three Ready members, never
		// compacted or defragmented.
		setup      func(f *recoveryFixture)
		health     *etcdutils.ClusterHealth
		wantResult ctrl.Result
		wantPhase  ecv1alpha1.NoSpaceRemediationPhase // "" means no cycle
		// wantNewCycle means CycleStarted is the time of the call, otherwise
		// it must not change.
		wantNewCycle bool
	}{
		{name: "Does nothing without a health report"},
		{name: "Does nothing while the cluster is unhealthy", health: &etcdutils.ClusterHealth{Alarms: nospace}},
		{
			name:   "Does nothing without an alarm or a cycle",
			health: healthReport([]*etcdserverpb.AlarmMember{corruptAlarm(1)}, threeMembers(100, 100)...),
		},
		{
			name:         "Starts a cycle at Compacting when the alarm appears",
			health:       healthReport(nospace, threeMembers(100, 100)...),
			wantResult:   requeue,
			wantPhase:    ecv1alpha1.RemediationCompacting,
			wantNewCycle: true,
		},
		{
			name:        "Ends the cycle once the alarm is gone",
			remediation: cycle(ecv1alpha1.RemediationDefragmenting),
			health:      healthReport(nil, threeMembers(100, 100)...),
			wantResult:  requeue,
		},
		{
			name:        "Leaves an unknown phase alone",
			remediation: cycle("Unknown"),
			health:      healthReport(nospace, threeMembers(100, 100)...),
			wantResult:  requeue,
			wantPhase:   "Unknown",
		},
		{
			name:        "Compacting waits while a member was defragmented recently",
			remediation: cycle(ecv1alpha1.RemediationCompacting),
			setup:       func(f *recoveryFixture) { f.members[1].Status.LastDefragTime = timeAgo(time.Minute) },
			health:      healthReport(nospace, threeMembers(100, 100)...),
			wantResult:  requeue,
			wantPhase:   ecv1alpha1.RemediationCompacting,
		},
		{
			name:        "Compacting moves on to Defragmenting once this cycle compacted",
			remediation: cycle(ecv1alpha1.RemediationCompacting),
			setup:       func(f *recoveryFixture) { f.cluster.Status.LastCompactTime = timeAgo(30 * time.Minute) },
			health:      healthReport(nospace, threeMembers(100, 100)...),
			wantResult:  requeue,
			wantPhase:   ecv1alpha1.RemediationDefragmenting,
		},
		{
			// The compaction from before this cycle doesn't count.
			name:        "Compacting retries later when no member reported a revision",
			remediation: cycle(ecv1alpha1.RemediationCompacting),
			setup:       func(f *recoveryFixture) { f.cluster.Status.LastCompactTime = timeAgo(2 * time.Hour) },
			health:      healthReport(nospace, threeMembers(0, 100)...),
			wantResult:  requeue,
			wantPhase:   ecv1alpha1.RemediationCompacting,
		},
		{
			// Every member was defragmented this cycle, but all of them are
			// still above 90% of the default quota.
			name:        "Defragmenting restarts the cycle when space was not reclaimed",
			remediation: cycle(ecv1alpha1.RemediationDefragmenting),
			setup: func(f *recoveryFixture) {
				for _, m := range f.members {
					m.Status.LastDefragTime = timeAgo(30 * time.Minute)
				}
			},
			health:       healthReport(nospace, threeMembers(100, defaultBackendQuotaBytes)...),
			wantResult:   requeue,
			wantPhase:    ecv1alpha1.RemediationCompacting,
			wantNewCycle: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRecoveryFixture()
			f.cluster.Status.NoSpaceRemediation = tt.remediation
			if tt.setup != nil {
				tt.setup(f)
			}
			// None of these steps compacts, so LastCompactTime stays as set up.
			wantLastCompact := f.cluster.Status.LastCompactTime
			r := f.reconciler(t)
			start := time.Now().Truncate(time.Second)

			res, err := r.handleNoSpaceAlarm(t.Context(), readState(t, r, f.cluster, tt.health))
			require.NoError(t, err)
			assert.Equal(t, tt.wantResult, res)

			ec := &ecv1alpha1.EtcdCluster{}
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(f.cluster), ec))
			assert.True(t, wantLastCompact.Equal(ec.Status.LastCompactTime),
				"LastCompactTime changed to %v", ec.Status.LastCompactTime)

			got := ec.Status.NoSpaceRemediation
			if tt.wantPhase == "" {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tt.wantPhase, got.Phase)
			if tt.wantNewCycle {
				assert.False(t, got.CycleStarted.Time.Before(start), "CycleStarted must be the time the cycle started")
			} else {
				assert.True(t, tt.remediation.CycleStarted.Equal(&got.CycleStarted),
					"CycleStarted changed to %v", got.CycleStarted)
			}
		})
	}
}
