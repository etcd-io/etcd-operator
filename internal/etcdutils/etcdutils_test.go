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

package etcdutils

import (
	"crypto/tls"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/membership"
)

func setupEtcdServer(t *testing.T) *embed.Etcd {
	// Create a temporary directory for the mock etcd server
	dir := t.TempDir()

	// Configure the mock etcd server
	cfg := embed.NewConfig()
	cfg.Dir = dir
	cfg.Logger = "zap"
	cfg.LogLevel = "error"

	// Start the mock etcd server
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("Failed to start etcd server: %v", err)
	}

	select {
	case <-e.Server.ReadyNotify():
		// Server is ready
	case <-time.After(60 * time.Second):
		e.Server.Stop() // trigger a shutdown
		t.Fatalf("Server took too long to start")
	}
	return e
}

func TestMemberList(t *testing.T) {
	e := setupEtcdServer(t)
	defer e.Close()

	t.Run("ReturnsMembers", func(t *testing.T) {
		member := membership.Member{
			ID: 0,
			RaftAttributes: membership.RaftAttributes{
				PeerURLs:  []string{"http://127.0.0.1:2380"},
				IsLearner: false,
			},
			Attributes: membership.Attributes{
				Name:       "test",
				ClientURLs: []string{"http://localhost:2379"},
			},
		}

		_, err := e.Server.AddMember(t.Context(), member)
		assert.NoError(t, err)

		eps := []string{"http://localhost:2379"}
		resp, err := MemberList(ClientConfig{Endpoints: eps})
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Greater(t, len(resp.Members), 0)
	})

	t.Run("ReturnsErrorForInvalidEndpoint", func(t *testing.T) {
		eps := []string{"http://invalid:2379"}
		resp, err := MemberList(ClientConfig{Endpoints: eps})
		assert.Error(t, err)
		assert.Nil(t, resp)
	})
}

func TestMemberHealth(t *testing.T) {
	e := setupEtcdServer(t)
	defer e.Close()

	t.Run("ReturnsHealthStatus", func(t *testing.T) {
		eps := []string{"http://localhost:2379"}
		health, err := MemberHealth(ClientConfig{Endpoints: eps, Names: []string{"etcd-0"}})
		assert.NoError(t, err)
		assert.NotNil(t, health)
		assert.Greater(t, len(health), 0)
		assert.True(t, health[0].Health)
		assert.NotNil(t, health[0].Status)
	})

	t.Run("ReturnsErrorForInvalidEndpoint", func(t *testing.T) {
		eps := []string{"http://invalid:2379"}
		health, err := MemberHealth(ClientConfig{Endpoints: eps, Names: []string{"etcd-0"}})
		assert.NoError(t, err)
		assert.Equal(t, "http://invalid:2379", health[0].Ep)
		assert.Equal(t, false, health[0].Health)
		assert.Equal(t, "context deadline exceeded", health[0].Error)
	})
}

func TestAddMember(t *testing.T) {
	e := setupEtcdServer(t)
	defer e.Close()

	t.Run("AddsNewMember", func(t *testing.T) {
		eps := []string{"http://localhost:2379"}
		peerURLs := []string{"http://127.0.0.1:2380"}
		resp, err := AddMember(ClientConfig{Endpoints: eps}, peerURLs, false)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Greater(t, len(resp.Members), 0)
	})

	t.Run("ReturnsErrorForInvalidEndpoint", func(t *testing.T) {
		eps := []string{"http://invalid:2379"}
		peerURLs := []string{"http://127.0.0.1:2380"}
		resp, err := AddMember(ClientConfig{Endpoints: eps}, peerURLs, false)
		assert.Error(t, err)
		assert.Nil(t, resp)
	})
}

func TestPromoteLearner(t *testing.T) {
	e := setupEtcdServer(t)
	defer e.Close()

	t.Run("PromotesMember", func(t *testing.T) {
		eps := []string{"http://localhost:2379"}
		peerURLs := []string{"http://test123:2380"}
		addResp, err := AddMember(ClientConfig{Endpoints: eps}, peerURLs, true)
		assert.NoError(t, err)

		err = PromoteLearner(ClientConfig{Endpoints: eps}, addResp.Member.ID)
		assert.Error(t, err)
		assert.Equal(t, err.Error(), "etcdserver: can only promote a learner member which is in sync with leader")
	})

	t.Run("ReturnsErrorForInvalidEndpoint", func(t *testing.T) {
		eps := []string{"http://invalid:2379"}
		err := PromoteLearner(ClientConfig{Endpoints: eps}, 12345)
		assert.Error(t, err)
	})
}

func TestRemoveMember(t *testing.T) {
	e := setupEtcdServer(t)
	defer e.Close()

	t.Run("ReturnsErrorForInvalidEndpoint", func(t *testing.T) {
		eps := []string{"http://invalid:2379"}
		err := RemoveMember(ClientConfig{Endpoints: eps}, 12345)
		assert.Error(t, err)
	})
}

func TestIsLearnerReady(t *testing.T) {
	leaderStatus := &clientv3.StatusResponse{
		Header: &etcdserverpb.ResponseHeader{
			Revision: 100,
		},
	}
	learnerStatus := &clientv3.StatusResponse{
		Header: &etcdserverpb.ResponseHeader{
			Revision: 90,
		},
	}

	assert.True(t, IsLearnerReady(leaderStatus, learnerStatus))

	learnerStatus.Header.Revision = 80
	assert.False(t, IsLearnerReady(leaderStatus, learnerStatus))
}

func TestFindLeaderStatus(t *testing.T) {
	logger := logr.Discard() // Use a no-op logger for testing

	t.Run("FindsLeader", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {
				Ep:     "http://localhost:2379",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 1,
					},
					Leader: 1,
				},
			},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					Leader: 1,
				},
			},
		}

		leader, leaderStatus := FindLeaderStatus(healthInfos, logger)
		assert.Equal(t, uint64(1), leader)
		assert.NotNil(t, leaderStatus)
		assert.Equal(t, uint64(1), leaderStatus.Header.MemberId)
	})

	t.Run("NoLeaderFound", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {
				Ep:     "http://localhost:2379",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 1,
					},
					Leader: 2,
				},
			},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					Leader: 3,
				},
			},
		}

		leader, leaderStatus := FindLeaderStatus(healthInfos, logger)
		assert.Equal(t, uint64(0), leader)
		assert.Nil(t, leaderStatus)
	})

	t.Run("SkipsNilStatus", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {Ep: "http://localhost:2379", Health: true, Status: nil},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					Leader: 2,
				},
			},
		}

		leader, leaderStatus := FindLeaderStatus(healthInfos, logger)
		assert.Equal(t, uint64(2), leader)
		assert.NotNil(t, leaderStatus)
	})
}

func TestFindLearnerStatus(t *testing.T) {
	logger := logr.Discard() // Use a no-op logger for testing

	t.Run("LearnerFound", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {
				Ep:     "http://localhost:2379",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 1,
					},
					IsLearner: true,
				},
			},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					IsLearner: false,
				},
			},
		}

		learner, learnerStatus := FindLearnerStatus(healthInfos, logger)
		assert.Equal(t, uint64(1), learner)
		assert.NotNil(t, learnerStatus)
		assert.Equal(t, uint64(1), learnerStatus.Header.MemberId)
		assert.True(t, learnerStatus.IsLearner)
	})

	t.Run("NoLearnerFound", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {
				Ep:     "http://localhost:2379",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 1,
					},
					IsLearner: false,
				},
			},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					IsLearner: false,
				},
			},
		}

		learner, learnerStatus := FindLearnerStatus(healthInfos, logger)
		assert.Equal(t, uint64(0), learner)
		assert.Nil(t, learnerStatus)
	})

	t.Run("SkipsNilStatus", func(t *testing.T) {
		healthInfos := map[string]EpHealth{
			"http://localhost:2379": {Ep: "http://localhost:2379", Health: true, Status: nil},
			"http://localhost:2380": {
				Ep:     "http://localhost:2380",
				Health: true,
				Status: &clientv3.StatusResponse{
					Header: &etcdserverpb.ResponseHeader{
						MemberId: 2,
					},
					IsLearner: true,
				},
			},
		}

		learner, learnerStatus := FindLearnerStatus(healthInfos, logger)
		assert.Equal(t, uint64(2), learner)
		assert.NotNil(t, learnerStatus)
	})
}

func TestEpHealthString(t *testing.T) {
	eh := EpHealth{
		Ep:     "http://localhost:2379",
		Health: true,
		Took:   "1s",
		Status: &clientv3.StatusResponse{
			IsLearner: true,
		},
		Error: "some error",
	}

	expected := "endpoint: http://localhost:2379, health: true, took: 1s, isLearner: trueerror: some error"
	assert.Equal(t, expected, eh.String())

	eh = EpHealth{
		Ep:     "http://localhost:2379",
		Health: false,
		Took:   "1s",
		Status: nil,
		Error:  "",
	}

	expected = "endpoint: http://localhost:2379, health: false, took: 1s"
	assert.Equal(t, expected, eh.String())
}

func TestHealthReportSwap(t *testing.T) {
	healthReports := healthReport{
		{Ep: "http://localhost:2379", Health: true},
		{Ep: "http://localhost:2380", Health: false},
	}

	// Swap the elements
	healthReports.Swap(0, 1)

	// Check if the elements are swapped
	assert.Equal(t, "http://localhost:2380", healthReports[0].Ep)
	assert.Equal(t, "http://localhost:2379", healthReports[1].Ep)
}

// ---------------------------------------------------------------------------
// ClientConfig — buildConfig applies Endpoints and TLS to clientv3.Config
// ---------------------------------------------------------------------------

func TestClientConfigBuild(t *testing.T) {
	// buildConfig is the single point where every helper (MemberList,
	// AlarmList, MemberHealth, AddMember, PromoteLearner, RemoveMember)
	// builds the clientv3.Config; asserting here covers all call paths.
	eps := []string{"https://127.0.0.1:2379"}

	t.Run("nil TLS leaves clientv3.Config.TLS nil", func(t *testing.T) {
		cfg := ClientConfig{Endpoints: eps}.buildConfig()
		assert.Nil(t, cfg.TLS)
		assert.Equal(t, eps, cfg.Endpoints)
	})

	t.Run("TLS is propagated", func(t *testing.T) {
		wantTLS := &tls.Config{MinVersion: tls.VersionTLS12}
		cfg := ClientConfig{Endpoints: eps, TLS: wantTLS}.buildConfig()
		require.NotNil(t, cfg.TLS)
		assert.Equal(t, uint16(tls.VersionTLS12), cfg.TLS.MinVersion)
	})
}
