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

package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/klient/wait/conditions"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/controller"
)

var etcdVersion = os.Getenv("ETCD_VERSION")

// TestInvalidClusterSize test minimum cluster size behavior
func TestInvalidClusterSize(t *testing.T) {
	feature := features.New("invalid-member-cluster")
	etcdClusterName := "etcd-cluster"

	// test invalid cluster sizes
	tt := map[string]int{
		"with-zero-members":     0,
		"with-negative-members": -1,
	}

	etcdClusterSpec := &ecv1alpha1.EtcdCluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "operator.etcd.io/v1alpha1",
			Kind:       "EtcdCluster",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      etcdClusterName,
			Namespace: namespace,
		},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:    0,
			Version: etcdVersion,
		},
	}

	for name, size := range tt {
		feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			// update cluster name
			etcdClusterSpec.Name = strings.Join([]string{etcdClusterName, name}, "-")
			etcdClusterSpec.Spec.Size = size

			err := c.Client().Resources().Create(ctx, etcdClusterSpec)
			if !errors.IsInvalid(err) {
				t.Fatalf("expected invalid etcdCluster %s with size %d. Got: %v", name, size, err)
			}

			return ctx
		})

		feature.Assess(
			fmt.Sprintf("etcdCluster %s should not be created when etcdCluster.Spec.Size is %d", name, size),
			func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
				var etcdCluster ecv1alpha1.EtcdCluster
				err := c.Client().Resources().Get(ctx, etcdClusterName, namespace, &etcdCluster)
				if !errors.IsNotFound(err) {
					t.Fatalf("found unexpected etcdCluster %s with size %d. Got: %v", name, size, err)
				}

				return ctx
			},
		)
	}

	_ = testEnv.Test(t, feature.Feature())
}

func TestClusterHealthy(t *testing.T) {
	feature := features.New("etcd-operator-controller")

	feature.Assess("ensure the etcd-operator pod is running",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client := cfg.Client()

			// get the etcd controller deployment
			var deployment appsv1.Deployment
			if err := client.Resources().Get(ctx, "etcd-operator-controller-manager", namespace, &deployment); err != nil {
				t.Fatalf("Failed to get deployment: %s", err)
			}

			// check for deployment to become available with minimum replicas
			if err := wait.For(
				conditions.New(client.Resources()).
					DeploymentConditionMatch(&deployment, appsv1.DeploymentAvailable, corev1.ConditionTrue),
				wait.WithTimeout(3*time.Minute),
				wait.WithInterval(10*time.Second),
			); err != nil {
				t.Fatal(err)
			}

			return ctx
		})

	// 'testEnv' is the env.Environment you set up in TestMain
	_ = testEnv.Test(t, feature.Feature())
}

func TestScaling(t *testing.T) {
	testCases := []struct {
		name            string
		initialSize     int
		scaleTo         int
		expectedMembers int
		failpoint, term string
	}{
		{name: "ScaleInFrom3To1", initialSize: 3, scaleTo: 1, expectedMembers: 1},
		{
			name:        "ScaleInFrom3To1WithPanicFailpoint",
			initialSize: 3, scaleTo: 1, expectedMembers: 1,
			failpoint: "scaleInAfterMemberDelete", term: "panic",
		},
		{name: "ScaleOutFrom1To3", initialSize: 1, scaleTo: 3, expectedMembers: 3},
		{
			name:        "ScaleOutFrom1To3WithPanicFailpoint",
			initialSize: 1, scaleTo: 3, expectedMembers: 3,
			failpoint: "scaleOutAfterMemberAdd", term: "panic",
		},
		{name: "ScaleOutFrom3To5", initialSize: 3, scaleTo: 5, expectedMembers: 5},
		{name: "ScaleInFrom5To3", initialSize: 5, scaleTo: 3, expectedMembers: 3},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The gofail failpoints (exceptionAfterMemberAdd/Delete) are not
			// wired into the rewritten controller yet (issue #471 follow-up:
			// member leave sequence landed without its crash-injection points).
			// Re-enable these cases once the failpoints are restored.
			feature := features.New(tc.name)
			etcdClusterName := fmt.Sprintf("etcd-%s", strings.ToLower(tc.name))

			feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
				if tc.failpoint != "" {
					etcdOperator, err := getEtcdOperatorPod(t, c.Client())
					if err != nil {
						t.Errorf("Unable to get the etcd-operator pod: %s", err)
					}
					if err := enableGoFailPoint(t, c, etcdOperator, tc.failpoint, tc.term); err != nil {
						t.Errorf("Unable to enable the go failpoint %s on pod %s: %s", tc.failpoint, etcdOperator.Name, err)
					}
				}
				createEtcdClusterWithPVC(ctx, t, c, etcdClusterName, tc.initialSize)
				if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(etcdClusterName, tc.initialSize)); err != nil {
					t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v",
						etcdClusterName, tc.initialSize, err)
				}
				return ctx
			})

			feature.Assess(
				fmt.Sprintf("scale to %d", tc.scaleTo),
				func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
					scaleEtcdCluster(ctx, t, c, etcdClusterName, tc.scaleTo)
					// Wait until pod spec/status reflect the scaled replicas are ready
					if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(etcdClusterName, tc.scaleTo)); err != nil {
						t.Fatalf("could not scale the cluster to %d replicas: %s", tc.scaleTo, err)
					}
					return ctx
				},
			)

			feature.Assess("verify member list", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
				podName := fmt.Sprintf("%s-0", etcdClusterName)
				ml := getEtcdMemberListPB(t, c, podName)

				if len(ml.Members) != tc.expectedMembers {
					t.Errorf("Expected to find %d members in member list, but got %d",
						tc.expectedMembers, len(ml.Members))
				}

				waitForNoLearners(t, c, podName, tc.expectedMembers, 3*time.Minute)

				// Verify controller promoted all learners to voting members
				ml = getEtcdMemberListPB(t, c, podName)
				for _, m := range ml.Members {
					if m.IsLearner {
						t.Errorf("Found unpromoted learner after scaling completed: member %s (%d)", m.Name, m.ID)
					}
				}
				return ctx
			})

			feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
				if tc.failpoint != "" {
					etcdOperator, err := getEtcdOperatorPod(t, c.Client())
					if err != nil {
						t.Errorf("Unable to get the etcd-operator pod: %s", err)
					}
					if err := disableGoFailPoint(t, c, etcdOperator, tc.failpoint); err != nil {
						t.Errorf("Unable to disable to go failpoint %s: %s", tc.failpoint, err)
					}
				}
				cleanupEtcdCluster(ctx, t, c, etcdClusterName)
				return ctx
			})

			_ = testEnv.Test(t, feature.Feature())
		})
	}
}

// TestClusterDeletionCleansUpResources verifies the issue #471 acceptance
// case: deleting an EtcdCluster cleans up everything related to it — every
// EtcdMember is deleted and has its finalizer released, Kubernetes GC removes
// its owned Pod and PVC, and cluster-owned objects disappear with the cluster
// itself.
func TestClusterDeletionCleansUpResources(t *testing.T) {
	feature := features.New("cluster-deletion-cleanup")
	clusterName := "etcd-del-cleanup"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, c, clusterName, 3)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess(
		"deleting the cluster removes every owned resource",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			res := c.Client().Resources()

			cluster := etcdClusterRef(clusterName, 3)
			if err := res.Delete(ctx, cluster); err != nil {
				t.Fatalf("Failed to delete EtcdCluster %s: %v", clusterName, err)
			}

			// EtcdMembers, PVCs, member Pods and the headless Service all carry
			// the operator.etcd.io/cluster label.
			err := wait.For(func(ctx context.Context) (bool, error) {
				if err := res.Get(ctx, clusterName, namespace, &ecv1alpha1.EtcdCluster{}); err == nil {
					return false, nil
				} else if !errors.IsNotFound(err) {
					return false, err
				}

				var members ecv1alpha1.EtcdMemberList
				if err := res.List(ctx, &members); err != nil {
					return false, err
				}
				for _, m := range members.Items {
					if m.Labels[controller.ClusterNameLabel] == clusterName {
						return false, nil
					}
				}

				var pods corev1.PodList
				if err := res.List(ctx, &pods); err != nil {
					return false, err
				}
				for _, p := range pods.Items {
					if p.Labels[controller.ClusterNameLabel] == clusterName {
						return false, nil
					}
				}

				var pvcs corev1.PersistentVolumeClaimList
				if err := res.List(ctx, &pvcs); err != nil {
					return false, err
				}
				for _, p := range pvcs.Items {
					if p.Labels[controller.ClusterNameLabel] == clusterName {
						return false, nil
					}
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(6*time.Minute), wait.WithInterval(10*time.Second))
			if err != nil {
				t.Fatalf("EtcdCluster deletion left owned resources behind: %v", err)
			}
			return ctx
		},
	)

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

// TestEtcdMemberDeletionRecreatesResources verifies that deleting a single
// EtcdMember out of an otherwise healthy cluster drives the leave sequence all
// the way through: etcd drops the member, then its Pod and PVC are deleted, the
// finalizer is released, and scaleCluster rebuilds the ordinal from scratch.
//
// The assertion is on identity, not absence. EtcdCluster.Spec.Size stays at 3,
// so the operator recreates everything under the same deterministic names and
// "the Pod is gone" is never a stable end state a poll can observe. Instead the
// test snapshots the EtcdMember/Pod/PVC UIDs and the recorded etcd member ID
// before the delete and requires all four to differ afterwards — an unchanged
// PVC UID means the leave sequence skipped its PVC step, and an unchanged etcd
// member ID means objects churned for some unrelated reason without the member
// ever leaving the cluster.
func TestEtcdMemberDeletionRecreatesResources(t *testing.T) {
	feature := features.New("member-deletion-recreate")
	clusterName := "etcd-member-del"
	targetOrdinal := 2

	// internal/controller's memberPodName/pvcNameForMember give the member, its
	// Pod and its PVC their names: "{cluster}-{ordinal}" for the first two,
	// "etcd-data-{cluster}-{ordinal}" for the PVC.
	memberName := fmt.Sprintf("%s-%d", clusterName, targetOrdinal)
	pvcName := "etcd-data-" + memberName

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, c, clusterName, 3)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess(
		"deleting one member replaces its EtcdMember, Pod, PVC and etcd identity",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			before := takeResourceIDSnapshot(t, c, memberName, pvcName)

			member := &ecv1alpha1.EtcdMember{
				ObjectMeta: metav1.ObjectMeta{Name: memberName, Namespace: namespace},
			}
			if err := c.Client().Resources().Delete(ctx, member); err != nil {
				t.Fatalf("Failed to delete EtcdMember %s: %v", memberName, err)
			}

			if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
				t.Fatalf("cluster %s did not rebuild member %s: %v", clusterName, memberName, err)
			}

			after := takeResourceIDSnapshot(t, c, memberName, pvcName)

			if after.memberUID == before.memberUID {
				t.Errorf("EtcdMember %s was not recreated: UID %s is unchanged", memberName, after.memberUID)
			}
			if after.podUID == before.podUID {
				t.Errorf("Pod %s was not deleted by the leave sequence: UID %s is unchanged",
					memberName, after.podUID)
			}
			if after.pvcUID == before.pvcUID {
				t.Errorf("PVC %s was not deleted by the leave sequence: UID %s is unchanged",
					pvcName, after.pvcUID)
			}
			if after.memberID == before.memberID {
				t.Errorf("member %s rejoined with its old etcd ID %s; MemberRemove never ran",
					memberName, after.memberID)
			}
			return ctx
		},
	)

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

// TestEtcdMemberReplacing sets ordinal 2 to Phase Replacing,
// preserving its EtcdMember while recreating its Pod and PVC.
func TestEtcdMemberReplacing(t *testing.T) {
	feature := features.New("member-replacing")
	clusterName := "etcd-member-replacing"
	memberName := clusterName + "-2"
	pvcName := "etcd-data-" + memberName

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, c, clusterName, 3)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("cluster %s did not become Ready before replacement: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess("all members recover to Ready with a new Pod and PVC for ordinal 2",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			before := takeResourceIDSnapshot(t, c, memberName, pvcName)
			if before.podUID == "" || before.pvcUID == "" {
				t.Fatal("expected non-empty Pod and PVC UIDs before replacement")
			}
			t.Logf("before replacement: Pod UID=%s, PVC UID=%s", before.podUID, before.pvcUID)

			// Persist replacement intent directly; the status update also
			// enqueues the owning cluster through its EtcdMember watch.
			if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				var target ecv1alpha1.EtcdMember
				if err := c.Client().Resources().Get(ctx, memberName, namespace, &target); err != nil {
					return err
				}
				target.Status.Phase = ecv1alpha1.EtcdMemberReplacing
				target.Status.RecreateCount = 0
				return c.Client().Resources().UpdateStatus(ctx, &target)
			}); err != nil {
				t.Fatalf("failed to mark member %s Replacing: %v", memberName, err)
			}

			// Wait for changed identities first: the original Ready state
			// must not satisfy the post-replacement readiness assertion.
			if err := wait.For(func(ctx context.Context) (bool, error) {
				var pod corev1.Pod
				if err := c.Client().Resources().Get(ctx, memberName, namespace, &pod); err != nil {
					if errors.IsNotFound(err) {
						return false, nil
					}
					return false, err
				}
				var pvc corev1.PersistentVolumeClaim
				if err := c.Client().Resources().Get(ctx, pvcName, namespace, &pvc); err != nil {
					if errors.IsNotFound(err) {
						return false, nil
					}
					return false, err
				}
				var member ecv1alpha1.EtcdMember
				if err := c.Client().Resources().Get(ctx, memberName, namespace, &member); err != nil {
					return false, err
				}
				// Ready and the observed etcd ID are separate status writes.
				// Wait for observation to catch up before comparing snapshots.
				return pod.DeletionTimestamp == nil && pvc.DeletionTimestamp == nil &&
					pod.UID != before.podUID && pvc.UID != before.pvcUID &&
					member.Status.MemberID != "" && member.Status.MemberID != before.memberID, nil
			}, wait.WithContext(ctx), wait.WithTimeout(5*time.Minute), wait.WithInterval(2*time.Second)); err != nil {
				t.Fatalf("member %s did not get a new Pod, PVC and etcd identity: %v", memberName, err)
			}
			if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
				t.Fatalf("cluster %s did not recover all three members to Ready: %v", clusterName, err)
			}

			after := takeResourceIDSnapshot(t, c, memberName, pvcName)
			t.Logf("after replacement: Pod UID=%s, PVC UID=%s", after.podUID, after.pvcUID)
			if after.podUID == before.podUID || after.pvcUID == before.pvcUID {
				t.Error("replacement must change both Pod and PVC UIDs")
			}
			if after.memberUID != before.memberUID {
				t.Error("replacement must retain the original EtcdMember object")
			}
			if after.memberID == before.memberID {
				t.Error("replacement must rejoin with a new etcd member ID")
			}
			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

// TestCorruptAlarm verifies that a member tagged by a CORRUPT alarm is replaced and the alarm disarmed.
func TestCorruptAlarm(t *testing.T) {
	feature := features.New("corrupt-alarm")
	clusterName := "etcd-corrupt"
	podName := clusterName + "-0"
	var removedID uint64

	// replaceMember arms a CORRUPT alarm on memberName and waits until it rejoins with a new identity.
	replaceMember := func(ctx context.Context, t *testing.T, c *envconf.Config, memberName string) {
		t.Helper()
		pvcName := "etcd-data-" + memberName
		before := takeResourceIDSnapshot(t, c, memberName, pvcName)
		removedID = getEtcdMembersName2IDMapping(t, c, podName)[memberName]
		raiseCorruptAlarm(t, c, podName, removedID)
		requestReconcile(ctx, t, c, clusterName)

		if err := wait.For(func(ctx context.Context) (bool, error) {
			var member ecv1alpha1.EtcdMember
			if err := c.Client().Resources().Get(ctx, memberName, namespace, &member); err != nil {
				return false, err
			}
			return member.Status.MemberID != "" && member.Status.MemberID != before.memberID, nil
		}, wait.WithContext(ctx), wait.WithTimeout(5*time.Minute), wait.WithInterval(2*time.Second)); err != nil {
			t.Fatalf("member %s did not rejoin with a new etcd identity: %v", memberName, err)
		}
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("cluster %s did not recover all three members to Ready: %v", clusterName, err)
		}
		if err := waitForNoAlarms(t, c, podName); err != nil {
			t.Fatalf("CORRUPT alarm was not disarmed: %v", err)
		}

		after := takeResourceIDSnapshot(t, c, memberName, pvcName)
		if after.podUID == before.podUID || after.pvcUID == before.pvcUID {
			t.Error("replacement must change both Pod and PVC UIDs")
		}
		for _, m := range getEtcdMemberListPB(t, c, podName).Members {
			if m.ID == removedID {
				t.Errorf("corrupted etcd member %x is still in the cluster", removedID)
			}
		}
		verifyDataOperations(t, c, clusterName, "after-corrupt-"+memberName, "ok", false)
	}

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, c, clusterName, 3)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("cluster %s did not become Ready: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess("the corrupted member is replaced and the alarm is disarmed",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			replaceMember(ctx, t, c, clusterName+"-1")
			return ctx
		})

	feature.Assess("an alarm left behind by a removed member is just disarmed",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			before := make(map[string]resourceIDSnapshot)
			for ordinal := range 3 {
				name := fmt.Sprintf("%s-%d", clusterName, ordinal)
				before[name] = takeResourceIDSnapshot(t, c, name, "etcd-data-"+name)
			}

			raiseCorruptAlarm(t, c, podName, removedID)
			requestReconcile(ctx, t, c, clusterName)
			if err := waitForNoAlarms(t, c, podName); err != nil {
				t.Fatalf("leftover CORRUPT alarm was not disarmed: %v", err)
			}
			if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
				t.Fatalf("cluster %s is not Ready: %v", clusterName, err)
			}
			for name, snapshot := range before {
				if after := takeResourceIDSnapshot(t, c, name, "etcd-data-"+name); after != snapshot {
					t.Errorf("member %s must not be replaced for a leftover alarm: before %+v, after %+v", name, snapshot, after)
				}
			}
			return ctx
		})

	feature.Assess("a replacement interrupted after the member removal completes",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			const failpoint = "corruptAlarmAfterMemberRemove"
			etcdOperator, err := getEtcdOperatorPod(t, c.Client())
			if err != nil {
				t.Fatalf("Unable to get the etcd-operator pod: %s", err)
			}
			if err := enableGoFailPoint(t, c, etcdOperator, failpoint, "panic"); err != nil {
				t.Fatalf("Unable to enable the go failpoint %s on pod %s: %s", failpoint, etcdOperator.Name, err)
			}
			defer func() {
				if err := disableGoFailPoint(t, c, etcdOperator, failpoint); err != nil {
					t.Errorf("Unable to disable the go failpoint %s: %s", failpoint, err)
				}
			}()
			replaceMember(ctx, t, c, clusterName+"-2")
			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

// TestManualScaleInWithoutEndpoints verifies the issue #463 acceptance case:
// a deadlocked cluster can be manually scaled in even when none of its etcd
// processes is reachable. Per the recovery recipe, the user shrinks
// spec.size and removes the affected member's CR; the leave sequence must
// skip its membership steps (no endpoint can answer) and still clean up the
// member's resources, so the member object disappears instead of wedging.
//
// With etcd fully unreachable there are no watches on member Pods to
// re-enqueue the cluster either, so the whole recovery rides on the member
// watch plus the leave sequence's own requeue chain.
func TestManualScaleInWithoutEndpoints(t *testing.T) {
	// TODO: Re-enable once member cleanup can proceed without a MemberList response from etcd.
	t.Skip("member cleanup is blocked when no etcd endpoint can return a MemberList response")

	feature := features.New("manual-scale-in-no-endpoints")
	clusterName := "etcd-manual-del"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, c, clusterName, 2)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 2)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess(
		"shrinking a fully-dead cluster by hand completes member cleanup",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			res := c.Client().Resources()

			// Kill both etcd processes out-of-band: no endpoint survives.
			for _, ordinal := range []int{0, 1} {
				podName := fmt.Sprintf("%s-%d", clusterName, ordinal)
				var pod corev1.Pod
				if err := res.Get(ctx, podName, namespace, &pod); err != nil {
					t.Fatalf("Failed to get Pod %s: %v", podName, err)
				}
				if err := res.Delete(ctx, &pod); err != nil {
					t.Fatalf("Failed to delete Pod %s out-of-band: %v", podName, err)
				}
				if err := wait.For(conditions.New(res).ResourceDeleted(&pod),
					wait.WithContext(ctx), wait.WithTimeout(2*time.Minute), wait.WithInterval(5*time.Second)); err != nil {
					t.Fatalf("Pod %s was not deleted: %v", podName, err)
				}
			}

			// The #463 recipe: shrink the desired size first, then remove the
			// affected member by hand. (Scale-in would also delete the member
			// itself once it runs; deleting it here covers both triggers — the
			// leave sequence cannot tell them apart.)
			scaleEtcdCluster(ctx, t, c, clusterName, 1)
			memberName := fmt.Sprintf("%s-1", clusterName)
			member := &ecv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: memberName, Namespace: namespace}}
			if err := res.Delete(ctx, member); err != nil && !errors.IsNotFound(err) {
				t.Fatalf("Failed to delete EtcdMember %s: %v", memberName, err)
			}

			// The member and its PVC must disappear even though no etcd
			// endpoint can ever answer again.
			err := wait.For(func(ctx context.Context) (bool, error) {
				if err := res.Get(ctx, memberName, namespace, &ecv1alpha1.EtcdMember{}); err == nil {
					return false, nil
				} else if !errors.IsNotFound(err) {
					return false, err
				}
				var pvcs corev1.PersistentVolumeClaimList
				if err := res.List(ctx, &pvcs); err != nil {
					return false, err
				}
				// The member's PVC follows the StatefulSet-style naming:
				// etcd-data-{memberName} (internal/controller's pvcNameForMember).
				for _, p := range pvcs.Items {
					if p.Name == "etcd-data-"+memberName {
						return false, nil
					}
				}
				return true, nil
			}, wait.WithContext(ctx), wait.WithTimeout(5*time.Minute), wait.WithInterval(10*time.Second))
			if err != nil {
				t.Fatalf("Manual scale-in did not finish member cleanup without endpoints: %v", err)
			}
			return ctx
		},
	)

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

func TestPodRecovery(t *testing.T) {
	// TODO: scaleCluster only provisions ordinal 0 (bootstrap); join mechanics
	// for ordinal >= 1 (MemberAdd as learner + cert/PVC/Pod + promote, §4.6)
	// are M3 and not implemented yet, so a size=3 cluster never gets past 1
	// ready pod. Unskip once M3 join mechanics land.
	t.Skip("blocked on M3 join mechanics; see internal/controller/etcdcluster_controller.go scaleCluster")

	feature := features.New("multi-node-pod-recovery")
	etcdClusterName := "etcd-recovery-test"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		clusterSize := 3
		createEtcdClusterWithPVC(ctx, t, c, etcdClusterName, clusterSize)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(etcdClusterName, clusterSize)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v", etcdClusterName, clusterSize, err)
		}
		return ctx
	})

	feature.Assess("verify multi-node cluster recovery after pod deletion",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			client := c.Client()
			var pods corev1.PodList
			if err := client.Resources().List(
				ctx,
				&pods,
				resources.WithLabelSelector(
					controller.ClusterNameLabel+"="+etcdClusterName,
				),
			); err != nil {
				t.Fatalf("Failed to get etcd PodList: %v", err)
			}

			initialReplicas := len(pods.Items)
			podName := fmt.Sprintf("%s-0", etcdClusterName)
			targetPodName := fmt.Sprintf("%s-1", etcdClusterName)

			// Verify PVC usage before test
			verifyPodUsesPVC(t, c, targetPodName, "etcd-data-"+etcdClusterName)

			// Get initial member IDs for consistency verification
			initialMembers := getEtcdMembersName2IDMapping(t, c, podName)
			initialMemberCount := len(initialMembers)

			// Delete one pod to simulate failure
			var pod corev1.Pod
			if err := c.Client().Resources().Get(ctx, targetPodName, namespace, &pod); err != nil {
				t.Fatalf("Failed to get pod: %v", err)
			}

			deletedPodUID := pod.UID
			if err := c.Client().Resources().Delete(ctx, &pod); err != nil {
				t.Fatalf("Failed to delete pod: %v", err)
			}

			// Wait for pod recreation
			if err := wait.For(func(ctx context.Context) (done bool, err error) {
				var newPod corev1.Pod
				if err := c.Client().Resources().Get(ctx, targetPodName, namespace, &newPod); err != nil {
					return false, nil
				}
				return newPod.UID != deletedPodUID && newPod.Status.Phase == corev1.PodRunning, nil
			}, wait.WithTimeout(3*time.Minute), wait.WithInterval(10*time.Second)); err != nil {
				t.Fatalf("Pod failed to be recreated: %v", err)
			}

			// Wait for all pod readiness
			if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(etcdClusterName, initialReplicas)); err != nil {
				t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v",
					etcdClusterName, initialReplicas, err)
			}

			// Verify PVC usage after recovery
			verifyPodUsesPVC(t, c, targetPodName, "etcd-data-"+etcdClusterName)

			// Verify member ID consistency
			finalMembers := getEtcdMembersName2IDMapping(t, c, podName)
			if len(finalMembers) != initialMemberCount {
				t.Errorf("Member count changed after recovery: expected %d, got %d", initialMemberCount, len(finalMembers))
			}

			// Verify the recovered pod maintains the same member ID
			if targetMemberID, exists := initialMembers[targetPodName]; exists {
				if finalMemberID, exists := finalMembers[targetPodName]; exists {
					if targetMemberID != finalMemberID {
						t.Errorf("Member ID changed for %s: expected %d, got %d", targetPodName, targetMemberID, finalMemberID)
					}
				} else {
					t.Errorf("Member %s not found after recovery", targetPodName)
				}
			}

			// Verify cluster replication works across recovered pod
			verifyDataOperations(t, c, etcdClusterName, "replication-test", "value", false)

			stdout, stderr, err := execInPod(t, c, targetPodName, namespace, []string{"etcdctl", "get", "replication-test"})
			if err != nil {
				t.Fatalf("Failed to read data from recovered pod: %v, stderr: %s", err, stderr)
			}

			if !strings.Contains(stdout, "value") {
				t.Errorf("Data replication to recovered pod failed. Expected 'value', got: %s", stdout)
			}

			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, etcdClusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

func TestEtcdClusterFunctionality(t *testing.T) {
	// TODO: scaleCluster only provisions ordinal 0 (bootstrap); join mechanics
	// for ordinal >= 1 (MemberAdd as learner + cert/PVC/Pod + promote, §4.6)
	// are M3 and not implemented yet, so a size=3 cluster never gets past 1
	// ready pod. Unskip once M3 join mechanics land.
	t.Skip("blocked on M3 join mechanics; see internal/controller/etcdcluster_controller.go scaleCluster")

	feature := features.New("etcd-cluster-functionality")
	etcdClusterName := "etcd-functionality-test"
	testKey := "test-key"

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		clusterSize := 3
		createEtcdClusterWithPVC(ctx, t, c, etcdClusterName, clusterSize)
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(etcdClusterName, clusterSize)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v", etcdClusterName, clusterSize, err)
		}
		return ctx
	})

	feature.Assess("verify cluster health", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		podName := fmt.Sprintf("%s-0", etcdClusterName)

		// Wait until all members are promoted to voting members (no learners),
		// otherwise endpoint health will fail on learners.
		waitForNoLearners(t, c, podName, 3, 3*time.Minute)

		// Check health for the whole cluster rather than a single member
		command := []string{"etcdctl", "endpoint", "health", "--cluster"}
		stdout, stderr, err := execInPod(t, c, podName, namespace, command)
		if err != nil {
			t.Fatalf("Failed to check endpoint health: %v, stderr: %s", err, stderr)
		}

		// Determine expected members dynamically from member list
		ml := getEtcdMemberListPB(t, c, podName)
		expected := len(ml.Members)

		// Count healthy lines; expect all members are healthy
		healthy := 0
		for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
			if strings.Contains(line, "is healthy") {
				healthy++
			}
		}
		if healthy != expected {
			t.Errorf("Expected %d healthy endpoints, but got %d. Output: %s", expected, healthy, stdout)
		}
		return ctx
	})

	feature.Assess("test data operations", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		verifyDataOperations(t, c, etcdClusterName, "test-key", "test-value", false)
		return ctx
	})

	feature.Assess("verify data consistency with hashkv",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			// Use --cluster to fetch hashkv from all members in one call
			podName := fmt.Sprintf("%s-0", etcdClusterName)
			responses := getClusterEndpointHashKVs(t, c, podName)
			if len(responses) != 3 {
				t.Errorf("Expected 3 hashkv responses, got %d", len(responses))
			}

			hashes := make(map[uint32]struct{})
			for _, r := range responses {
				hashes[r.Hash] = struct{}{}
			}
			if len(hashes) != 1 {
				t.Errorf("Expected identical hashkv across all members, but got %d distinct hashes", len(hashes))
			}

			// Clean up - delete the key
			command := []string{"etcdctl", "del", testKey}
			_, stderr, err := execInPod(t, c, podName, namespace, command)
			if err != nil {
				t.Fatalf("Failed to delete data: %v, stderr: %s", err, stderr)
			}
			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, etcdClusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

func TestClusterHash(t *testing.T) {
	// TODO: scaleCluster only provisions ordinal 0 (bootstrap); join mechanics
	// for ordinal >= 1 (MemberAdd as learner + cert/PVC/Pod + promote, §4.6)
	// are M3 and not implemented yet, so a size=3 cluster never gets past 1
	// ready pod. Unskip once M3 join mechanics land.
	t.Skip("blocked on M3 join mechanics; see internal/controller/etcdcluster_controller.go scaleCluster")

	feature := features.New("data-persistence")

	const etcdClusterName = "etcd-hash"
	const size = 3

	etcdCluster := &ecv1alpha1.EtcdCluster{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "operator.etcd.io/v1alpha1",
			Kind:       "EtcdCluster",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      etcdClusterName,
			Namespace: namespace,
		},
		Spec: ecv1alpha1.EtcdClusterSpec{
			Size:    size,
			Version: etcdVersion,
			StorageSpec: &ecv1alpha1.StorageSpec{
				AccessModes:       corev1.ReadWriteOnce,
				StorageClassName:  "standard",
				PVCName:           "test-pvc",
				VolumeSizeRequest: resource.MustParse("64Mi"),
				VolumeSizeLimit:   resource.MustParse("64Mi"),
			},
		},
	}

	var clusterHash string

	feature.Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
		client := cfg.Client()

		// create the etcd cluster
		if err := client.Resources().Create(ctx, etcdCluster); err != nil {
			t.Fatalf("unable to create etcd cluster: %s", err)
		}

		// get the etcd cluster object
		var ec ecv1alpha1.EtcdCluster
		if err := client.Resources().Get(ctx, etcdClusterName, namespace, &ec); err != nil {
			t.Fatalf("unable to fetch etcd cluster: %s", err)
		}

		// The EtcdClusterHash spec.imageRegistry was mutated before
		// computing EtcdClusterHash for the pod annotation. So we have to
		// apply the same logic (setting default values) before hashing.
		reconciler := &controller.EtcdClusterReconciler{ImageRegistry: controller.DefaultImageRegistry}
		reconciler.PopulateDefaultValues(etcdCluster)
		clusterHash = controller.EtcdClusterHash(etcdCluster, "")
		return ctx
	})

	feature.Assess("verify all Pods have the etcd-cluster hash annotation",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var pods corev1.PodList
			if err := c.Client().Resources().List(
				ctx,
				&pods,
				resources.WithLabelSelector(controller.ClusterNameLabel+"="+etcdClusterName),
			); err != nil {
				t.Fatalf("unable to retrieve the member pods with labels %s and annotation %s", "fix", "me")
			}

			for _, pod := range pods.Items {
				podAnnotation, ok := pod.Annotations[controller.HashMetadataKey]
				if !ok {
					t.Errorf("pod %s does not have its cluster hash: annotations: %v", pod.Name, pod.Annotations)
				}
				if podAnnotation != clusterHash {
					t.Errorf("pod %s has a mismatched cluster hash: want %s, got %s: pod annotations: %v",
						pod.Name, clusterHash, podAnnotation, pod.Annotations)
				}
			}
			return ctx
		})
	_ = testEnv.Test(t, feature.Feature())
}
