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
	"reflect"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtimeClient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/envfuncs"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/controller"
	"go.etcd.io/etcd-operator/test/utils"
)

func TestEtcdOptions(t *testing.T) {
	feature := features.New("etcd-options")

	const etcdClusterName = "example"
	const namespace = "etcd-test"
	expectedArgs := []string{
		"--name=$(POD_NAME)",
		"--listen-peer-urls=http://0.0.0.0:2380",
		"--listen-client-urls=http://0.0.0.0:2379",
		"--initial-advertise-peer-urls=http://$(POD_NAME).example.$(POD_NAMESPACE).svc:2380",
		"--advertise-client-urls=http://$(POD_NAME).example.$(POD_NAMESPACE).svc:2379",
		"--peer-skip-client-san-verification",
	}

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
			Size:    1,
			Version: etcdVersion,
			EtcdOptions: []string{
				"--peer-skip-client-san-verification",
			},
		},
	}

	objKey := runtimeClient.ObjectKeyFromObject(etcdCluster)

	feature.Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
		client := cfg.Client()

		ctx, err := envfuncs.CreateNamespace(etcdCluster.Namespace)(ctx, cfg)
		if err != nil {
			t.Fatalf("failed to create namespace: %s", err)
		}

		// create etcd cluster
		if err := client.Resources().Create(ctx, etcdCluster); err != nil {
			t.Fatalf("unable to create etcd cluster: %s", err)
		}

		// get etcd cluster object
		var ec ecv1alpha1.EtcdCluster
		ops := []wait.Option{
			wait.WithTimeout(1 * time.Minute),
			wait.WithInterval(5 * time.Second),
		}

		if err := utils.GetKubernetesResource(ctx, client, objKey, &ec, ops...); err != nil {
			t.Fatalf("unable to fetch etcd cluster: %s", err)
		}

		return ctx
	})

	feature.Assess("Check if the etcd pod is created and the cluster has the desired replicas",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			if err := waitForAllEtcdMemberReady(t, cfg, etcdCluster); err != nil {
				t.Fatal(err)
			}
			return ctx
		},
	)

	feature.Assess("Check etcd options are configured",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client := cfg.Client()
			var pods corev1.PodList
			if err := client.Resources().List(
				ctx,
				&pods,
				resources.WithLabelSelector(controller.ClusterNameLabel+"="+etcdClusterName)); err != nil {
				t.Fatal(err)
			}
			for _, p := range pods.Items {
				podContainerArgs := p.Spec.Containers[0].Args
				if !reflect.DeepEqual(expectedArgs, podContainerArgs) {
					t.Fatalf("Expecting args to be %v got %v", expectedArgs, podContainerArgs)
				}
			}
			return ctx
		},
	)

	_ = testEnv.Test(t, feature.Feature())
}

// TestConfigUpdate verifies that all Pods adopt updated EtcdOptions, the leader
// is recreated last, and members return to Ready.
func TestConfigUpdate(t *testing.T) {
	feature := features.New("config-update")

	etcdClusterName := "etcd-config-update"
	clusterSize := 3
	addedOption := "--metrics=extensive"

	feature.Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
		createEtcdClusterWithPVC(ctx, t, cfg, etcdClusterName, clusterSize)
		if err := waitForAllEtcdMemberReady(t, cfg, etcdClusterRef(etcdClusterName, clusterSize)); err != nil {
			t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v",
				etcdClusterName, clusterSize, err)
		}
		return ctx
	})

	feature.Assess("updating Spec.EtcdOptions rebuilds the Pod with the new arg",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client := cfg.Client()

			leaderName, err := getLeaderPodName(t, cfg, etcdClusterName)
			if err != nil {
				t.Fatalf("failed to get leader before config update: %v", err)
			}

			var ec ecv1alpha1.EtcdCluster
			if err := client.Resources().Get(ctx, etcdClusterName, namespace, &ec); err != nil {
				t.Fatalf("failed to get etcd cluster %s: %s", etcdClusterName, err)
			}
			ec.Spec.EtcdOptions = append(ec.Spec.EtcdOptions, addedOption)
			if err := client.Resources().Update(ctx, &ec); err != nil {
				t.Fatalf("failed to update etcd cluster %s: %s", etcdClusterName, err)
			}

			if err := waitForAllPodHashAligned(t, cfg, etcdClusterRef(etcdClusterName, clusterSize)); err != nil {
				t.Fatalf("pods did not adopt the updated config: %v", err)
			}
			if err := waitForAllEtcdMemberReady(t, cfg, etcdClusterRef(etcdClusterName, clusterSize)); err != nil {
				t.Fatalf("cluster did not return to Ready after config update: %v", err)
			}

			newLeaderName, err := getLeaderPodName(t, cfg, etcdClusterName)
			if err != nil {
				t.Fatalf("failed to get leader after config update: %v", err)
			}
			if newLeaderName == leaderName {
				t.Errorf("expected leader to change after config update, still %s", leaderName)
			}

			var pods corev1.PodList
			if err := client.Resources(namespace).List(ctx, &pods,
				resources.WithLabelSelector(controller.ClusterNameLabel+"="+etcdClusterName)); err != nil {
				t.Fatalf("failed to list pods after config update: %v", err)
			}
			leaderIndex := slices.IndexFunc(pods.Items, func(p corev1.Pod) bool { return p.Name == leaderName })
			if leaderIndex == -1 {
				t.Fatalf("original leader pod %s is missing after config update", leaderName)
			}
			leaderPod := &pods.Items[leaderIndex]
			for _, pod := range pods.Items {
				if pod.Name != leaderName && pod.CreationTimestamp.After(leaderPod.CreationTimestamp.Time) {
					t.Errorf("original leader pod %s (created %s) must be recreated last, pod %s was created at %s",
						leaderName, leaderPod.CreationTimestamp, pod.Name, pod.CreationTimestamp)
				}
			}

			return ctx
		},
	)

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, etcdClusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}
