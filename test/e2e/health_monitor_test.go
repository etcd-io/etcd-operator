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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/controller"
)

// TestEtcdHealthMonitorLifecycle verifies that EtcdClusterReconciler manages
// the 1:1 owned EtcdHealthMonitor CR across creation, MonitorInterval updates,
// manual deletion (recreation), and cluster deletion (garbage collection).
func TestEtcdHealthMonitorLifecycle(t *testing.T) {
	feature := features.New("etcd-health-monitor-lifecycle")
	clusterName := "etcd-health-monitor"
	const (
		updatedInterval = 15 * time.Second
	)

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		ec := &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName,
				Namespace: namespace,
			},
			Spec: ecv1alpha1.EtcdClusterSpec{
				Size:    1,
				Version: etcdVersion,
			},
		}
		if err := c.Client().Resources().Create(ctx, ec); err != nil {
			t.Fatalf("Failed to create EtcdCluster %s: %v", clusterName, err)
		}
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 1)); err != nil {
			t.Fatalf("cluster %s did not become Ready: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess("EtcdHealthMonitor is created for a new EtcdCluster",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			ec := getEtcdCluster(ctx, t, c, clusterName)
			var hm ecv1alpha1.EtcdHealthMonitor
			err := wait.For(func(ctx context.Context) (bool, error) {
				err := c.Client().Resources().Get(ctx, clusterName, namespace, &hm)
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return err == nil, err
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s was not created: %v", clusterName, err)
			}

			verifyEtcdHealthMonitor(t, ec, &hm, controller.DefaultMonitorInterval)

			return ctx
		})

	feature.Assess("EtcdHealthMonitor is updated when EtcdCluster.Spec.MonitorInterval changes",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				ec := getEtcdCluster(ctx, t, c, clusterName)
				ec.Spec.MonitorInterval = &metav1.Duration{Duration: updatedInterval}
				return c.Client().Resources().Update(ctx, ec)
			})
			if err != nil {
				t.Fatalf("Failed to update EtcdCluster.Spec.MonitorInterval: %v", err)
			}

			var hm ecv1alpha1.EtcdHealthMonitor
			err = wait.For(func(ctx context.Context) (bool, error) {
				if err := c.Client().Resources().Get(ctx, clusterName, namespace, &hm); err != nil {
					return false, err
				}
				return hm.Spec.MonitorInterval.Duration == updatedInterval, nil
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s did not update MonitorInterval to %v: %v", clusterName, updatedInterval, err)
			}

			ec := getEtcdCluster(ctx, t, c, clusterName)
			verifyEtcdHealthMonitor(t, ec, &hm, updatedInterval)

			return ctx
		})

	feature.Assess("EtcdHealthMonitor is recreated after manual deletion",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var hm ecv1alpha1.EtcdHealthMonitor
			if err := c.Client().Resources().Get(ctx, clusterName, namespace, &hm); err != nil {
				t.Fatalf("Failed to get EtcdHealthMonitor %s before deletion: %v", clusterName, err)
			}
			deletedUID := hm.UID

			if err := c.Client().Resources().Delete(ctx, &hm); err != nil {
				t.Fatalf("Failed to delete EtcdHealthMonitor %s: %v", clusterName, err)
			}

			var recreated ecv1alpha1.EtcdHealthMonitor
			err := wait.For(func(ctx context.Context) (bool, error) {
				err := c.Client().Resources().Get(ctx, clusterName, namespace, &recreated)
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				if err != nil {
					return false, err
				}
				return recreated.UID != deletedUID && recreated.DeletionTimestamp == nil, nil
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s was not recreated after deletion: %v", clusterName, err)
			}

			ec := getEtcdCluster(ctx, t, c, clusterName)
			verifyEtcdHealthMonitor(t, ec, &recreated, updatedInterval)
			return ctx
		})

	feature.Assess("EtcdHealthMonitor is removed when EtcdCluster is deleted",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			cleanupEtcdCluster(ctx, t, c, clusterName)

			err := wait.For(func(ctx context.Context) (bool, error) {
				err := c.Client().Resources().Get(ctx, clusterName, namespace, &ecv1alpha1.EtcdHealthMonitor{})
				return apierrors.IsNotFound(err), nil
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s was not removed after EtcdCluster deletion: %v", clusterName, err)
			}
			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}

func verifyEtcdHealthMonitor(
	t *testing.T,
	ec *ecv1alpha1.EtcdCluster,
	hm *ecv1alpha1.EtcdHealthMonitor,
	wantInterval time.Duration,
) {
	t.Helper()
	if hm.Spec.ClusterName != ec.Name {
		t.Errorf("EtcdHealthMonitor.Spec.ClusterName = %q, want %q", hm.Spec.ClusterName, ec.Name)
	}
	if hm.Spec.MonitorInterval.Duration != wantInterval {
		t.Errorf("EtcdHealthMonitor.Spec.MonitorInterval = %v, want %v", hm.Spec.MonitorInterval.Duration, wantInterval)
	}
	if got := hm.Labels[controller.ClusterNameLabel]; got != ec.Name {
		t.Errorf("EtcdHealthMonitor label %q = %q, want %q", controller.ClusterNameLabel, got, ec.Name)
	}
	owner := metav1.GetControllerOf(hm)
	if owner == nil {
		t.Fatalf("EtcdHealthMonitor %s has no controller OwnerReference", hm.Name)
	}
	if owner.APIVersion != ecv1alpha1.GroupVersion.String() ||
		owner.Kind != "EtcdCluster" ||
		owner.Name != ec.Name ||
		owner.UID != ec.UID {
		t.Errorf("unexpected controller OwnerReference: %+v (want EtcdCluster %s/%s)", owner, ec.Name, ec.UID)
	}
}

// TestEtcdHealthMonitorPodMissing verifies that EtcdHealthMonitorReconciler
// reports Healthy when all member Pods exist and reports PodMissing when a
// member Pod is manually deleted.
func TestEtcdHealthMonitorPodMissing(t *testing.T) {
	feature := features.New("etcd-health-monitor-pod-missing")
	clusterName := "etcd-health-monitor-pod-missing"
	podName := clusterName + "-0"

	var healthyTransitionTime time.Time

	feature.Setup(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		ec := &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName,
				Namespace: namespace,
			},
			Spec: ecv1alpha1.EtcdClusterSpec{
				Size:            3,
				Version:         etcdVersion,
				MonitorInterval: &metav1.Duration{Duration: 5 * time.Second},
			},
		}
		if err := c.Client().Resources().Create(ctx, ec); err != nil {
			t.Fatalf("Failed to create EtcdCluster %s: %v", clusterName, err)
		}
		if err := waitForAllEtcdMemberReady(t, c, etcdClusterRef(clusterName, 3)); err != nil {
			t.Fatalf("cluster %s did not become Ready: %v", clusterName, err)
		}
		return ctx
	})

	feature.Assess("EtcdHealthMonitor reports Healthy when all member Pods exist",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var hm ecv1alpha1.EtcdHealthMonitor
			err := wait.For(func(ctx context.Context) (bool, error) {
				if err := c.Client().Resources().Get(ctx, clusterName, namespace, &hm); err != nil {
					if apierrors.IsNotFound(err) {
						return false, nil
					}
					return false, err
				}
				return hm.Status.Healthy && hm.Status.LastTransitionTime != nil, nil
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s did not report Healthy: %v (status=%+v)", clusterName, err, hm.Status)
			}
			if hm.Status.Reason != "" || hm.Status.Message != "" {
				t.Errorf("expected empty Reason/Message when healthy, got reason=%q message=%q",
					hm.Status.Reason, hm.Status.Message)
			}
			healthyTransitionTime = hm.Status.LastTransitionTime.Time
			return ctx
		})

	feature.Assess("EtcdHealthMonitor reports PodMissing after a member Pod is manually deleted",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			var pod corev1.Pod
			if err := c.Client().Resources().Get(ctx, podName, namespace, &pod); err != nil {
				t.Fatalf("Failed to get Pod %s: %v", podName, err)
			}
			if err := c.Client().Resources().Delete(ctx, &pod); err != nil {
				t.Fatalf("Failed to delete Pod %s: %v", podName, err)
			}

			var hm ecv1alpha1.EtcdHealthMonitor
			err := wait.For(func(ctx context.Context) (bool, error) {
				if err := c.Client().Resources().Get(ctx, clusterName, namespace, &hm); err != nil {
					return false, err
				}
				return !hm.Status.Healthy && hm.Status.Reason == controller.ReasonPodMissing, nil
			}, wait.WithTimeout(1*time.Minute), wait.WithInterval(2*time.Second))
			if err != nil {
				t.Fatalf("EtcdHealthMonitor %s did not report PodMissing: %v (status=%+v)", clusterName, err, hm.Status)
			}
			if hm.Status.LastTransitionTime == nil || hm.Status.LastTransitionTime.Time.Before(healthyTransitionTime) {
				t.Errorf("expected LastTransitionTime (%v) >= %v", hm.Status.LastTransitionTime, healthyTransitionTime)
			}
			return ctx
		})

	feature.Teardown(func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		cleanupEtcdCluster(ctx, t, c, clusterName)
		return ctx
	})

	_ = testEnv.Test(t, feature.Feature())
}
