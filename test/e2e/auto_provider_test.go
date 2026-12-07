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
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsV1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/klient/k8s"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/pkg/certificate"
	"go.etcd.io/etcd-operator/pkg/certificate/auto"
	interfaces "go.etcd.io/etcd-operator/pkg/certificate/interfaces"
)

const (
	autoCertificateName      = "sample-cert"
	autoCertificateNamespace = "default"
	autoCertificateValidity  = interfaces.DefaultAutoValidity
)

func TestAutoProvider(t *testing.T) {
	feature := features.New("Auto Provider Certificate").WithLabel("app", string(certificate.Auto))

	cmConfig := &interfaces.Config{
		CommonName:       autoCertificateName,
		ValidityDuration: autoCertificateValidity,
	}

	feature.Setup(
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client := cfg.Client()
			_ = appsv1.AddToScheme(client.Resources().GetScheme())
			_ = corev1.AddToScheme(client.Resources().GetScheme())
			_ = apiextensionsV1.AddToScheme(client.Resources().GetScheme())

			return ctx
		})

	feature.Assess("Ensure certificate",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := cfg.Client()
			acProvider := auto.New(cl.Resources().GetControllerRuntimeClient())
			secretKey := client.ObjectKey{Name: autoCertificateName, Namespace: autoCertificateNamespace}
			err := acProvider.EnsureCertificateSecret(ctx, secretKey, cmConfig)
			if err != nil {
				t.Fatalf("Auto Provider Certificate could not be created: %v", err)
			}
			return ctx
		})

	feature.Assess("Validate certificate secret",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := cfg.Client()
			acProvider := auto.New(cl.Resources().GetControllerRuntimeClient())
			secretKey := client.ObjectKey{Name: autoCertificateName, Namespace: autoCertificateNamespace}
			err := acProvider.ValidateCertificateSecret(ctx, secretKey, cmConfig)
			if err != nil {
				t.Fatalf("Failed to validate Auto Provider Certificate secret: %v", err)
			}
			return ctx
		})

	feature.Assess("Get certificate config",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := cfg.Client()
			acProvider := auto.New(cl.Resources().GetControllerRuntimeClient())
			secretKey := client.ObjectKey{Name: cmCertificateName, Namespace: cmCertificateNamespace}
			err := acProvider.EnsureCertificateSecret(ctx, secretKey, cmConfig)
			if err != nil {
				t.Fatalf("Auto Provider Certificate could not be created: %v", err)
			}
			config, err := acProvider.GetCertificateConfig(ctx, secretKey)
			if err != nil {
				t.Fatalf("Auto Certificate not found: %v", err)
			}
			if !reflect.DeepEqual(config, cmConfig) {
				t.Fatalf("Auto Certificate config does not match with the given config")
			}
			return ctx
		})

	feature.Assess("Delete certificate secret",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := cfg.Client()
			acProvider := auto.New(cl.Resources().GetControllerRuntimeClient())
			secretKey := client.ObjectKey{Name: autoCertificateName, Namespace: autoCertificateNamespace}
			err := acProvider.DeleteCertificateSecret(ctx, secretKey)
			if err != nil {
				t.Fatalf("Failed to delete Certificate secret: %v", err)
			}
			return ctx
		})

	feature.Assess("Verify Delete certificate",
		func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			cl := cfg.Client()
			acProvider := auto.New(cl.Resources().GetControllerRuntimeClient())
			secretKey := client.ObjectKey{Name: autoCertificateName, Namespace: autoCertificateNamespace}
			_, err := acProvider.GetCertificateConfig(ctx, secretKey)
			if err == nil {
				t.Fatalf("Auto Provider Certificate found, deletion failed: %v", err)
			}
			return ctx
		})

	_ = testEnv.Test(t, feature.Feature())
}

func TestClusterAutoCertCreation(t *testing.T) {
	// TODO: scaleCluster only provisions ordinal 0 (bootstrap); join mechanics
	// for ordinal >= 1 (MemberAdd as learner + cert/PVC/Pod + promote, §4.6)
	// are M3 and not implemented yet, so a size=3 cluster never gets past 1
	// ready pod. Unskip once M3 join mechanics land.
	t.Skip("blocked on M3 join mechanics; see internal/controller/etcdcluster_controller.go scaleCluster")

	feature := features.New("cluster-auto-cert-creation")

	const etcdClusterName = "etcd-cluster-auto-cert"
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
			TLS: &ecv1alpha1.TLSCertificate{
				Provider: string(certificate.Auto),
				ProviderCfg: ecv1alpha1.ProviderConfig{
					AutoCfg: &ecv1alpha1.ProviderAutoConfig{
						CommonConfig: ecv1alpha1.CommonConfig{
							CommonName:       "etcd-operator-system",
							ValidityDuration: "8760h",
						},
					},
				},
			},
		},
	}

	feature.Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
		client := cfg.Client()
		_ = appsv1.AddToScheme(client.Resources().GetScheme())
		_ = corev1.AddToScheme(client.Resources().GetScheme())
		_ = apiextensionsV1.AddToScheme(client.Resources().GetScheme())

		// create etcd cluster
		if err := client.Resources().Create(ctx, etcdCluster); err != nil {
			t.Fatalf("unable to create etcd cluster: %s", err)
		}

		// get etcd cluster object
		var ec ecv1alpha1.EtcdCluster
		if err := client.Resources().Get(ctx, etcdClusterName, namespace, &ec); err != nil {
			t.Fatalf("unable to fetch etcd cluster: %s", err)
		}

		return ctx
	})

	feature.Assess("Check certificate secrets exist",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			client := c.Client()
			// checks if corresponding client, server, peer secrets are created in the respective namespace
			if err := wait.For(
				func(context.Context) (bool, error) {
					return validateSecretExists(ctx, client, etcdClusterName, namespace, "secret")
				},
				wait.WithTimeout(3*time.Minute),
				wait.WithInterval(10*time.Second),
			); err != nil {
				t.Fatalf("timed out waiting for certificate: %s", err)
			}

			return ctx
		},
	)

	feature.Assess("Wait for etcd pods readiness",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			if err := waitForAllEtcdMemberReady(t, c, etcdCluster); err != nil {
				t.Fatalf("etcd pods of cluster %s failed to reach readiness for %d replicas: %v", etcdClusterName, size, err)
			}
			return ctx
		},
	)

	feature.Assess("Verify Data Operations",
		func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			// verify etcdCluster is accessible via client certificate with put and get
			verifyDataOperations(t, c, etcdClusterName, "test-key", "test-value", true)
			return ctx
		},
	)

	_ = testEnv.Test(t, feature.Feature())
}

func validateSecretExists(ctx context.Context, client klient.Client,
	etcdClusterName, etcdClusterNamespace, resourceType string,
) (bool, error) {
	clientCertName := fmt.Sprintf("%s-client-tls", etcdClusterName)
	serverCertName := fmt.Sprintf("%s-server-tls", etcdClusterName)
	peerCertName := fmt.Sprintf("%s-peer-tls", etcdClusterName)

	var obj any

	switch resourceType {
	case "secret":
		var secretObj corev1.Secret
		obj = &secretObj
	default:
		return false, fmt.Errorf("invalid resource type: %v", resourceType)
	}

	runtimeObj, err := obj.(k8s.Object)
	if !err {
		return false, fmt.Errorf("object does not implement runtime.Object: %T", obj)
	}

	if err := client.Resources().Get(ctx, clientCertName, etcdClusterNamespace, runtimeObj); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to get Client %s: %v", resourceType, err)
	}

	if err := client.Resources().Get(ctx, serverCertName, etcdClusterNamespace, runtimeObj); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to get Server %s: %v", resourceType, err)
	}

	if err := client.Resources().Get(ctx, peerCertName, etcdClusterNamespace, runtimeObj); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to get Peer %s: %v", resourceType, err)
	}
	return true, nil
}
