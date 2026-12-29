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
	"net"
	"testing"
	"time"

	"github.com/coreos/go-semver/semver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/pkg/certificate"
	certInterface "go.etcd.io/etcd-operator/pkg/certificate/interfaces"
)

// ---------------------------------------------------------------------------
// memberDNSSuffix — short form when empty, full form when domain is set
// ---------------------------------------------------------------------------

func TestMemberDNSSuffix(t *testing.T) {
	tests := []struct {
		name      string
		dnsDomain string
		want      string
	}{
		{name: "empty uses short form", dnsDomain: "", want: "svc"},
		{name: "single-label domain", dnsDomain: "corp.local", want: "svc.corp.local"},
		{name: "multi-label domain", dnsDomain: "svc.staging.k8s.example.com", want: "svc.svc.staging.k8s.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := memberDNSSuffix(tt.dnsDomain); got != tt.want {
				t.Errorf("memberDNSSuffix(%q) = %q, want %q", tt.dnsDomain, got, tt.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// createHeadlessServiceIfNotExist
// ---------------------------------------------------------------------------

func TestCreateHeadlessServiceIfNotExist(t *testing.T) {
	ctx := t.Context()
	logger := log.FromContext(ctx)

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	ec := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "test-etcd", Namespace: "default"},
	}

	t.Run("creates headless service if it does not exist", func(t *testing.T) {
		err := createHeadlessServiceIfNotExist(ctx, logger, fakeClient, ec, scheme)
		assert.NoError(t, err)

		service := &corev1.Service{}
		err = fakeClient.Get(ctx, client.ObjectKey{Name: "test-etcd", Namespace: "default"}, service)
		assert.NoError(t, err)
		assert.Equal(t, "None", service.Spec.ClusterIP)
		// The whole label scheme is single-key: the headless Service's own
		// labels and its Selector both use operator.etcd.io/cluster, the same
		// label the operator puts on member Pods, EtcdMembers and PVCs.
		assert.Equal(t, clusterNameLabels("test-etcd"), service.Spec.Selector)
		assert.Equal(t, clusterNameLabels("test-etcd"), service.Labels)
		// PublishNotReadyAddresses must be true so that during a cluster scale-out
		// (e.g. 1->3 nodes), CoreDNS returns the NotReady new member's Pod IP in
		// the headless Service's A record set. etcd v3.6's peer-port checkCertSAN
		// does a forward-DNS lookup of the cert's DNSName against the connecting
		// pod IP; without this flag, the new member's IP is missing from the
		// lookup result, peer TLS handshake fails ("tls: \"<ip>\" does not match any
		// of DNSNames"), etcd bootstrap dies, and the new pod never becomes Ready.
		// See analysis in internal/controller/utils.go createHeadlessServiceIfNotExist.
		assert.True(t, service.Spec.PublishNotReadyAddresses,
			"headless Service for an etcd cluster MUST publish not-ready addresses; otherwise peer-bootstrap TLS hangs forever")
		require.Len(t, service.OwnerReferences, 1)
		assert.Equal(t, ec.Name, service.OwnerReferences[0].Name)
	})

	t.Run("does not create service if it already exists", func(t *testing.T) {
		err := createHeadlessServiceIfNotExist(ctx, logger, fakeClient, ec, scheme)
		assert.NoError(t, err)
	})
}

// ---------------------------------------------------------------------------
// pvcClusterRequests — map operator-created PVC events to their cluster
// ---------------------------------------------------------------------------

func TestPvcClusterRequests(t *testing.T) {
	tests := []struct {
		name string
		pvc  corev1.PersistentVolumeClaim
		want []reconcile.Request
	}{
		{
			name: "operator-created PVC maps to its cluster",
			pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name:      "etcd-data-test-etcd-0",
				Namespace: "default",
				Labels:    map[string]string{ClusterNameLabel: "test-etcd"},
			}},
			want: []reconcile.Request{
				{NamespacedName: types.NamespacedName{Namespace: "default", Name: "test-etcd"}},
			},
		},
		{
			name: "PVC without labels maps to nothing",
			pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name:      "foreign-pvc",
				Namespace: "default",
			}},
			want: nil,
		},
		{
			name: "PVC with unrelated labels maps to nothing",
			pvc: corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name:      "foreign-pvc",
				Namespace: "default",
				Labels:    map[string]string{"app": "something-else"},
			}},
			want: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pvcClusterRequests(t.Context(), &tt.pvc)
			assert.Equal(t, tt.want, got)
		})
	}
}

// ---------------------------------------------------------------------------
// createPVCForMember
// ---------------------------------------------------------------------------

func TestCreatePVCForMember(t *testing.T) {
	ctx := t.Context()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = ecv1alpha1.AddToScheme(scheme)

	newCluster := func() *ecv1alpha1.EtcdCluster {
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "test-etcd", Namespace: "default", UID: "1"},
			Spec: ecv1alpha1.EtcdClusterSpec{
				Size:    3,
				Version: testEtcdVersion,
				StorageSpec: &ecv1alpha1.StorageSpec{
					VolumeSizeRequest: resource.MustParse("2Gi"),
				},
			},
		}
	}

	t.Run("creates PVC owned by the EtcdMember with the cluster name label", func(t *testing.T) {
		ec := newCluster()
		member := testMemberForCluster(ec, 0)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

		err := createPVCForMember(ctx, fakeClient, ec, member, memberPodName(ec.Name, 0), scheme)
		require.NoError(t, err)

		pvc := &corev1.PersistentVolumeClaim{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-data-test-etcd-0", Namespace: "default"}, pvc))

		require.Len(t, pvc.OwnerReferences, 1)
		assert.Equal(t, member.Name, pvc.OwnerReferences[0].Name)
		assert.Equal(t, "EtcdMember", pvc.OwnerReferences[0].Kind)
		assert.True(t, *pvc.OwnerReferences[0].Controller)
		assert.Equal(t, ec.Name, pvc.Labels[ClusterNameLabel])
		assert.Equal(t, resource.MustParse("2Gi"), *pvc.Spec.Resources.Requests.Storage())
	})

	t.Run("does not modify an existing PVC", func(t *testing.T) {
		ec := newCluster()
		member := testMemberForCluster(ec, 0)
		existing := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "etcd-data-test-etcd-0", Namespace: "default"},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).Build()

		require.NoError(t, createPVCForMember(ctx, fakeClient, ec, member, memberPodName(ec.Name, 0), scheme))

		pvc := &corev1.PersistentVolumeClaim{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Name: "etcd-data-test-etcd-0", Namespace: "default"}, pvc))
		assert.Empty(t, pvc.OwnerReferences)
	})
}

// ---------------------------------------------------------------------------
// validateEtcdUpgradePath
// ---------------------------------------------------------------------------

func TestValidateEtcdUpgradePath(t *testing.T) {
	etcdVersions := []semver.Version{
		{Major: 3, Minor: 0},
		{Major: 3, Minor: 1},
		{Major: 3, Minor: 2},
		{Major: 3, Minor: 3},
		{Major: 3, Minor: 4},
		{Major: 3, Minor: 5},
		{Major: 3, Minor: 6},
		{Major: 3, Minor: 7},
		{Major: 4, Minor: 0},
	}

	tests := []struct {
		name      string
		current   string
		target    string
		canParse  bool
		expectErr bool
	}{
		{name: "equal versions", current: "3.2.0", target: "3.2.0", canParse: true, expectErr: false},
		{name: "valid minor level upgrade", current: "3.4.0", target: "3.5.0", canParse: true, expectErr: false},
		{name: "valid patch level upgrade", current: "3.4.0", target: "3.4.1", canParse: true, expectErr: false},
		{name: "invalid current version", current: "invalid", target: "3.1.0", canParse: false, expectErr: true},
		{name: "invalid target version", current: "3.1.0", target: "invalid", canParse: false, expectErr: true},
		{name: "minor downgrade not allowed", current: "3.2.0", target: "3.1.0", canParse: true, expectErr: true},
		{name: "patch downgrade not allowed", current: "3.5.1", target: "3.5.0", canParse: true, expectErr: true},
		{name: "unknown current version", current: "3.9.0", target: "4.0.0", canParse: true, expectErr: true},
		{name: "unknown target version", current: "4.0.0", target: "4.1.0", canParse: true, expectErr: true},
		{name: "invalid upgrade skipping minor", current: "3.4.0", target: "3.6.0", canParse: true, expectErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			canParse, err := validateEtcdUpgradePath(etcdVersions, tt.current, tt.target)
			if canParse != tt.canParse {
				t.Fatalf("expected canParse=%v, got %v", tt.canParse, canParse)
			}
			if tt.expectErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tt.expectErr && err != nil {
				t.Fatalf("did not expect error, got %v", err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Certificate config helpers
// ---------------------------------------------------------------------------

func TestCreateAutoCertificateConfig(t *testing.T) {
	tests := []struct {
		name     string
		ec       *ecv1alpha1.EtcdCluster
		expected *certInterface.Config
		wantErr  bool
	}{
		{
			name: "auto config with all fields set",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
				Spec: ecv1alpha1.EtcdClusterSpec{
					TLS: &ecv1alpha1.TLSCertificate{
						Provider: string(certificate.Auto),
						ProviderCfg: ecv1alpha1.ProviderConfig{
							AutoCfg: &ecv1alpha1.ProviderAutoConfig{
								CommonConfig: ecv1alpha1.CommonConfig{
									CommonName:       "custom.example.com",
									Organization:     []string{"Test Org"},
									ValidityDuration: "720h",
									AltNames: ecv1alpha1.AltNames{
										DNSNames: []string{"custom1.example.com", "custom2.example.com"},
									},
								},
							},
						},
					},
				},
			},
			expected: &certInterface.Config{
				CommonName:       "custom.example.com",
				Organization:     []string{"Test Org"},
				ValidityDuration: 720 * time.Hour,
				AltNames: certInterface.AltNames{
					DNSNames: []string{"custom1.example.com", "custom2.example.com"},
					IPs:      make([]net.IP, 2),
				},
			},
			wantErr: false,
		},
		{
			name: "auto config with nil AutoCfg — uses defaults",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
				Spec: ecv1alpha1.EtcdClusterSpec{
					TLS: &ecv1alpha1.TLSCertificate{
						Provider:    string(certificate.Auto),
						ProviderCfg: ecv1alpha1.ProviderConfig{AutoCfg: nil},
					},
				},
			},
			expected: &certInterface.Config{
				CommonName:       "test-cluster.test-namespace.svc",
				Organization:     nil,
				ValidityDuration: certInterface.DefaultAutoValidity,
				AltNames: certInterface.AltNames{
					DNSNames: []string{
						"*.test-cluster.test-namespace.svc",
						"test-cluster.test-namespace.svc",
					},
				},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := createAutoCertificateConfig(tt.ec, "")
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)
				assert.Equal(t, tt.expected.CommonName, result.CommonName)
				assert.Equal(t, tt.expected.Organization, result.Organization)
				assert.Equal(t, tt.expected.ValidityDuration, result.ValidityDuration)
				assert.Equal(t, tt.expected.AltNames.DNSNames, result.AltNames.DNSNames)
				assert.Equal(t, tt.expected.AltNames.IPs, result.AltNames.IPs)
			}
		})
	}
}

func TestCreateCMCertificateConfig(t *testing.T) {
	tests := []struct {
		name     string
		ec       *ecv1alpha1.EtcdCluster
		expected *certInterface.Config
		wantErr  bool
	}{
		{
			name: "cert-manager config with all fields set",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
				Spec: ecv1alpha1.EtcdClusterSpec{
					TLS: &ecv1alpha1.TLSCertificate{
						Provider: string(certificate.CertManager),
						ProviderCfg: ecv1alpha1.ProviderConfig{
							CertManagerCfg: &ecv1alpha1.ProviderCertManagerConfig{
								CommonConfig: ecv1alpha1.CommonConfig{
									CommonName:       "cm.example.com",
									Organization:     []string{"CM Org"},
									ValidityDuration: "1440h",
									AltNames: ecv1alpha1.AltNames{
										DNSNames: []string{"cm1.example.com", "cm2.example.com"},
									},
								},
								IssuerName: "test-issuer",
								IssuerKind: "ClusterIssuer",
							},
						},
					},
				},
			},
			expected: &certInterface.Config{
				CommonName:       "cm.example.com",
				Organization:     []string{"CM Org"},
				ValidityDuration: 1440 * time.Hour,
				AltNames: certInterface.AltNames{
					DNSNames: []string{"cm1.example.com", "cm2.example.com"},
					IPs:      make([]net.IP, 2),
				},
				ExtraConfig: map[string]any{
					"issuerName": "test-issuer",
					"issuerKind": "ClusterIssuer",
				},
			},
			wantErr: false,
		},
		{
			name: "cert-manager config with nil CertManagerCfg",
			ec: &ecv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
				Spec: ecv1alpha1.EtcdClusterSpec{
					TLS: &ecv1alpha1.TLSCertificate{
						Provider:    string(certificate.CertManager),
						ProviderCfg: ecv1alpha1.ProviderConfig{CertManagerCfg: nil},
					},
				},
			},
			expected: nil,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := createCMCertificateConfig(tt.ec, "")
			if tt.wantErr {
				require.Error(t, err)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)
				assert.Equal(t, tt.expected.CommonName, result.CommonName)
				assert.Equal(t, tt.expected.Organization, result.Organization)
				assert.Equal(t, tt.expected.ValidityDuration, result.ValidityDuration)
				assert.Equal(t, tt.expected.AltNames.DNSNames, result.AltNames.DNSNames)
				assert.Equal(t, tt.expected.AltNames.IPs, result.AltNames.IPs)
				assert.Equal(t, tt.expected.ExtraConfig, result.ExtraConfig)
			}
		})
	}
}

// TestCreateCertificateConfigHonorsServiceDNSDomain verifies that both the
// auto and cert-manager providers build default DNS SANs that follow the
// memberDNSSuffix rule: an empty dnsDomain produces the short form
// `*.<svc>.<ns>.svc` and a non-empty dnsDomain produces the full form
// `*.<svc>.<ns>.svc.<domain>`.
func TestCreateCertificateConfigHonorsServiceDNSDomain(t *testing.T) {
	mkAutoEC := func() *ecv1alpha1.EtcdCluster {
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
			Spec: ecv1alpha1.EtcdClusterSpec{
				TLS: &ecv1alpha1.TLSCertificate{
					Provider:    string(certificate.Auto),
					ProviderCfg: ecv1alpha1.ProviderConfig{AutoCfg: nil},
				},
			},
		}
	}
	mkCMEC := func() *ecv1alpha1.EtcdCluster {
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "test-namespace"},
			Spec: ecv1alpha1.EtcdClusterSpec{
				TLS: &ecv1alpha1.TLSCertificate{
					Provider: string(certificate.CertManager),
					ProviderCfg: ecv1alpha1.ProviderConfig{
						CertManagerCfg: &ecv1alpha1.ProviderCertManagerConfig{
							CommonConfig: ecv1alpha1.CommonConfig{},
							IssuerName:   "test-issuer",
							IssuerKind:   "ClusterIssuer",
						},
					},
				},
			},
		}
	}

	tests := []struct {
		name      string
		ec        *ecv1alpha1.EtcdCluster
		dnsDomain string
		wantCN    string
		wantSANs  []string
	}{
		{
			name:      "auto provider short form",
			ec:        mkAutoEC(),
			dnsDomain: "",
			wantCN:    "test-cluster.test-namespace.svc",
			wantSANs: []string{
				"*.test-cluster.test-namespace.svc",
				"test-cluster.test-namespace.svc",
			},
		},
		{
			name:      "cert-manager provider short form",
			ec:        mkCMEC(),
			dnsDomain: "",
			wantCN:    "",
			wantSANs: []string{
				"*.test-cluster.test-namespace.svc",
				"test-cluster.test-namespace.svc",
			},
		},
		{
			name:      "auto provider full form",
			ec:        mkAutoEC(),
			dnsDomain: "corp.local",
			wantCN:    "test-cluster.test-namespace.svc.corp.local",
			wantSANs: []string{
				"*.test-cluster.test-namespace.svc.corp.local",
				"test-cluster.test-namespace.svc.corp.local",
			},
		},
		{
			name:      "cert-manager provider full form",
			ec:        mkCMEC(),
			dnsDomain: "corp.local",
			wantCN:    "",
			wantSANs: []string{
				"*.test-cluster.test-namespace.svc.corp.local",
				"test-cluster.test-namespace.svc.corp.local",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				got    *certInterface.Config
				err    error
				issuer = tt.ec.Spec.TLS.ProviderCfg.CertManagerCfg
			)
			if issuer != nil {
				got, err = createCMCertificateConfig(tt.ec, tt.dnsDomain)
			} else {
				got, err = createAutoCertificateConfig(tt.ec, tt.dnsDomain)
			}
			require.NoError(t, err)
			require.NotNil(t, got)
			if tt.wantCN != "" {
				assert.Equal(t, tt.wantCN, got.CommonName)
			}
			assert.Equal(t, tt.wantSANs, got.AltNames.DNSNames)
		})
	}
}

// ---------------------------------------------------------------------------
// peerEndpointForOrdinalIndex — scheme reflects TLS configuration
// ---------------------------------------------------------------------------

func TestPeerEndpointForOrdinal(t *testing.T) {
	mkCluster := func(name, namespace string, tls *ecv1alpha1.TLSCertificate) *ecv1alpha1.EtcdCluster {
		return &ecv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: "1"},
			Spec:       ecv1alpha1.EtcdClusterSpec{TLS: tls},
		}
	}
	tests := []struct {
		name      string
		cluster   *ecv1alpha1.EtcdCluster
		dnsDomain string
		wantName  string
		wantURL   string
	}{
		{
			name:      "http cluster empty domain",
			cluster:   mkCluster("test-cluster", "default", nil),
			dnsDomain: "",
			wantName:  "test-cluster-0",
			wantURL:   "http://test-cluster-0.test-cluster.default.svc:2380",
		},
		{
			name:      "https cluster empty domain",
			cluster:   mkCluster("test-cluster", "default", &ecv1alpha1.TLSCertificate{Provider: "auto"}),
			dnsDomain: "",
			wantName:  "test-cluster-0",
			wantURL:   "https://test-cluster-0.test-cluster.default.svc:2380",
		},
		{
			name:      "http cluster explicit cluster.local",
			cluster:   mkCluster("test-cluster", "default", nil),
			dnsDomain: "cluster.local",
			wantName:  "test-cluster-0",
			wantURL:   "http://test-cluster-0.test-cluster.default.svc.cluster.local:2380",
		},
		{
			name:      "https cluster explicit cluster.local",
			cluster:   mkCluster("test-cluster", "default", &ecv1alpha1.TLSCertificate{Provider: "auto"}),
			dnsDomain: "cluster.local",
			wantName:  "test-cluster-0",
			wantURL:   "https://test-cluster-0.test-cluster.default.svc.cluster.local:2380",
		},
		{
			name:      "http cluster custom domain",
			cluster:   mkCluster("test-cluster", "default", nil),
			dnsDomain: "corp.local",
			wantName:  "test-cluster-0",
			wantURL:   "http://test-cluster-0.test-cluster.default.svc.corp.local:2380",
		},
		{
			name:      "https cluster custom domain",
			cluster:   mkCluster("test-cluster", "default", &ecv1alpha1.TLSCertificate{Provider: "auto"}),
			dnsDomain: "corp.local",
			wantName:  "test-cluster-0",
			wantURL:   "https://test-cluster-0.test-cluster.default.svc.corp.local:2380",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotName, gotURL := peerEndpointForOrdinalIndex(tt.cluster, tt.dnsDomain, 0)
			assert.Equal(t, tt.wantName, gotName)
			assert.Equal(t, tt.wantURL, gotURL)
		})
	}
}

// ---------------------------------------------------------------------------
// getMemberNameFromPeerURL — member name encoded in a peer URL
// ---------------------------------------------------------------------------

func TestGetMemberNameFromPeerURL(t *testing.T) {
	tests := []struct {
		name     string
		peerURL  string
		wantName string
	}{
		{
			name:     "http peer URL",
			peerURL:  "http://etcd-0.etcd.default.svc.cluster.local:2380",
			wantName: "etcd-0",
		},
		{
			name:     "https peer URL",
			peerURL:  "https://etcd-12.etcd.kube-system.svc.cluster.local:2380",
			wantName: "etcd-12",
		},
		{
			name:     "cluster name containing dashes and digits",
			peerURL:  "http://my-cluster-2-1.my-cluster-2.default.svc.cluster.local:2380",
			wantName: "my-cluster-2-1",
		},
		{
			name:     "non-default DNS domain",
			peerURL:  "http://etcd-1.etcd.prod.svc.my.custom.domain:2380",
			wantName: "etcd-1",
		},
		{
			name:     "hostname without dots",
			peerURL:  "http://etcd-0:2380",
			wantName: "etcd-0",
		},
		{
			name:     "missing scheme has no host",
			peerURL:  "etcd-0.etcd.default.svc.cluster.local:2380",
			wantName: "",
		},
		{
			name:     "empty input",
			peerURL:  "",
			wantName: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.wantName, getMemberNameFromPeerURL(tt.peerURL))
		})
	}
}

func TestGetMemberNameFromPeerURLRoundtrip(t *testing.T) {
	cluster := &ecv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "prod"},
		Spec:       ecv1alpha1.EtcdClusterSpec{TLS: &ecv1alpha1.TLSCertificate{Provider: "auto"}},
	}
	for _, ordinal := range []int{0, 1, 42} {
		wantName, peerURL := peerEndpointForOrdinalIndex(cluster, "", ordinal)
		assert.Equal(t, wantName, getMemberNameFromPeerURL(peerURL),
			"peer URL %q should round-trip", peerURL)
	}
}

// ---------------------------------------------------------------------------
// verifySecretHasCA — error path when a cert Secret lacks ca.crt
// ---------------------------------------------------------------------------

func TestVerifySecretHasCA(t *testing.T) {
	mkSecret := func(data map[string][]byte) *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "x-tls", Namespace: "default"},
			Data:       data,
		}
	}

	t.Run("with ca.crt passes", func(t *testing.T) {
		err := verifySecretHasCA(mkSecret(map[string][]byte{
			"tls.crt": []byte("cert"),
			"tls.key": []byte("key"),
			"ca.crt":  []byte("ca"),
		}), string(certificate.Auto))
		assert.NoError(t, err)
	})

	t.Run("without ca.crt errors with provider hint", func(t *testing.T) {
		err := verifySecretHasCA(mkSecret(map[string][]byte{
			"tls.crt": []byte("cert"),
			"tls.key": []byte("key"),
		}), string(certificate.CertManager))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ca.crt")
		assert.Contains(t, err.Error(), "cert-manager")
	})
}

func TestParseEtcdOption(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantName  string
		wantValue string
		wantHas   bool
	}{
		{name: "equals form", input: "--quota-backend-bytes=1024", wantName: "--quota-backend-bytes", wantValue: "1024", wantHas: true},
		{name: "space form in one element", input: "--quota-backend-bytes 1024", wantName: "--quota-backend-bytes", wantValue: "1024", wantHas: true},
		{name: "bare boolean flag", input: "--enable-pprof", wantName: "--enable-pprof"},
		{name: "space form with equals in value", input: "--initial-cluster-token a=b", wantName: "--initial-cluster-token", wantValue: "a=b", wantHas: true},
		{name: "equals form with space in value", input: "--flag=a b", wantName: "--flag", wantValue: "a b", wantHas: true},
		{name: "bare flag with trailing space", input: "--enable-pprof ", wantName: "--enable-pprof"},
		{name: "value containing equals", input: "--initial-cluster=a=http://x:2380", wantName: "--initial-cluster", wantValue: "a=http://x:2380", wantHas: true},
		{name: "empty value", input: "--flag=", wantName: "--flag", wantHas: true},
		{name: "value in separate element is not a value", input: "1024", wantName: "1024"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, value, has := parseEtcdOption(tt.input)
			assert.Equal(t, tt.wantName, name)
			assert.Equal(t, tt.wantValue, value)
			assert.Equal(t, tt.wantHas, has)
		})
	}
}

func TestBackendQuotaBytes(t *testing.T) {
	tests := []struct {
		name string
		opts []string
		want int64
	}{
		{name: "unset", want: defaultBackendQuotaBytes},
		{name: "equals form", opts: []string{"--quota-backend-bytes=4096"}, want: 4096},
		{name: "space form", opts: []string{"--quota-backend-bytes 4096"}, want: 4096},
		{name: "other flags ignored", opts: []string{"--name=x", "--quota-backend-bytes=4096"}, want: 4096},
		{name: "last occurrence wins", opts: []string{"--quota-backend-bytes=1", "--quota-backend-bytes=2"}, want: 2},
		{name: "later invalid occurrence is skipped", opts: []string{"--quota-backend-bytes=4096", "--quota-backend-bytes=abc"}, want: 4096},
		{name: "invalid value falls back to default", opts: []string{"--quota-backend-bytes=abc"}, want: defaultBackendQuotaBytes},
		{name: "non-positive falls back to default", opts: []string{"--quota-backend-bytes=0"}, want: defaultBackendQuotaBytes},
		{name: "bare flag falls back to default", opts: []string{"--quota-backend-bytes"}, want: defaultBackendQuotaBytes},
		{name: "value in separate element", opts: []string{"--quota-backend-bytes", "4096"}, want: 4096},
		{name: "separate-element value followed by another flag", opts: []string{"--name=x", "--quota-backend-bytes", "4096", "--max-txn-ops=64"}, want: 4096},
		{name: "bare flag followed by another flag has no value", opts: []string{"--quota-backend-bytes", "--max-txn-ops=64"}, want: defaultBackendQuotaBytes},
		{name: "flag name prefix is not a match", opts: []string{"--quota-backend-bytes-extra=4096"}, want: defaultBackendQuotaBytes},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, backendQuotaBytes(tt.opts))
		})
	}
}

func TestCreateArgsNormalizesOptions(t *testing.T) {
	args := createArgs("c", []string{
		"--quota-backend-bytes 4096", // space form in one element
		"--name=custom",              // overrides a default
		"--enable-pprof",             // bare boolean flag
		"--max-txn-ops=64",
		"--initial-cluster-token a=b", // space form whose value contains '='
		"--snapshot-count 100 ",       // trailing whitespace
		"--debug ",                    // bare flag with trailing whitespace
		"--election-timeout", "1000",  // value in a separate element
	}, "", false)

	assert.Contains(t, args, "--quota-backend-bytes=4096")
	assert.NotContains(t, args, "--quota-backend-bytes 4096")
	assert.Contains(t, args, "--enable-pprof")
	assert.Contains(t, args, "--max-txn-ops=64")
	assert.Contains(t, args, "--initial-cluster-token=a=b")
	assert.Contains(t, args, "--snapshot-count=100")
	assert.Contains(t, args, "--debug")
	assert.Contains(t, args, "--election-timeout=1000")
	assert.NotContains(t, args, "1000")
	assert.Contains(t, args, "--name=custom")
	assert.NotContains(t, args, "--name=$(POD_NAME)", "the default --name must be replaced")
}

func TestNormalizeEtcdOptions(t *testing.T) {
	tests := []struct {
		name  string
		input []string
		want  []string
	}{
		{name: "nil", input: nil, want: []string{}},
		{name: "equals form unchanged", input: []string{"--a=1", "--b=2"}, want: []string{"--a=1", "--b=2"}},
		{name: "space form", input: []string{"--a 1"}, want: []string{"--a=1"}},
		{name: "separate elements are merged", input: []string{"--a", "1", "--b=2"}, want: []string{"--a=1", "--b=2"}},
		{name: "separate value containing spaces and equals", input: []string{"--a", "x=y z"}, want: []string{"--a=x=y z"}},
		{name: "bare flags stay bare", input: []string{"--a", "--b"}, want: []string{"--a", "--b"}},
		{name: "bare flag at the end", input: []string{"--a=1", "--b"}, want: []string{"--a=1", "--b"}},
		{name: "bare flag followed by a flag with a value", input: []string{"--a", "--b=2"}, want: []string{"--a", "--b=2"}},
		{name: "boolean flag before a separate pair", input: []string{"--force-new-cluster", "--quota-backend-bytes", "4096"}, want: []string{"--force-new-cluster", "--quota-backend-bytes=4096"}},
		{name: "boolean flag between flags", input: []string{"--name=x", "--force-new-cluster", "--max-txn-ops=64"}, want: []string{"--name=x", "--force-new-cluster", "--max-txn-ops=64"}},
		{name: "boolean flag last after a separate pair", input: []string{"--quota-backend-bytes", "4096", "--force-new-cluster"}, want: []string{"--quota-backend-bytes=4096", "--force-new-cluster"}},
		{name: "consecutive separate pairs", input: []string{"--a", "1", "--b", "2"}, want: []string{"--a=1", "--b=2"}},
		{name: "surrounding whitespace is trimmed", input: []string{" --a ", " 1 "}, want: []string{"--a=1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, normalizeEtcdOptions(tt.input))
		})
	}
}

func TestParseValidityDuration(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		expected    time.Duration
		expectedErr bool
	}{
		{name: "day suffix", input: "365d", expected: 365 * 24 * time.Hour},
		{name: "days and hours", input: "100d12h", expected: 100*24*time.Hour + 12*time.Hour},
		{name: "plain go duration", input: "24h", expected: 24 * time.Hour},
		{name: "minutes", input: "90m", expected: 90 * time.Minute},
		{name: "max days", input: "106751d", expected: 106751 * 24 * time.Hour},
		{name: "empty returns default", input: "", expected: certInterface.DefaultCertManagerValidity},
		{name: "invalid string", input: "abc", expectedErr: true},
		{name: "day unit without value", input: "d", expectedErr: true},
		{name: "zero days are ignored", input: "0d12h", expected: 12 * time.Hour},
		{name: "zero days alone is below minimum", input: "0d", expectedErr: true},
		{name: "minimum duration", input: "1h", expected: time.Hour},
		{name: "below minimum duration", input: "30m", expectedErr: true},
		{name: "negative duration", input: "-24h", expectedErr: true},
		{name: "negative days", input: "-1d", expectedErr: true},
		{name: "fractional days", input: "1.5d", expectedErr: true},
		{name: "day count overflow", input: "400000000000000000d", expectedErr: true},
		{name: "day count beyond int64", input: "99999999999999999999d", expectedErr: true},
		{name: "days plus hours overflow", input: "106751d2562047h", expectedErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			duration, err := parseValidityDuration(tt.input, certInterface.DefaultCertManagerValidity)
			if tt.expectedErr {
				require.Error(t, err)
				assert.ErrorContains(t, err, "failed to parse ValidityDuration")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expected, duration)
		})
	}
}
