package cert_manager

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	interfaces "go.etcd.io/etcd-operator/pkg/certificate/interfaces"
)

func TestCheckCertificateStatus(t *testing.T) {
	tests := []struct {
		name       string
		conditions []certmanagerv1.CertificateCondition
		wantErr    error
	}{
		{
			name: "ready true",
			conditions: []certmanagerv1.CertificateCondition{
				{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
			},
		},
		{
			name: "issuing before ready true",
			conditions: []certmanagerv1.CertificateCondition{
				{Type: certmanagerv1.CertificateConditionIssuing, Status: cmmeta.ConditionTrue},
				{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
			},
		},
		{
			name: "ready false",
			conditions: []certmanagerv1.CertificateCondition{
				{
					Type:    certmanagerv1.CertificateConditionReady,
					Status:  cmmeta.ConditionFalse,
					Reason:  "IncorrectCertificate",
					Message: "Issuance failed",
				},
			},
			wantErr: interfaces.ErrPending,
		},
		{
			name: "ready unknown",
			conditions: []certmanagerv1.CertificateCondition{
				{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionUnknown},
			},
			wantErr: interfaces.ErrPending,
		},
		{
			name: "issuing without ready condition",
			conditions: []certmanagerv1.CertificateCondition{
				{Type: certmanagerv1.CertificateConditionIssuing, Status: cmmeta.ConditionTrue},
			},
			wantErr: interfaces.ErrPending,
		},
		{
			name:       "empty conditions",
			conditions: nil,
			wantErr:    interfaces.ErrPending,
		},
		{
			name: "unknown condition type",
			conditions: []certmanagerv1.CertificateCondition{
				{Type: certmanagerv1.CertificateConditionType("Custom"), Status: cmmeta.ConditionFalse},
			},
			wantErr: interfaces.ErrUnknown,
		},
	}

	key := client.ObjectKey{Name: "test-cert", Namespace: "default"}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider := newTestProvider(t, newCertObject(key, tc.conditions))
			err := provider.checkCertificateStatus(key.Name, key.Namespace, t.Context())
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestValidateCertificateSecret(t *testing.T) {
	validCert, validKey := generateSignedPair(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	expiredCert, expiredKey := generateSignedPair(t, time.Now().Add(-2*time.Hour), time.Now().Add(-time.Hour))
	futureCert, futureKey := generateSignedPair(t, time.Now().Add(time.Hour), time.Now().Add(2*time.Hour))

	key := client.ObjectKey{Name: "test-server-tls", Namespace: "default"}
	tests := []struct {
		name    string
		data    map[string][]byte
		wantErr error
	}{
		{
			name: "valid certificate and key",
			data: map[string][]byte{"tls.crt": validCert, "tls.key": validKey},
		},
		{
			name:    "missing tls.crt",
			data:    map[string][]byte{"tls.key": validKey},
			wantErr: interfaces.ErrTLSCert,
		},
		{
			name:    "invalid PEM in tls.crt",
			data:    map[string][]byte{"tls.crt": []byte("not a certificate"), "tls.key": validKey},
			wantErr: interfaces.ErrDecodeCert,
		},
		{
			name:    "missing tls.key",
			data:    map[string][]byte{"tls.crt": validCert},
			wantErr: interfaces.ErrTLSKey,
		},
		{
			name:    "expired certificate",
			data:    map[string][]byte{"tls.crt": expiredCert, "tls.key": expiredKey},
			wantErr: interfaces.ErrCertExpired,
		},
		{
			name:    "not yet valid certificate",
			data:    map[string][]byte{"tls.crt": futureCert, "tls.key": futureKey},
			wantErr: interfaces.ErrCertNotYetValid,
		},
		{
			name:    "mismatched private key",
			data:    map[string][]byte{"tls.crt": validCert, "tls.key": expiredKey},
			wantErr: interfaces.ErrECDSAKeyPair,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider := newTestProvider(t, newTLSSecret(key, tc.data))
			err := provider.ValidateCertificateSecret(t.Context(), key, nil)
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestEnsureCertificateSecret(t *testing.T) {
	validCert, validKey := generateSignedPair(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	invalidData := map[string][]byte{"tls.crt": []byte("not a certificate")}
	validData := map[string][]byte{"tls.crt": validCert, "tls.key": validKey}
	key := client.ObjectKey{Name: "test-server-tls", Namespace: "default"}

	t.Run("ready false with invalid secret returns pending", func(t *testing.T) {
		cert := newCertObject(key, []certmanagerv1.CertificateCondition{
			{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionFalse},
		})
		provider := newTestProvider(t, cert, newTLSSecret(key, invalidData))
		err := provider.EnsureCertificateSecret(t.Context(), key, &interfaces.Config{})
		require.ErrorIs(t, err, interfaces.ErrPending)
	})

	t.Run("ready true with invalid secret validates and fails", func(t *testing.T) {
		cert := newCertObject(key, []certmanagerv1.CertificateCondition{
			{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
		})
		provider := newTestProvider(t, cert, newTLSSecret(key, invalidData))
		err := provider.EnsureCertificateSecret(t.Context(), key, &interfaces.Config{})
		require.ErrorIs(t, err, interfaces.ErrDecodeCert)
	})

	t.Run("ready true with valid secret succeeds", func(t *testing.T) {
		cert := newCertObject(key, []certmanagerv1.CertificateCondition{
			{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
		})
		provider := newTestProvider(t, cert, newTLSSecret(key, validData))
		err := provider.EnsureCertificateSecret(t.Context(), key, &interfaces.Config{})
		require.NoError(t, err)
	})

	t.Run("canceled context stops retry wait", func(t *testing.T) {
		cert := newCertObject(key, []certmanagerv1.CertificateCondition{
			{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionFalse},
		})
		provider := newTestProvider(t, cert)
		provider.retryInterval = time.Second

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := provider.EnsureCertificateSecret(ctx, key, &interfaces.Config{})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func newTestProvider(t *testing.T, objs ...client.Object) *CertManagerProvider {
	t.Helper()

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, certmanagerv1.AddToScheme(scheme))

	c := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &CertManagerProvider{
		Client:        c,
		maxRetries:    1,
		retryInterval: time.Millisecond,
	}
}

func newCertObject(
	key client.ObjectKey,
	conditions []certmanagerv1.CertificateCondition,
) *certmanagerv1.Certificate {
	return &certmanagerv1.Certificate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
		},
		Status: certmanagerv1.CertificateStatus{
			Conditions: conditions,
		},
	}
}

func newTLSSecret(key client.ObjectKey, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
		},
		Type: corev1.SecretTypeTLS,
		Data: data,
	}
}

func generateSignedPair(t *testing.T, notBefore, notAfter time.Time) (certPEM, keyPEM []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "etcd.test"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}
