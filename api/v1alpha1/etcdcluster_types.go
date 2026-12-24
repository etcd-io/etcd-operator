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

package v1alpha1

import (
	"net"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// EtcdClusterSpec defines the desired state of EtcdCluster.
type EtcdClusterSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// Size is the expected size of the etcd cluster.
	// +kubebuilder:validation:Minimum=1
	Size int `json:"size"`
	// ImageRegistry specifies the container registry that hosts the etcd images.
	// If unset, it defaults to the value provided via the controller's
	// --image-registry flag, which itself defaults to "gcr.io/etcd-development/etcd".
	ImageRegistry string `json:"imageRegistry,omitempty"`
	// Version is the expected version of the etcd container image.
	Version string `json:"version"`
	// StorageSpec is the name of the StorageSpec to use for the etcd cluster. If not provided, then each POD just uses the temporary storage inside the container.
	StorageSpec *StorageSpec `json:"storageSpec,omitempty"`
	// TLS is the TLS certificate configuration to use for the etcd cluster and etcd operator.
	TLS *TLSCertificate `json:"tls,omitempty"`
	// EtcdOptions are command-line flags passed to the etcd container; refer to the
	// etcd documentation for the options applicable to the etcd version in use.
	// A flag can be given as "--flag=value", "--flag value" in one element, or as
	// `"--flag" "value"` in two consecutive elements; all are normalized to
	// "--flag=value". A boolean flag is just "--flag". For example
	// "--quota-backend-bytes=4294967296". A value that starts with "-" must use
	// the "--flag=value" form. If an option sets a flag that the operator also
	// sets by default (for example "--listen-client-urls"), the default is
	// dropped and the option is used instead.
	EtcdOptions []string `json:"etcdOptions,omitempty"`
	// PodTemplate is the pod template to use for the etcd cluster.
	PodTemplate *PodTemplate `json:"podTemplate,omitempty"`
	// Paused lets a human operator pause EtcdClusterReconciler's reconciliation
	// of this cluster, so they can debug or repair by hand without the
	// controller fighting them over the same Pods, PVCs, or etcd membership.
	// While paused, no mutating action runs — including CORRUPT/NOSPACE
	// remediation and lost-quorum recovery — but the always-on, read-only
	// status/health refresh keeps running so observability doesn't go stale.
	// +optional
	Paused bool `json:"paused,omitempty"`
	// AllowVersionUpgradeOnRepair lets a human operator unblock a member that
	// is stuck in a repair loop and can never become Ready, which would
	// otherwise permanently block the upgrade phase (it only runs once every
	// member is Ready). While set, every repair recreate of a member's Pod
	// also brings that member to Version, instead of leaving it pinned at
	// the member's current running version until the dedicated upgrade
	// phase gets to it one member at a time. Off by default; the operator
	// should turn it back off once the cluster is healthy again.
	// +optional
	AllowVersionUpgradeOnRepair bool `json:"allowVersionUpgradeOnRepair,omitempty"`
	// MonitorInterval controls how often the health monitor runs.
	// If unset, it defaults to the value provided via the controller's
	// --monitor-interval flag, which itself defaults to "30s".
	// +kubebuilder:validation:Format=duration
	// +kubebuilder:validation:XValidation:rule="self >= duration('1s')",message="monitorInterval must be positive"
	// +optional
	MonitorInterval *metav1.Duration `json:"monitorInterval,omitempty"`
}

type PodTemplate struct {
	// Metadata is the metadata to add to the pod.
	Metadata *PodMetadata `json:"metadata,omitempty"`
	Spec     *PodSpec     `json:"spec,omitempty"`
}

type PodSpec struct {
	Affinity     *corev1.Affinity    `json:"affinity,omitempty"`
	NodeSelector map[string]string   `json:"nodeSelector,omitempty"`
	Tolerations  []corev1.Toleration `json:"tolerations,omitempty"`
	// Resources sets equal CPU/memory requests and limits on the etcd container for Guaranteed QoS.
	// +optional
	Resources *ResourceRequirements `json:"resources,omitempty"`
}

// ResourceRequirements configures the etcd container's Guaranteed resource allocation.
type ResourceRequirements struct {
	// Requests specifies the CPU and memory quantities for the etcd container.
	// If resources is set, both cpu and memory must be provided and positive.
	// They are copied to the container's requests and limits; other resources
	// are not supported for now.
	// +kubebuilder:validation:MaxProperties=2
	// +kubebuilder:validation:XValidation:rule="'cpu' in self && 'memory' in self",message="requests must include both cpu and memory"
	// +kubebuilder:validation:XValidation:rule="self.all(k, k in ['cpu', 'memory'])",message="only cpu and memory requests are supported"
	// +kubebuilder:validation:XValidation:rule="self.all(k, isQuantity(string(self[k])) && quantity(string(self[k])).isGreaterThan(quantity('0')))",message="requests must be positive resource quantities"
	Requests corev1.ResourceList `json:"requests"`
}

type PodMetadata struct {
	Annotations map[string]string `json:"annotations,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

type TLSCertificate struct {
	Provider    string         `json:"provider,omitempty"` // Defaults to Auto provider if not present
	ProviderCfg ProviderConfig `json:"providerCfg,omitempty"`
}

type ProviderConfig struct {
	AutoCfg        *ProviderAutoConfig        `json:"autoCfg,omitempty"`
	CertManagerCfg *ProviderCertManagerConfig `json:"certManagerCfg,omitempty"`
}

type AltNames struct {
	// DNSNames is the expected array of DNS subject alternative names.
	// if empty defaults to $(POD_NAME).$(ETCD_CLUSTER_NAME).$(POD_NAMESPACE).svc.cluster.local
	// +optional
	DNSNames []string `json:"dnsNames,omitempty"`

	// IPs is the expected array of IP address subject alternative names.
	// +optional
	// +kubebuilder:validation:items:Type=string
	IPs []net.IP `json:"ipAddresses,omitempty"`
}

type CommonConfig struct {
	// CommonName is the expected common name X509 certificate subject attribute.
	// Should have a length of 64 characters or fewer to avoid generating invalid CSRs.
	// +optional
	CommonName string `json:"commonName,omitempty"`

	// Organization is the expected array of Organization names to be used on the Certificate.
	// +optional
	Organization []string `json:"organizations,omitempty"`

	// AltNames contains the domain names and IP addresses that will be added
	// to the x509 certificate SubAltNames fields. The values will be passed
	// directly to the x509.Certificate object.
	AltNames AltNames `json:"altNames,omitempty"`

	// ValidityDuration is the expected duration until which the certificate will be valid,
	// expects in human-readable duration: 100d12h (minimum 1h), if empty defaults to 90d for cert-manager
	// and 365d for auto as per: https://github.com/etcd-io/etcd/blob/b87bc1c3a275d7d4904f4d201b963a2de2264f0d/client/pkg/transport/listener.go#L275
	// +optional
	ValidityDuration string `json:"validityDuration,omitempty"`

	// CABundleSecret is the expected secret name with CABundle present. It's used
	// by each etcd POD to verify TLS communications with its peers or clients. If it isn't
	// provided, the CA included in the secret generated by certificate provider will be
	// used instead if present; otherwise, there is no way to verify TLS communications.
	// +optional
	CABundleSecret string `json:"caBundleSecret,omitempty"`
}

type ProviderAutoConfig struct {
	// CommonConfig is the struct of common fields required to create a certificate
	CommonConfig `json:",inline"`
}

type ProviderCertManagerConfig struct {
	// CommonConfig is the struct of common fields required to create a certificate
	CommonConfig `json:",inline"`

	// IssuerKind is the expected kind of Issuer, either "ClusterIssuer" or "Issuer"
	IssuerKind string `json:"issuerKind"`

	// IssuerName is the expected name of Issuer required to issue a certificate
	IssuerName string `json:"issuerName"`
}

// EtcdClusterStatus defines the observed state of EtcdCluster.
type EtcdClusterStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// ObservedGeneration is the most recent generation observed for this EtcdCluster by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// CurrentReplicas is the number of etcd member pods currently owned by this cluster.
	// +optional
	CurrentReplicas int32 `json:"currentReplicas,omitempty"`

	// ReadyReplicas is the number of etcd member pods that are currently Ready.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// MemberCount is the number of members currently registered in the etcd cluster,
	// as reported by the etcd 'member list' API. This may differ from CurrentReplicas
	// during scaling operations or if members are added/removed outside the operator's direct control.
	// +optional
	MemberCount int32 `json:"memberCount,omitempty"`

	// CurrentVersion is the observed etcd version of the cluster.
	// This is typically derived from the version of the healthy leader or a consensus among healthy members.
	// +optional
	CurrentVersion string `json:"currentVersion,omitempty"`

	// LeaderID is the hex-encoded ID of the current etcd cluster leader, if one exists and is known.
	// +optional
	LeaderID string `json:"leaderID,omitempty"`

	// LastCompactTime records when the cluster's keyspace was last compacted
	// as part of NOSPACE alarm remediation (the Compacting step of
	// NoSpaceRemediation).
	// +optional
	LastCompactTime *metav1.Time `json:"lastCompactTime,omitempty"`

	// NoSpaceRemediation tracks an in-progress NOSPACE alarm remediation
	// cycle (compact -> defragment -> disarm). Nil means no NOSPACE
	// remediation is currently in progress.
	// +optional
	NoSpaceRemediation *NoSpaceRemediationStatus `json:"noSpaceRemediation,omitempty"`

	// QuorumRecovery tracks an in-progress lost-quorum recovery. Nil means
	// no recovery is currently under way. Unlike the observational fields
	// below, EtcdClusterReconciler does decide from this field — whether a
	// lost-quorum recovery is already under way — because that's a question
	// about decision history, not current topology.
	// +optional
	QuorumRecovery *QuorumRecoveryStatus `json:"quorumRecovery,omitempty"`

	// LastRecoveryTime records when the most recent lost-quorum recovery
	// completed. Observational only — never used to decide anything.
	// +optional
	LastRecoveryTime *metav1.Time `json:"lastRecoveryTime,omitempty"`

	// RecoveryCount is the number of lost-quorum recoveries this cluster has
	// undergone. Observational only — never used to decide anything.
	// +optional
	RecoveryCount int32 `json:"recoveryCount,omitempty"`

	// LastRecoveredFrom is the ordinal of the member the most recent
	// lost-quorum recovery recovered from. Observational only — never used
	// to decide anything.
	// +optional
	LastRecoveredFrom string `json:"lastRecoveredFrom,omitempty"`

	// Members provides the status of each individual etcd member.
	// +optional
	// +listType=map
	// +listMapKey=id
	// Alternative listMapKey could be 'name' if 'id' is not always immediately available or stable during init.
	// However, 'id' is more canonical once a member is part of the cluster.
	Members []MemberStatus `json:"members,omitempty"`

	// Conditions represent the latest available observations of the EtcdCluster's state.
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// NoSpaceRemediationPhase is the current step of an in-progress NOSPACE
// alarm remediation cycle.
type NoSpaceRemediationPhase string

const (
	// RemediationCompacting means the cluster's keyspace is being compacted to the current revision.
	RemediationCompacting NoSpaceRemediationPhase = "Compacting"
	// RemediationDefragmenting means members are being defragmented one at a time, leader last.
	RemediationDefragmenting NoSpaceRemediationPhase = "Defragmenting"
)

// NoSpaceRemediationStatus tracks an in-progress NOSPACE alarm remediation cycle.
type NoSpaceRemediationStatus struct {
	Phase NoSpaceRemediationPhase `json:"phase"`

	// CycleStarted marks when this remediation attempt began. Bumped to
	// "now" any time the sequence (re-)starts from Compacting — including a
	// restart after the post-Defragmenting db-size check finds the cycle
	// didn't reclaim enough — which is what invalidates old
	// LastCompactTime/LastDefragTime values and forces a real redo instead
	// of trusting stale timestamps.
	CycleStarted metav1.Time `json:"cycleStarted"`
}

// QuorumRecoveryStatus tracks an in-progress lost-quorum recovery.
type QuorumRecoveryStatus struct {
	// Survivor is the ordinal of the member that becomes the new
	// single-member cluster. For now it is only ever specified by a human
	// operator, through the operator.etcd.io/recover-cluster-from
	// annotation on the EtcdCluster; automatic recovery isn't supported.
	// This is a decision, not something re-derivable live once other
	// members are gone, and terminating every other member needs to know
	// exactly which one to spare.
	Survivor int `json:"survivor"`
}

// MemberStatus defines the observed state of a single etcd member.
type MemberStatus struct {
	// Name of the etcd member, typically the pod name (e.g., "etcd-cluster-example-0").
	// This can also be the name reported by etcd itself if set.
	// +optional
	Name string `json:"name,omitempty"`

	// ID is the hex-encoded member ID as reported by etcd.
	// This is the canonical identifier for an etcd member.
	ID string `json:"id"` // Made non-optional as it's key for identification

	// Version of etcd running on this member.
	// +optional
	Version string `json:"version,omitempty"`

	// IsHealthy indicates if the member is considered healthy.
	// A member is healthy if its etcd /health endpoint is reachable and reports OK,
	// and its Status endpoint does not report any 'Errors'.
	IsHealthy bool `json:"isHealthy"` // No omitempty, always show health

	// IsLearner indicates if the member is currently a learner in the etcd cluster.
	// +optional
	IsLearner bool `json:"isLearner,omitempty"`

	// IsLeader indicates if this member is currently the cluster leader.
	// +optional
	IsLeader bool `json:"isLeader,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// EtcdCluster is the Schema for the etcdclusters API.
type EtcdCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EtcdClusterSpec   `json:"spec,omitempty"`
	Status EtcdClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// EtcdClusterList contains a list of EtcdCluster.
type EtcdClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EtcdCluster `json:"items"`
}

type StorageSpec struct {
	AccessModes       corev1.PersistentVolumeAccessMode `json:"accessModes,omitempty"`      // `ReadWriteOnce` (default) or `ReadWriteMany`. Note that `ReadOnlyMany` isn't allowed.
	StorageClassName  string                            `json:"storageClassName,omitempty"` // optional, the default one will be used if not specified
	PVCName           string                            `json:"pvcName,omitempty"`          // optional, only used when access mode is ReadWriteMany
	VolumeSizeRequest resource.Quantity                 `json:"volumeSizeRequest"`          // required.
	VolumeSizeLimit   resource.Quantity                 `json:"volumeSizeLimit,omitempty"`  // optional
}
