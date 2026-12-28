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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EtcdHealthMonitorSpec defines the desired state of EtcdHealthMonitor.
type EtcdHealthMonitorSpec struct {
	// ClusterName is the owning EtcdCluster's name (same namespace).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="clusterName is immutable"
	ClusterName string `json:"clusterName"`
	// MonitorInterval controls how often the health monitor runs.
	// +kubebuilder:validation:Format=duration
	// +kubebuilder:validation:XValidation:rule="self >= duration('1s')",message="monitorInterval must be positive"
	MonitorInterval metav1.Duration `json:"monitorInterval"`
}

// EtcdHealthMonitorStatus defines the observed health state of an EtcdCluster.
type EtcdHealthMonitorStatus struct {
	// Healthy is true when the cluster is healthy.
	Healthy bool `json:"healthy"`
	// Reason is a short machine-readable cause when not healthy (e.g. NoSpaceAlarm).
	// +optional
	Reason string `json:"reason,omitempty"`
	// Message has human-readable detail.
	// +optional
	Message string `json:"message,omitempty"`
	// LastTransitionTime is when Healthy last changed.
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// EtcdHealthMonitor is the Schema for the etcdhealthmonitors API.
type EtcdHealthMonitor struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EtcdHealthMonitorSpec   `json:"spec,omitempty"`
	Status EtcdHealthMonitorStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// EtcdHealthMonitorList contains a list of EtcdHealthMonitor.
type EtcdHealthMonitorList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EtcdHealthMonitor `json:"items"`
}
