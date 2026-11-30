/*
Copyright 2026.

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
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// memberPodName returns the deterministic name for an etcd member pod.
// The naming convention mirrors StatefulSet so that headless-service DNS is identical.
func memberPodName(clusterName string, ordinal int) string {
	return fmt.Sprintf("%s-%d", clusterName, ordinal)
}

// podOrdinal extracts the numeric ordinal from a pod name of the form
// "{clusterName}-{ordinal}".  Returns -1 on parse failure.
func podOrdinal(podName, clusterName string) int {
	suffix := strings.TrimPrefix(podName, clusterName+"-")
	ordinal, err := strconv.Atoi(suffix)
	if err != nil {
		return -1
	}
	return ordinal
}

// listOwnedPods returns all Pods controlled by one of the given EtcdMembers,
// sorted by ordinal ascending. EtcdCluster never owns Pods directly; a Pod belongs to the
// cluster when its controlling EtcdMember is in members. Checking against
// this already-fetched slice avoids re-reading each Pod's controlling
// EtcdMember from the API server.
func listOwnedPods(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster, members []ecv1alpha1.EtcdMember) ([]*corev1.Pod, error) {
	podList := &corev1.PodList{}
	if err := c.List(ctx, podList,
		client.InNamespace(ec.Namespace),
		client.MatchingLabels(clusterNameLabels(ec.Name)),
	); err != nil {
		return nil, fmt.Errorf("failed to list pods for cluster %s: %w", ec.Name, err)
	}

	owned := []*corev1.Pod{}
	for i := range podList.Items {
		pod := &podList.Items[i]
		if podIsControlledByClusterMember(pod, members) {
			owned = append(owned, pod)
		}
	}

	// Sort by numeric ordinal, not by name: lexicographic order would
	// misplace double-digit ordinals (e.g. <cluster>-10 before <cluster>-2).
	sort.Slice(owned, func(i, j int) bool {
		return podOrdinal(owned[i].Name, ec.Name) < podOrdinal(owned[j].Name, ec.Name)
	})
	return owned, nil
}

func podIsControlledByClusterMember(pod *corev1.Pod, members []ecv1alpha1.EtcdMember) bool {
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.APIVersion != ecv1alpha1.GroupVersion.String() || owner.Kind != "EtcdMember" {
		return false
	}

	for i := range members {
		if members[i].Name == owner.Name {
			return true
		}
	}
	return false
}

// isPodReady returns true when the Pod's Ready condition is True.
func isPodReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// waitForPodReady polls until the given Pod has its Ready condition set to True,
// using an exponential back-off.  It is provided as a utility; the primary
// reconcile paths do not block on it, relying on natural requeueing instead.
func waitForPodReady(ctx context.Context, logger logr.Logger, c client.Client, podName, namespace string) error {
	logger.Info("Waiting for pod to become ready", "name", podName, "namespace", namespace)

	backoff := wait.Backoff{
		Duration: 3 * time.Second,
		Factor:   2.0,
		Steps:    5,
	}

	err := wait.ExponentialBackoffWithContext(ctx, backoff, func(ctx context.Context) (bool, error) {
		pod := &corev1.Pod{}
		if err := c.Get(ctx, types.NamespacedName{Name: podName, Namespace: namespace}, pod); err != nil {
			return false, err
		}
		if isPodReady(pod) {
			logger.Info("Pod is ready", "name", podName, "namespace", namespace)
			return true, nil
		}
		logger.Info("Pod is not ready yet", "name", podName, "namespace", namespace)
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("pod %s/%s did not become ready: %w", namespace, podName, err)
	}
	return nil
}

// memberDNSSuffix returns the trailing segment appended to "<pod>.<svc>.<ns>."
// when building an etcd member FQDN. When dnsDomain is empty (the operator's
// default) the suffix is the short form "svc"; otherwise it is "svc.<dnsDomain>".
func memberDNSSuffix(dnsDomain string) string {
	if dnsDomain == "" {
		return "svc"
	}
	return "svc." + dnsDomain
}

// clientEndpointsFromPods builds the client endpoint URL for every pod in the
// slice, in the same order.  The DNS form is:
//
//	{scheme}://{podName}.{clusterName}.{namespace}.{dnsSuffix}:2379
//
// where scheme reflects the cluster's TLS configuration and dnsSuffix is
// produced by memberDNSSuffix from the operator's --service-dns-domain flag.
func clientEndpointsFromPods(clusterName, namespace, dnsDomain string, pods []*corev1.Pod, tlsEnabled bool) []string {
	if len(pods) == 0 {
		return nil
	}
	eps := make([]string, 0, len(pods))
	for _, pod := range pods {
		eps = append(eps, clientEndpointForOrdinal(clusterName, namespace, dnsDomain, podOrdinal(pod.Name, clusterName), tlsEnabled))
	}
	return eps
}

// clientEndpointForOrdinal returns the client endpoint URL for a member at the
// given ordinal index. The URL scheme is https when tlsEnabled is true, otherwise http.
func clientEndpointForOrdinal(clusterName, namespace, dnsDomain string, ordinal int, tlsEnabled bool) string {
	// The headless service always has the same name as the cluster name.
	return fmt.Sprintf("%s://%s-%d.%s.%s.%s:2379",
		clusterScheme(tlsEnabled), clusterName, ordinal, clusterName, namespace, memberDNSSuffix(dnsDomain))
}

// clusterScheme returns the URL scheme to use for cluster endpoints: "https"
// when TLS is enabled, "http" otherwise.
func clusterScheme(tlsEnabled bool) string {
	if tlsEnabled {
		return "https"
	}
	return "http"
}

// clusterTLSEnabled reports whether the given cluster has TLS configured.
func clusterTLSEnabled(ec *ecv1alpha1.EtcdCluster) bool {
	return ec != nil && ec.Spec.TLS != nil
}

// healthCheck returns a MemberListResponse and an etcdutils.ClusterHealth for
// the etcd cluster reachable through the given pods.
//
// Cluster-wide health (ClusterHealth.Healthy) is derived from two
// linearizable calls — MemberList and AlarmList — both of which go through
// Raft consensus, so success proves the cluster has quorum. Per-member
// health (ClusterHealth.Members) is derived separately, from a serializable
// range request against each member (etcdutils.MemberHealth), so an
// individual member can be reported healthy even while the cluster as a
// whole lacks quorum.
func healthCheck(clusterName, namespace, dnsDomain string, pods []*corev1.Pod, tlsEnabled bool, tlsConfig *tls.Config, lg klog.Logger) (*clientv3.MemberListResponse, *etcdutils.ClusterHealth, error) {
	if len(pods) == 0 {
		return nil, nil, nil
	}

	endpoints := clientEndpointsFromPods(clusterName, namespace, dnsDomain, pods, tlsEnabled)

	memberlistResp, listErr := etcdutils.MemberList(etcdutils.ClientConfig{Endpoints: endpoints, TLS: tlsConfig})
	alarmResp, alarmErr := etcdutils.AlarmList(etcdutils.ClientConfig{Endpoints: endpoints, TLS: tlsConfig})

	// Healthy requires both MemberList and AlarmList to succeed: the
	// controller needs both responses to correctly reconcile the
	// EtcdCluster/EtcdMember objects, so a failure on either call — not
	// just both — is enough to mark the cluster unhealthy.
	health := &etcdutils.ClusterHealth{Healthy: listErr == nil && alarmErr == nil}
	if alarmResp != nil {
		health.Alarms = alarmResp.Alarms
	}

	podNames := make([]string, 0, len(pods))
	for _, pod := range pods {
		podNames = append(podNames, pod.Name)
	}

	var memberNames []string
	if memberlistResp != nil {
		memberNames = make([]string, 0, len(memberlistResp.Members))
		for _, member := range memberlistResp.Members {
			memberNames = append(memberNames, member.Name)
		}
	}

	lg.Info("health checking", "pods", podNames, "members", memberNames)

	memberHealth, err := etcdutils.MemberHealth(etcdutils.ClientConfig{Endpoints: endpoints, Names: podNames, TLS: tlsConfig})
	health.Members = make(map[string]etcdutils.EpHealth, len(memberHealth))
	for _, h := range memberHealth {
		health.Members[h.Name] = h
	}
	if err != nil {
		return memberlistResp, health, err
	}

	var memberErrors []error
	for _, healthInfo := range memberHealth {
		if !healthInfo.Health {
			memberErrors = append(memberErrors, errors.New(healthInfo.String()))
		}
		lg.Info(healthInfo.String())
	}
	if listErr != nil {
		memberErrors = append(memberErrors, fmt.Errorf("member list failed: %w", listErr))
	}
	if alarmErr != nil {
		memberErrors = append(memberErrors, fmt.Errorf("alarm list failed: %w", alarmErr))
	}

	return memberlistResp, health, utilerrors.NewAggregate(memberErrors)
}

// ---------------------------------------------------------------------------
// etcd argument helpers
// ---------------------------------------------------------------------------

// etcd TLS cert/CA/key file paths mounted from the certificate Secret volumes.
// These mirror the VolumeMount paths declared in buildMemberPod.
const (
	serverCertMountDir = "/etc/etcd-certs/server"
	peerCertMountDir   = "/etc/etcd-certs/peer"

	serverCertFile      = serverCertMountDir + "/tls.crt"
	serverKeyFile       = serverCertMountDir + "/tls.key"
	serverTrustedCAFile = serverCertMountDir + "/ca.crt"

	peerCertFile      = peerCertMountDir + "/tls.crt"
	peerKeyFile       = peerCertMountDir + "/tls.key"
	peerTrustedCAFile = peerCertMountDir + "/ca.crt"
)

func defaultArgs(name, dnsDomain string, tlsEnabled bool) []string {
	scheme := clusterScheme(tlsEnabled)
	suffix := memberDNSSuffix(dnsDomain)
	args := make([]string, 0, 13)
	args = append(args,
		"--name=$(POD_NAME)",
		fmt.Sprintf("--listen-peer-urls=%s://0.0.0.0:2380", scheme),
		fmt.Sprintf("--listen-client-urls=%s://0.0.0.0:2379", scheme),
		fmt.Sprintf("--initial-advertise-peer-urls=%s://$(POD_NAME).%s.$(POD_NAMESPACE).%s:2380", scheme, name, suffix),
		fmt.Sprintf("--advertise-client-urls=%s://$(POD_NAME).%s.$(POD_NAMESPACE).%s:2379", scheme, name, suffix),
	)
	if !tlsEnabled {
		return args
	}
	return append(args,
		"--cert-file="+serverCertFile,
		"--key-file="+serverKeyFile,
		"--trusted-ca-file="+serverTrustedCAFile,
		"--client-cert-auth=true",
		"--peer-cert-file="+peerCertFile,
		"--peer-key-file="+peerKeyFile,
		"--peer-trusted-ca-file="+peerTrustedCAFile,
		"--peer-client-cert-auth=true",
	)
}

const (
	HashMetadataKey = "operator.etcd.io/spec-hash"
)

// buildMemberPod constructs the Pod object for a single EtcdMember using the
// authoritative topology selected by its lifecycle reconciliation.
func buildMemberPod(
	ec *ecv1alpha1.EtcdCluster,
	member *ecv1alpha1.EtcdMember,
	dnsDomain string,
	initialClusterState etcdClusterState,
	initialCluster string,
	scheme *runtime.Scheme,
) (*corev1.Pod, error) {
	podName := memberPodName(ec.Name, member.Spec.Ordinal)
	// Start with custom labels then overwrite with the mandatory defaults so
	// that the headless-service selector is always satisfied.
	labels := make(map[string]string)
	if ec.Spec.PodTemplate != nil && ec.Spec.PodTemplate.Metadata != nil {
		maps.Copy(labels, ec.Spec.PodTemplate.Metadata.Labels)
	}
	maps.Copy(labels, clusterNameLabels(ec.Name))

	// Apply annotations from EtcdCluster and add additional annnotations required by etcd operator
	annotations := make(map[string]string)
	if ec.Spec.PodTemplate != nil && ec.Spec.PodTemplate.Metadata != nil &&
		len(ec.Spec.PodTemplate.Metadata.Annotations) > 0 {
		maps.Copy(annotations, ec.Spec.PodTemplate.Metadata.Annotations)
	}
	annotations[HashMetadataKey] = EtcdClusterHash(ec, dnsDomain)

	envVars := []corev1.EnvVar{
		{
			Name: "POD_NAME",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
			},
		},
		{
			Name: "POD_NAMESPACE",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
			},
		},
		{Name: "ETCD_INITIAL_CLUSTER_STATE", Value: string(initialClusterState)},
		{Name: "ETCD_INITIAL_CLUSTER", Value: initialCluster},
		{Name: "ETCD_DATA_DIR", Value: etcdDataDir},
	}

	container := corev1.Container{
		Name:    "etcd",
		Image:   fmt.Sprintf("%s:%s", ec.Spec.ImageRegistry, member.Spec.Version),
		Command: []string{"/usr/local/bin/etcd"},
		Args:    createArgs(ec.Name, ec.Spec.EtcdOptions, dnsDomain, clusterTLSEnabled(ec)),
		Env:     envVars,
		Ports: []corev1.ContainerPort{
			{Name: "client", ContainerPort: 2379},
			{Name: "peer", ContainerPort: 2380},
		},
	}

	podSpec := corev1.PodSpec{
		Hostname:   podName,
		Subdomain:  ec.Name,
		Containers: []corev1.Container{container},
	}

	// Pod scheduling customisation.
	if ec.Spec.PodTemplate != nil && ec.Spec.PodTemplate.Spec != nil {
		podSpec.Affinity = ec.Spec.PodTemplate.Spec.Affinity
		podSpec.NodeSelector = ec.Spec.PodTemplate.Spec.NodeSelector
		podSpec.Tolerations = ec.Spec.PodTemplate.Spec.Tolerations

		// Container-level customization: CPU/memory on the etcd container.
		if ec.Spec.PodTemplate.Spec.Resources != nil {
			requests := ec.Spec.PodTemplate.Spec.Resources.Requests
			podSpec.Containers[0].Resources = corev1.ResourceRequirements{
				Requests: requests.DeepCopy(),
				Limits:   requests.DeepCopy(),
			}
		}
	}

	// Persistent storage volumes.
	if ec.Spec.StorageSpec != nil {
		volumeMount := corev1.VolumeMount{
			Name:      volumeName,
			MountPath: etcdDataDir,
		}

		switch ec.Spec.StorageSpec.AccessModes {
		case corev1.ReadWriteMany:
			// All pods share a single pre-existing PVC, so each member gets
			// its own subdirectory (keyed by its own Pod name) within it —
			// otherwise every member would write its data directory on top
			// of the others'.
			volumeMount.SubPath = podName
			podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
				Name: volumeName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: ec.Spec.StorageSpec.PVCName,
					},
				},
			})
		default: // ReadWriteOnce
			podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
				Name: volumeName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: pvcNameForMember(podName),
					},
				},
			})
		}

		podSpec.Containers[0].VolumeMounts = []corev1.VolumeMount{volumeMount}
	}

	// setup TLS certificate volumes. Both the pod Volume and VolumeMount are
	// declared together so the etcd TLS args file paths resolve at runtime.
	if ec.Spec.TLS != nil {
		podSpec.Volumes = append(podSpec.Volumes,
			corev1.Volume{
				Name: "server-secret",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: getServerCertName(ec.Name)},
				},
			},
			corev1.Volume{
				Name: "peer-secret",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: getPeerCertName(ec.Name)},
				},
			},
		)

		etcdContainer := &podSpec.Containers[0]
		etcdContainer.VolumeMounts = append(etcdContainer.VolumeMounts,
			corev1.VolumeMount{
				Name:      "server-secret",
				MountPath: serverCertMountDir,
				ReadOnly:  true,
			},
			corev1.VolumeMount{
				Name:      "peer-secret",
				MountPath: peerCertMountDir,
				ReadOnly:  true,
			},
		)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   ec.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: podSpec,
	}
	if err := controllerutil.SetControllerReference(member, pod, scheme); err != nil {
		return nil, fmt.Errorf("setting EtcdMember owner on Pod %q: %w", podName, err)
	}
	return pod, nil
}

// createMemberPod creates a single etcd member Pod for the given EtcdMember
// and authoritative topology. Certificates and the member's PVC are
// idempotent prerequisites provisioned earlier by reconcileProvisioning. It
// does not wait for the Pod to become ready; the caller requeues until live
// etcd health converges.
func createMemberPod(
	ctx context.Context,
	logger logr.Logger,
	c client.Client,
	ec *ecv1alpha1.EtcdCluster,
	member *ecv1alpha1.EtcdMember,
	dnsDomain string,
	initialClusterState etcdClusterState,
	initialCluster string,
	scheme *runtime.Scheme,
) error {
	podName := memberPodName(ec.Name, member.Spec.Ordinal)

	pod, err := buildMemberPod(ec, member, dnsDomain, initialClusterState, initialCluster, scheme)
	if err != nil {
		return err
	}

	logger.Info("Creating member pod", "name", podName, "ordinal", member.Spec.Ordinal, "state", initialClusterState, "initialCluster", initialCluster)
	return c.Create(ctx, pod)
}
