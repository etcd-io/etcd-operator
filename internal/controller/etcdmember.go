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

package controller

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ecv1alpha1 "go.etcd.io/etcd-operator/api/v1alpha1"
	"go.etcd.io/etcd-operator/internal/etcdutils"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// memberCleanupFinalizer is added to every EtcdMember at creation time so the
// Terminating leave-sequence (design doc §4.6, wired up in M3) can run before
// the object is actually removed, whether the deletion came from a
// controller-initiated scale-in or a human operator deleting it directly.
const memberCleanupFinalizer = "operator.etcd.io/member-cleanup"

// reconcileEtcdMember is the shared lifecycle entry point for every normal
// provisioning attempt and its interruption recovery. Future lifecycle
// phases attach focused handlers here without moving provisioning back into
// scaleCluster or dispatch.
//
// Every exit path also refreshes the member's observed status, deferred so it
// runs once the branch's mutations have landed — see refreshMemberStatus.
func (r *EtcdClusterReconciler) reconcileEtcdMember(
	ctx context.Context,
	state *reconcileState,
	member *ecv1alpha1.EtcdMember,
) (ctrl.Result, error) {
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(LogKeyMember, member.Name))
	log.FromContext(ctx).Info("Reconciling an EtcdMember", "spec", member.Spec)

	defer func() {
		if member.DeletionTimestamp == nil {
			if err := r.refreshMemberStatus(ctx, state, member); err != nil {
				log.FromContext(ctx).Error(err, "failed to refresh EtcdMember status")
			}
		}
	}()

	switch member.Status.Phase {
	// Creating the EtcdMember object and writing its status Phase are two
	// separate calls in createEtcdMember. If the operator crashes in between,
	// the object survives with an empty Phase, which must resume provisioning.
	case "", ecv1alpha1.EtcdMemberPending, ecv1alpha1.EtcdMemberProvisioning:
		return r.reconcileProvisioning(ctx, state, member)
	// Terminating (§4.6): DeletionTimestamp got set the same way regardless
	// of why — scale-in's plain Delete or a human deleting the member
	// directly — and dispatch wrote the Phase before entering here. Clean up
	// the membership and owned resources, end by
	// releasing the finalizer so Kubernetes can finish the deletion.
	case ecv1alpha1.EtcdMemberTerminating:
		return r.cleanupEtcdMember(ctx, state, member)
	case ecv1alpha1.EtcdMemberReplacing:
		return r.replaceEtcdMember(ctx, state, member)
	case ecv1alpha1.EtcdMemberRecreating:
		return r.reconcileRecreating(ctx, state, member)
	default:
		return ctrl.Result{}, nil
	}
}

// markMemberReplacing persists the replacement intent before cleanup starts.
// Resetting the count gives the replacement a fresh provisioning retry budget.
//
//nolint:unused // The shared recovery ladder will call this when #472 is implemented.
func (r *EtcdClusterReconciler) markMemberReplacing(ctx context.Context, member *ecv1alpha1.EtcdMember) error {
	return r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.Phase = ecv1alpha1.EtcdMemberReplacing
		status.RecreateCount = 0
	})
}

// markMemberRecreating persists Phase=Recreating on a member whose Pod has to
// be rebuilt, if not already written. Idempotent across repeated dispatch
// attempts.
func (r *EtcdClusterReconciler) markMemberRecreating(ctx context.Context, member *ecv1alpha1.EtcdMember) error {
	if member.Status.Phase == ecv1alpha1.EtcdMemberRecreating {
		return nil
	}
	return r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.Phase = ecv1alpha1.EtcdMemberRecreating
	})
}

// markMemberReady transitions the member to Phase=Ready and resets RecreateCount
// to zero. It is called once a member's Pod is confirmed healthy and running the
// expected version, signalling that it has fully rejoined the cluster.
func (r *EtcdClusterReconciler) markMemberReady(ctx context.Context, member *ecv1alpha1.EtcdMember) error {
	return r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.Phase = ecv1alpha1.EtcdMemberReady
		status.RecreateCount = 0
	})
}

// replaceEtcdMember cleans up the old member and waits for its Pod and PVC
// to disappear before rejoining through the existing provisioning workflow.
func (r *EtcdClusterReconciler) replaceEtcdMember(ctx context.Context, state *reconcileState, member *ecv1alpha1.EtcdMember) (ctrl.Result, error) {
	if _, err := r.cleanupEtcdMember(ctx, state, member); err != nil {
		return ctrl.Result{}, err
	}

	// Both Pod and PVC must be deleted before provisioning new ones.
	resources := []client.Object{
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: member.Name, Namespace: member.Namespace}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcNameForMember(member.Name), Namespace: member.Namespace}},
	}
	for _, resource := range resources {
		if err := r.Get(ctx, client.ObjectKeyFromObject(resource), resource); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return ctrl.Result{}, fmt.Errorf("checking resource %q for replacing EtcdMember %q: %w", resource.GetName(), member.Name, err)
		}
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	if err := r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.Phase = ecv1alpha1.EtcdMemberProvisioning
	}); err != nil {
		return ctrl.Result{}, err
	}
	// Joining must use a fresh membership snapshot on the next reconcile.
	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

// markMemberTerminating persists Phase=Terminating on a member whose
// deletion has started, if not already written. Idempotent across repeated
// dispatch attempts.
func (r *EtcdClusterReconciler) markMemberTerminating(ctx context.Context, member *ecv1alpha1.EtcdMember) error {
	if member.Status.Phase == ecv1alpha1.EtcdMemberTerminating {
		return nil
	}
	return r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.Phase = ecv1alpha1.EtcdMemberTerminating
	})
}

// cleanupEtcdMember is the §4.6 leave for one member: remove it from etcd's
// live membership, disarm its alarms, and delete its owned Pod and PVC.
// Only the Terminating case removes the memberCleanupFinalizer
// so Kubernetes can finish the deletion.
// Membership and resource cleanup are no-ops once done, so re-entering after
// an interruption (operator restart, transient etcd error) resumes harmlessly.
// Alarm cleanup currently requires the pre-removal membership snapshot;
// retrying it across reconciles needs the removed ID to be retained separately.
//
// Leadership transfer is intentionally not done here. When etcd's own
// MemberRemove drops this member from the cluster's Membership, the
// member's etcd server is shut down gracefully by the cluster on its
// own, and that graceful shutdown actively hands leadership to a
// remaining peer before it stops — so the implicit transfer is fast
// enough for the simple case. This does not, however, let us pick a
// specific transferee or surface a transfer failure as a distinct
// status; both are reasons §4.6 step 1 calls for an explicit,
// best-effort MoveLeader ahead of RemoveMember, which should be added
// in a follow-up (failure must not stop the sequence).
func (r *EtcdClusterReconciler) cleanupEtcdMember(ctx context.Context, s *reconcileState, member *ecv1alpha1.EtcdMember) (ctrl.Result, error) {
	if err := removeEtcdNode(s, member); err != nil {
		return ctrl.Result{}, err
	}

	// TODO: interrupted here leaves the member's alarms armed — the next pass
	// has no member ID to look them up by. See cleanupEtcdMember docstring.
	if err := disarmForEtcdMember(s, member); err != nil {
		return ctrl.Result{}, err
	}

	podDeleted, err := r.deleteMemberPod(ctx, member, s.pods)
	if err != nil {
		return ctrl.Result{}, err
	}
	if podDeleted {
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	if _, err := r.deleteMemberPVC(ctx, member); err != nil {
		return ctrl.Result{}, err
	}

	if member.Status.Phase == ecv1alpha1.EtcdMemberTerminating {
		if err := r.clearMemberFinalizer(ctx, member); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

// removeEtcdNode removes the member from etcd's live membership, correlating
// it against the reconcile snapshot's MemberList with findEtcdNodeForEtcdMember
// (never Status.MemberID). No-op when the membership snapshot is absent (etcd
// unreachable — the #463 recovery path) or when the member no longer appears
// in the membership (already removed).
func removeEtcdNode(s *reconcileState, member *ecv1alpha1.EtcdMember) error {
	if s.memberListResp == nil {
		return fmt.Errorf("etcd cluster is highly likely unhealthy due to an empty MemberList response")
	}

	etcdNode := findEtcdNodeForEtcdMember(s, member)
	if etcdNode == nil {
		return nil // already removed from the membership
	}

	endpoints := clientEndpointsFromPods(s.cluster.Name, s.cluster.Namespace, s.dnsDomain, s.pods, clusterTLSEnabled(s.cluster))
	cfg := etcdutils.ClientConfig{Endpoints: endpoints, TLS: s.tlsConfig}
	if err := etcdutils.RemoveMember(cfg, etcdNode.ID); err != nil {
		return fmt.Errorf("failed to remove the etcd node for EtcdMember %q: %w", member.Name, err)
	}
	return nil
}

// disarmForEtcdMember disarms the member's alarms from the reconcile snapshot.
func disarmForEtcdMember(s *reconcileState, member *ecv1alpha1.EtcdMember) error {
	var alarms []*etcdserverpb.AlarmMember
	if etcdNode := findEtcdNodeForEtcdMember(s, member); etcdNode != nil && s.health != nil {
		for _, alarm := range s.health.Alarms {
			if alarm.MemberID == etcdNode.ID {
				alarms = append(alarms, alarm)
			}
		}
	}
	if len(alarms) > 0 {
		endpoints := clientEndpointsFromPods(s.cluster.Name, s.cluster.Namespace, s.dnsDomain, s.pods, clusterTLSEnabled(s.cluster))
		cfg := etcdutils.ClientConfig{Endpoints: endpoints, TLS: s.tlsConfig}
		if err := etcdutils.AlarmDisarm(cfg, alarms); err != nil {
			return fmt.Errorf("failed to disarm alarms for EtcdMember %q: %w", member.Name, err)
		}
	}
	return nil
}

// handleCorruptAlarm handles CORRUPT alarm if any with three steps:
// 1. mark the corrupted member as replacing
// 2. remove the etcd member from the cluster
// 3. disarming the CORRUPT alarm
func (r *EtcdClusterReconciler) handleCorruptAlarm(ctx context.Context, s *reconcileState) (ctrl.Result, error) {
	if s.health == nil {
		return ctrl.Result{}, nil
	}

	i := slices.IndexFunc(s.health.Alarms, func(a *etcdserverpb.AlarmMember) bool {
		return a.Alarm == etcdserverpb.AlarmType_CORRUPT
	})
	if i < 0 {
		return ctrl.Result{}, nil
	}
	alarm := s.health.Alarms[i]
	logger := log.FromContext(ctx).WithValues(LogKeyMemberID, etcdutils.MemberIDHex(alarm.MemberID))
	logger.Info("CORRUPT alarm found")
	if alarm.MemberID == 0 {
		// The only case that etcd may raise a CORRUPT alarm with 0 MemberID
		// is when there is no quorum and hashes mismatch detected. But if
		// there is no quorum, the `AlarmList` call won't be successful. So
		// it should never run into this situation.
		return ctrl.Result{}, fmt.Errorf("CORRUPT alarm detected, but the MemberID is 0")
	}

	if s.memberListResp == nil {
		return ctrl.Result{}, fmt.Errorf("cannot handle the CORRUPT alarm of etcd member %x without a MemberList response", alarm.MemberID)
	}
	member := findEtcdMemberForEtcdNodeID(s, alarm.MemberID)
	// An EtcdMember always exists while its etcd node is in the membership, so a nil member
	// means the node has already been removed, e.g. by a crash before the disarm; skip straight to the disarm.
	if member != nil {
		// Replacing is persisted before the removal so an interruption can't strand a removed member as Ready.
		if member.Status.Phase != ecv1alpha1.EtcdMemberReplacing {
			logger.Info("replacing a corrupted EtcdMember", LogKeyMember, member.Name)
			if err := r.markMemberReplacing(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
		}
		logger.Info("Removing etcd member for handling CORRUPT alarm", LogKeyMember, member.Name)
		if err := removeEtcdNode(s, member); err != nil {
			return ctrl.Result{}, err
		}

		// gofail: var corruptAlarmAfterMemberRemove struct{}
	} else if j := slices.IndexFunc(s.members, func(m ecv1alpha1.EtcdMember) bool {
		return m.Status.MemberID == etcdutils.MemberIDHex(alarm.MemberID)
	}); j >= 0 {
		// Once the node is removed, only the retained Status.MemberID still names its EtcdMember.
		member = &s.members[j]
	}

	logger.Info("Disarming the CORRUPT alarm")
	// The removed member has stopped, so its endpoint can't serve any requests.
	pods := slices.DeleteFunc(slices.Clone(s.pods), func(p *corev1.Pod) bool { return member != nil && p.Name == member.Name })
	endpoints := clientEndpointsFromPods(s.cluster.Name, s.cluster.Namespace, s.dnsDomain, pods, clusterTLSEnabled(s.cluster))
	cfg := etcdutils.ClientConfig{Endpoints: endpoints, TLS: s.tlsConfig}
	if err := etcdutils.AlarmDisarm(cfg, []*etcdserverpb.AlarmMember{alarm}); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to disarm the CORRUPT alarm of etcd member %x: %w", alarm.MemberID, err)
	}
	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

// deleteMemberPod deletes the member's Pod from the reconcile snapshot. It
// reports whether the delete request succeeded. An absent Pod is a no-op.
func (r *EtcdClusterReconciler) deleteMemberPod(
	ctx context.Context,
	member *ecv1alpha1.EtcdMember,
	pods []*corev1.Pod,
) (bool, error) {
	podName := member.Name
	for _, pod := range pods {
		if pod.Name != podName {
			continue
		}
		if err := r.Delete(ctx, pod); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, fmt.Errorf("failed to delete Pod for EtcdMember %q: %w", member.Name, err)
		}
		return true, nil
	}
	return false, nil
}

// deleteMemberPVC deletes the member's PVC by its deterministic name. It
// reports whether the delete request succeeded. An absent PVC is a no-op.
func (r *EtcdClusterReconciler) deleteMemberPVC(ctx context.Context, member *ecv1alpha1.EtcdMember) (bool, error) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      pvcNameForMember(member.Name),
		Namespace: member.Namespace,
	}}
	if err := r.Delete(ctx, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to delete PVC %q for EtcdMember %q: %w", pvc.Name, member.Name, err)
	}
	return true, nil
}

// reconcileProvisioning establishes the durable write-before-mutate phase
// boundary and drives normal provisioning as a linear sequence of idempotent
// steps: prerequisites (certificates, PVC), membership registration, Pod
// creation, and health convergence. Ordinal 0 with no live membership is the
// bootstrap voter branch; every other unregistered peer is added as a
// learner.
func (r *EtcdClusterReconciler) reconcileProvisioning(
	ctx context.Context,
	state *reconcileState,
	member *ecv1alpha1.EtcdMember,
) (ctrl.Result, error) {
	// 1. Phase boundary (write-before-mutate): persist Phase=Provisioning
	// before any membership or Pod mutation. On first entry stop here and
	// requeue, so a crash right after this write resumes provisioning instead
	// of restarting it.
	enteringProvisioning := member.Status.Phase == "" || member.Status.Phase == ecv1alpha1.EtcdMemberPending
	if enteringProvisioning {
		if err := r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
			status.Phase = ecv1alpha1.EtcdMemberProvisioning
		}); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 2. Idempotent prerequisite: the shared TLS certificates must exist
	// before the member's Pod mounts them.
	if err := r.provisionCertificates(ctx, state); err != nil {
		return ctrl.Result{}, err
	}

	// 3. Idempotent prerequisite: the member's own PVC for ReadWriteOnce
	// storage.
	if err := r.provisionPVC(ctx, state, member); err != nil {
		return ctrl.Result{}, err
	}

	// 4. Initial state and membership registration. Bootstrap — ordinal 0
	// with no live membership — starts the very first voter for the brand-new cluster; this is the only
	// path that starts etcd with cluster-state=new. Every other unregistered
	// peer is added as a learner (etcd admits only one learner at a time, so
	// wait while another learner is still joining). Reaching this again after
	// a crash between MemberAdd and Pod creation is expected — the add is
	// idempotent here because registration is checked against live state.
	bootstrap := member.Spec.Ordinal == 0 &&
		(state.memberListResp == nil || len(state.memberListResp.Members) == 0)

	if !bootstrap {
		if etcdNode := findEtcdNodeForEtcdMember(state, member); etcdNode == nil {
			if err := r.addLearner(ctx, state, member); err != nil {
				return ctrl.Result{}, err
			}
			// addLearner updated the membership of etcd cluster, so
			// we need to refresh the reconcileState by requeuing the request.
			return ctrl.Result{RequeueAfter: requeueDuration}, nil
		}
	}

	// 5. Pod creation: the member is registered (or is the bootstrap voter)
	// but its Pod is absent (interrupted run, or the Pod was deleted
	// mid-provisioning). Render ETCD_INITIAL_CLUSTER from the authoritative
	// topology, create the Pod, and requeue to give it enough time to
	// start.
	if pod := findPodForEtcdMember(state, member); pod == nil {
		if err := r.createPodForEtcdMember(ctx, state, member, bootstrap); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 6. Convergence: wait until this member's endpoint reports healthy.
	health, err := findHealthStatusForEtcdMember(state, member)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !health.Health {
		// TODO(#472): once a common recovery ladder exists, replace the
		// member once RecreateCount has reached its limit; otherwise
		// recreate the Pod and increment RecreateCount.
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 7. Promotion: if the member is still a learner, wait until the leader
	// considers it caught up, then promote it to a voting member.
	etcdNode := findEtcdNodeForEtcdMember(state, member)
	if etcdNode == nil {
		return ctrl.Result{}, fmt.Errorf("live etcd node for EtcdMember %q is not mapped", member.Name)
	}
	if etcdNode.IsLearner {
		if res, err := r.promoteLearnerForEtcdMember(ctx, state, member, etcdNode); err != nil || !res.IsZero() {
			return res, err
		}
	}

	// 8. Completion: healthy voting member — mark it Ready.
	log.FromContext(ctx).Info("Marking EtcdMember Ready")
	if err := r.markMemberReady(ctx, member); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

const (
	// podStartTimeout is the maximum time a Pod is allowed to be running but not
	// Ready before the reconciler treats it as timed out and replaces it.
	// TODO: consider exposing this as a configurable field in a future release.
	podStartTimeout = 30 * time.Second
	// maxRecreates is the maximum number of consecutive Pod recreations attempted
	// before the reconciler gives up and escalates the member to Phase=EtcdMemberReplacing
	// TODO: consider exposing this as a configurable field in a future release.
	maxRecreates = 3
)

// reconcileRecreating drives the Recreating lifecycle phase for a member whose
// Pod needs to be recreated (e.g. after an upgrade or self-healing). It follows
// the Recreating case in reconcile_member_v0.3.0.png
func (r *EtcdClusterReconciler) reconcileRecreating(
	ctx context.Context,
	state *reconcileState,
	member *ecv1alpha1.EtcdMember,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	memberPod := findPodForEtcdMember(state, member)

	// 1. If pod is in the middle of deletion, requeue the request
	if memberPod != nil && memberPod.DeletionTimestamp != nil {
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 2. If pod does not exist
	if memberPod == nil {
		// mark Phase=Replacing if RecreateCount >= maxRecreates;
		if member.Status.RecreateCount >= maxRecreates {
			logger.Info("[Recreating] RecreateCount exhausted, escalating to Replacing", "recreateCount", member.Status.RecreateCount)
			if err := r.markMemberReplacing(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: requeueDuration}, nil
		}

		// create new pod if RecreateCount < maxRecreates
		logger.Info("[Recreating] creating new pod")
		if err := r.createPodForEtcdMember(ctx, state, member, false); err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 3. Member health check.
	health, err := findHealthStatusForEtcdMember(state, member)
	if err != nil {
		// Health data unavailable (e.g. member list empty mid-upgrade) — requeue.
		logger.Info("[Recreating] health status unavailable, requeueing", "error", err)
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 4. Node is healthy and conditions(configs, version) are all met, set Phase=Ready
	configMatches := memberPod.Annotations[HashMetadataKey] ==
		EtcdClusterHash(state.cluster, state.dnsDomain)
	expectedImage := fmt.Sprintf("%s:%s", state.cluster.Spec.ImageRegistry, member.Spec.Version)
	onTargetVersion := memberPod.Spec.Containers[0].Image == expectedImage

	if health.Health && configMatches && onTargetVersion {
		logger.Info("[Recreating] member is healthy on target version, marking Ready")
		if err := r.markMemberReady(ctx, member); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}

	// 5. If Node is not healthy
	if !health.Health {
		timedOut := time.Since(memberPod.CreationTimestamp.Time) > podStartTimeout

		if !timedOut {
			// Pod is still starting up — give it more time.
			logger.Info("[Recreating] pod not yet timed out, requeueing", LogKeyPod, memberPod.Name, "elapsed", time.Since(memberPod.CreationTimestamp.Time), "timeout", podStartTimeout)
			return ctrl.Result{RequeueAfter: requeueDuration}, nil
		}
		// Pod has timed out
		logger.Info("[Recreating] pod timed out", LogKeyPod, memberPod.Name)

		// if RecreateCount >=3, set Phase=Replacing
		if member.Status.RecreateCount >= maxRecreates {
			logger.Info("[Recreating] RecreateCount exhausted, escalating to Replacing", "recreateCount", member.Status.RecreateCount)
			if err := r.markMemberReplacing(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: requeueDuration}, nil
		}
	}

	// 5. Best-effort: transfer leadership away to avoid an unnecessary election.
	if health.Status != nil && health.Status.Leader == health.Status.Header.MemberId {
		if err := r.transferLeader(ctx, state, member); err != nil {
			logger.Error(err, "[Recreating] leader transfer failed")
		}
	}

	// 6. Delete the pod — reason depends on which condition triggered this path.
	var deleteReason string
	var extraFields []any

	if !health.Health {
		deleteReason = "[Recreating] deleting pod: unhealthy and timed out"
		extraFields = []any{"elapsed", time.Since(memberPod.CreationTimestamp.Time), "timeout", podStartTimeout}
	} else if !onTargetVersion {
		deleteReason = "[Recreating] deleting pod: healthy but running outdated image"
		extraFields = []any{"currentImage", memberPod.Spec.Containers[0].Image, "targetImage", expectedImage}
	} else if !configMatches {
		deleteReason = "[Recreating] deleting pod: healthy but config hash mismatch"
		extraFields = []any{"podConfigHash", memberPod.Annotations[HashMetadataKey], "expectedConfigHash", EtcdClusterHash(state.cluster, state.dnsDomain)}
	} else {
		deleteReason = "[Recreating] deleting pod"
	}

	logger.Info(deleteReason, append([]any{LogKeyPod, memberPod.Name}, extraFields...)...)
	if err := r.Delete(ctx, memberPod); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueDuration}, nil
}

// transferLeader picks the lowest-ordinal healthy etcd member (other than
// the given member) and moves leadership to it. It is a best-effort
// operation: if no healthy target is found, or there are no live client
// endpoints, it is a no-op.
func (r *EtcdClusterReconciler) transferLeader(ctx context.Context, state *reconcileState, member *ecv1alpha1.EtcdMember) error {
	endpoints := clientEndpointsFromPods(state.cluster.Name, state.cluster.Namespace, state.dnsDomain, state.pods, clusterTLSEnabled(state.cluster))
	if len(endpoints) == 0 {
		return nil
	}

	var targetID uint64
	var targetName string
	for i := range state.members {
		other := &state.members[i]
		if other.Name == member.Name {
			continue
		}
		health, err := findHealthStatusForEtcdMember(state, other)
		if err != nil || !health.Health {
			continue
		}
		if node := findEtcdNodeForEtcdMember(state, other); node != nil {
			targetID = node.ID
			targetName = other.Name
			break
		}
	}
	if targetID == 0 {
		return nil
	}

	log.FromContext(ctx).Info("transferring leadership",
		"transferTargetID", etcdutils.MemberIDHex(targetID),
		"transferTargetName", targetName,
	)
	return etcdutils.MoveLeader(etcdutils.ClientConfig{Endpoints: endpoints, TLS: state.tlsConfig}, targetID)
}

// provisionCertificates ensures the cluster's shared server/peer TLS
// certificates exist before a member's Pod mounts them. Idempotent.
func (r *EtcdClusterReconciler) provisionCertificates(ctx context.Context, state *reconcileState) error {
	if err := applyEtcdMemberCerts(ctx, state.cluster, r.ServiceDNSDomain, r.Client); err != nil {
		return fmt.Errorf("provisioning certificates for EtcdCluster %q: %w", state.cluster.Name, err)
	}
	return nil
}

// provisionPVC ensures the member's own PVC exists. A per-member PVC is only
// needed for ReadWriteOnce storage; clusters without a storage spec or with
// ReadWriteMany storage skip it. Idempotent.
func (r *EtcdClusterReconciler) provisionPVC(ctx context.Context, state *reconcileState, member *ecv1alpha1.EtcdMember) error {
	cluster := state.cluster

	// ReadWriteMany is assumed to be statically provisioned (e.g. a shared
	// NFS-backed PVC) and managed outside the operator, so no per-member PVC
	// is created for it.
	if cluster.Spec.StorageSpec == nil || cluster.Spec.StorageSpec.AccessModes == corev1.ReadWriteMany {
		return nil
	}
	podName := memberPodName(cluster.Name, member.Spec.Ordinal)
	if err := createPVCForMember(ctx, r.Client, cluster, member, podName, r.Scheme); err != nil {
		return fmt.Errorf("provisioning PVC for EtcdMember %q: %w", member.Name, err)
	}
	return nil
}

// addLearner registers the member in the live etcd membership as a learner.
// The member's Pod is created in a later pass that renders
// ETCD_INITIAL_CLUSTER from a fresh membership snapshot.
func (r *EtcdClusterReconciler) addLearner(ctx context.Context, state *reconcileState, member *ecv1alpha1.EtcdMember) error {
	endpoints := clientEndpointsFromPods(state.cluster.Name, state.cluster.Namespace, state.dnsDomain, state.pods, clusterTLSEnabled(state.cluster))
	if len(endpoints) == 0 {
		return fmt.Errorf("cannot add learner for EtcdMember %q: no live client endpoints", member.Name)
	}

	_, peerURL := peerEndpointForOrdinalIndex(state.cluster, state.dnsDomain, member.Spec.Ordinal)
	log.FromContext(ctx).Info("Adding learner for EtcdMember", "peerURL", peerURL)
	if _, err := etcdutils.AddMember(etcdutils.ClientConfig{Endpoints: endpoints, TLS: state.tlsConfig}, []string{peerURL}, true); err != nil {
		return fmt.Errorf("failed to add learner for EtcdMember %q: %w", member.Name, err)
	}

	return nil
}

// promoteLearnerForEtcdMember promotes the member's learner to a voting
// member. A failed promotion is logged and retried on a later pass; the
// absence of live client endpoints is an error because no endpoint exists to
// reach the membership at all.
func (r *EtcdClusterReconciler) promoteLearnerForEtcdMember(
	ctx context.Context,
	state *reconcileState,
	member *ecv1alpha1.EtcdMember,
	etcdNode *etcdserverpb.Member,
) (ctrl.Result, error) {
	endpoints := clientEndpointsFromPods(
		state.cluster.Name,
		state.cluster.Namespace,
		state.dnsDomain,
		state.pods,
		clusterTLSEnabled(state.cluster),
	)
	if len(endpoints) == 0 {
		return ctrl.Result{}, fmt.Errorf("promoting learner for EtcdMember %q: no live client endpoints", member.Name)
	}
	log.FromContext(ctx).Info("Promoting learner for EtcdMember")
	if err := etcdutils.PromoteLearner(
		etcdutils.ClientConfig{Endpoints: endpoints, TLS: state.tlsConfig},
		etcdNode.ID,
	); err != nil {
		log.FromContext(ctx).Error(err, "failed to promote learner for EtcdMember")
		return ctrl.Result{RequeueAfter: requeueDuration}, nil
	}
	return ctrl.Result{}, nil
}

// createPodForEtcdMember creates the Pod for a member that is already
// registered (or is the bootstrap voter): the initial cluster state is new
// only for bootstrap, ETCD_INITIAL_CLUSTER is rendered from the authoritative
// topology, and the Pod is created if absent. Idempotent.
func (r *EtcdClusterReconciler) createPodForEtcdMember(
	ctx context.Context,
	state *reconcileState,
	member *ecv1alpha1.EtcdMember,
	bootstrap bool,
) error {
	if findPodForEtcdMember(state, member) != nil {
		return nil
	}

	initialClusterState := etcdClusterStateExisting
	if bootstrap {
		initialClusterState = etcdClusterStateNew
	}

	if err := createMemberPod(
		ctx,
		log.FromContext(ctx),
		r.Client,
		state.cluster,
		member,
		state.dnsDomain,
		initialClusterState,
		initialClusterForPod(state, member, bootstrap),
		r.Scheme,
	); err != nil {
		return fmt.Errorf("creating Pod for EtcdMember %q: %w", member.Name, err)
	}

	if err := r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.RecreateCount++
	}); err != nil {
		return err
	}
	return nil
}

// refreshMemberStatus observes the member via one etcd Status call and writes
// the result to EtcdMember.Status. Deferred from reconcileEtcdMember so the
// probe reflects any mutation this pass just made; a failed refresh is
// logged, not propagated.
func (r *EtcdClusterReconciler) refreshMemberStatus(ctx context.Context, s *reconcileState, member *ecv1alpha1.EtcdMember) error {
	logger := log.FromContext(ctx)

	endpoint := clientEndpointForOrdinal(s.cluster.Name, s.cluster.Namespace, s.dnsDomain, member.Spec.Ordinal, clusterTLSEnabled(s.cluster))
	probes, err := etcdutils.MemberHealth(etcdutils.ClientConfig{
		Endpoints: []string{endpoint},
		Names:     []string{member.Name},
		TLS:       s.tlsConfig,
	})
	if err != nil {
		logger.Error(err, "failed to fetch health info of member", LogKeyEndpoint, endpoint)
		return nil
	}
	if len(probes) == 0 {
		logger.Info("failed to fetch health info of member", LogKeyEndpoint, endpoint)
		return nil
	}

	ep := probes[0]
	err = r.updateEtcdMemberStatus(ctx, member, func(status *ecv1alpha1.EtcdMemberStatus) {
		status.MemberName = member.Name
		status.IsHealthy = ep.Health

		// On probe failure ep.Status is nil
		if ep.Status == nil || ep.Status.Header == nil {
			return
		}
		// The MemberID is needed to disarm leftovers.
		// Same hex encoding as EtcdCluster.Status.Members[].ID.
		status.MemberID = etcdutils.MemberIDHex(ep.Status.Header.MemberId)
		status.CurrentVersion = ep.Status.Version
		status.IsLearner = ep.Status.IsLearner
		status.IsLeader = ep.Status.Leader == ep.Status.Header.MemberId
	})
	if err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to update EtcdMember status")
	}
	// NotFound is a tolerable race (e.g. finalizer cleared elsewhere); don't log it.
	return err
}

// initialClusterForPod renders ETCD_INITIAL_CLUSTER for the member's Pod: a
// self-contained one-member string for bootstrap, otherwise the cluster
// membership rendered from the cluster's EtcdMembers.
func initialClusterForPod(state *reconcileState, member *ecv1alpha1.EtcdMember, bootstrap bool) string {
	if bootstrap {
		name, peerURL := peerEndpointForOrdinalIndex(state.cluster, state.dnsDomain, member.Spec.Ordinal)
		return fmt.Sprintf("%s=%s", name, peerURL)
	}
	return renderInitialCluster(state.cluster, state.dnsDomain, state.members)
}

// findPodForEtcdMember looks up the member's Pod in the reconcile snapshot:
// Pods are listed once per reconcile, so a nil result means the Pod was
// absent at snapshot time.
func findPodForEtcdMember(state *reconcileState, member *ecv1alpha1.EtcdMember) *corev1.Pod {
	podName := memberPodName(state.cluster.Name, member.Spec.Ordinal)
	for _, p := range state.pods {
		if p.Name == podName {
			return p
		}
	}
	return nil
}

// updateEtcdMemberStatus applies a mutation to the latest persisted member
// status, retries optimistic-lock conflicts, and avoids unchanged writes.
func (r *EtcdClusterReconciler) updateEtcdMemberStatus(
	ctx context.Context,
	member *ecv1alpha1.EtcdMember,
	mutate func(*ecv1alpha1.EtcdMemberStatus),
) error {
	key := client.ObjectKeyFromObject(member)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &ecv1alpha1.EtcdMember{}
		if err := r.Get(ctx, key, current); err != nil {
			return err
		}

		desired := current.DeepCopy()
		mutate(&desired.Status)
		if equality.Semantic.DeepEqual(current.Status, desired.Status) {
			member.Status = desired.Status
			member.ResourceVersion = current.ResourceVersion
			return nil
		}

		if err := r.Status().Update(ctx, desired); err != nil {
			return err
		}
		member.Status = desired.Status
		member.ResourceVersion = desired.ResourceVersion
		return nil
	})
	if err != nil {
		return fmt.Errorf("updating status for EtcdMember %q: %w", key.String(), err)
	}
	return nil
}

// findEtcdNodeForEtcdMember correlates an EtcdMember resource with the
// current etcd membership by name: a live node matches when its etcd name —
// or, while a newly added node has not started and is still unnamed, the name
// encoded in its peer URL — equals the EtcdMember's name.
func findEtcdNodeForEtcdMember(state *reconcileState, member *ecv1alpha1.EtcdMember) *etcdserverpb.Member {
	if state.memberListResp == nil {
		return nil
	}

	for _, node := range state.memberListResp.Members {
		for _, peerURL := range node.PeerURLs {
			memberName := node.Name
			if memberName == "" {
				memberName = getMemberNameFromPeerURL(peerURL)
			}
			if memberName == member.Name {
				return node
			}
		}
	}

	return nil
}

// findEtcdMemberForEtcdNodeID returns the EtcdMember whose live etcd node has the given ID, or nil.
func findEtcdMemberForEtcdNodeID(state *reconcileState, id uint64) *ecv1alpha1.EtcdMember {
	for i := range state.members {
		if node := findEtcdNodeForEtcdMember(state, &state.members[i]); node != nil && node.ID == id {
			return &state.members[i]
		}
	}
	return nil
}

// pickNotReadyMember selects from the current live snapshot: a live learner
// mapped to its EtcdMember first, otherwise the lowest-ordinal member that
// isn't Ready yet. state.members is assumed sorted by ordinal, so the first
// match in the second pass is the lowest-ordinal one.
func pickNotReadyMember(
	state *reconcileState,
) *ecv1alpha1.EtcdMember {
	for i := range state.members {
		member := &state.members[i]
		if member.Status.Phase == ecv1alpha1.EtcdMemberReady {
			continue
		}
		if etcdNode := findEtcdNodeForEtcdMember(state, member); etcdNode != nil && etcdNode.IsLearner {
			return member
		}
	}
	for i := range state.members {
		member := &state.members[i]
		if member.Status.Phase != ecv1alpha1.EtcdMemberReady {
			return member
		}
	}
	return nil
}

// pickUnhealthyReadyMember returns the one Ready EtcdMember to start repairing
// (§4.9 item 6), or nil when every Ready member is fine. Two rows of §4.6's
// table qualify: its Pod is gone or already terminating (#560), or its Pod is
// there while the health refresh reports its etcd endpoint unhealthy. No entry
// in that report is not unhealthy — a refresh that failed outright surfaces as
// an unhealthy cluster, which dispatch weighs separately. Every other phase,
// and a member being deleted, already owns its Pod through the recovery
// ladder. The current leader is taken last, so §4.5's transfer is only needed
// when it is the only candidate; otherwise the lowest ordinal wins
// (state.members is assumed sorted by ordinal).
func pickUnhealthyReadyMember(state *reconcileState) *ecv1alpha1.EtcdMember {
	var leaderName string
	if state.health != nil {
		leaderName = findLeaderName(state.health.Members)
	}

	var leaderCandidate *ecv1alpha1.EtcdMember
	for i := range state.members {
		member := &state.members[i]
		if member.DeletionTimestamp != nil || member.Status.Phase != ecv1alpha1.EtcdMemberReady {
			continue
		}
		pod := findPodForEtcdMember(state, member)
		if pod != nil && pod.DeletionTimestamp == nil && !memberEndpointUnhealthy(state, member) {
			continue
		}
		if leaderName != "" && member.Name == leaderName {
			if leaderCandidate == nil {
				leaderCandidate = member
			}
			continue
		}
		return member
	}
	return leaderCandidate
}

// memberEndpointUnhealthy reports whether the latest health refresh explicitly
// found this member's etcd endpoint unhealthy. A member the report says
// nothing about is not reported unhealthy: that's missing evidence, not
// evidence of a problem.
func memberEndpointUnhealthy(state *reconcileState, member *ecv1alpha1.EtcdMember) bool {
	health, err := findHealthStatusForEtcdMember(state, member)
	return err == nil && !health.Health
}

// findLeaderName returns the pod name of the current etcd leader by scanning healthInfo
func findLeaderName(healthInfo map[string]etcdutils.EpHealth) string {
	for name, h := range healthInfo {
		if h.Status != nil && h.Status.Header.MemberId == h.Status.Leader {
			return name
		}
	}
	return ""
}

// pickMemberToUpgrade selects the next member to upgrade to targetVersion.
// It iterates from highest to lowest ordinal and prefers non-leader members first,
// leaving the leader member for last.
// Returns nil if all members are already at targetVersion.
func pickMemberToUpgrade(members []ecv1alpha1.EtcdMember, healthInfo map[string]etcdutils.EpHealth, targetVersion string) *ecv1alpha1.EtcdMember {
	// Resolve the leader's pod name once, outside the loop.
	leaderName := findLeaderName(healthInfo)

	var leaderCandidate *ecv1alpha1.EtcdMember

	// members is sorted in ascending ordinal order. Iterate in reverse (highest ordinal first).
	for i := len(members) - 1; i >= 0; i-- {
		m := &members[i]
		if m.Spec.Version == targetVersion {
			continue
		}
		if leaderName != "" && m.Name == leaderName {
			if leaderCandidate == nil {
				leaderCandidate = m
			}
			continue
		}
		return m
	}

	return leaderCandidate
}

// findHealthStatusForEtcdMember looks up the member's health entry in the
// reconcile snapshot by its deterministic Pod (= etcd member) name.
func findHealthStatusForEtcdMember(state *reconcileState, member *ecv1alpha1.EtcdMember) (*etcdutils.EpHealth, error) {
	memberName := memberPodName(state.cluster.Name, member.Spec.Ordinal)
	if state.health != nil {
		if memberHealthStatus, ok := state.health.Members[memberName]; ok {
			return &memberHealthStatus, nil
		}
		return nil, fmt.Errorf("health status is not found for member %s", memberName)
	}
	return nil, fmt.Errorf("cannot find the health status for member %s as the health report is empty", memberName)
}

// renderInitialCluster renders ETCD_INITIAL_CLUSTER from the cluster's
// EtcdMembers, assuming they are consistent with the live etcd membership.
// It never infers topology from an ordinal range.
func renderInitialCluster(cluster *ecv1alpha1.EtcdCluster, dnsDomain string, members []ecv1alpha1.EtcdMember) string {
	entries := make([]string, 0, len(members))
	for i := range members {
		name, peerURL := peerEndpointForOrdinalIndex(cluster, dnsDomain, members[i].Spec.Ordinal)
		entries = append(entries, fmt.Sprintf("%s=%s", name, peerURL))
	}

	sort.Strings(entries)
	return strings.Join(entries, ",")
}

// etcdMemberName returns the deterministic name for a member's EtcdMember
// object, matching today's Pod naming so both stay stable and human-readable.
func etcdMemberName(clusterName string, ordinal int) string {
	return fmt.Sprintf("%s-%d", clusterName, ordinal)
}

// listOwnedMembers returns all EtcdMembers owned by ec, sorted in ascending
// ordinal order. The label selector and namespace filter members belonging to the cluster.
func listOwnedMembers(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster) ([]ecv1alpha1.EtcdMember, error) {
	memberList := &ecv1alpha1.EtcdMemberList{}
	if err := c.List(
		ctx, memberList,
		client.InNamespace(ec.Namespace),
		client.MatchingLabels(clusterNameLabels(ec.Name)),
	); err != nil {
		return nil, fmt.Errorf("failed to list EtcdMembers for cluster %s: %w", ec.Name, err)
	}

	var owned []ecv1alpha1.EtcdMember
	for i := range memberList.Items {
		if metav1.IsControlledBy(&memberList.Items[i], ec) {
			owned = append(owned, memberList.Items[i])
		}
	}

	sort.Slice(owned, func(i, j int) bool {
		return owned[i].Spec.Ordinal < owned[j].Spec.Ordinal
	})
	return owned, nil
}

// memberOrdinals returns the ordinals of the given members.
func memberOrdinals(members []ecv1alpha1.EtcdMember) []int {
	ordinals := make([]int, 0, len(members))
	for _, m := range members {
		ordinals = append(ordinals, m.Spec.Ordinal)
	}
	return ordinals
}

// nextOrdinal picks the ordinal a newly-scaled-out member should use: the
// lowest gap in existing, or max(existing)+1 if there is no gap to reuse.
// Design doc §4.4. This only runs as part of an actual scale-out decision;
// there's no separate action that hunts down and closes a gap on its own.
func nextOrdinal(existing []int) int {
	sort.Ints(existing)
	for i, o := range existing {
		if i != o {
			return i
		}
	}
	return len(existing)
}

// allReady reports whether every member is Phase: Ready. Vacuously true for
// zero members.
func allReady(members []ecv1alpha1.EtcdMember) bool {
	for _, m := range members {
		if m.Status.Phase != ecv1alpha1.EtcdMemberReady {
			return false
		}
	}
	return true
}

// createEtcdMember creates the EtcdMember object for the given ordinal,
// owned by ec, with the cleanup finalizer already attached (design doc §4.3)
// and Phase: Pending. It does not create the member's Pod/PVC/cert or touch
// etcd membership — see design doc §4.6 ("Joining the cluster", M3).
func createEtcdMember(ctx context.Context, c client.Client, ec *ecv1alpha1.EtcdCluster, ordinal int, scheme *runtime.Scheme) (*ecv1alpha1.EtcdMember, error) {
	member := &ecv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:       etcdMemberName(ec.Name, ordinal),
			Namespace:  ec.Namespace,
			Labels:     clusterNameLabels(ec.Name),
			Finalizers: []string{memberCleanupFinalizer},
		},
		Spec: ecv1alpha1.EtcdMemberSpec{
			ClusterName: ec.Name,
			Ordinal:     ordinal,
			Version:     ec.Spec.Version,
		},
	}
	if err := controllerutil.SetControllerReference(ec, member, scheme); err != nil {
		return nil, err
	}
	if err := c.Create(ctx, member); err != nil {
		return nil, err
	}

	// Phase lives on the status subresource, so it has to be written in a
	// separate call after the object exists.
	member.Status.Phase = ecv1alpha1.EtcdMemberPending
	if err := c.Status().Update(ctx, member); err != nil {
		return nil, err
	}
	return member, nil
}

// pickMemberToUpdate returns the member whose Pod has the highest ordinal with
// a stored config hash different from expectedHash, skipping the leader when
// another member is also drifted. Returns nil when no member has an outdated
// config, or when the drifted Pod has no matching EtcdMember.
func pickMemberToUpdate(members []ecv1alpha1.EtcdMember, pods []*corev1.Pod, expectedHash string, healthInfo map[string]etcdutils.EpHealth) *ecv1alpha1.EtcdMember {
	drifter := findConfigDriftingPod(pods, expectedHash)
	if drifter == nil {
		return nil
	}

	// if the drifter is a leader, try finding another drifter first
	if drifter.Name == findLeaderName(healthInfo) {
		d := slices.Index(pods, drifter)
		if another := findConfigDriftingPod(pods[:d], expectedHash); another != nil {
			drifter = another
		}
	}

	for i := range members {
		if members[i].Name == drifter.Name {
			return &members[i]
		}
	}
	return nil
}
