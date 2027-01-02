package rolling

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/kubebao/openbao-operator/api/v1alpha1"
	"github.com/kubebao/openbao-operator/internal/platform/constants"
	recon "github.com/kubebao/openbao-operator/internal/platform/reconcile"
	"github.com/kubebao/openbao-operator/internal/platform/resourceidentity"
	portopenbao "github.com/kubebao/openbao-operator/internal/port/openbao"
	portworkload "github.com/kubebao/openbao-operator/internal/port/workload"
	"github.com/kubebao/openbao-operator/internal/service/upgrade"
)

// heldRollout stops before publication with a fixed result.
type heldRollout struct {
	renderingRollout
	err error
}

func (r heldRollout) ReconcileVoterPublicationReadiness(context.Context, logr.Logger, *api.OpenBaoCluster, *appsv1.StatefulSet) error {
	return r.err
}

func TestExpiredUpgradeReportsWhatItWaitedFor(t *testing.T) {
	const expired = "Upgrade did not finish within 10m0s (3 of 3 voters remaining)"
	hold := func(err error) func(*testing.T, *Manager, *api.OpenBaoCluster) {
		return func(_ *testing.T, m *Manager, _ *api.OpenBaoCluster) { m.rollout = heldRollout{err: err} }
	}
	for _, tc := range []struct {
		name, reason, message string
		change                func(*testing.T, *Manager, *api.OpenBaoCluster)
	}{
		{name: "only the deadline", reason: upgrade.ReasonUpgradeTimeout, message: expired},
		{
			name: "unready voter", reason: upgrade.ReasonPodNotReady, message: expired + ": server Pod is not Ready: prod-2",
			change: hold(portworkload.WaitForPod("prod-2")),
		},
		{
			name: "Raft progress", reason: upgrade.ReasonUpgradeTimeout, message: expired + ": voter prod-1 has not caught up",
			change: hold(portworkload.HoldVoterRollout(errors.New("voter prod-1 has not caught up"))),
		},
		{
			name: "retryable API error", reason: upgrade.ReasonUpgradeTimeout, message: expired + ": API server restarting",
			change: hold(apierrors.NewServiceUnavailable("API server restarting")),
		},
		{
			name: "permanent error", reason: upgrade.ReasonUpgradeTimeout, message: expired + ": invalid voter pool",
			change: hold(errors.New("invalid voter pool")),
		},
		{
			name: "blocked workload", reason: upgrade.ReasonUpgradeTimeout, message: expired + ": the workload has not prepared the voter publication",
			change: func(_ *testing.T, m *Manager, _ *api.OpenBaoCluster) { m.candidate.PublishVoters = nil },
		},
		{
			name: "changed request", reason: upgrade.ReasonUpgradeTimeout, message: expired + ": the prepared workload differs from the accepted upgrade",
			change: func(_ *testing.T, m *Manager, _ *api.OpenBaoCluster) { m.candidate.TransitionHash = "changed" },
		},
		{
			name: "unready reader", reason: upgrade.ReasonPodNotReady, message: expired + ": server Pod is not Ready: 1 of 2 readers in StatefulSet ",
			change: func(t *testing.T, m *Manager, c *api.OpenBaoCluster) {
				t.Helper()
				in := portworkload.Transition(c)
				readers := servingSnapshotVoters(c)
				readers.Name, readers.UID = resourceidentity.ReadReplicaStatefulSetName(c), "readers"
				readers.Spec.Replicas = ptr.To(int32(2))
				readers.Spec.UpdateStrategy.Type = appsv1.RollingUpdateStatefulSetStrategyType
				readers.Spec.Template.Labels = map[string]string{constants.LabelOpenBaoWorkloadPool: constants.LabelValueOpenBaoWorkloadPoolReadReplica}
				readers.Spec.Template.Spec.Containers = []corev1.Container{{Name: constants.ContainerBao, Image: in.ResolvedImage}}
				readers.Status.ReadyReplicas = 1
				require.NoError(t, m.client.Create(t.Context(), readers))
				target, err := portworkload.RollingTarget(readers)
				require.NoError(t, err)
				in.ReadReplicas, in.ReaderUID, in.ReaderTarget = 2, string(readers.UID), target
				m.candidate.ReaderTarget = target
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m, c := acceptedTransition(t)
			published := false
			m.candidate.PublishVoters = func(context.Context, logr.Logger, *api.OpenBaoCluster, func() error) (recon.Result, error) {
				published = true
				return recon.Result{}, nil
			}
			if tc.change != nil {
				tc.change(t, m, c)
			}
			c.Status.Upgrade.StartedAt = &metav1.Time{Time: time.Now().Add(-11 * time.Minute)}
			require.NoError(t, m.client.Status().Update(ctx, c))
			require.NoError(t, m.reader.Get(ctx, client.ObjectKeyFromObject(c), c))

			_, err := m.Reconcile(ctx, testLogger(), c)
			require.ErrorContains(t, err, tc.message)
			require.NotErrorIs(t, err, portworkload.ErrVoterRolloutWaiting)
			require.False(t, apierrors.IsServiceUnavailable(err), "the expired attempt cannot be retried")
			require.False(t, published)
			require.NoError(t, m.reader.Get(ctx, client.ObjectKeyFromObject(c), c))
			require.NotNil(t, c.Status.Upgrade.Failure)
			require.Equal(t, tc.reason, c.Status.Upgrade.Failure.Reason)
			require.True(t, strings.HasPrefix(c.Status.Upgrade.Failure.Message, tc.message), c.Status.Upgrade.Failure.Message)
		})
	}
}

// completedRollout has replaced every voter and asks for the final confirmation.
type completedRollout struct {
	renderingRollout
	result portworkload.VoterRollout
}

func (r completedRollout) RollVoters(_ context.Context, _ logr.Logger, _ *api.OpenBaoCluster, _ *appsv1.StatefulSet, authorize portworkload.AuthorizeVoterRollout) (portworkload.VoterRollout, error) {
	return r.result, authorize("")
}

func TestExpiredUpgradeReportsFailedFinalHealthCheck(t *testing.T) {
	ctx := t.Context()
	m, c := acceptedTransition(t)
	in := portworkload.Transition(c)
	sts := servingSnapshotVoters(c)
	sts.Annotations[constants.AnnotationVoterTemplateVersion] = c.Status.Upgrade.TargetVersion
	sts.Spec.Template.Spec.Containers = []corev1.Container{{Name: constants.ContainerBao, Image: in.ResolvedImage}}
	sts.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: constants.ContainerConfigInit, Image: in.ResolvedInitImage}}
	var result portworkload.VoterRollout
	for ordinal := range int(in.Replicas) {
		pod := readyRollingTestPod(c, ordinal, ordinal == 0)
		pod.Labels[appsv1.StatefulSetRevisionLabel] = sts.Status.UpdateRevision
		pod.Spec = sts.Spec.Template.Spec
		adoptRetryResetObjects(c, sts, pod)
		result.Pods = append(result.Pods, *pod)
		result.Completed = append(result.Completed, int32(ordinal))
	}
	m.rollout = completedRollout{result: result}
	expired := func() error { return errDeadlinePassed }

	_, err := m.rollPublishedVoters(ctx, testLogger(), c, sts, expired)
	require.ErrorIs(t, err, errDeadlinePassed)

	healthy := m.clientFactory
	m.clientFactory = func(config portopenbao.ClientConfig) (portopenbao.ClusterActions, error) {
		if strings.Contains(config.BaseURL, "-1.") {
			return nil, context.DeadlineExceeded
		}
		return healthy(config)
	}
	_, err = m.rollPublishedVoters(ctx, testLogger(), c, sts, expired)
	require.NotErrorIs(t, err, errDeadlinePassed)
	require.ErrorContains(t, err, result.Pods[1].Name)
}
