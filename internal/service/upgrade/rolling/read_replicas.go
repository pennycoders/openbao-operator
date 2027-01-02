package rolling

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/kubebao/openbao-operator/api/v1alpha1"
	"github.com/kubebao/openbao-operator/internal/platform/constants"
	"github.com/kubebao/openbao-operator/internal/platform/resourceidentity"
	portworkload "github.com/kubebao/openbao-operator/internal/port/workload"
)

// Before the voter template changes, reconcileReaders can publish readers
// or record the UID of the pool created by this attempt.
func (m *Manager) reconcileReaders(ctx context.Context, logger logr.Logger, c *api.OpenBaoCluster) error {
	in := portworkload.Transition(c)
	if in.ReadReplicas == 0 {
		return nil
	}
	sts, actual, err := m.readReaderPublication(ctx, c)
	if err != nil {
		return err
	}
	if actual == in.ReaderTarget {
		if in.ReaderUID == "" && sts.UID != "" && sts.Annotations[constants.AnnotationPoolAttempt] == c.Status.Upgrade.ExecutionID {
			in.ReaderUID = string(sts.UID)
			return fmt.Errorf("%w: recorded the new reader StatefulSet %s", portworkload.ErrVoterRolloutWaiting, sts.Name)
		}
		return m.verifyReaders(ctx, c, sts)
	}
	if string(sts.UID) != in.ReaderUID || actual != in.ReaderSource {
		return fmt.Errorf("%w: the reader StatefulSet is not the one this upgrade accepted", portworkload.ErrVoterRolloutWaiting)
	}
	if m.candidate.PublishReaders == nil {
		return fmt.Errorf("%w: the workload has not prepared the reader publication", portworkload.ErrVoterRolloutWaiting)
	}
	live, err := m.liveAuthorization(ctx, c)
	if err != nil {
		return err
	}
	if _, err := m.candidate.PublishReaders(ctx, logger, live); err != nil {
		return err
	}
	return fmt.Errorf("%w: published the accepted reader template", portworkload.ErrVoterRolloutWaiting)
}

// A voter recheck can only observe the readers. It must never publish a
// template or adopt a new StatefulSet while authorizing a disruption.
func (m *Manager) checkPublishedReaders(ctx context.Context, c *api.OpenBaoCluster) error {
	in := portworkload.Transition(c)
	if in.ReadReplicas == 0 {
		return nil
	}
	sts, actual, err := m.readReaderPublication(ctx, c)
	if err != nil {
		return err
	}
	if actual != in.ReaderTarget {
		return fmt.Errorf("%w: the reader StatefulSet does not have the accepted template", portworkload.ErrVoterRolloutWaiting)
	}
	return m.verifyReaders(ctx, c, sts)
}

func (m *Manager) readReaderPublication(ctx context.Context, c *api.OpenBaoCluster) (*appsv1.StatefulSet, string, error) {
	sts := &appsv1.StatefulSet{}
	key := client.ObjectKey{Namespace: c.Namespace, Name: resourceidentity.ReadReplicaStatefulSetName(c)}
	if err := m.reader.Get(ctx, key, sts); err != nil {
		if apierrors.IsNotFound(err) {
			return sts, "", nil // Only an accepted creation has an empty source and UID.
		}
		return nil, "", err
	}
	if !portworkload.IsReaderSet(c, sts) || sts.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		return nil, "", fmt.Errorf("%w: StatefulSet %s is not a reader pool with rolling updates", portworkload.ErrVoterRolloutWaiting, sts.Name)
	}
	actual, err := portworkload.RollingTarget(sts)
	return sts, actual, err
}

// Verify the original set, the mounted bytes and each ready, healthy reader.
func (m *Manager) verifyReaders(ctx context.Context, c *api.OpenBaoCluster, sts *appsv1.StatefulSet) error {
	in := portworkload.Transition(c)
	if string(sts.UID) != in.ReaderUID || portworkload.VoterPartition(sts) != 0 ||
		portworkload.OpenBaoContainerImage(&sts.Spec.Template.Spec) != in.ResolvedImage {
		return fmt.Errorf("%w: StatefulSet %s is not the accepted reader publication", portworkload.ErrVoterRolloutWaiting, sts.Name)
	}
	if sts.Status.ReadyReplicas < in.ReadReplicas {
		return fmt.Errorf("%w: %w: %d of %d readers in StatefulSet %s are Ready",
			portworkload.ErrVoterRolloutWaiting, portworkload.ErrPodNotReady, sts.Status.ReadyReplicas, in.ReadReplicas, sts.Name)
	}
	if !poolConverged(sts, in.ReadReplicas) || !portworkload.CurrentReplicasReady(sts) {
		return fmt.Errorf("%w: StatefulSet %s has updated %d of %d readers", portworkload.ErrVoterRolloutWaiting, sts.Name, sts.Status.UpdatedReplicas, in.ReadReplicas)
	}
	if err := m.rollout.CheckReaderConfig(ctx, c, sts); err != nil {
		return err
	}
	for ordinal := range in.ReadReplicas {
		pod, err := m.readPublishedPod(ctx, sts, fmt.Sprintf("%s-%d", sts.Name, ordinal))
		if err != nil {
			return err
		}
		if err := m.podHealthy(ctx, c, pod.Name); err != nil {
			return portworkload.HoldVoterRollout(err)
		}
		current, err := m.readPublishedPod(ctx, sts, pod.Name)
		if err != nil {
			return err
		}
		if current.UID != pod.UID {
			return podReplaced(pod.Name)
		}
	}
	current := &appsv1.StatefulSet{}
	if err := m.reader.Get(ctx, client.ObjectKeyFromObject(sts), current); err != nil {
		return portworkload.HoldVoterRollout(err)
	}
	if current.UID != sts.UID || current.ResourceVersion != sts.ResourceVersion {
		return statefulSetChanged(sts.Name)
	}
	return nil
}

func poolConverged(sts *appsv1.StatefulSet, replicas int32) bool {
	return sts.DeletionTimestamp == nil && sts.Status.ObservedGeneration >= sts.Generation &&
		sts.Spec.Replicas != nil && *sts.Spec.Replicas == replicas &&
		sts.Status.ReadyReplicas == replicas && sts.Status.UpdatedReplicas == replicas &&
		sts.Status.CurrentRevision != "" && sts.Status.CurrentRevision == sts.Status.UpdateRevision
}
