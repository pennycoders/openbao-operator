package rolling

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/kubebao/openbao-operator/api/v1alpha1"
	"github.com/kubebao/openbao-operator/internal/service/upgrade"
)

func TestStartupBudgetExtendsRollingDeadline(t *testing.T) {
	cluster := newPreUpgradeSnapshotCluster()
	cluster.Spec.Replicas = 1
	cluster.Spec.Probes = &api.ProbeConfig{Startup: &api.StartupProbeConfig{FailureThreshold: 180}}
	m := &Manager{candidate: publishedCandidate(t, servingSnapshotVoters(cluster))}
	inputs, err := m.transitionInputs(cluster)
	require.NoError(t, err)

	started := metav1.NewTime(time.Now().Add(-11 * time.Minute))
	cluster.Status.Upgrade = &api.UpgradeProgress{Inputs: inputs, StartedAt: &started}
	cluster.Spec.Probes = nil // A queued edit cannot shorten the accepted deadline.
	require.Equal(t, 20*time.Minute, rollingReadinessDeadline(cluster.Status.Upgrade.Inputs))
	require.False(t, rollingDeadlinePassed(cluster.Status.Upgrade))

	cluster.Status.Upgrade.StartedAt = &metav1.Time{Time: time.Now().Add(-21 * time.Minute)}
	require.True(t, rollingDeadlinePassed(cluster.Status.Upgrade))
}

func TestRollingStartupBudgetCoversSequentialVoters(t *testing.T) {
	probes := &api.ProbeConfig{Startup: &api.StartupProbeConfig{FailureThreshold: 180}}
	for _, replicas := range []int32{1, 3, 5} {
		require.Equal(t, int64(replicas)*20*60, readinessSeconds(replicas, 0, probes))
		require.Equal(t, int64(upgrade.DefaultPodReadyTimeout/time.Second), readinessSeconds(replicas, 0, nil))
	}
	require.Equal(t, int64(100*60), readinessSeconds(3, 2, probes), "read replicas also restart before voters")
	probes.Startup.FailureThreshold = 720
	require.Equal(t, upgrade.MaxRollingReadinessSeconds, readinessSeconds(math.MaxInt32, 0, probes))
	require.Equal(t, time.Duration(upgrade.MaxRollingReadinessSeconds)*time.Second,
		rollingReadinessDeadline(&api.RollingUpgradeInputs{ReadinessSeconds: math.MaxInt64}))
}
