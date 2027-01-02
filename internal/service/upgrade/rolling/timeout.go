package rolling

import (
	"errors"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	openbaov1alpha1 "github.com/kubebao/openbao-operator/api/v1alpha1"
	portworkload "github.com/kubebao/openbao-operator/internal/port/workload"
	"github.com/kubebao/openbao-operator/internal/service/upgrade"
	"github.com/kubebao/openbao-operator/internal/service/upgrade/core"
)

type upgradeTimeoutSpec struct {
	Deadline time.Duration
	Reason   string
	Message  string
	Error    string
}

func failUpgradeIfTimestampTimeout(cluster *openbaov1alpha1.OpenBaoCluster, startedAt *metav1.Time, timeout upgradeTimeoutSpec) error {
	if startedAt == nil {
		return nil
	}
	if time.Since(startedAt.Time) <= timeout.Deadline {
		return nil
	}

	core.SetUpgradeFailed(&cluster.Status, timeout.Reason, timeout.Message)
	return errors.New(timeout.Error)
}

// A queued probe or replica edit cannot change the accepted deadline.
func rollingReadinessDeadline(in *openbaov1alpha1.RollingUpgradeInputs) time.Duration {
	return time.Duration(min(in.ReadinessSeconds, upgrade.MaxRollingReadinessSeconds)) * time.Second
}

// The default is fixed. An extended budget covers sequential restarts.
func readinessSeconds(voters, readers int32, probes *openbaov1alpha1.ProbeConfig) int64 {
	extension := portworkload.StartupBudgetExtension(probes)
	if extension <= 0 {
		return int64(upgrade.DefaultPodReadyTimeout / time.Second)
	}
	seconds := int64((upgrade.DefaultPodReadyTimeout + extension) / time.Second)
	pods := max(int64(1), int64(voters)) + max(int64(0), int64(readers))
	return min(seconds*pods, upgrade.MaxRollingReadinessSeconds)
}

// errDeadlinePassed refuses further changes. It does not explain the delay.
var errDeadlinePassed = fmt.Errorf("%w: the readiness deadline has passed", portworkload.ErrVoterRolloutWaiting)

func rollingDeadlinePassed(p *openbaov1alpha1.UpgradeProgress) bool {
	return p.StartedAt != nil && time.Since(p.StartedAt.Time) > rollingReadinessDeadline(p.Inputs)
}

// The failure names the check that held the last pass. That check can be a
// Pod, a reader pool, Raft or a changed request.
func failExpiredUpgrade(c *openbaov1alpha1.OpenBaoCluster, cause error) error {
	p := c.Status.Upgrade
	message := fmt.Sprintf(upgrade.MessageUpgradeTimeout, rollingReadinessDeadline(p.Inputs), p.CurrentPartition, p.Inputs.Replicas)
	if cause != nil && !errors.Is(cause, errDeadlinePassed) {
		prefixes := strings.NewReplacer(portworkload.ErrVoterRolloutWaiting.Error()+": ", "", errRolloutRetry.Error()+": ", "")
		message += ": " + prefixes.Replace(cause.Error())
	}
	reason := upgrade.ReasonUpgradeTimeout
	if errors.Is(cause, portworkload.ErrPodNotReady) {
		reason = upgrade.ReasonPodNotReady
	}
	core.SetUpgradeFailed(&c.Status, reason, message)
	// The cause can be retryable, but the expired attempt is not.
	return errors.New(message)
}

func stepDownTimeout(podName string) upgradeTimeoutSpec {
	return upgradeTimeoutSpec{
		Deadline: upgrade.DefaultStepDownTimeout,
		Reason:   upgrade.ReasonStepDownTimeout,
		Message:  fmt.Sprintf(upgrade.MessageStepDownTimeout, podName),
		Error:    fmt.Sprintf("step-down timeout for pod %s: exceeded %v", podName, upgrade.DefaultStepDownTimeout),
	}
}
