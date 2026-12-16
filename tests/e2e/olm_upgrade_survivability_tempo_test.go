package e2e_test

import (
	"fmt"
	"testing"

	common "github.com/opendatahub-io/odh-platform-utilities/api/common"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega
)

// assertTempoTraceHealth validates the live trace path without changing the
// Monitoring spec: Tempo must already be configured, accept a trace through
// the collector, and return that trace through its authenticated gateway.
func (tc *MonitoringTestCtx) assertTempoTraceHealth(
	t *testing.T, report *olmUpgradeSurvivabilityReport, stage string,
) {
	t.Helper()
	tc = tc.WithT(t)
	failureMsg := fmt.Sprintf("Tempo should accept and return traces %s", stage)
	defer func() {
		if t.Failed() && report.FailedAssertion == "" {
			report.FailedAssertion = failureMsg
		}
	}()

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Monitoring, types.NamespacedName{Name: tc.MonitoringCRName}),
		WithCondition(And(
			jq.Match(`.spec.traces != null`),
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionTempoAvailable, metav1.ConditionTrue),
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionOpenTelemetryCollectorAvailable, metav1.ConditionTrue),
		)),
		WithCustomErrorMsg("%s; configure traces before running a Tempo upgrade", failureMsg),
	)

	gatewayName, otlpPort := tc.readyTempoGateway(t, failureMsg)
	tc.probeTempoTraceRoundTrip(t, gatewayName, otlpPort, failureMsg)
}

// readyTempoGateway returns the ready Tempo gateway Service name and its
// OTLP gRPC port for whichever Tempo flavor is deployed.
func (tc *MonitoringTestCtx) readyTempoGateway(t *testing.T, failureMsg string) (string, int) {
	t.Helper()
	for _, candidate := range []struct {
		gvk      schema.GroupVersionKind
		name     string
		otlpPort int
	}{
		{gvk: gvk.TempoMonolithic, name: TempoMonolithicName, otlpPort: TempoMonolithicGatewayOTLPPort},
		{gvk: gvk.TempoStack, name: TempoStackName, otlpPort: TempoStackGatewayOTLPPort},
	} {
		_, err := tc.fetchResource(t, candidate.gvk, types.NamespacedName{Name: candidate.name, Namespace: tc.MonitoringNamespace})
		if k8serr.IsNotFound(err) {
			continue
		}
		if err != nil {
			t.Fatalf("%s: read %s %s: %v", failureMsg, candidate.gvk.Kind, candidate.name, err)
		}
		tc.EnsureResourceExists(
			WithMinimalObject(candidate.gvk, types.NamespacedName{Name: candidate.name, Namespace: tc.MonitoringNamespace}),
			WithCondition(jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, common.ConditionTypeReady, metav1.ConditionTrue)),
			WithCustomErrorMsg("%s: %s %s is not Ready", failureMsg, candidate.gvk.Kind, candidate.name),
		)
		return "tempo-" + candidate.name + "-gateway", candidate.otlpPort
	}
	t.Fatalf("%s: no TempoMonolithic or TempoStack operand exists in %s", failureMsg, tc.MonitoringNamespace)
	return "", 0
}
