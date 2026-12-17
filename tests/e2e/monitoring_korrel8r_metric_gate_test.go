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

package e2e_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

// korrel8rStoreRetryGap exceeds Korrel8r's default storeRetryInterval (10s).
// After any store error, Korrel8r refuses that user's metric queries until the
// interval passes, so polls for the same user must be spaced beyond it.
const korrel8rStoreRetryGap = 15 * time.Second

// ValidateKorrel8rMetricsThroughGatedProxy checks that Korrel8r serves metrics
// only through the namespace-gated Thanos proxy with the caller's own token:
// a namespace metrics viewer gets series and a Pod-to-metric correlation, a
// query without the "?namespace=" suffix is refused, and a caller without
// metrics.k8s.io access in the namespace is refused. Allowed cases run first
// so a refusal cannot put the viewer's store into its retry backoff.
func (tc *MonitoringTestCtx) ValidateKorrel8rMetricsThroughGatedProxy(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	g := gomega.NewWithT(t)

	namespace := tc.MonitoringNamespace
	address, stopPortForward, err := startPodPortForward(t, namespace, tc.readyKorrel8rPod(t), 8443)
	if err != nil {
		t.Fatalf("port-forward to Korrel8r: %v", err)
	}
	defer stopPortForward()
	api := newKorrel8rAPIClient(address, korrel8rServiceDNS(namespace), tc.korrel8rServiceCAPool(t))

	viewerToken := tc.korrel8rProbeToken(t, "korrel8r-metric-viewer", true)
	deniedToken := tc.korrel8rProbeToken(t, "korrel8r-metric-denied", false)
	suffixed := fmt.Sprintf(`metric:metric:up{namespace=%q}?namespace=%s`, namespace, namespace)

	g.Eventually(func() error {
		status, body, err := api.objects(t, viewerToken, suffixed)
		if err != nil {
			return err
		}
		var series []json.RawMessage
		if status != http.StatusOK || json.Unmarshal(body, &series) != nil || len(series) == 0 {
			return fmt.Errorf("namespace viewer query returned HTTP %d: %s", status, korrel8rLogExcerpt(body))
		}
		return nil
	}, 3*time.Minute, korrel8rStoreRetryGap).Should(gomega.Succeed(),
		"a namespace metrics viewer must get series through the gated proxy")

	prometheusPod := tc.readyPrometheusPod(t)
	g.Eventually(func() error {
		graph, err := api.metricGoalsGraph(t, viewerToken, fmt.Sprintf(`k8s:Pod.v1:{"namespace":%q,"name":%q}`, namespace, prometheusPod))
		if err != nil {
			return err
		}
		for _, node := range graph.Nodes {
			if node.Class == "metric:metric" && node.Count != nil && *node.Count > 0 {
				return nil
			}
		}
		return fmt.Errorf("Pod %s did not correlate to metrics (nodes=%s)", prometheusPod, graph.nodeSummary())
	}, 2*time.Minute, korrel8rStoreRetryGap).Should(gomega.Succeed(),
		"a namespace metrics viewer must correlate a Pod to its metrics")

	for _, refused := range []struct {
		name, token, query, upstream string
	}{
		{
			name:     "query without the namespace suffix",
			token:    viewerToken,
			query:    fmt.Sprintf(`metric:metric:up{namespace=%q}`, namespace),
			upstream: "metric query error: 400",
		},
		{
			name:     "caller without namespace metrics access",
			token:    deniedToken,
			query:    suffixed,
			upstream: "metric query error: 403",
		},
	} {
		status, body, err := api.objects(t, refused.token, refused.query)
		if err != nil {
			t.Fatalf("%s: %v", refused.name, err)
		}
		if status == http.StatusOK || !strings.Contains(string(body), refused.upstream) {
			t.Errorf("%s must be refused by the gated proxy (%q), got HTTP %d: %s",
				refused.name, refused.upstream, status, korrel8rLogExcerpt(body))
		}
	}
}

// korrel8rProbeToken mints a token for a ServiceAccount in the monitoring
// namespace. With bindView it is bound to the view ClusterRole there: Korrel8r
// resolves the graph's start Pod and walks related Kubernetes objects with the
// caller's token, so a metrics-only grant is not enough, and a refused lookup
// would put the caller's store into its retry backoff. view includes
// metrics.k8s.io pods. Without bindView the account has no RBAC at all.
func (tc *MonitoringTestCtx) korrel8rProbeToken(t *testing.T, name string, bindView bool) string {
	t.Helper()
	tc = tc.WithT(t)
	key := types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}
	owner := []metav1.OwnerReference{namespaceOwnerReference(t, tc, tc.MonitoringNamespace)}

	tc.EventuallyResourceCreatedOrPatched(
		WithMinimalObject(gvk.ServiceAccount, key),
		WithMutateFunc(func(u *unstructured.Unstructured) error {
			u.SetOwnerReferences(owner)
			return nil
		}),
	)
	if bindView {
		tc.EventuallyResourceCreatedOrPatched(
			WithMinimalObject(gvk.RoleBinding, key),
			WithMutateFunc(func(u *unstructured.Unstructured) error {
				u.SetOwnerReferences(owner)
				u.Object["roleRef"] = map[string]any{
					"apiGroup": "rbac.authorization.k8s.io",
					"kind":     "ClusterRole",
					"name":     "view",
				}
				u.Object["subjects"] = []any{map[string]any{
					"kind":      "ServiceAccount",
					"name":      name,
					"namespace": tc.MonitoringNamespace,
				}}
				return nil
			}),
		)
	}
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.RoleBinding, key), WithIgnoreNotFound(true))
		tc.DeleteResource(WithMinimalObject(gvk.ServiceAccount, key), WithIgnoreNotFound(true))
	})

	return tc.requestServiceAccountToken(t, tc.MonitoringNamespace, name)
}

func (tc *MonitoringTestCtx) readyPrometheusPod(t *testing.T) string {
	t.Helper()

	var podName string
	tc.g.Eventually(func() error {
		pods := &corev1.PodList{}
		if err := tc.Client().List(tc.Context(), pods,
			client.InNamespace(tc.MonitoringNamespace),
			client.MatchingLabels{"app.kubernetes.io/name": "prometheus"},
		); err != nil {
			return fmt.Errorf("list Prometheus pods: %w", err)
		}
		for i := range pods.Items {
			for _, condition := range pods.Items[i].Status.Conditions {
				if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
					podName = pods.Items[i].Name
					return nil
				}
			}
		}
		return fmt.Errorf("no ready Prometheus pod in namespace %s", tc.MonitoringNamespace)
	}, 2*time.Minute, 5*time.Second).Should(gomega.Succeed(), "a ready Prometheus pod should exist")

	return podName
}

type korrel8rAPIClient struct {
	baseURL    string
	httpClient *http.Client
}

// newKorrel8rAPIClient dials a port-forwarded address while verifying the
// Korrel8r Service certificate against the injected service CA.
func newKorrel8rAPIClient(address, serverName string, caPool *x509.CertPool) korrel8rAPIClient {
	return korrel8rAPIClient{
		baseURL: "https://" + serverName + ":8443/api/v1alpha1",
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, address)
				},
				TLSClientConfig: &tls.Config{
					MinVersion: tls.VersionTLS12,
					RootCAs:    caPool,
					ServerName: serverName,
				},
			},
		},
	}
}

// objects returns transport and read errors so polling callers can retry them.
func (c korrel8rAPIClient) objects(t *testing.T, token, query string) (int, []byte, error) {
	t.Helper()
	return c.do(t, http.MethodGet, "/objects?query="+url.QueryEscape(query), token, nil)
}

func (c korrel8rAPIClient) metricGoalsGraph(t *testing.T, token, startQuery string) (korrel8rGraph, error) {
	t.Helper()

	end := time.Now().UTC()
	payload, err := json.Marshal(map[string]any{
		"goals": []string{"metric:metric"},
		"start": map[string]any{
			"queries": []string{startQuery},
			"constraint": map[string]any{
				"limit":      50,
				"queryLimit": 10,
				"start":      end.Add(-5 * time.Minute).Format(time.RFC3339),
				"end":        end.Format(time.RFC3339),
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal Korrel8r goals request: %v", err)
	}
	status, body, err := c.do(t, http.MethodPost, "/graphs/goals", token, payload)
	if err != nil {
		return korrel8rGraph{}, err
	}
	if status != http.StatusOK {
		return korrel8rGraph{}, fmt.Errorf("goals graph returned HTTP %d: %s", status, korrel8rLogExcerpt(body))
	}
	var graph korrel8rGraph
	if err := json.Unmarshal(body, &graph); err != nil {
		return korrel8rGraph{}, fmt.Errorf("parse goals graph: %w", err)
	}
	return graph, nil
}

func (c korrel8rAPIClient) do(t *testing.T, method, path, token string, payload []byte) (int, []byte, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build Korrel8r request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return 0, nil, fmt.Errorf("request Korrel8r %s: %w", path, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("read Korrel8r %s response: %w", path, err)
	}
	return response.StatusCode, body, nil
}

func korrel8rLogExcerpt(body []byte) string {
	return truncateForLog(sanitizeLogExcerpt(strings.TrimSpace(string(body))), 512)
}
