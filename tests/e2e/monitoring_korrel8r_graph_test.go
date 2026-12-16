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
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	korrel8rHTTPRouteGVK = schema.GroupVersionKind{
		Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute",
	}
	korrel8rInferencePoolGVK = schema.GroupVersionKind{
		Group: "inference.networking.k8s.io", Version: "v1", Kind: "InferencePool",
	}
)

const (
	korrel8rHTTPRouteClass     = "k8s:HTTPRoute.v1.gateway.networking.k8s.io"
	korrel8rInferencePoolClass = "k8s:InferencePool.v1.inference.networking.k8s.io"
	korrel8rInferencePoolRule  = "HTTPRouteToInferencePool"
)

// ValidateKorrel8rInferencePoolGraph proves that a live Korrel8r build loads the
// HTTPRouteToInferencePool rule for the v1 inference.networking.k8s.io group and
// traverses a real HTTPRoute backendRef to a real InferencePool object. The unit
// tests only render the query; this check covers class discovery, API lookup, and
// the graph edge an operator caller actually receives. The query service has no
// ingress rule, so the request uses the documented kubelet port-forward path.
func (tc *MonitoringTestCtx) ValidateKorrel8rInferencePoolGraph(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)

	for _, requirement := range []struct {
		crd     string
		version string
	}{
		{crd: "httproutes.gateway.networking.k8s.io", version: "v1"},
		{crd: "inferencepools.inference.networking.k8s.io", version: "v1"},
	} {
		served, err := crdServesVersion(tc.Context(), tc.TestContext, requirement.crd, requirement.version)
		switch {
		case k8serr.IsNotFound(err):
			t.Skipf("live Korrel8r InferencePool graph requires the %s CRD", requirement.crd)
		case err != nil:
			t.Fatalf("checking %s CRD: %v", requirement.crd, err)
		case !served:
			t.Skipf("%s does not serve %s; the v1 InferencePool graph assertion is not applicable", requirement.crd, requirement.version)
		}
	}

	namespace := tc.MonitoringNamespace
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	routeName := "korrel8r-graph-route-" + suffix
	poolName := "korrel8r-graph-pool-" + suffix

	inferencePool := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "inference.networking.k8s.io/v1",
		"kind":       "InferencePool",
		"spec": map[string]any{
			"endpointPickerRef": map[string]any{
				"name": "korrel8r-graph-epp",
				"port": map[string]any{"number": int64(9002)},
			},
			"selector": map[string]any{
				"matchLabels": map[string]any{"app.kubernetes.io/name": "korrel8r-graph-fixture"},
			},
			"targetPorts": []any{map[string]any{"number": int64(8000)}},
		},
	}}
	inferencePool.SetGroupVersionKind(korrel8rInferencePoolGVK)
	inferencePool.SetName(poolName)
	inferencePool.SetNamespace(namespace)
	tc.createAndCleanUpFixture(t, inferencePool)

	httpRoute := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1",
		"kind":       "HTTPRoute",
		"spec": map[string]any{
			"rules": []any{map[string]any{
				"backendRefs": []any{map[string]any{
					"name": poolName, "kind": "InferencePool", "group": "inference.networking.k8s.io",
				}},
			}},
		},
	}}
	httpRoute.SetGroupVersionKind(korrel8rHTTPRouteGVK)
	httpRoute.SetName(routeName)
	httpRoute.SetNamespace(namespace)
	tc.createAndCleanUpFixture(t, httpRoute)

	podName := tc.readyKorrel8rPod(t)
	address, stopPortForward, err := startPodPortForward(t, namespace, podName, 8443)
	if err != nil {
		t.Fatalf("port-forward to Korrel8r pod %s: %v", podName, err)
	}
	defer stopPortForward()

	caPool := tc.korrel8rServiceCAPool(t)
	token, err := tc.kubernetesBearerToken()
	if err != nil {
		t.Skipf("live Korrel8r graph assertion needs a bearer token: %v", err)
	}

	query := fmt.Sprintf(`k8s:HTTPRoute.v1.gateway.networking.k8s.io:{"namespace":%q,"name":%q}`, namespace, routeName)
	graph := postKorrel8rNeighborsGraph(t, address, korrel8rServiceDNS(namespace), caPool, token, query)
	t.Logf("live Korrel8r graph for v1 InferencePool: nodes=%s edges=%s", graph.nodeSummary(), graph.edgeSummary())

	edge, found := graph.inferencePoolEdge()
	if !found {
		t.Fatalf("Korrel8r graph did not correlate %s to %s (nodes=%s edges=%s)",
			korrel8rHTTPRouteClass, korrel8rInferencePoolClass, graph.nodeSummary(), graph.edgeSummary())
	}
	if !edge.hasRule(korrel8rInferencePoolRule) {
		t.Fatalf("Korrel8r edge %s -> %s did not report rule %s (rules=%v)",
			edge.Start, edge.Goal, korrel8rInferencePoolRule, edge.ruleNames())
	}
	if !graph.inferencePoolNodeHasObject(poolName) {
		t.Fatalf("Korrel8r graph did not return the live InferencePool %s/%s (nodes=%s)",
			namespace, poolName, graph.nodeSummary())
	}
}

func (tc *MonitoringTestCtx) createAndCleanUpFixture(t *testing.T, object *unstructured.Unstructured) {
	t.Helper()

	kind := object.GroupVersionKind()
	key := types.NamespacedName{Name: object.GetName(), Namespace: object.GetNamespace()}
	if err := tc.Client().Create(tc.Context(), object); err != nil {
		t.Fatalf("create %s %s: %v", kind.Kind, key, err)
	}
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(kind, key),
			WithIgnoreNotFound(true),
			WithRemoveFinalizersOnDelete(true),
			WithWaitForDeletion(true),
		)
	})
}

func (tc *MonitoringTestCtx) readyKorrel8rPod(t *testing.T) string {
	t.Helper()

	var podName string
	tc.g.Eventually(func() error {
		pods := &corev1.PodList{}
		if err := tc.Client().List(tc.Context(), pods,
			client.InNamespace(tc.MonitoringNamespace),
			client.MatchingLabels{"app.kubernetes.io/name": korrel8rName},
		); err != nil {
			return fmt.Errorf("list Korrel8r pods: %w", err)
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.DeletionTimestamp != nil {
				continue
			}
			for _, condition := range pod.Status.Conditions {
				if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
					podName = pod.Name
					return nil
				}
			}
		}
		return fmt.Errorf("no ready Korrel8r pod in namespace %s", tc.MonitoringNamespace)
	}, 2*time.Minute, 5*time.Second).Should(gomega.Succeed(), "a ready Korrel8r pod should exist")

	return podName
}

func crdServesVersion(ctx context.Context, tc *TestContext, name, version string) (bool, error) {
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := tc.Client().Get(ctx, types.NamespacedName{Name: name}, crd); err != nil {
		return false, err
	}
	versions, _, err := unstructured.NestedSlice(crd.Object, "spec", "versions")
	if err != nil {
		return false, fmt.Errorf("read %s spec.versions: %w", name, err)
	}
	for _, rawVersion := range versions {
		entry, ok := rawVersion.(map[string]any)
		if !ok {
			continue
		}
		if entry["name"] == version && entry["served"] == true {
			return true, nil
		}
	}
	return false, nil
}

func korrel8rServiceDNS(namespace string) string {
	return fmt.Sprintf("%s.%s.svc", korrel8rName, namespace)
}

func (tc *MonitoringTestCtx) korrel8rServiceCAPool(t *testing.T) *x509.CertPool {
	t.Helper()

	configMap := &corev1.ConfigMap{}
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{
		Name: "openshift-service-ca.crt", Namespace: tc.MonitoringNamespace,
	}, configMap); err != nil {
		t.Fatalf("get service CA bundle: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(configMap.Data["service-ca.crt"])) {
		t.Fatal("injected service CA bundle contains no certificates")
	}
	return pool
}

func postKorrel8rNeighborsGraph(
	t *testing.T,
	address, serverName string,
	caPool *x509.CertPool,
	token, query string,
) korrel8rGraph {
	t.Helper()

	end := time.Now().UTC()
	requestBody := map[string]any{
		"depth": 1,
		"start": map[string]any{
			"queries": []string{query},
			"constraint": map[string]any{
				"limit":      50,
				"queryLimit": 10,
				"start":      end.Add(-5 * time.Minute).Format(time.RFC3339),
				"end":        end.Format(time.RFC3339),
			},
		},
	}
	payload, err := json.Marshal(requestBody)
	if err != nil {
		t.Fatalf("marshal Korrel8r graph request: %v", err)
	}

	httpClient := &http.Client{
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
	}
	requestURL := "https://" + serverName + ":8443/api/v1alpha1/graphs/neighbors?rules=true&results=true"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build Korrel8r graph request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)

	response, err := httpClient.Do(request)
	if err != nil {
		t.Fatalf("request Korrel8r graph: %v", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		t.Fatalf("read Korrel8r graph response: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("Korrel8r graph returned HTTP %d: %s", response.StatusCode, truncateForLog(sanitizeLogExcerpt(strings.TrimSpace(string(body))), 512))
	}

	var graph korrel8rGraph
	if err := json.Unmarshal(body, &graph); err != nil {
		t.Fatalf("parse Korrel8r graph response: %v", err)
	}
	return graph
}

type korrel8rGraph struct {
	Nodes []korrel8rGraphNode `json:"nodes"`
	Edges []korrel8rGraphEdge `json:"edges"`
}

type korrel8rGraphNode struct {
	Class  string            `json:"class"`
	Count  *int              `json:"count"`
	Result []json.RawMessage `json:"result"`
}

type korrel8rGraphEdge struct {
	Start string              `json:"start"`
	Goal  string              `json:"goal"`
	Rules []korrel8rGraphRule `json:"rules"`
}

type korrel8rGraphRule struct {
	Name string `json:"name"`
}

func (g korrel8rGraph) inferencePoolEdge() (korrel8rGraphEdge, bool) {
	for _, edge := range g.Edges {
		if edge.Start == korrel8rHTTPRouteClass && edge.Goal == korrel8rInferencePoolClass {
			return edge, true
		}
	}
	return korrel8rGraphEdge{}, false
}

func (e korrel8rGraphEdge) hasRule(name string) bool {
	for _, rule := range e.Rules {
		if rule.Name == name {
			return true
		}
	}
	return false
}

func (e korrel8rGraphEdge) ruleNames() []string {
	names := make([]string, 0, len(e.Rules))
	for _, rule := range e.Rules {
		names = append(names, rule.Name)
	}
	return names
}

func (g korrel8rGraph) inferencePoolNodeHasObject(name string) bool {
	for _, node := range g.Nodes {
		if node.Class != korrel8rInferencePoolClass {
			continue
		}
		for _, rawResult := range node.Result {
			var object struct {
				Metadata struct {
					Name string `json:"name"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(rawResult, &object); err != nil {
				continue
			}
			if object.Metadata.Name == name {
				return true
			}
		}
	}
	return false
}

func (g korrel8rGraph) nodeSummary() string {
	summary := make([]string, 0, len(g.Nodes))
	for _, node := range g.Nodes {
		count := 0
		if node.Count != nil {
			count = *node.Count
		}
		summary = append(summary, fmt.Sprintf("%s(%d)", node.Class, count))
	}
	return strings.Join(summary, ", ")
}

func (g korrel8rGraph) edgeSummary() string {
	summary := make([]string, 0, len(g.Edges))
	for _, edge := range g.Edges {
		summary = append(summary, edge.Start+"->"+edge.Goal)
	}
	return strings.Join(summary, ", ")
}
