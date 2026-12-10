package controller

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// TestFederatedRecordingFamiliesAreDocumented prevents a new committed
// recording family from silently bypassing the delivery, tenancy, and
// availability contract. Conditional families are still documented because
// their absence is an intentional source-capability outcome.
func TestFederatedRecordingFamiliesAreDocumented(t *testing.T) {
	t.Helper()

	documentation, err := os.ReadFile("../../docs/FEDERATED_DATA_DELIVERY.md")
	if err != nil {
		t.Fatalf("read federated delivery documentation: %v", err)
	}
	documented := string(documentation)
	recordRE := regexp.MustCompile(`(?m)^\s*-\s*record:\s*(\S+)`)
	recordedFamilies := make(map[string]struct{})
	for _, templatePath := range []string{
		"resources/accelerator-recording-rules.tmpl.yaml",
		"resources/accelerator-attribution-recording-rules.tmpl.yaml",
		"resources/workload-lifecycle-recording-rules.tmpl.yaml",
	} {
		template, err := resourcesFS.ReadFile(templatePath)
		if err != nil {
			t.Fatalf("read recording-rule template %s: %v", templatePath, err)
		}
		for _, match := range recordRE.FindAllStringSubmatch(string(template), -1) {
			name := match[1]
			recordedFamilies[name] = struct{}{}
			if !strings.Contains(documented, "\n"+name+"\n") {
				t.Errorf("recording family %q from %s is missing from FEDERATED_DATA_DELIVERY.md", name, templatePath)
			}
		}
	}

	e2eSource, err := os.ReadFile("../../tests/e2e/monitoring_federated_delivery_test.go")
	if err != nil {
		t.Fatalf("read federated delivery E2E test: %v", err)
	}
	listRE := regexp.MustCompile(`(?s)var committedFederatedMetricFamilies = \[\]string\{(.*?)\}`)
	listMatch := listRE.FindSubmatch(e2eSource)
	if len(listMatch) != 2 {
		t.Fatal("committed federated metric family list is missing from the E2E test")
	}
	familyRE := regexp.MustCompile(`"([a-z][a-z0-9_]*)"`)
	e2eFamilies := make(map[string]struct{})
	for _, match := range familyRE.FindAllStringSubmatch(string(listMatch[1]), -1) {
		e2eFamilies[match[1]] = struct{}{}
	}
	for family := range recordedFamilies {
		if _, found := e2eFamilies[family]; !found {
			t.Errorf("recording family %q is missing from the federated delivery E2E family list", family)
		}
	}
	for family := range e2eFamilies {
		if _, found := recordedFamilies[family]; !found {
			t.Errorf("E2E federated delivery family %q is not a committed recording family", family)
		}
	}
}
