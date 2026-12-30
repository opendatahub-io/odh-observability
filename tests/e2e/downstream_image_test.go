package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const downstreamObservabilityRepository = "quay.io/rhoai/odh-observability-rhel9"

func validateDownstreamImage(image string) error {
	digest, ok := strings.CutPrefix(image, downstreamObservabilityRepository+"@")
	if !ok || !ociImageDigestPattern.MatchString(digest) {
		return fmt.Errorf("E2E_TEST_DOWNSTREAM_IMAGE (-downstream-image) must be the downstream build result %s@sha256:<digest>, got %q", downstreamObservabilityRepository, image)
	}
	return nil
}

func checkDownstreamController(ctx context.Context, kube client.Client, expected string) error {
	deployments := &appsv1.DeploymentList{}
	if err := kube.List(ctx, deployments, client.MatchingFields{"metadata.name": "odh-observability"}); err != nil {
		return fmt.Errorf("list odh-observability Deployments: %w", err)
	}
	if len(deployments.Items) != 1 {
		return fmt.Errorf("expected one odh-observability Deployment, found %d", len(deployments.Items))
	}
	deployment := &deployments.Items[0]
	if err := checkDownstreamManagerImage(deployment.Spec.Template.Spec.Containers, expected); err != nil {
		return fmt.Errorf("Deployment %s/%s: %w", deployment.Namespace, deployment.Name, err)
	}
	desired, status := ptr.Deref(deployment.Spec.Replicas, 1), deployment.Status
	if desired <= 0 || status.ObservedGeneration < deployment.Generation || status.Replicas != desired ||
		status.UpdatedReplicas != desired || status.AvailableReplicas != desired {
		return fmt.Errorf("Deployment %s/%s has not completed its rollout", deployment.Namespace, deployment.Name)
	}
	selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
	if err != nil {
		return fmt.Errorf("parse odh-observability Deployment selector: %w", err)
	}
	if selector.Empty() || deployment.Spec.Selector == nil {
		return errors.New("odh-observability Deployment has no pod selector")
	}
	pods := &corev1.PodList{}
	if err := kube.List(ctx, pods, client.InNamespace(deployment.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return fmt.Errorf("list odh-observability pods: %w", err)
	}
	var verified int32
	for i := range pods.Items {
		pod := &pods.Items[i]
		if err := checkDownstreamManagerImage(pod.Spec.Containers, expected); err != nil {
			return fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		if pod.DeletionTimestamp != nil || !downstreamManagerRunning(pod.Status.ContainerStatuses) {
			return fmt.Errorf("pod %s/%s does not have a non-terminating, ready manager with a runtime image ID", pod.Namespace, pod.Name)
		}
		verified++
	}
	if verified != desired {
		return fmt.Errorf("found %d verified odh-observability pods; expected %d", verified, desired)
	}
	return nil
}

func checkDownstreamManagerImage(containers []corev1.Container, expected string) error {
	for _, container := range containers {
		if container.Name == "manager" {
			if container.Image != expected {
				return fmt.Errorf("manager image %q does not match downstream build %q", container.Image, expected)
			}
			return nil
		}
	}
	return errors.New("manager container not found")
}

func downstreamManagerRunning(statuses []corev1.ContainerStatus) bool {
	for _, status := range statuses {
		if status.Name == "manager" {
			// The runtime may report a platform manifest or config digest rather than the image index digest pinned in the pod spec.
			return status.Ready && status.State.Running != nil && status.ImageID != ""
		}
	}
	return false
}

func TestDownstreamImageConfiguration(t *testing.T) {
	valid := downstreamObservabilityRepository + "@sha256:" + strings.Repeat("a", 64)
	require.NoError(t, (&TestContextConfig{apiMode: APIModeModule}).validate(), "upstream tests do not require a downstream image")
	require.NoError(t, (&TestContextConfig{apiMode: APIModeDSC, requireDownstreamImage: true, downstreamImage: valid}).validate())
	for _, image := range []string{"", downstreamObservabilityRepository + ":latest", valid + "f", "quay.io/opendatahub/odh-observability@sha256:" + strings.Repeat("a", 64)} {
		require.ErrorContains(t, (&TestContextConfig{apiMode: APIModeDSC, requireDownstreamImage: true, downstreamImage: image}).validate(), "must be the downstream build result")
	}
}

func TestDownstreamControllerImageGate(t *testing.T) {
	expected := downstreamObservabilityRepository + "@sha256:" + strings.Repeat("a", 64)
	stale := downstreamObservabilityRepository + "@sha256:" + strings.Repeat("b", 64)
	fallback := "quay.io/opendatahub/odh-observability:odh-stable"
	for _, tc := range []struct {
		name, deploymentImage, podImage, imageID, wantError string
		updated                                             int32
		hasPod                                              bool
	}{
		{name: "candidate running", deploymentImage: expected, podImage: expected, imageID: "sha256:platform-image", updated: 1, hasPod: true},
		{name: "upstream fallback", deploymentImage: fallback, wantError: "does not match downstream build"},
		{name: "stale downstream deployment", deploymentImage: stale, wantError: "does not match downstream build"},
		{name: "rollout in progress", deploymentImage: expected, wantError: "has not completed its rollout"},
		{name: "old pod remains", deploymentImage: expected, podImage: stale, updated: 1, hasPod: true, wantError: "pod monitoring/controller: manager image"},
		{name: "pod not running candidate", deploymentImage: expected, podImage: expected, updated: 1, hasPod: true, wantError: "runtime image ID"},
		{name: "missing pod", deploymentImage: expected, updated: 1, wantError: "found 0 verified"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			labels := map[string]string{"app": "odh-observability"}
			deployment := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "odh-observability", Namespace: "monitoring", Generation: 2},
				Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: labels},
					Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "manager", Image: tc.deploymentImage}}}},
				},
				Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: tc.updated, AvailableReplicas: 1},
			}
			builder := fake.NewClientBuilder().WithObjects(deployment).
				WithIndex(&appsv1.Deployment{}, "metadata.name", func(obj client.Object) []string { return []string{obj.GetName()} })
			if tc.hasPod {
				builder.WithObjects(&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "controller", Namespace: "monitoring", Labels: labels},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "manager", Image: tc.podImage}}},
					Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
						Name: "manager", Ready: true, ImageID: tc.imageID,
						State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
					}}},
				})
			}
			err := checkDownstreamController(t.Context(), builder.Build(), expected)
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
		})
	}
}
