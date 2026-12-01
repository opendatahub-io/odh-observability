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

package controller

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

// TargetedUnstructuredCacheGVKs returns the unstructured resource kinds whose
// reads are frequent enough to justify an informer. The list is deliberately
// explicit: other unstructured reads, including rendered-resource lookups and
// CRD existence probes, continue to use the live API reader.
func TargetedUnstructuredCacheGVKs() []schema.GroupVersionKind {
	return []schema.GroupVersionKind{
		gvk.InferenceService,
		gvk.LLMInferenceService,
		gvk.ClusterServiceVersion,
		gvk.OperatorCondition,
		gvk.ClusterExtension,
		gvk.Infrastructure,
		gvk.Node,
		gvk.ConfigMap,
		gvk.Monitoring,
		gvk.OpenTelemetryCollector,
		gvk.LokiStack,
		gvk.ClusterLogForwarder,
		gvk.PodMonitor,
	}
}

// TargetedUnstructuredCacheGVKSet returns the target list in the form used by
// the cache-backed client.
func TargetedUnstructuredCacheGVKSet() map[schema.GroupVersionKind]struct{} {
	targets := make(map[schema.GroupVersionKind]struct{})
	for _, gvk := range TargetedUnstructuredCacheGVKs() {
		targets[gvk] = struct{}{}
	}
	return targets
}

// NewTargetedCacheClient returns a client that reads only the configured
// unstructured GVKs from the manager cache. The embedded client remains the
// source for writes and typed reads; unconfigured unstructured reads use the
// live API reader so they cannot create an implicit global informer.
func NewTargetedCacheClient(
	liveClient client.Client,
	apiReader client.Reader,
	informerCache cache.Cache,
	targetGVKs map[schema.GroupVersionKind]struct{},
) *targetedCacheClient {
	targets := make(map[schema.GroupVersionKind]struct{}, len(targetGVKs))
	for gvk := range targetGVKs {
		targets[gvk] = struct{}{}
	}
	return &targetedCacheClient{
		Client:     liveClient,
		liveReader: apiReader,
		cache:      informerCache,
		targets:    targets,
	}
}

type targetedCacheClient struct {
	client.Client

	liveReader client.Reader
	cache      cache.Cache
	targets    map[schema.GroupVersionKind]struct{}
}

type liveReaderProvider interface {
	LiveReader() client.Reader
}

//nolint:ireturn // The live client is intentionally exposed as a reader only.
func (c *targetedCacheClient) LiveReader() client.Reader {
	return c.liveReader
}

//nolint:ireturn // The returned reader may be the API reader or a test reader.
func uncachedReader(reader client.Reader) client.Reader {
	if provider, ok := reader.(liveReaderProvider); ok {
		return provider.LiveReader()
	}
	return reader
}

func (c *targetedCacheClient) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	if c.isTargetedUnstructured(obj) {
		return c.cache.Get(ctx, key, obj, opts...)
	}
	if _, ok := obj.(runtime.Unstructured); ok {
		return c.liveReader.Get(ctx, key, obj, opts...)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *targetedCacheClient) List(
	ctx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	if c.isTargetedUnstructured(list) {
		return c.cache.List(ctx, list, opts...)
	}
	if _, ok := list.(runtime.Unstructured); ok {
		return c.liveReader.List(ctx, list, opts...)
	}
	return c.Client.List(ctx, list, opts...)
}

func (c *targetedCacheClient) isTargetedUnstructured(obj runtime.Object) bool {
	unstructuredObject, ok := obj.(runtime.Unstructured)
	if !ok {
		return false
	}

	gvk := unstructuredObject.GetObjectKind().GroupVersionKind()
	if _, isList := obj.(*unstructured.UnstructuredList); isList {
		gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
	}
	_, ok = c.targets[gvk]
	return ok
}
