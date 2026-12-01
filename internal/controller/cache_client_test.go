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
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type targetedCacheTestClient struct {
	client.Client

	getCalls  int
	listCalls int
}

func (c *targetedCacheTestClient) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	c.getCalls++
	return errors.New("underlying client Get called")
}

func (c *targetedCacheTestClient) List(context.Context, client.ObjectList, ...client.ListOption) error {
	c.listCalls++
	return errors.New("underlying client List called")
}

type targetedCacheTestReader struct {
	cache.Cache

	getCalls  int
	listCalls int
	err       error
}

func (c *targetedCacheTestReader) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	c.getCalls++
	return c.err
}

func (c *targetedCacheTestReader) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	c.listCalls++
	return c.err
}

func TestTargetedCacheClientRoutesOnlyConfiguredUnstructuredGVKs(t *testing.T) {
	targetGVK := schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "Target"}
	otherGVK := schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "Other"}
	configured := map[schema.GroupVersionKind]struct{}{targetGVK: {}}
	cacheReader := &targetedCacheTestReader{}
	liveReader := &targetedCacheTestReader{err: errors.New("live reader called")}
	underlying := &targetedCacheTestClient{}
	reader := NewTargetedCacheClient(underlying, liveReader, cacheReader, configured)
	if live := uncachedReader(reader); live != liveReader {
		t.Fatalf("uncachedReader() = %T, want live reader %T", live, liveReader)
	}

	t.Run("configured Get uses cache", func(t *testing.T) {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(targetGVK)

		if err := reader.Get(context.Background(), client.ObjectKey{Name: "target"}, obj); err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if cacheReader.getCalls != 1 || underlying.getCalls != 0 {
			t.Fatalf("Get() calls = cache %d, underlying %d; want cache 1, underlying 0",
				cacheReader.getCalls, underlying.getCalls)
		}
	})

	t.Run("configured List uses cache", func(t *testing.T) {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(targetGVK.GroupVersion().WithKind("TargetList"))

		if err := reader.List(context.Background(), list); err != nil {
			t.Fatalf("List() error = %v", err)
		}
		if cacheReader.listCalls != 1 || underlying.listCalls != 0 {
			t.Fatalf("List() calls = cache %d, underlying %d; want cache 1, underlying 0",
				cacheReader.listCalls, underlying.listCalls)
		}
	})

	t.Run("unconfigured Get stays live", func(t *testing.T) {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(otherGVK)

		if err := reader.Get(context.Background(), client.ObjectKey{Name: "other"}, obj); err == nil {
			t.Fatal("Get() error = nil, want live reader error")
		}
		if liveReader.getCalls != 1 || underlying.getCalls != 0 {
			t.Fatalf("Get() calls = live %d, underlying %d; want live 1, underlying 0",
				liveReader.getCalls, underlying.getCalls)
		}
	})

	t.Run("unconfigured List stays live", func(t *testing.T) {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(otherGVK.GroupVersion().WithKind("OtherList"))

		if err := reader.List(context.Background(), list); err == nil {
			t.Fatal("List() error = nil, want live reader error")
		}
		if liveReader.listCalls != 1 || underlying.listCalls != 0 {
			t.Fatalf("List() calls = live %d, underlying %d; want live 1, underlying 0",
				liveReader.listCalls, underlying.listCalls)
		}
	})
}

func TestHasCRDBypassesTargetedCache(t *testing.T) {
	targetGVK := schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "Target"}
	cacheReader := &targetedCacheTestReader{}
	cachedClient := &targetedCacheTestClient{}
	liveClient := &targetedCacheTestClient{}
	reader := NewTargetedCacheClient(
		cachedClient,
		liveClient,
		cacheReader,
		map[schema.GroupVersionKind]struct{}{targetGVK: {}},
	)

	if _, err := hasCRD(context.Background(), reader, targetGVK); err == nil {
		t.Fatal("hasCRD() error = nil, want underlying client error")
	}
	if cacheReader.listCalls != 0 {
		t.Fatalf("cache List() calls = %d, want 0", cacheReader.listCalls)
	}
	if cachedClient.listCalls != 0 {
		t.Fatalf("cached client List() calls = %d, want 0", cachedClient.listCalls)
	}
	if liveClient.listCalls != 1 {
		t.Fatalf("live client List() calls = %d, want 1", liveClient.listCalls)
	}

	if _, err := hasCRDWithVersion(
		context.Background(),
		reader,
		schema.GroupKind{Group: targetGVK.Group, Kind: targetGVK.Kind},
		targetGVK.Version,
	); err == nil {
		t.Fatal("hasCRDWithVersion() error = nil, want live client error")
	}
	if cacheReader.listCalls != 0 {
		t.Fatalf("cache List() calls after version probe = %d, want 0", cacheReader.listCalls)
	}
	if liveClient.listCalls != 2 {
		t.Fatalf("live client List() calls after version probe = %d, want 2", liveClient.listCalls)
	}
}
