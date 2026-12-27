/*
Copyright 2026 The Kubernetes Authors.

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

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	objectstoragev1alpha2 "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
)

type spyCache struct {
	cache.Cache
	getCalls atomic.Int32
}

func (s *spyCache) Get(
	_ context.Context,
	_ client.ObjectKey,
	_ client.Object,
	_ ...client.GetOption,
) error {
	s.getCalls.Add(1)
	return nil
}

func Test_newManagerOptions(t *testing.T) {
	metricsOpts := metricsserver.Options{BindAddress: ":8443", SecureServing: true}
	opts := newManagerOptions(metricsOpts, ":8081", true, "s3.cosi.mydriver.net")

	assert.Equal(t, scheme, opts.Scheme)
	assert.Equal(t, metricsOpts, opts.Metrics)
	assert.Equal(t, ":8081", opts.HealthProbeBindAddress)
	assert.True(t, opts.LeaderElection)
	assert.Equal(t, "cosi-sidecar-leader-s3.cosi.mydriver.net", opts.LeaderElectionID)
	assert.True(t, opts.LeaderElectionReleaseOnCancel)
	require.NotNil(t, opts.Client.Cache)
	assert.Contains(t, opts.Client.Cache.DisableFor, &corev1.Secret{})
}

func Test_newManagerOptions_SecretBypassesCache(t *testing.T) {
	var apiServerCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiServerCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&corev1.Secret{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "access-creds",
				Namespace: "app-ns",
			},
		})
	}))
	defer srv.Close()

	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{
		corev1.SchemeGroupVersion,
		objectstoragev1alpha2.GroupVersion,
	})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Secret"), meta.RESTScopeNamespace)
	mapper.Add(objectstoragev1alpha2.GroupVersion.WithKind("Bucket"), meta.RESTScopeRoot)

	opts := newManagerOptions(metricsserver.Options{}, ":8081", false, "s3.cosi.mydriver.net")
	spy := &spyCache{}
	clientOpts := opts.Client
	clientOpts.Scheme = opts.Scheme
	clientOpts.Mapper = mapper
	clientOpts.Cache = &client.CacheOptions{
		Reader:     spy,
		DisableFor: opts.Client.Cache.DisableFor,
	}

	c, err := client.New(&rest.Config{Host: srv.URL}, clientOpts)
	require.NoError(t, err)

	got := &corev1.Secret{}
	err = c.Get(context.Background(), types.NamespacedName{Namespace: "app-ns", Name: "access-creds"}, got)
	require.NoError(t, err)

	assert.Equal(t, "access-creds", got.Name)
	assert.Equal(t, int32(1), apiServerCalls.Load(), "Secret Get should hit the API server directly")
	assert.Equal(t, int32(0), spy.getCalls.Load(), "Secret Get must bypass the informer cache")

	// Non-Secret resources (such as Bucket) must still read through the cache.
	err = c.Get(context.Background(), types.NamespacedName{Name: "my-bucket"}, &objectstoragev1alpha2.Bucket{})
	require.NoError(t, err)
	assert.Equal(t, int32(1), apiServerCalls.Load(), "Bucket Get should not bypass the cache")
	assert.Equal(t, int32(1), spy.getCalls.Load(), "Bucket Get should read from the cache")
}
