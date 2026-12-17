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

package reconciler_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/container-object-storage-interface/internal/bucketaccess"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	controller "sigs.k8s.io/container-object-storage-interface/controller/pkg/reconciler"
	cositest "sigs.k8s.io/container-object-storage-interface/internal/test"
	controllertest "sigs.k8s.io/container-object-storage-interface/internal/test/controller"
	sidecartest "sigs.k8s.io/container-object-storage-interface/internal/test/sidecar"
)

var (
	// valid base claim used for subtests
	baseAccess = cosiapi.BucketAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-access",
			Namespace: "my-ns",
		},
		Spec: cosiapi.BucketAccessSpec{
			BucketClaims: []cosiapi.BucketClaimAccess{
				{
					BucketClaimName:  "readwrite-bucket",
					AccessModes:      cosiapi.BucketAccessModes{ObjectData: cosiapi.BucketAccessModeReadWrite},
					AccessSecretName: "readwrite-bucket-creds",
				},
				{
					BucketClaimName:  "readonly-bucket",
					AccessModes:      cosiapi.BucketAccessModes{ObjectData: cosiapi.BucketAccessModeReadOnly},
					AccessSecretName: "readonly-bucket-creds",
				},
			},
			BucketAccessClassName: "s3-class",
			Protocol:              cosiapi.ObjectProtocolS3,
			ServiceAccountName:    "my-app-sa",
		},
	}

	// valid base class used by subests
	baseAccessClass = cosiapi.BucketAccessClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "s3-class",
		},
		Spec: cosiapi.BucketAccessClassSpec{
			DriverName:         s3DriverName,
			AuthenticationType: cosiapi.BucketAccessAuthenticationTypeKey,
			Parameters: map[string]string{
				"maxSize": "100Gi",
				"maxIops": "10",
			},
			// by default, test the more complex multi-bucket cases
			MultiBucketAccess: cosiapi.MultiBucketAccessMultipleBuckets,
			// DisallowedBucketAccessModes: // unset
		},
	}

	// valid bucketclaims referenced by above valid access
	baseReadWriteClaim = cositest.OpinionatedS3BucketClaim("my-ns", "readwrite-bucket")
	baseReadOnlyClaim  = cositest.OpinionatedS3BucketClaim("my-ns", "readonly-bucket")
)

func getAccessResources(bootstrapped *cositest.Dependencies) (
	*cosiapi.BucketAccess,
	*cosiapi.BucketClaim,
	*cosiapi.BucketClaim,
) {
	ctx := bootstrapped.ContextWithLogger
	client := bootstrapped.Client
	var err error

	access := &cosiapi.BucketAccess{}
	err = client.Get(ctx, cositest.NsName(&baseAccess), access)
	if err != nil {
		access = nil
	}
	rwClaim := &cosiapi.BucketClaim{}
	err = client.Get(ctx, cositest.NsName(baseReadWriteClaim), rwClaim)
	if err != nil {
		rwClaim = nil
	}
	roClaim := &cosiapi.BucketClaim{}
	err = client.Get(ctx, cositest.NsName(baseReadOnlyClaim), roClaim)
	if err != nil {
		roClaim = nil
	}

	return access, rwClaim, roClaim
}

func accessReconcilerForClient(client client.Client) *controller.BucketAccessReconciler {
	return &controller.BucketAccessReconciler{
		Client: client,
		Scheme: client.Scheme(),
	}
}

// Except for rare corner cases or nonstandard unit tests, deleting a BucketAccess should always work.
func testShouldDelete(t *testing.T, previousTestDeps *cositest.Dependencies) (
	rwClaim, roClaim *cosiapi.BucketClaim,
) {
	bootstrapped := previousTestDeps.MustCopy() // copy prior test world state
	ctx := bootstrapped.ContextWithLogger
	r := accessReconcilerForClient(bootstrapped.Client)

	initAccess, _, _ := getAccessResources(bootstrapped)

	// Sidecar reconcile the BucketAccess
	// If BucketAccess management is not handed off to the sidecar, this will be a noop
	finAccess, err := sidecartest.ReconcileOpinionatedS3BucketAccess(t, bootstrapped, cositest.NsName(initAccess))
	require.NoError(t, err)

	require.NoError(t, r.Delete(ctx, finAccess)) // Delete the BucketAccess

	// If BucketAccess management is not handed off to the sidecar, this will be a noop
	delAccess, err := sidecartest.ReconcileOpinionatedS3BucketAccess(t, bootstrapped, cositest.NsName(initAccess))
	require.NoError(t, err)
	assert.NotNil(t, delAccess) // sidecar should not remove the finalizer

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
	assert.NoError(t, err)
	assert.Empty(t, res)

	_, rwClaim, roClaim = getAccessResources(bootstrapped)

	bootstrapped.AssertResourceDoesNotExist(t, cositest.NsName(initAccess), &cosiapi.BucketAccess{})

	return rwClaim, roClaim
}

func TestBucketAccessReconcile(t *testing.T) {
	t.Run("successful initialization", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		rwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		roClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		rwBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(rwClaim))
		require.NoError(t, err)
		roBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(roClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		rwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		require.True(t, *rwClaim.Status.ReadyToUse)
		roClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)
		require.True(t, *roClaim.Status.ReadyToUse)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		assert.Equal(t, "", status.AccountID)
		assert.Equal(t,
			[]cosiapi.AccessedBucket{
				{
					BucketName:      rwBucket.Name,
					BucketID:        rwBucket.Status.BucketID,
					BucketClaimName: "readwrite-bucket",
				},
				{
					BucketName:      roBucket.Name,
					BucketID:        roBucket.Status.BucketID,
					BucketClaimName: "readonly-bucket",
				},
			},
			status.AccessedBuckets,
		)
		assert.Equal(t, s3DriverName, status.DriverName)
		assert.Equal(t, "Key", string(status.AuthenticationType))
		assert.Equal(t,
			map[string]string{
				"maxSize": "100Gi",
				"maxIops": "10",
			},
			status.Parameters,
		)
		// Controller initialization does not provision the access, so Provisioned stays
		// Unknown/Reconciling until the Sidecar grants access.
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)

		assert.True(t, bucketaccess.ManagedBySidecar(access))                       // MUST hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST be fully initialized
		assert.NoError(t, err)
		assert.True(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("reconcile again", func(t *testing.T) {
			bootstrapped := bootstrapped.MustCopy() // copy prior test world state
			ctx := bootstrapped.ContextWithLogger
			r := accessReconcilerForClient(bootstrapped.Client)

			initAccess, initRwClaim, initRoClaim := getAccessResources(bootstrapped)

			// using the same client and stuff from before
			res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			access, rwClaim, roClaim := getAccessResources(bootstrapped)

			assert.Equal(t, initAccess, access)

			assert.Equal(t, initRwClaim, rwClaim)
			assert.Equal(t, initRoClaim, roClaim)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})

		t.Run("a new BucketAccess references a shared claim", func(t *testing.T) {
			bootstrapped := bootstrapped.MustCopy()
			r := accessReconcilerForClient(bootstrapped.Client)
			ctx := bootstrapped.ContextWithLogger

			newAccess := baseAccess.DeepCopy()
			newAccess.Name = "new-access"
			newAccess.Spec.BucketClaims = []cosiapi.BucketClaimAccess{
				baseAccess.Spec.BucketClaims[0], // rwClaim shared between accesses
			}
			require.NoError(t, r.Create(ctx, newAccess))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(newAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			newAccessReconciled := cosiapi.BucketAccess{}
			require.NoError(t, r.Get(ctx, cositest.NsName(newAccess), &newAccessReconciled))
			assert.True(t, bucketaccess.ManagedBySidecar(&newAccessReconciled)) // quick validation

			t.Run("subsequent original deletion", func(t *testing.T) {
				rwClaim, roClaim := testShouldDelete(t, bootstrapped)

				// new access still references this, so the annotation should be present
				assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

				// no access references this, so the annotation should be absent
				assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			})
		})
	})

	t.Run("one bucketclaim does not exist", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			// readonly-bucket claim doesn't exist
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		rwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(rwClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		rwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		require.True(t, *rwClaim.Status.ReadyToUse)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		// waiting for prerequisites is not an error: Provisioned stays Unknown/Reconciling
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Nil(t, roClaim) // does not exist

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.Nil(t, roClaim)
		})
	})

	t.Run("1 claim ready, 1 claim provisioning", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		_, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		roClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)

		// reconcile only one intermediate Bucket
		// rwBucket is still provisioning
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(roClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		roClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)
		require.True(t, *roClaim.Status.ReadyToUse)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		// waiting for prerequisites is not an error: Provisioned stays Unknown/Reconciling
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("1 claim provisioning, 1 claim deleting", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		_, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		roClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		// rwBucket is still provisioning
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(roClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		roClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)
		require.True(t, *roClaim.Status.ReadyToUse)

		// Fully-reconciled read-only claim begins being deleted
		require.NoError(t, bootstrapped.Client.Delete(ctx, baseReadOnlyClaim.DeepCopy()))

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "data integrity for deleting BucketClaim \"readonly-bucket\" is not guaranteed",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("1 claim ready, 1 claim protocol unsupported", func(t *testing.T) {
		baseGcsClaim := cositest.OpinionatedGcsBucketClaim("my-ns", "readonly-bucket")

		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
			// GCS bucket claim and class
			baseGcsClaim,
			cositest.OpinionatedGcsBucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		rwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		gcsClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseGcsClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(rwClaim))
		require.NoError(t, err)
		_, err = sidecartest.ReconcileOpinionatedGcsBucket(t, bootstrapped, cositest.BucketNsName(gcsClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		rwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		require.True(t, *rwClaim.Status.ReadyToUse)
		gcsClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseGcsClaim))
		require.NoError(t, err)
		require.True(t, *gcsClaim.Status.ReadyToUse)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, gcsClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "does not support protocol",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, gcsClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("bucketaccessclass does not exist", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			// class doesn't exist
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// no need for BucketClaims to be ready

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		// plain retryable error: Provisioned stays Unknown/Reconciling
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: `BucketAccessClass "s3-class" not found`,
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("err bucketaccessclass disallows multi-bucket access", func(t *testing.T) {
		class := baseAccessClass.DeepCopy()
		class.Spec.MultiBucketAccess = cosiapi.MultiBucketAccessSingleBucket

		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			class,
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// no need for BucketClaims to be ready

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "multi-bucket access",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("single-bucket succeeds when multi-bucket access is disallowed", func(t *testing.T) {
		access := baseAccess.DeepCopy()
		access.Spec.BucketClaims = []cosiapi.BucketClaimAccess{
			baseAccess.DeepCopy().Spec.BucketClaims[0],
		}

		class := baseAccessClass.DeepCopy()
		class.Spec.MultiBucketAccess = cosiapi.MultiBucketAccessSingleBucket

		bootstrapped := cositest.MustBootstrap(t,
			access,
			class,
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// reconcile BucketClaims to create intermediate Buckets
		rwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		roClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		rwBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(rwClaim))
		require.NoError(t, err)
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(roClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		rwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		require.True(t, *rwClaim.Status.ReadyToUse)
		roClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)
		require.True(t, *roClaim.Status.ReadyToUse)

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		access, rwClaim, roClaim = getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		assert.Equal(t, "", status.AccountID)
		assert.Equal(t,
			[]cosiapi.AccessedBucket{
				{
					BucketName:      rwBucket.Name,
					BucketID:        rwBucket.Status.BucketID,
					BucketClaimName: "readwrite-bucket",
				},
			},
			status.AccessedBuckets,
		)
		assert.Equal(t, s3DriverName, status.DriverName)
		assert.Equal(t, "Key", string(status.AuthenticationType))
		assert.Equal(t,
			map[string]string{
				"maxSize": "100Gi",
				"maxIops": "10",
			},
			status.Parameters,
		)
		// Controller initialization does not provision the access, so Provisioned stays
		// Unknown/Reconciling until the Sidecar grants access.
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)

		assert.True(t, bucketaccess.ManagedBySidecar(access))                       // MUST hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST be fully initialized
		assert.NoError(t, err)
		assert.True(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation) // not referenced

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("err bucketaccessclass disallows write modes", func(t *testing.T) {
		class := baseAccessClass.DeepCopy()
		class.Spec.DisallowedBucketAccessModes = cosiapi.DisallowedBucketAccessModes{
			ObjectData: []cosiapi.BucketAccessMode{
				cosiapi.BucketAccessModeReadWrite,
				cosiapi.BucketAccessModeWriteOnly,
			},
		}

		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			class,
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// no need for BucketClaims to be ready

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "ReadWrite",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.Contains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("err duplicate BucketClaim reference", func(t *testing.T) {
		// In testing, CEL validation rules catch this, but test it here to be careful
		access := baseAccess.DeepCopy()
		access.Spec.BucketClaims = []cosiapi.BucketClaimAccess{
			baseAccess.DeepCopy().Spec.BucketClaims[0],
			baseAccess.DeepCopy().Spec.BucketClaims[0],
		}

		bootstrapped := cositest.MustBootstrap(t,
			access,
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
			cositest.OpinionatedS3BucketClass(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// no need for BucketClaims to be ready

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, roClaim := getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		status := access.Status
		assert.False(t, *status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "readwrite-bucket",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Equal(t, "", status.AccountID)
		assert.Empty(t, status.AccessedBuckets)
		assert.Empty(t, status.DriverName)
		assert.Empty(t, status.AuthenticationType)
		assert.Empty(t, status.Parameters)

		assert.False(t, bucketaccess.ManagedBySidecar(access))                      // MUST NOT hand off to sidecar
		initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status) // MUST NOT be initialized
		assert.NoError(t, err)
		assert.False(t, initialized)

		assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)

		t.Run("subsequent deletion", func(t *testing.T) {
			rwClaim, roClaim := testShouldDelete(t, bootstrapped)

			assert.NotContains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
			assert.NotContains(t, roClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation)
		})
	})

	t.Run("bound Bucket does not exist", func(t *testing.T) {
		access := baseAccess.DeepCopy()
		access.Spec.BucketClaims = []cosiapi.BucketClaimAccess{
			baseAccess.Spec.BucketClaims[0],
		}
		claim := baseReadWriteClaim.DeepCopy()
		claim.Status.BoundBucketName = "missing-bucket"
		// no Bucket named "missing-bucket" exists

		bootstrapped := cositest.MustBootstrap(t,
			access,
			baseAccessClass.DeepCopy(),
			claim,
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, _, _ = getAccessResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer)
		assert.False(t, *access.Status.ReadyToUse)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.ResourcesInvalidConditionReason,
			Message: "has gone missing",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown, // TODO: should be False
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Empty(t, access.Status.AccessedBuckets)
		assert.False(t, bucketaccess.ManagedBySidecar(access)) // MUST NOT hand off to sidecar
	})

	t.Run("deletion sets Provisioned=False/Deleting", func(t *testing.T) {
		bootstrapped := cositest.MustBootstrap(t,
			baseAccess.DeepCopy(),
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		// Reconcile once so the protection finalizer is added and the referenced
		// BucketClaims are marked. This waits on the claims (not an error), which is fine.
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		require.NoError(t, err)

		initAccess, _, _ := getAccessResources(bootstrapped)
		require.NoError(t, r.Delete(ctx, initAccess))

		// Fail BucketClaim updates so deletion cleanup stops after the status update
		// that sets Provisioned=False/Deleting, leaving the BucketAccess in place to
		// observe. A successful controller deletion removes the finalizer and the
		// BucketAccess itself, leaving no object to assert conditions on.
		withWatch, ok := bootstrapped.Client.(client.WithWatch)
		require.True(t, ok)
		failingClient := interceptor.NewClient(withWatch, interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, isClaim := obj.(*cosiapi.BucketClaim); isClaim {
					return errors.New("fake BucketClaim update error")
				}
				return c.Update(ctx, obj, opts...)
			},
		})
		deleteReconciler := &controller.BucketAccessReconciler{
			Client: failingClient,
			Scheme: failingClient.Scheme(),
		}

		res, err := deleteReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, rwClaim, _ := getAccessResources(bootstrapped)
		require.NotNil(t, access)
		assert.Contains(t, access.GetFinalizers(), cosiapi.ProtectionFinalizer) // deletion did not finish
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.DeletingConditionReason,
			Message: "BucketAccess is being deleted",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		assert.Contains(t, rwClaim.Annotations, cosiapi.HasBucketAccessReferencesAnnotation) // unmark failed
	})

	t.Run("Provisioned=True is not overwritten by a non-retryable error", func(t *testing.T) {
		// Preset a fully-initialized, already-provisioned BucketAccess that the
		// Controller has reclaimed via the management override annotation. The
		// Controller must refuse to manage it, but that non-retryable error must
		// not downgrade Provisioned=True: Provisioned is monotonic.
		access := baseAccess.DeepCopy()
		access.Annotations = map[string]string{cosiapi.ControllerManagementOverrideAnnotation: ""}
		access.Status.ReadyToUse = ptr.To(false)
		access.Status.DriverName = s3DriverName
		access.Status.AuthenticationType = cosiapi.BucketAccessAuthenticationTypeKey
		access.Status.AccessedBuckets = []cosiapi.AccessedBucket{
			{BucketName: "some-bucket", BucketID: "some-id", BucketClaimName: "readwrite-bucket"},
		}
		access.Status.Conditions = []metav1.Condition{
			{
				Type:               cosiapi.ProvisionedConditionType,
				Status:             metav1.ConditionTrue,
				Reason:             cosiapi.SucceededConditionReason,
				Message:            "BucketAccess provisioning succeeded",
				LastTransitionTime: metav1.Now(),
			},
		}

		bootstrapped := cositest.MustBootstrap(t,
			access,
			baseAccessClass.DeepCopy(),
			baseReadWriteClaim.DeepCopy(),
			baseReadOnlyClaim.DeepCopy(),
		)
		r := accessReconcilerForClient(bootstrapped.Client)
		ctx := bootstrapped.ContextWithLogger

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.Error(t, err)
		assert.ErrorContains(t, err, "should be managed by COSI Sidecar")
		assert.ErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		access, _, _ = getAccessResources(bootstrapped)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionTrue, // MONOTONIC! Do not revert here
			Reason:  cosiapi.SucceededConditionReason,
			Message: "BucketAccess provisioning succeeded",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, access.Status.Conditions)
	})

	// TODO: deletion test where another bucketaccess is referencing one of the claims
}
