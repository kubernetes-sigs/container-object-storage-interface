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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	controller "sigs.k8s.io/container-object-storage-interface/controller/pkg/reconciler"
	internalapi "sigs.k8s.io/container-object-storage-interface/internal/api"
	cositest "sigs.k8s.io/container-object-storage-interface/internal/test"
	sidecartest "sigs.k8s.io/container-object-storage-interface/internal/test/sidecar"
	cosiproto "sigs.k8s.io/container-object-storage-interface/proto"
)

var (
	// use the opinionated S3 class's driver name so we can use test utils to simulate sidecar
	// behavior tests that depend on Bucket reconciliation
	s3DriverName = cositest.OpinionatedS3BucketClass().Spec.DriverName

	// valid claim used by dynamic provisioning tests
	baseDynamicClaim = cosiapi.BucketClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-bucket",
			Namespace: "my-ns",
			UID:       "dynamicuid",
		},
		Spec: cosiapi.BucketClaimSpec{
			BucketClassName: "s3-class",
			Protocols: []cosiapi.ObjectProtocol{
				cosiapi.ObjectProtocolS3,
			},
		},
	}

	// valid class compatible with dynamic claim above
	baseBucketClass = cosiapi.BucketClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "s3-class",
		},
		Spec: cosiapi.BucketClassSpec{
			DriverName:     s3DriverName,
			DeletionPolicy: cosiapi.BucketDeletionPolicyDelete,
			Parameters: map[string]string{
				"maxSize": "100Gi",
				"maxIops": "10",
			},
		},
	}

	// valid claim used by static provisioning tests
	baseStaticClaim = cosiapi.BucketClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-bucket", // same name as dynamic so Get() can be reused between tests
			Namespace: "my-ns",
			UID:       "staticuid",
		},
		Spec: cosiapi.BucketClaimSpec{
			ExistingBucketName: "static-bucket",
			Protocols: []cosiapi.ObjectProtocol{
				cosiapi.ObjectProtocolS3,
			},
		},
	}

	// valid static bucket compatible with static claim above
	baseStaticBucket = cosiapi.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name: "static-bucket",
		},
		Spec: cosiapi.BucketSpec{
			DriverName:     cositest.OpinionatedS3BucketClass().Spec.DriverName,
			DeletionPolicy: cosiapi.BucketDeletionPolicyRetain,
			BucketClaimRef: cosiapi.BucketClaimReference{
				Name:      "my-bucket",
				Namespace: "my-ns",
				UID:       "staticuid",
			},
		},
	}
)

// Get claim and both dynamic and static buckets.
func getAllClaimResources(
	bootstrapped *cositest.Dependencies,
) (
	claim *cosiapi.BucketClaim,
	dynamicBucket *cosiapi.Bucket,
	staticBucket *cosiapi.Bucket,
) {
	ctx := bootstrapped.ContextWithLogger
	client := bootstrapped.Client
	var err error

	claim = &cosiapi.BucketClaim{}
	err = client.Get(ctx, cositest.NsName(&baseDynamicClaim), claim)
	if err != nil {
		claim = nil
	}
	dynamicBucket = &cosiapi.Bucket{}
	err = client.Get(ctx, types.NamespacedName{Name: "bc-dynamicuid"}, dynamicBucket)
	if err != nil {
		dynamicBucket = nil
	}
	staticBucket = &cosiapi.Bucket{}
	err = client.Get(ctx, cositest.NsName(&baseStaticBucket), staticBucket)
	if err != nil {
		staticBucket = nil
	}

	return claim, dynamicBucket, staticBucket
}

// Get claim and its associated bucket. Requires the claim to have been reconciled at least once.
func getClaimAndBucket(
	bootstrapped *cositest.Dependencies,
) (
	claim *cosiapi.BucketClaim,
	bucket *cosiapi.Bucket,
) {
	ctx := bootstrapped.ContextWithLogger
	client := bootstrapped.Client
	var err error

	claim = &cosiapi.BucketClaim{}
	err = client.Get(ctx, cositest.NsName(&baseDynamicClaim), claim)
	if err != nil {
		claim = nil
	}

	bucket = &cosiapi.Bucket{}
	err = client.Get(ctx, cositest.BucketNsName(claim), bucket)
	if err != nil {
		bucket = nil
	}

	return claim, bucket
}

func claimReconcilerForClient(client client.Client) *controller.BucketClaimReconciler {
	return &controller.BucketClaimReconciler{
		Client: client,
		Scheme: client.Scheme(),
	}
}

// Test dynamic provisioning, successful initialization, using base class and claim
func dynamicInitializationTest(t *testing.T) (
	bootstrappedDeps *cositest.Dependencies,
) {
	bootstrapped := cositest.MustBootstrap(t,
		baseDynamicClaim.DeepCopy(),
		baseBucketClass.DeepCopy(),
	)
	r := claimReconcilerForClient(bootstrapped.Client)
	ctx := bootstrapped.ContextWithLogger

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
	assert.NoError(t, err)
	assert.Empty(t, res)

	claim, bucket, _ := getAllClaimResources(bootstrapped)

	assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
	status := claim.Status
	assert.Equal(t, "bc-dynamicuid", status.BoundBucketName)
	assert.Empty(t, status.Protocols)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ProvisionedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ProvisionFailedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ResourcesValidatedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)

	// intermediate bucket generation is already thoroughly tested elsewhere
	// just test a couple basic fields to ensure it's integrated
	assert.NotContains(t, bucket.GetFinalizers(), internalapi.ProtectionFinalizer)
	assert.Equal(t, baseBucketClass.Spec.DriverName, bucket.Spec.DriverName)
	assert.Equal(t, baseDynamicClaim.Spec.Protocols, bucket.Spec.Protocols)
	assert.Empty(t, bucket.Status)

	return bootstrapped
}

// Test static provisioning, successful initialization, using base static claim and bucket
func staticInitializationTest(
	t *testing.T,
	presetBcUid bool, // whether to "preset" the BucketClaimRef UID to that of the claim
) (
	bootstrappedDeps *cositest.Dependencies,
) {
	initBucket := baseStaticBucket.DeepCopy()
	if presetBcUid {
		initBucket.Spec.BucketClaimRef.UID = baseStaticClaim.UID
	} else {
		initBucket.Spec.BucketClaimRef.UID = ""
	}
	bootstrapped := cositest.MustBootstrap(t,
		baseStaticClaim.DeepCopy(),
		initBucket,
	)
	r := claimReconcilerForClient(bootstrapped.Client)
	ctx := bootstrapped.ContextWithLogger

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseStaticClaim)})
	assert.NoError(t, err)
	assert.Empty(t, res)

	claim, dynamicBucket, staticBucket := getAllClaimResources(bootstrapped)

	assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
	assert.Equal(t, "static-bucket", claim.Status.BoundBucketName)
	assert.Empty(t, claim.Status.Protocols)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ProvisionedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ProvisionFailedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)
	cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
		Type:    cosiapi.ResourcesValidatedConditionType,
		Status:  metav1.ConditionUnknown,
		Reason:  "Reconciling",
		Message: "Reconciling",
	}, claim.Status.Conditions)

	// Bucket claim ref UID must match claim UID
	// set either by controller or by admin
	assert.Equal(t, "staticuid", string(staticBucket.Spec.BucketClaimRef.UID))

	{ // bucket should be otherwise unchanged since it's statically provisioned
		initWithRefUid := initBucket.DeepCopy()
		initWithRefUid.Spec.BucketClaimRef.UID = "staticuid"
		assert.Equal(t, initWithRefUid.Finalizers, staticBucket.Finalizers)
		assert.Equal(t, initWithRefUid.Spec, staticBucket.Spec)
		assert.Equal(t, initWithRefUid.Status, staticBucket.Status)
	}

	assert.Nil(t, dynamicBucket) // dynamic bucket should not exist

	return bootstrapped
}

func deletionTestSuite(t *testing.T,
	deps *cositest.Dependencies,
) {
	t.Run("deletionPolicy=Retain", func(t *testing.T) {
		bootstrapped := deps.MustCopy() // copy prior test world state
		ctx := bootstrapped.ContextWithLogger
		r := claimReconcilerForClient(bootstrapped.Client)

		initClaim, initBucket := getClaimAndBucket(bootstrapped)
		require.NotNil(t, initBucket)

		initBucket.Spec.DeletionPolicy = cosiapi.BucketDeletionPolicyRetain
		require.NoError(t, r.Update(ctx, initBucket))

		require.NoError(t, r.Delete(ctx, initClaim))

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
		assert.NoError(t, err)
		// assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
		assert.Empty(t, res)

		bootstrapped.AssertResourceDoesNotExist(t, cositest.NsName(&baseDynamicClaim), &cosiapi.BucketClaim{})

		bucket := &cosiapi.Bucket{}
		require.NoError(t, r.Get(ctx, cositest.NsName(initBucket), bucket))

		require.NotNil(t, bucket)
		assert.Contains(t, bucket.GetAnnotations(), internalapi.BucketClaimBeingDeletedAnnotation)
		assert.Equal(t, initBucket.Spec, bucket.Spec)
		assert.Equal(t, initBucket.Status, bucket.Status)
	})

	t.Run("deletionPolicy=Delete", func(t *testing.T) {
		bootstrapped := deps.MustCopy() // copy prior test world state
		ctx := bootstrapped.ContextWithLogger
		r := claimReconcilerForClient(bootstrapped.Client)

		initClaim, initBucket := getClaimAndBucket(bootstrapped)
		require.NotNil(t, initBucket)
		bucketHasFinalizer := len(initBucket.GetFinalizers()) > 0

		initBucket.Spec.DeletionPolicy = cosiapi.BucketDeletionPolicyDelete
		require.NoError(t, r.Update(ctx, initBucket))

		require.NoError(t, r.Delete(ctx, initClaim))

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		claim, bucket := getClaimAndBucket(bootstrapped)

		// claim waiting for Bucket deletion
		assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
		assert.Equal(t, initClaim.Spec, claim.Spec)
		assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName)
		assert.Equal(t, initClaim.Status.Protocols, claim.Status.Protocols)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionedConditionType,
			Status:  metav1.ConditionFalse,
			Reason:  cosiapi.DeletingConditionReason,
			Message: "BucketClaim is being deleted",
		}, claim.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ProvisionFailedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, claim.Status.Conditions)
		cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
			Type:    cosiapi.ResourcesValidatedConditionType,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Reconciling",
		}, claim.Status.Conditions)

		if !bucketHasFinalizer {
			// If Bucket had no finalizer before deletion, Bucket will delete immediately.
			assert.Nil(t, bucket)
			return
		}

		require.NotNil(t, bucket)
		assert.Contains(t, bucket.GetAnnotations(), internalapi.BucketClaimBeingDeletedAnnotation)
		assert.Contains(t, bucket.GetFinalizers(), internalapi.ProtectionFinalizer)
		assert.NotZero(t, bucket.GetDeletionTimestamp())
		assert.Equal(t, initBucket.Spec, bucket.Spec)
		assert.Equal(t, initBucket.Status, bucket.Status)
	})
}

func deletionTestSuiteWithoutBucket(t *testing.T,
	deps *cositest.Dependencies,
) {
	bootstrapped := deps.MustCopy() // copy prior test world state
	ctx := bootstrapped.ContextWithLogger
	r := claimReconcilerForClient(bootstrapped.Client)

	initClaim, initBucket := getClaimAndBucket(bootstrapped)
	require.NotNil(t, initClaim)
	assert.Nil(t, initBucket) // bucket should not exist at start of this test deletionTestSuiteWithoutBucket

	require.NoError(t, r.Delete(ctx, initClaim))

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
	assert.NoError(t, err)
	assert.Empty(t, res)

	bootstrapped.AssertResourceDoesNotExist(t, cositest.NsName(&baseDynamicClaim), &cosiapi.BucketClaim{})
	bootstrapped.AssertResourceDoesNotExist(t, cositest.BucketNsName(initClaim), &cosiapi.Bucket{})
}

func TestBucketClaimReconcile(t *testing.T) {
	// A lot of things can happen after successful initialization. Test all of them, building off of
	// successful initialization with subsequent tests.
	t.Run("successful initialization", func(t *testing.T) {
		type testDef struct {
			name            string
			testInitialFunc func(t *testing.T) *cositest.Dependencies
		}
		tests := []testDef{
			{
				name:            "dynamic provisioning",
				testInitialFunc: dynamicInitializationTest,
			},
			{
				name: "static provisioning (preset UID)",
				testInitialFunc: func(t *testing.T) *cositest.Dependencies {
					return staticInitializationTest(t, true)
				},
			},
			{
				name: "static provisioning (no preset UID)",
				testInitialFunc: func(t *testing.T) *cositest.Dependencies {
					return staticInitializationTest(t, false)
				},
			},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				initBootstrapped := test.testInitialFunc(t)

				// ensure that subtests have bucket info on the claim
				_, initBucket := getClaimAndBucket(initBootstrapped)
				require.NotNil(t, initBucket)

				t.Run("reconcile again", func(t *testing.T) {
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					require.NotNil(t, initBucket)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					assert.NoError(t, err)
					assert.Empty(t, res)

					claim, bucket := getClaimAndBucket(bootstrapped)

					// claim should be unchanged since bucket is not ready
					assert.Equal(t, initClaim.Finalizers, claim.Finalizers)
					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status, claim.Status)

					assert.Equal(t, initBucket.Spec, bucket.Spec)
					assert.Equal(t, initBucket.Status, bucket.Status)

					buckets := &cosiapi.BucketList{}
					assert.NoError(t, r.List(ctx, buckets))
					assert.Len(t, buckets.Items, 1) // no other bucket should be created
				})

				t.Run("deletion before Bucket reconcile", func(t *testing.T) {
					deletionTestSuite(t, initBootstrapped)
				})

				t.Run("completion after Bucket ready", func(t *testing.T) {
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					initClaim, initBucket := getClaimAndBucket(bootstrapped)

					// Reconcile Bucket using sidecar logic
					initBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.NsName(initBucket))
					require.NoError(t, err)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					assert.NoError(t, err)
					assert.Empty(t, res)

					claim, bucket := getClaimAndBucket(bootstrapped)

					assert.Equal(t, initClaim.Finalizers, claim.Finalizers)
					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName) // still bound to same bucket
					assert.Equal(t, []cosiapi.ObjectProtocol{cosiapi.ObjectProtocolS3}, claim.Status.Protocols)
					// The BucketClaim controller is the sole manager of claim status, so it
					// marks the claim provisioned once its Bucket is provisioned.
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionTrue,
						Reason:  cosiapi.SucceededConditionReason,
						Message: "Bucket reports: Bucket provisioning succeeded",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)

					assert.Equal(t, initBucket.Spec, bucket.Spec)
					assert.Equal(t, initBucket.Status, bucket.Status)

					buckets := &cosiapi.BucketList{}
					assert.NoError(t, r.List(ctx, buckets))
					assert.Len(t, buckets.Items, 1) // no other bucket should be created

					t.Run("subsequent deletion", func(t *testing.T) {
						deletionTestSuite(t, initBootstrapped)
					})
				})

				t.Run("not ready after Bucket ID generated but not provisioned", func(t *testing.T) {
					// The sidecar's DriverGenerateBucketId call persists status.bucketID before any
					// backend bucket exists. A set bucketID alone must not mark the claim ready,
					// since the claim is formally provisioned when the Bucket's Provisioned==True.

					// Set up: run the real sidecar Bucket reconciler against a driver that
					// implements DriverGenerateBucketId but fails DriverCreateBucket, so the
					// Bucket is left with an ID but unprovisioned by the production code path
					// rather than by the test writing status directly.
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, bucketToProvision := getClaimAndBucket(bootstrapped)
					idOnlyServer := cositest.FakeProvisionerServer{
						GenerateBucketIdFunc: sidecartest.OpinionatedGenerateBucketIdFunc,
						// nolint:lll
						CreateBucketFunc: func(ctx context.Context, dcbr *cosiproto.DriverCreateBucketRequest) (*cosiproto.DriverCreateBucketResponse, error) {
							return nil, status.Error(codes.Unavailable, "backend not ready")
						},
					}
					_, err := sidecartest.ReconcileBucket(t, bootstrapped, &idOnlyServer,
						sidecartest.OpinionatedS3DriverInfo(), cositest.NsName(bucketToProvision))
					require.Error(t, err) // DriverCreateBucket failed, so the Bucket never became ready

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					require.NotEmpty(t, initBucket.Status.BucketID) // DriverGenerateBucketId's ID was persisted
					// the retryable driver error left the Bucket's conditions in Reconciling
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, initBucket.Status.Conditions)

					// Act: reconcile the BucketClaim against that unprovisioned Bucket.
					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})

					// Expect: success with no requeue. The claim mirrors the Bucket's (not ready)
					// status, and the Bucket watch re-enqueues the claim when the Bucket's
					// Provisioned condition becomes True.
					assert.NoError(t, err)
					assert.Empty(t, res)

					// Validate: the claim is still bound and not ready, with no protocols, and
					// the controller did not write to the Bucket it doesn't own the status of.
					claim, bucket := getClaimAndBucket(bootstrapped)

					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName)
					assert.Empty(t, claim.Status.Protocols)
					// claim provisioning does not advance while the Bucket is not provisioned
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)

					// the sidecar owns the Bucket status; the controller must not touch it
					assert.Equal(t, initBucket.Status, bucket.Status)
				})

				t.Run("terminal error when ready Bucket has no ID", func(t *testing.T) {
					// Provisioned is True but bucketID is absent. The Sidecar never writes this
					// combination, so COSI cannot tell how this state came about. Treat it as an
					// ambiguous internal error that retrying won't fix.

					// Set up: fully provision the Bucket with the sidecar reconciler, then clear
					// status.bucketID.
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, bucketToProvision := getClaimAndBucket(bootstrapped)
					noIdBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(
						t, bootstrapped, cositest.NsName(bucketToProvision))
					require.NoError(t, err)
					cositest.AssertProvisioned(t, noIdBucket.Status.Conditions)

					// clear the BucketID
					noIdBucket.Status.BucketID = ""
					require.NoError(t, bootstrapped.Client.Status().Update(ctx, noIdBucket))

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					require.Empty(t, initBucket.Status.BucketID)
					cositest.AssertProvisioned(t, initBucket.Status.Conditions)

					// Act: reconcile the BucketClaim against that Bucket.
					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})

					// Expect: terminal error, so the reconciler does not retry with backoff.
					assert.Error(t, err)
					assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					assert.Empty(t, res)

					// Validate: the claim never became ready, and the controller did not write to
					// the Bucket it doesn't own the status of.
					claim, bucket := getClaimAndBucket(bootstrapped)

					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName)
					assert.Empty(t, claim.Status.Protocols)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionFalse,
						Reason:  cosiapi.NonRetryableInternalErrorConditionReason,
						Message: "provisioned Bucket has no bucket ID",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown, // TODO: should be False
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)

					// the sidecar owns the Bucket status; the controller must not touch it
					assert.Equal(t, initBucket.Status, bucket.Status)
				})

				t.Run("terminal error when ready Bucket supports no protocols", func(t *testing.T) {
					// The driver reported the Bucket as provisioned despite supporting no
					// protocols. The driver's behavior will not change on retry, so this is a
					// non-retryable driver error.

					// Set up: fully provision the Bucket with the sidecar reconciler, then clear
					// status.protocols.
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, bucketToProvision := getClaimAndBucket(bootstrapped)
					noProtoBucket, err := sidecartest.ReconcileOpinionatedS3Bucket(
						t, bootstrapped, cositest.NsName(bucketToProvision))
					require.NoError(t, err)
					cositest.AssertProvisioned(t, noProtoBucket.Status.Conditions)
					require.NotEmpty(t, noProtoBucket.Status.Protocols)

					// clear the protocols
					noProtoBucket.Status.Protocols = nil
					require.NoError(t, bootstrapped.Client.Status().Update(ctx, noProtoBucket))

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					require.Empty(t, initBucket.Status.Protocols)
					cositest.AssertProvisioned(t, initBucket.Status.Conditions)

					// Act: reconcile the BucketClaim against that Bucket.
					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})

					// Expect: terminal error, so the reconciler does not retry with backoff.
					assert.Error(t, err)
					assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					assert.Empty(t, res)

					// Validate: the claim never became ready, and the controller did not write to
					// the Bucket it doesn't own the status of.
					claim, bucket := getClaimAndBucket(bootstrapped)

					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName)
					assert.Empty(t, claim.Status.Protocols)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionFalse,
						Reason:  cosiapi.NonRetryableDriverErrorConditionReason,
						Message: "provisioned Bucket supports no protocols",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown, // TODO: should be False
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)

					// the sidecar owns the Bucket status; the controller must not touch it
					assert.Equal(t, initBucket.Status, bucket.Status)
				})

				t.Run("still waiting after Bucket error", func(t *testing.T) {
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					// make Bucket incompatible with Sidecar reconciler so it errors
					_, errBucket := getClaimAndBucket(bootstrapped)
					errBucket.Spec.Protocols = []cosiapi.ObjectProtocol{cosiapi.ObjectProtocolGcs}
					require.NoError(t, bootstrapped.Client.Update(ctx, errBucket))

					// Reconcile Bucket using sidecar logic
					_, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.NsName(errBucket))
					require.Error(t, err)

					initClaim, initBucket := getClaimAndBucket(bootstrapped)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					assert.NoError(t, err)
					assert.Empty(t, res)

					claim, bucket := getClaimAndBucket(bootstrapped)

					// claim should be unchanged since bucket is not ready
					assert.Equal(t, initClaim.Finalizers, claim.Finalizers)
					assert.Equal(t, initClaim.Spec, claim.Spec)
					cositest.AssertStatusEqualIgnoringConditions(t, &claim.Status, &initClaim.Status)
					// mirror bucket progress
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionFalse,
						Reason:  cosiapi.ResourcesInvalidConditionReason,
						Message: "Bucket reports: ",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Bucket reports: Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Bucket reports: Reconciling",
					}, claim.Status.Conditions)

					assert.Equal(t, initBucket.Spec, bucket.Spec)
					assert.Equal(t, initBucket.Status, bucket.Status)

					buckets := &cosiapi.BucketList{}
					assert.NoError(t, r.List(ctx, buckets))
					assert.Len(t, buckets.Items, 1) // no other bucket should be created

					t.Run("subsequent deletion", func(t *testing.T) {
						deletionTestSuite(t, initBootstrapped)
					})
				})

				t.Run("bucket deleted before claim", func(t *testing.T) {
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, initBucket := getClaimAndBucket(bootstrapped)
					require.NotNil(t, initBucket)

					// Add the protection finalizer as the Sidecar would, so the Bucket lingers in
					// a deleting state instead of disappearing immediately.
					initBucket.Finalizers = append(initBucket.Finalizers, internalapi.ProtectionFinalizer)
					require.NoError(t, r.Update(ctx, initBucket))
					require.NoError(t, r.Delete(ctx, initBucket)) // delete Bucket before BucketClaim

					// Deleting the claim afterwards must behave the same as the normal orderings.
					// Notably, the Bucket still has to be annotated, or the Sidecar will never
					// release it and both resources stay stuck.
					deletionTestSuite(t, bootstrapped)
				})

				t.Run("err bucket force-deleted", func(t *testing.T) {
					// note: this is also equivalent to the BucketClaim `boundBucketName` not
					// matching the previous/intended bucket.

					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					require.NoError(t, r.Delete(ctx, initBucket)) // simulate force-delete of bucket while claim is bound

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					assert.Error(t, err) // TODO: should be NoError when Bucket watcher is set up
					assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					assert.ErrorContains(t, err, "unrecoverable degradation")
					assert.ErrorContains(t, err, "no longer exists")
					assert.Empty(t, res)

					claim, _ := getClaimAndBucket(bootstrapped)
					assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName) // still bound to missing bucket
					assert.Equal(t, initClaim.Status.Protocols, claim.Status.Protocols)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionFalse,
						Reason:  cosiapi.ResourcesInvalidConditionReason,
						Message: "unrecoverable degradation",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown, // TODO: should be False
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)

					buckets := &cosiapi.BucketList{}
					require.NoError(t, r.List(ctx, buckets))
					assert.Len(t, buckets.Items, 0) // no buckets should be created when claim is degraded

					t.Run("subsequent deletion", func(t *testing.T) {
						deletionTestSuite(t, initBootstrapped)
					})
				})

				t.Run("Provisioned=True is not overwritten by a non-retryable error", func(t *testing.T) {
					// Set up: complete claim provisioning so the claim has Provisioned=True, then
					// degrade the claim by desynchronizing status.boundBucketName from the
					// determined Bucket name. Provisioned is monotonic: the non-retryable error
					// must not downgrade Provisioned=True.
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, bucketToProvision := getClaimAndBucket(bootstrapped)
					_, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.NsName(bucketToProvision))
					require.NoError(t, err)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					require.NoError(t, err)
					assert.Empty(t, res)

					initClaim, _ := getClaimAndBucket(bootstrapped)
					cositest.AssertProvisioned(t, initClaim.Status.Conditions)

					// degrade the claim: boundBucketName no longer matches the determined name
					initClaim.Status.BoundBucketName = "does-not-match-determined-name"
					require.NoError(t, r.Status().Update(ctx, initClaim))

					// Act: reconcile the degraded claim.
					res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})

					// Expect: a terminal error that does not downgrade Provisioned=True.
					assert.Error(t, err)
					assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					assert.ErrorContains(t, err, "does not match determined name")
					assert.Empty(t, res)

					claim, _ := getClaimAndBucket(bootstrapped)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionTrue, // MONOTONIC! Do not revert here
						Reason:  cosiapi.SucceededConditionReason,
						Message: "Bucket reports: Bucket provisioning succeeded",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Reconciling",
					}, claim.Status.Conditions)
				})

				t.Run("Provisioned=True downgraded when Bucket Provisioned=False", func(t *testing.T) {
					// Set up: complete claim provisioning so the claim has Provisioned=True, then
					// make the Bucket report Provisioned=False, as the Sidecar would after
					// definite loss of the backend bucket. Unlike the claim's own errors (see test
					// above), a Bucket-reported Provisioned=False must reach the claim even though
					// it downgrades Provisioned=True: the claim's conditions exist to mirror the
					// Bucket's.
					bootstrapped := initBootstrapped.MustCopy() // copy prior test world state
					ctx := bootstrapped.ContextWithLogger
					r := claimReconcilerForClient(bootstrapped.Client)

					_, bucketToProvision := getClaimAndBucket(bootstrapped)
					_, err := sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.NsName(bucketToProvision))
					require.NoError(t, err)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					require.NoError(t, err)
					assert.Empty(t, res)

					initClaim, initBucket := getClaimAndBucket(bootstrapped)
					cositest.AssertProvisioned(t, initClaim.Status.Conditions) // claim is Provisioned=True

					// make the Bucket report Provisioned=False
					lostBucket := initBucket.DeepCopy()
					provCond := meta.FindStatusCondition(lostBucket.Status.Conditions, cosiapi.ProvisionedConditionType)
					require.NotNil(t, provCond)
					provCond.Status = metav1.ConditionFalse
					provCond.Reason = cosiapi.NonRetryableDriverErrorConditionReason
					provCond.Message = "definite loss of the backend bucket"
					require.NoError(t, bootstrapped.Client.Status().Update(ctx, lostBucket))

					// Act: reconcile the claim against the de-provisioned Bucket.
					res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})

					// Expect: no error and no requeue. The claim mirrors the Bucket's conditions
					// and waits for the Bucket to be provisioned again.
					assert.NoError(t, err)
					assert.Empty(t, res)

					// Validate: the claim mirrors the Bucket's Provisioned=False, downgrading
					// its own Provisioned=True, and does not otherwise change.
					claim, bucket := getClaimAndBucket(bootstrapped)

					assert.Equal(t, initClaim.Finalizers, claim.Finalizers)
					assert.Equal(t, initClaim.Spec, claim.Spec)
					assert.Equal(t, initClaim.Status.BoundBucketName, claim.Status.BoundBucketName) // still bound to same bucket
					assert.Equal(t, initClaim.Status.Protocols, claim.Status.Protocols)             // protocols only change when the Bucket is provisioned
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionFalse, // DOWNGRADED from True to mirror the Bucket
						Reason:  cosiapi.NonRetryableDriverErrorConditionReason,
						Message: "Bucket reports: definite loss of the backend bucket",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionFailedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Bucket reports: Reconciling",
					}, claim.Status.Conditions)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ResourcesValidatedConditionType,
						Status:  metav1.ConditionUnknown,
						Reason:  "Reconciling",
						Message: "Bucket reports: Reconciling",
					}, claim.Status.Conditions)

					// the sidecar owns the Bucket status; the controller must not touch it
					assert.Equal(t, lostBucket.Status, bucket.Status)
				})
			})
		}
	})

	t.Run("dynamic provisioning", func(t *testing.T) {
		t.Run("bucketclass does not exist", func(t *testing.T) {
			bootstrapped := cositest.MustBootstrap(t,
				baseDynamicClaim.DeepCopy(),
				// no bucketclass
			)
			r := controller.BucketClaimReconciler{
				Client: bootstrapped.Client,
				Scheme: bootstrapped.Client.Scheme(),
			}
			ctx := bootstrapped.ContextWithLogger

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil)) // no backoff; BucketClass watch re-enqueues the claim
			assert.ErrorContains(t, err, `BucketClass "s3-class" not found`)
			assert.Empty(t, res)

			claim, _, _ := getAllClaimResources(bootstrapped)

			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			status := claim.Status
			assert.Empty(t, status.BoundBucketName)
			assert.Empty(t, status.Protocols)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: `BucketClass "s3-class" not found`,
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be False
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)

			bootstrapped.AssertResourceDoesNotExist(t, types.NamespacedName{Name: "bc-dynamicuid"}, &cosiapi.Bucket{})

			t.Run("subsequent deletion", func(t *testing.T) {
				deletionTestSuiteWithoutBucket(t, bootstrapped)
			})

			t.Run("bucketclass created later", func(t *testing.T) {
				copied := bootstrapped.MustCopy()
				r := controller.BucketClaimReconciler{
					Client: copied.Client,
					Scheme: copied.Client.Scheme(),
				}
				ctx := copied.ContextWithLogger

				require.NoError(t, r.Create(ctx, baseBucketClass.DeepCopy()))

				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
				assert.NoError(t, err)
				assert.Empty(t, res)

				claim, bucket, _ := getAllClaimResources(copied)
				assert.Equal(t, "bc-dynamicuid", claim.Status.BoundBucketName)
				assert.Equal(t, baseBucketClass.Spec.DriverName, bucket.Spec.DriverName)
				// The earlier class-not-found condition remains: conditions are monotonic, so
				// the stale Provisioned=False persists until the claim's own provisioning
				// succeeds.
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionedConditionType,
					Status:  metav1.ConditionFalse,
					Reason:  cosiapi.ResourcesInvalidConditionReason,
					Message: `BucketClass "s3-class" not found`,
				}, claim.Status.Conditions)

				t.Run("claim provisions after Bucket provisions", func(t *testing.T) {
					// Complete the recovery: provision the Bucket with the sidecar, then
					// reconcile the claim. The stale Provisioned=False must upgrade to True.
					_, err := sidecartest.ReconcileOpinionatedS3Bucket(t, copied, cositest.NsName(bucket))
					require.NoError(t, err)

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
					assert.NoError(t, err)
					assert.Empty(t, res)

					claim, _, _ := getAllClaimResources(copied)
					assert.Equal(t, []cosiapi.ObjectProtocol{cosiapi.ObjectProtocolS3}, claim.Status.Protocols)
					cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
						Type:    cosiapi.ProvisionedConditionType,
						Status:  metav1.ConditionTrue,
						Reason:  cosiapi.SucceededConditionReason,
						Message: "Bucket reports: Bucket provisioning succeeded",
					}, claim.Status.Conditions)
				})
			})
		})
	})

	t.Run("static provisioning", func(t *testing.T) {
		t.Run("bucket does not exist", func(t *testing.T) {
			bootstrapped := cositest.MustBootstrap(t,
				baseStaticClaim.DeepCopy(),
				// no bucket
			)
			r := controller.BucketClaimReconciler{
				Client: bootstrapped.Client,
				Scheme: bootstrapped.Client.Scheme(),
			}
			ctx := bootstrapped.ContextWithLogger

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseStaticClaim)})
			assert.NoError(t, err) // not an error: the Bucket watch re-enqueues once it's created
			assert.Empty(t, res)

			claim, _, _ := getAllClaimResources(bootstrapped)

			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, baseStaticClaim.Spec, claim.Spec)
			assert.Empty(t, claim.Status.BoundBucketName)
			assert.Empty(t, claim.Status.Protocols)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)

			buckets := &cosiapi.BucketList{}
			assert.NoError(t, r.List(ctx, buckets))
			assert.Len(t, buckets.Items, 0) // no bucket should be created

			t.Run("subsequent deletion", func(t *testing.T) {
				deletionTestSuiteWithoutBucket(t, bootstrapped)
			})
		})

		t.Run("bucket created after initial reconcile", func(t *testing.T) {
			bootstrapped := cositest.MustBootstrap(t,
				baseStaticClaim.DeepCopy(),
				// no bucket
			)
			r := claimReconcilerForClient(bootstrapped.Client)
			ctx := bootstrapped.ContextWithLogger

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseStaticClaim)})
			require.NoError(t, err) // not an error: the Bucket watch re-enqueues once it's created
			assert.Empty(t, res)

			require.NoError(t, bootstrapped.Client.Create(ctx, baseStaticBucket.DeepCopy()))

			bucket, err := sidecartest.ReconcileOpinionatedS3Bucket(
				t,
				bootstrapped,
				cositest.NsName(&baseStaticBucket),
			)
			require.NoError(t, err)
			cositest.AssertProvisioned(t, bucket.Status.Conditions)

			res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseStaticClaim)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			claim, dynamicBucket, staticBucket := getAllClaimResources(bootstrapped)

			require.NotNil(t, claim)
			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			t.Logf("claim status: %#v\n", claim.Status)
			assert.Equal(t, "static-bucket", claim.Status.BoundBucketName)
			assert.Equal(t, bucket.Status.Protocols, claim.Status.Protocols)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
				Reason:  cosiapi.SucceededConditionReason,
				Message: "Bucket reports: Bucket provisioning succeeded",
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, claim.Status.Conditions)

			assert.Nil(t, dynamicBucket)
			assert.Equal(t, bucket.Status, staticBucket.Status)
		})

		t.Run("bucket bucketClaimRef mismatch", func(t *testing.T) {
			type bucketClaimRefMismatchTest struct {
				testName      string
				bucketRef     cosiapi.BucketClaimReference
				errorContains []string
			}
			tests := []bucketClaimRefMismatchTest{
				{
					"namespace mismatch",
					cosiapi.BucketClaimReference{
						Namespace: "other-namespace",
						Name:      baseStaticClaim.Name,
						UID:       "",
					},
					[]string{"namespace", "other-namespace"},
				},
				{
					"name mismatch",
					cosiapi.BucketClaimReference{
						Namespace: baseStaticClaim.Namespace,
						Name:      "other-claim-name",
						UID:       "",
					},
					[]string{"name", "other-claim-name"},
				},
				{
					"UID mismatch", // already bound to different claim
					cosiapi.BucketClaimReference{
						Namespace: baseStaticClaim.Namespace,
						Name:      baseStaticClaim.Name,
						UID:       types.UID("other-uid"),
					},
					[]string{"Bucket claim ref UID", "other-uid"},
				},
			}
			for _, tt := range tests {
				t.Run(tt.testName, func(t *testing.T) {
					bucketNoMatch := baseStaticBucket.DeepCopy()
					bucketNoMatch.Spec.BucketClaimRef = tt.bucketRef
					bootstrapped := cositest.MustBootstrap(t,
						baseStaticClaim.DeepCopy(),
						bucketNoMatch,
					)
					r := controller.BucketClaimReconciler{
						Client: bootstrapped.Client,
						Scheme: bootstrapped.Client.Scheme(),
					}
					ctx := bootstrapped.ContextWithLogger

					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseStaticClaim)})
					assert.Error(t, err)
					assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					for _, s := range tt.errorContains {
						assert.ErrorContains(t, err, s)
					}
					assert.Empty(t, res)

					claim, dynamicBucket, staticBucket := getAllClaimResources(bootstrapped)

					assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
					assert.Equal(t, baseStaticClaim.Spec, claim.Spec)
					provCond := meta.FindStatusCondition(claim.Status.Conditions, cosiapi.ProvisionedConditionType)
					require.NotNil(t, provCond)
					assert.Equal(t, metav1.ConditionFalse, provCond.Status)
					assert.Equal(t, cosiapi.ResourcesInvalidConditionReason, provCond.Reason)
					for _, s := range tt.errorContains {
						assert.Contains(t, provCond.Message, s)
					}
					assert.Empty(t, claim.Status.BoundBucketName)
					assert.Empty(t, claim.Status.Protocols)

					assert.Equal(t, bucketNoMatch, staticBucket)

					assert.Nil(t, dynamicBucket) // no dynamic bucket

					t.Run("subsequent deletion", func(t *testing.T) {
						bootstrapped := bootstrapped.MustCopy() // copy prior test world state
						ctx := bootstrapped.ContextWithLogger
						r := claimReconcilerForClient(bootstrapped.Client)

						initClaim, initBucket := getClaimAndBucket(bootstrapped)
						require.NotNil(t, initClaim)
						require.NotNil(t, initBucket)

						require.NoError(t, r.Delete(ctx, initClaim))

						res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
						assert.NoError(t, err)
						assert.Empty(t, res)

						bootstrapped.AssertResourceDoesNotExist(t, cositest.NsName(&baseDynamicClaim), &cosiapi.BucketClaim{})

						bucket := &cosiapi.Bucket{}
						require.NoError(t, r.Get(ctx, cositest.NsName(initBucket), bucket))
						assert.Equal(t, initBucket, bucket) // bucket unchanged since not matched to claim
					})
				})
			}
		})
	})

	t.Run("deletion blocked by BucketAccess references", func(t *testing.T) {
		deps := dynamicInitializationTest(t)

		t.Run("annotation present, blocks deletion", func(t *testing.T) {
			bootstrapped := deps.MustCopy()
			ctx := bootstrapped.ContextWithLogger
			r := claimReconcilerForClient(bootstrapped.Client)

			initClaim, initBucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, initClaim)
			require.NotNil(t, initBucket)

			access := &cosiapi.BucketAccess{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "my-access",
					Namespace: initClaim.Namespace,
				},
				Spec: cosiapi.BucketAccessSpec{
					BucketAccessClassName: "ignored",
					Protocol:              cosiapi.ObjectProtocolS3,
					BucketClaims: []cosiapi.BucketClaimAccess{
						{
							BucketClaimName: initClaim.Name,
						},
					},
				},
			}
			require.NoError(t, r.Create(ctx, access))

			if initClaim.Annotations == nil {
				initClaim.Annotations = map[string]string{}
			}
			initClaim.Annotations[internalapi.HasBucketAccessReferencesAnnotation] = ""
			require.NoError(t, r.Update(ctx, initClaim))
			require.NoError(t, r.Delete(ctx, initClaim))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			claim, bucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, claim)
			require.NotNil(t, bucket)
			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Contains(t, claim.GetAnnotations(), internalapi.HasBucketAccessReferencesAnnotation)
			assert.Zero(t, bucket.GetDeletionTimestamp())
			assert.NotContains(t, bucket.GetAnnotations(), internalapi.BucketClaimBeingDeletedAnnotation)
			// deletion is blocked, but the claim still reports that it is deleting
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.DeletingConditionReason,
				Message: "BucketClaim is being deleted",
			}, claim.Status.Conditions)
		})

		t.Run("stale annotation without BucketAccesses, removed and deletion proceeds", func(t *testing.T) {
			bootstrapped := deps.MustCopy()
			ctx := bootstrapped.ContextWithLogger
			r := claimReconcilerForClient(bootstrapped.Client)

			initClaim, initBucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, initClaim)
			require.NotNil(t, initBucket)

			// Left behind when several BucketAccesses were deleted at once and each saw the others.
			if initClaim.Annotations == nil {
				initClaim.Annotations = map[string]string{}
			}
			initClaim.Annotations[internalapi.HasBucketAccessReferencesAnnotation] = ""
			require.NoError(t, r.Update(ctx, initClaim))
			require.NoError(t, r.Delete(ctx, initClaim))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			claim, bucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, claim)
			assert.NotContains(t, claim.GetAnnotations(), internalapi.HasBucketAccessReferencesAnnotation)
			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Nil(t, bucket) // deletion continued
		})

		t.Run("race protection re-check, blocks when annotation missing", func(t *testing.T) {
			bootstrapped := deps.MustCopy()
			ctx := bootstrapped.ContextWithLogger
			r := claimReconcilerForClient(bootstrapped.Client)

			initClaim, initBucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, initClaim)
			require.NotNil(t, initBucket)

			access := &cosiapi.BucketAccess{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "my-access",
					Namespace: initClaim.Namespace,
				},
				Spec: cosiapi.BucketAccessSpec{
					BucketAccessClassName: "ignored",
					Protocol:              cosiapi.ObjectProtocolS3,
					BucketClaims: []cosiapi.BucketClaimAccess{
						{
							BucketClaimName: initClaim.Name,
						},
					},
				},
			}
			require.NoError(t, r.Create(ctx, access))

			if initClaim.Annotations != nil {
				delete(initClaim.Annotations, internalapi.HasBucketAccessReferencesAnnotation)
			}
			require.NoError(t, r.Update(ctx, initClaim))
			require.NoError(t, r.Delete(ctx, initClaim))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			claim, bucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, claim)
			require.NotNil(t, bucket)
			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.NotContains(t, claim.GetAnnotations(), internalapi.HasBucketAccessReferencesAnnotation)
			assert.Zero(t, bucket.GetDeletionTimestamp())
			assert.NotContains(t, bucket.GetAnnotations(), internalapi.BucketClaimBeingDeletedAnnotation)
			// deletion is blocked, but the claim still reports that it is deleting
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.DeletingConditionReason,
				Message: "BucketClaim is being deleted",
			}, claim.Status.Conditions)
		})

		t.Run("race protection re-check, proceeds after BucketAccess is deleted", func(t *testing.T) {
			bootstrapped := deps.MustCopy()
			ctx := bootstrapped.ContextWithLogger
			r := claimReconcilerForClient(bootstrapped.Client)

			initClaim, initBucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, initClaim)
			require.NotNil(t, initBucket)

			access := &cosiapi.BucketAccess{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "my-access",
					Namespace: initClaim.Namespace,
				},
				Spec: cosiapi.BucketAccessSpec{
					BucketAccessClassName: "ignored",
					Protocol:              cosiapi.ObjectProtocolS3,
					BucketClaims: []cosiapi.BucketClaimAccess{
						{
							BucketClaimName: initClaim.Name,
						},
					},
				},
			}
			require.NoError(t, r.Create(ctx, access))

			if initClaim.Annotations != nil {
				delete(initClaim.Annotations, internalapi.HasBucketAccessReferencesAnnotation)
			}
			require.NoError(t, r.Update(ctx, initClaim))
			require.NoError(t, r.Delete(ctx, initClaim))

			// blocked while the BucketAccess exists
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			require.NoError(t, err)
			require.Empty(t, res)

			require.NoError(t, r.Delete(ctx, access))

			res, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseDynamicClaim)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			// deletion continues
			claim, bucket := getClaimAndBucket(bootstrapped)
			require.NotNil(t, claim)
			assert.Contains(t, claim.GetFinalizers(), internalapi.ProtectionFinalizer)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.DeletingConditionReason,
				Message: "BucketClaim is being deleted",
			}, claim.Status.Conditions)
			assert.Nil(t, bucket)
		})
	})
}
