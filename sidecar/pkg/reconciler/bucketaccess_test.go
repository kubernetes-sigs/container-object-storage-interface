/*
Copyright 2025 The Kubernetes Authors.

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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	internalapi "sigs.k8s.io/container-object-storage-interface/internal/api"
	cositest "sigs.k8s.io/container-object-storage-interface/internal/test"
	controllertest "sigs.k8s.io/container-object-storage-interface/internal/test/controller"
	sidecartest "sigs.k8s.io/container-object-storage-interface/internal/test/sidecar"
	cosiproto "sigs.k8s.io/container-object-storage-interface/proto"
	sidecar "sigs.k8s.io/container-object-storage-interface/sidecar/pkg/reconciler"
)

func TestBucketAccessReconciler_Reconcile(t *testing.T) {
	// valid base access used for subtests
	baseAccess := cosiapi.BucketAccess{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-access",
			Namespace: "my-ns",
			UID:       "zxcvbn",
			// no finalizer so that tests can ensure finalizer is always re-added as needed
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
	baseClass := cosiapi.BucketAccessClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: "s3-class",
		},
		Spec: cosiapi.BucketAccessClassSpec{
			// must match the driver that provisions the Buckets used by these tests, i.e. the
			// driver named by cositest.OpinionatedS3BucketClass()
			DriverName:         cositest.OpinionatedS3BucketClass().Spec.DriverName,
			AuthenticationType: cosiapi.BucketAccessAuthenticationTypeKey,
			Parameters: map[string]string{
				"maxSize": "100Gi",
				"maxIops": "10",
			},
			// by default, test the more complex multi-bucket cases
			MultiBucketAccess: cosiapi.MultiBucketAccessMultipleBuckets,
			// DisallowedBucketAccessModes: unset
		},
	}

	// valid bucketclaims referenced by above valid access
	baseReadWriteClaim := cositest.OpinionatedS3BucketClaim("my-ns", "readwrite-bucket")
	baseReadOnlyClaim := cositest.OpinionatedS3BucketClaim("my-ns", "readonly-bucket")

	newReconciler := func(api client.Client, proto cosiproto.ProvisionerClient) sidecar.BucketAccessReconciler {
		return sidecar.BucketAccessReconciler{
			Client: api,
			Scheme: api.Scheme(),
			DriverInfo: sidecar.DriverInfo{
				Name:               cositest.OpinionatedS3BucketClass().Spec.DriverName,
				SupportedProtocols: []cosiproto.ObjectProtocol_Type{cosiproto.ObjectProtocol_S3},
				ProvisionerClient:  proto,
			},
		}
	}

	// valid RPC response corresponding to above access and buckets
	newBaseGrantResponse := func() *cosiproto.DriverGrantBucketAccessResponse {
		return &cosiproto.DriverGrantBucketAccessResponse{
			Credentials: &cosiproto.CredentialInfo{
				S3: &cosiproto.S3CredentialInfo{
					AccessKeyId:     "sharedaccesskey",
					AccessSecretKey: "sharedsecretkey",
				},
			},
			Buckets: []*cosiproto.DriverGrantBucketAccessResponse_AccessGrantedBucket{
				{
					BucketId: "cosi-bc-my-ns-readwrite-bucket",
					BucketInfo: &cosiproto.BucketInfo{
						S3: &cosiproto.S3BucketInfo{
							// normally, S3 bucket name would probably be based on the rwBucketId, but
							// we want something static for unit tests
							BucketName:      "corp-cosi-bc-qwerty",
							Endpoint:        "s3.corp.net",
							Region:          "us-east-1",
							AddressingStyle: &cosiproto.S3AddressingStyle{Style: cosiproto.S3AddressingStyle_PATH},
						},
					},
				},
				{
					BucketId: "cosi-bc-my-ns-readonly-bucket",
					BucketInfo: &cosiproto.BucketInfo{
						S3: &cosiproto.S3BucketInfo{
							// normally, S3 bucket name would probably be based on the rwBucketId, but
							// we want something static for unit tests
							BucketName:      "corp-cosi-bc-asdfgh",
							Endpoint:        "s3.corp.net",
							Region:          "us-east-1",
							AddressingStyle: &cosiproto.S3AddressingStyle{Style: cosiproto.S3AddressingStyle_PATH},
						},
					},
				},
			},
		}
	}

	// Each test needs to have BucketClaims and Buckets set up using Controller and Sidecar logic.
	// Each test also needs the BucketAccess to be initialized with Controller logic.
	// This is a lot of boilerplate that makes tests harder to read.
	reconcileBucketClaimsAndAccessInitialization := func(t *testing.T, bootstrapped *cositest.Dependencies) {
		// reconcile BucketClaims to create intermediate Buckets
		rwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		roClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)

		// reconcile intermediate Buckets
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(rwClaim))
		require.NoError(t, err)
		_, err = sidecartest.ReconcileOpinionatedS3Bucket(t, bootstrapped, cositest.BucketNsName(roClaim))
		require.NoError(t, err)

		// reconcile BucketClaims to mirror finished status from Buckets
		rwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadWriteClaim))
		require.NoError(t, err)
		cositest.AssertProvisioned(t, rwClaim.Status.Conditions)
		roClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(baseReadOnlyClaim))
		require.NoError(t, err)
		cositest.AssertProvisioned(t, roClaim.Status.Conditions)

		// initialize the BucketAccess using the COSI Controller logic
		initAccess, err := controllertest.ReconcileBucketAccess(t, bootstrapped, cositest.NsName(&baseAccess))
		require.NoError(t, err)
		require.NotEmpty(t, initAccess.Status.AccessedBuckets)
	}

	// resultant resource will be nil if not found
	getAllResources := func(
		bootstrapped *cositest.Dependencies,
	) (
		access *cosiapi.BucketAccess,
		rwBucket, roBucket *cosiapi.Bucket,
		rwSecret, roSecret *corev1.Secret,
	) {
		ctx := bootstrapped.ContextWithLogger
		client := bootstrapped.Client
		var err error

		access = &cosiapi.BucketAccess{}
		err = client.Get(ctx, cositest.NsName(&baseAccess), access)
		if err != nil {
			access = nil
		}
		rwBucket = &cosiapi.Bucket{}
		err = client.Get(ctx, cositest.BucketNsName(baseReadWriteClaim), rwBucket)
		if err != nil {
			rwBucket = nil
		}
		roBucket = &cosiapi.Bucket{}
		err = client.Get(ctx, cositest.BucketNsName(baseReadOnlyClaim), roBucket)
		if err != nil {
			roBucket = nil
		}
		rwSecret = &corev1.Secret{}
		err = client.Get(ctx, cositest.SecretNsName(&baseAccess, 0), rwSecret)
		if err != nil {
			rwSecret = nil
		}
		roSecret = &corev1.Secret{}
		err = client.Get(ctx, cositest.SecretNsName(&baseAccess, 1), roSecret)
		if err != nil {
			roSecret = nil
		}

		return access, rwBucket, roBucket, rwSecret, roSecret
	}

	t.Run("successful provision", func(t *testing.T) {
		// reuse th same fake RPC server and client for all tests
		grantRequests := []*cosiproto.DriverGrantBucketAccessRequest{}
		revokeRequests := []*cosiproto.DriverRevokeBucketAccessRequest{}
		var grantError, revokeError error
		fakeServer := cositest.FakeProvisionerServer{
			GenerateBucketAccessIdFunc: sidecartest.OpinionatedGenerateBucketAccessIdFunc,
			GrantBucketAccessFunc: func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				grantRequests = append(grantRequests, dgbar)
				ret := newBaseGrantResponse()
				return ret, grantError
			},
			RevokeBucketAccessFunc: func(ctx context.Context, drbar *cosiproto.DriverRevokeBucketAccessRequest) (*cosiproto.DriverRevokeBucketAccessResponse, error) {
				revokeRequests = append(revokeRequests, drbar)
				return &cosiproto.DriverRevokeBucketAccessResponse{}, revokeError
			},
		}

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		// grant requests, when made, should be identical for all child tests
		assertGrantRequest := func(t *testing.T, req *cosiproto.DriverGrantBucketAccessRequest) {
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.AuthenticationType_KEY, req.AuthenticationType.Type)
			assert.Equal(t, cosiproto.ObjectProtocol_S3, req.Protocol.Type)
			assert.Equal(t, "", req.ServiceAccountName)
			assert.Equal(t,
				map[string]string{
					"maxSize": "100Gi",
					"maxIops": "10",
				},
				req.Parameters,
			)
			require.Len(t, req.Buckets, 2) // by RPC spec, order of requested accessed buckets is random
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 "cosi-bc-my-ns-readwrite-bucket",
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_WRITE},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 "cosi-bc-my-ns-readonly-bucket",
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_ONLY},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))
		}

		// revoke requests, when made, should be identical for all child tests
		assertRevokeRequest := func(t *testing.T, req *cosiproto.DriverRevokeBucketAccessRequest) {
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.AuthenticationType_KEY, req.AuthenticationType.Type)
			assert.Equal(t, cosiproto.ObjectProtocol_S3, req.Protocol.Type)
			assert.Equal(t, "", req.ServiceAccountName)
			assert.Equal(t,
				map[string]string{
					"maxSize": "100Gi",
					"maxIops": "10",
				},
				req.Parameters,
			)
			require.Len(t, req.Buckets, 2)
			assert.Equal(t, "cosi-bc-my-ns-readwrite-bucket", req.Buckets[0].BucketId)
			assert.Equal(t, "cosi-bc-my-ns-readonly-bucket", req.Buckets[1].BucketId)
		}

		// the base test that other tests build on
		testSuccessfulProvision := func(
			t *testing.T, rpcClient cosiproto.ProvisionerClient,
		) (
			*cositest.Dependencies,
			*sidecar.BucketAccessReconciler,
		) {
			bootstrapped := cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
			grantError = nil
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
			revokeError = nil

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			// ensure the expected RPC call was made
			require.Len(t, grantRequests, 1)
			require.Len(t, revokeRequests, 0)
			assertGrantRequest(t, grantRequests[0])

			access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, baseAccess.Spec, access.Spec) // spec should not change from base
			assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
			// should not modify what the Controller initialized
			assert.Equal(t, initAccess.Status.AccessedBuckets, access.Status.AccessedBuckets)
			assert.Equal(t, initAccess.Status.AuthenticationType, access.Status.AuthenticationType)
			assert.Equal(t, initAccess.Status.DriverName, access.Status.DriverName)
			assert.Equal(t, initAccess.Status.Parameters, access.Status.Parameters)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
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

			for _, s := range []*corev1.Secret{rwSec, roSec} {
				assert.Contains(t, s.GetFinalizers(), internalapi.ProtectionFinalizer)
				require.Len(t, s.OwnerReferences, 1)
				assert.Equal(t, "zxcvbn", string(s.OwnerReferences[0].UID))
				assert.Equal(t, "sharedaccesskey", s.StringData[string(cosiapi.CredentialVar_S3_AccessKeyId)])
			}
			assert.Equal(t, "corp-cosi-bc-qwerty", rwSec.StringData[string(cosiapi.BucketInfoVar_S3_BucketName)])
			assert.Equal(t, "corp-cosi-bc-asdfgh", roSec.StringData[string(cosiapi.BucketInfoVar_S3_BucketName)])

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("initial provision", func(t *testing.T) {
			testSuccessfulProvision(t, rpcClient)
		})

		t.Run("subsequent reconcile, no changes", func(t *testing.T) {
			bootstrapped, r := testSuccessfulProvision(t, rpcClient)
			ctx := bootstrapped.ContextWithLogger

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
			grantError = nil
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
			revokeError = nil

			initAccess, initRwBucket, initRoBucket, initRwSec, initRoSec := getAllResources(bootstrapped)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			require.Len(t, grantRequests, 1)
			require.Len(t, revokeRequests, 0)
			assertGrantRequest(t, grantRequests[0])

			access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

			// access doesn't change
			assert.Equal(t, initAccess.Finalizers, access.Finalizers)
			assert.Equal(t, initAccess.Spec, access.Spec)
			assert.Equal(t, initAccess.Status, access.Status)

			// secrets don't change
			assert.Equal(t, initRwSec.StringData, rwSec.StringData)
			assert.Equal(t, initRoSec.StringData, roSec.StringData)

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testSuccessfulProvision(t, rpcClient)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
			grantError = nil
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
			revokeError = nil

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			require.Len(t, grantRequests, 0)
			require.Len(t, revokeRequests, 1)
			assertRevokeRequest(t, revokeRequests[0])

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
			assert.Equal(t, initAccess.Spec, access.Spec)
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
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// secrets are deleted
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})

		t.Run("subsequent deletion fails", func(t *testing.T) {
			bootstrapped, r := testSuccessfulProvision(t, rpcClient)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
			grantError = nil
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
			revokeError = grpcstatus.Error(codes.Unknown, "fake rpc error")

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorContains(t, err, "fake rpc error")
			assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			require.Len(t, grantRequests, 0)
			require.Len(t, revokeRequests, 1)
			assertRevokeRequest(t, revokeRequests[0])

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
			assert.Equal(t, initAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.DeletingConditionReason,
				Message: "BucketAccess is being deleted",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be True with RetryableDriverError
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// secrets are deleted
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not change
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})

		t.Run("backend credentials rotated", func(t *testing.T) {
			bootstrapped, r := testSuccessfulProvision(t, rpcClient)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, initRwSec, initRoSec := getAllResources(bootstrapped)

			// restore parent's fake grant access func after this
			oldGrantFunc := fakeServer.GrantBucketAccessFunc
			defer func() {
				fakeServer.GrantBucketAccessFunc = oldGrantFunc
			}()
			fakeServer.GrantBucketAccessFunc = func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				grantRequests = append(grantRequests, dgbar)
				ret := newBaseGrantResponse()
				ret.Credentials.S3.AccessKeyId = "rotatedsharedaccesskey"
				return ret, nil
			}

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
			grantError = nil
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
			revokeError = nil

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			require.Len(t, grantRequests, 1)
			require.Len(t, revokeRequests, 0)
			assertGrantRequest(t, grantRequests[0])

			access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

			// access remains happy
			assert.Equal(t, initAccess.Finalizers, access.Finalizers)
			assert.Equal(t, initAccess.Spec, access.Spec)
			assert.Equal(t, initAccess.Status, access.Status)

			// secrets change their access key ID only
			assert.Equal(t, "rotatedsharedaccesskey", rwSec.StringData[string(cosiapi.CredentialVar_S3_AccessKeyId)])
			assert.Equal(t, "rotatedsharedaccesskey", roSec.StringData[string(cosiapi.CredentialVar_S3_AccessKeyId)])
			{ // other secret data stays the same
				rwsCopy := rwSec.DeepCopy()
				rosCopy := roSec.DeepCopy()
				rwsCopy.StringData[string(cosiapi.CredentialVar_S3_AccessKeyId)] = "sharedaccesskey"
				rosCopy.StringData[string(cosiapi.CredentialVar_S3_AccessKeyId)] = "sharedaccesskey"
				assert.Equal(t, initRwSec.StringData, rwsCopy.StringData)
				assert.Equal(t, initRoSec.StringData, rosCopy.StringData)
			}

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})

		t.Run("subsequent error reporting and clearing", func(t *testing.T) {
			// RPC errors should be reported for debugging without modifying provisioned status

			// base for error reporting tests, build on successful provision test
			testReconcileErrorsReported := func(
				t *testing.T,
				bootstrapped *cositest.Dependencies,
				reconciler *sidecar.BucketAccessReconciler,
			) {
				ctx := bootstrapped.ContextWithLogger

				initAccess, initRwBucket, initRoBucket, initRwSec, initRoSec := getAllResources(bootstrapped)

				grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
				grantError = grpcstatus.Error(codes.Unknown, "fake rpc error")
				revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
				revokeError = nil

				res, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.Error(t, err)
				assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
				assert.Empty(t, res)

				require.Len(t, grantRequests, 1)
				require.Len(t, revokeRequests, 0)
				assertGrantRequest(t, grantRequests[0])

				access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

				// access has error but otherwise doesn't change
				assert.Equal(t, initAccess.Finalizers, access.Finalizers)
				assert.Equal(t, initAccess.Spec, access.Spec)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionedConditionType,
					Status:  metav1.ConditionTrue, // MONOTONIC! Do not revert here
					Reason:  cosiapi.SucceededConditionReason,
					Message: "BucketAccess provisioning succeeded",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionFailedConditionType,
					Status:  metav1.ConditionUnknown, // TODO: should be True with RetryableDriverError
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ResourcesValidatedConditionType,
					Status:  metav1.ConditionUnknown,
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

				// secrets don't change
				assert.Equal(t, initRwSec.StringData, rwSec.StringData)
				assert.Equal(t, initRoSec.StringData, roSec.StringData)

				// buckets must not be changed
				assert.Equal(t, initRwBucket, rwBucket)
				assert.Equal(t, initRoBucket, roBucket)
			}

			t.Run("error reported", func(t *testing.T) {
				bootstrapped, r := testSuccessfulProvision(t, rpcClient)
				testReconcileErrorsReported(t, bootstrapped, r)
			})

			t.Run("error cleared", func(t *testing.T) {
				bootstrapped, r := testSuccessfulProvision(t, rpcClient)
				ctx := bootstrapped.ContextWithLogger

				initAccess, initRwBucket, initRoBucket, initRwSec, initRoSec := getAllResources(bootstrapped)

				testReconcileErrorsReported(t, bootstrapped, r)

				grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
				grantError = nil
				revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
				revokeError = nil

				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.NoError(t, err)
				assert.Empty(t, res)

				require.Len(t, grantRequests, 1)
				require.Len(t, revokeRequests, 0)
				assertGrantRequest(t, grantRequests[0])

				access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

				// access returns to happy state
				assert.Equal(t, initAccess.Finalizers, access.Finalizers)
				assert.Equal(t, initAccess.Spec, access.Spec)
				assert.Equal(t, initAccess.Status, access.Status) // full equality, even of conditions

				// secrets don't change
				assert.Equal(t, initRwSec.StringData, rwSec.StringData)
				assert.Equal(t, initRoSec.StringData, roSec.StringData)

				// buckets must not be changed
				assert.Equal(t, initRwBucket, rwBucket)
				assert.Equal(t, initRoBucket, roBucket)
			})

			t.Run("deletion after errs reported", func(t *testing.T) {
				bootstrapped, r := testSuccessfulProvision(t, rpcClient)
				ctx := bootstrapped.ContextWithLogger

				initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

				testReconcileErrorsReported(t, bootstrapped, r)

				require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

				grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{} // empty the seen rpc requests
				grantError = nil
				revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests
				revokeError = nil

				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.NoError(t, err)
				assert.Empty(t, res)

				require.Len(t, grantRequests, 0)
				require.Len(t, revokeRequests, 1)
				assertRevokeRequest(t, revokeRequests[0])

				access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

				// access doesn't change
				assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
				assert.Equal(t, initAccess.Spec, access.Spec)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionedConditionType,
					Status:  metav1.ConditionFalse,
					Reason:  cosiapi.DeletingConditionReason,
					Message: "BucketAccess is being deleted",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionFailedConditionType,
					Status:  metav1.ConditionUnknown, // TODO: should be False
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ResourcesValidatedConditionType,
					Status:  metav1.ConditionUnknown,
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

				// secrets are deleted
				bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
				bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

				// buckets must not be changed
				assert.Equal(t, initRwBucket, rwBucket)
				assert.Equal(t, initRoBucket, roBucket)
			})
		})
	})

	t.Run("secret already exists with incompatible owner", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testIncompatibleOwner := func(
			t *testing.T, owner *metav1.OwnerReference,
		) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			preExistingSecret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      cositest.SecretNsName(&baseAccess, 0).Name,
					Namespace: baseAccess.Namespace,
				},
				StringData: map[string]string{
					"PRE_EXISTING_DATA": "important_thing",
				},
			}
			if owner != nil {
				preExistingSecret.OwnerReferences = []metav1.OwnerReference{*owner}
			}

			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
				preExistingSecret,
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, _, _, _, _ := getAllResources(bootstrapped)

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, _, _, rwSec, roSec := getAllResources(bootstrapped)

			assert.Equal(t, initAccess.Finalizers, access.Finalizers)
			assert.Equal(t, baseAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: "failed to reserve one or more Secrets for access info",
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
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// pre-existing secret that was already owned hasn't been touched
			assert.Equal(t, preExistingSecret, rwSec)

			// other secret has been reserved successfully
			assert.Contains(t, roSec.GetFinalizers(), internalapi.ProtectionFinalizer)
			require.Len(t, roSec.OwnerReferences, 1)
			assert.Equal(t, "zxcvbn", string(roSec.OwnerReferences[0].UID))
			assert.Len(t, roSec.StringData, 0)

			return bootstrapped, &r
		}

		testSubsequentDeletion := func(
			t *testing.T,
			bootstrapped *cositest.Dependencies,
			r *sidecar.BucketAccessReconciler,
		) {
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, preExistingSec, _ := getAllResources(bootstrapped)

			require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			access, rwBucket, roBucket, preExistingSecReconciled, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
			assert.Equal(t, initAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.DeletingConditionReason,
				Message: "BucketAccess is being deleted",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be True with RetryableDriverError
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// pre-existing secret unmodified
			assert.Equal(t, preExistingSec, preExistingSecReconciled)

			// other secret deleted
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		}

		t.Run("no owners", func(t *testing.T) {
			var owner *metav1.OwnerReference = nil
			t.Run("reconcile", func(t *testing.T) {
				testIncompatibleOwner(t, owner)
			})

			t.Run("subsequent deletion", func(t *testing.T) {
				bootstrapped, r := testIncompatibleOwner(t, owner)
				testSubsequentDeletion(t, bootstrapped, r)
			})
		})

		t.Run("different controller-owner", func(t *testing.T) {
			owner := &metav1.OwnerReference{
				APIVersion:         "other.controller.io/v1",
				Kind:               "gvk.Kind",
				Name:               "other-owner",
				UID:                "aaaaaa",
				BlockOwnerDeletion: ptr.To(true),
				Controller:         ptr.To(true),
			}

			t.Run("reconcile", func(t *testing.T) {
				testIncompatibleOwner(t, owner)
			})

			t.Run("subsequent deletion", func(t *testing.T) {
				bootstrapped, r := testIncompatibleOwner(t, owner)
				testSubsequentDeletion(t, bootstrapped, r)
			})
		})
	})

	// Most cases where provisioning can't proceed due to invalid/malformed spec/status fields
	// should have the same deletion behavior.
	testDeletionReleasesSecretsAndStatus := func(
		t *testing.T,
		bootstrapped *cositest.Dependencies,
		r *sidecar.BucketAccessReconciler,
	) {
		ctx := bootstrapped.ContextWithLogger

		initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

		require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
		assert.NoError(t, err)
		assert.Empty(t, res)

		access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

		assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
		assert.Equal(t, initAccess.Spec, access.Spec)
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
		cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

		// all secrets are gone
		bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
		bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

		// buckets must not be changed
		assert.Equal(t, initRwBucket, rwBucket)
		assert.Equal(t, initRoBucket, roBucket)
	}

	t.Run("repeated secret name in spec.bucketClaims", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testRepeatedSecretName := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			accessWithRepeatedSecret := baseAccess.DeepCopy()
			accessWithRepeatedSecret.Spec.BucketClaims[0].AccessSecretName = cositest.SecretNsName(&baseAccess, 0).Name
			accessWithRepeatedSecret.Spec.BucketClaims[1].AccessSecretName = cositest.SecretNsName(&baseAccess, 0).Name

			bootstrapped = cositest.MustBootstrap(t,
				accessWithRepeatedSecret,
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, roBucket, rwSec, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, accessWithRepeatedSecret.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: "same accessSecretName",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// first secret has been reserved successfully
			assert.Contains(t, rwSec.GetFinalizers(), internalapi.ProtectionFinalizer)
			require.Len(t, rwSec.OwnerReferences, 1)
			assert.Equal(t, "zxcvbn", string(rwSec.OwnerReferences[0].UID))
			assert.Len(t, rwSec.StringData, 0)

			// second secret normally expected in other tests should be absent
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testRepeatedSecretName(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testRepeatedSecretName(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("status.accessedBuckets doesn't match spec.bucketClaims", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testAccessedBucketsMalformed := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// make status.accessedBuckets not match spec.bucketClaims
			// e.g., what if COSI Controller has a bug
			malformedAccess := initAccess.DeepCopy()
			malformedAccess.Spec.BucketClaims[0].BucketClaimName = "something-different"
			require.NoError(t, bootstrapped.Client.Update(ctx, malformedAccess))

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, malformedAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.NonRetryableInternalErrorConditionReason,
				Message: "something-different",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testAccessedBucketsMalformed(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testAccessedBucketsMalformed(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("a BucketClaim has no access modes set", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testEmptyAccessModes := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// clear access modes after Controller-side validation already passed
			// e.g., what if COSI Controller has a bug
			malformedAccess := initAccess.DeepCopy()
			malformedAccess.Spec.BucketClaims[0].AccessModes = cosiapi.BucketAccessModes{}
			require.NoError(t, bootstrapped.Client.Update(ctx, malformedAccess))

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, malformedAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: "has no access modes set",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testEmptyAccessModes(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testEmptyAccessModes(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("a bucket has deleting annotation", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testBucketDeletingAnnotation := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// BucketClaim controller doesn't know how to do deletion to Buckets yet, so simulate Bucket deletion annotation here
			deletingBucket := initRwBucket.DeepCopy()
			deletingBucket.Annotations = map[string]string{
				internalapi.BucketClaimBeingDeletedAnnotation: "",
			}
			require.NoError(t, bootstrapped.Client.Update(ctx, deletingBucket))

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, baseAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: deletingBucket.Name,
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, deletingBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testBucketDeletingAnnotation(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testBucketDeletingAnnotation(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("a bucket was provisioned by a different driver", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testBucketDriverNameMismatch := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// Simulate a Bucket that was actually provisioned by a different driver than the one
			// named by the BucketAccessClass/BucketAccess. This must never be granted access by
			// this reconciler's driver.
			mismatchedBucket := initRwBucket.DeepCopy()
			mismatchedBucket.Spec.DriverName = "some-other-driver"
			require.NoError(t, bootstrapped.Client.Update(ctx, mismatchedBucket))

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, baseAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: "some-other-driver",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, mismatchedBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testBucketDriverNameMismatch(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testBucketDriverNameMismatch(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("a bucket does not exist", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testBucketDoesNotExist := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// delete one Bucket to simulate non-existence
			deletedBucket := initRoBucket.DeepCopy()
			deletedBucket.Finalizers = nil
			require.NoError(t, bootstrapped.Client.Update(ctx, deletedBucket)) // remove finalizer
			require.NoError(t, bootstrapped.Client.Delete(ctx, deletedBucket))
			err = bootstrapped.Client.Get(ctx, cositest.NsName(deletedBucket), deletedBucket)
			require.True(t, kerrors.IsNotFound(err)) // make sure it's gone from the client

			r := newReconciler(bootstrapped.Client, rpcClient)

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.Empty(t, res)

			access, rwBucket, _, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, baseAccess.Spec, access.Spec)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  cosiapi.ResourcesInvalidConditionReason,
				Message: initRoBucket.Name,
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			// read-only bucket is deleted though

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testBucketDoesNotExist(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testBucketDoesNotExist(t)
			testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)
		})
	})

	t.Run("driver name mismatch", func(t *testing.T) {
		fakeServer := cositest.FakeProvisionerServer{} // no RPC calls should be made

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		testDriverNameMismatch := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			// remove finalizer from access to determine if reconcile runs (added back) or is skipped (remains removed)
			noFinalizer := &cosiapi.BucketAccess{}
			require.NoError(t, bootstrapped.Client.Get(ctx, cositest.NsName(&baseAccess), noFinalizer))
			noFinalizer.Finalizers = nil
			require.NoError(t, bootstrapped.Client.Update(ctx, noFinalizer))

			r := newReconciler(bootstrapped.Client, rpcClient)
			r.DriverInfo.Name = "wrong.name"

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.NotContains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // should skip reconcile
			assert.Equal(t, baseAccess.Spec, access.Spec)
			assert.Equal(t, initAccess.Status, access.Status)

			// don't care if secrets exist

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testDriverNameMismatch(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testDriverNameMismatch(t)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, initRwSec, initRoSec := getAllResources(bootstrapped)

			delAccess := initAccess.DeepCopy()
			delAccess.Finalizers = append(delAccess.Finalizers, internalapi.ProtectionFinalizer)
			require.NoError(t, bootstrapped.Client.Update(ctx, delAccess)) // put finalizer back before deleting
			require.NoError(t, bootstrapped.Client.Delete(ctx, delAccess))
			require.NoError(t, bootstrapped.Client.Get(ctx, cositest.NsName(delAccess), delAccess))

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

			t.Logf("access: %#v", access)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.NotContains(t, access.Annotations, internalapi.SidecarCleanupFinishedAnnotation)
			assert.Equal(t, delAccess.ObjectMeta, access.ObjectMeta)
			assert.Equal(t, initAccess.Spec, access.Spec)
			assert.Equal(t, initAccess.Status, access.Status)

			// secrets still present
			assert.Equal(t, initRwSec, rwSec)
			assert.Equal(t, initRoSec, roSec)

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})
	})

	t.Run("rpc return mistakes", func(t *testing.T) {

		type rpcReturnMistakeTest struct {
			testName  string
			rpcReturn *cosiproto.DriverGrantBucketAccessResponse
		}
		tests := []rpcReturnMistakeTest{
			{
				"credentials nil",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Credentials = nil
					return ret
				}(),
			},
			{
				"credentials expected proto nil",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Credentials.S3 = nil
					return ret
				}(),
			},
			{
				"credentials add wrong proto",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Credentials.Gcs = &cosiproto.GcsCredentialInfo{}
					return ret
				}(),
			},
			{
				"credentials invalid",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Credentials.S3.AccessKeyId = "" // S3 requires access key ID for Key auth
					return ret
				}(),
			},
			{
				"bucket info response nil",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets = nil
					return ret
				}(),
			},
			{
				"bucket info response empty",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets = []*cosiproto.DriverGrantBucketAccessResponse_AccessGrantedBucket{}
					return ret
				}(),
			},
			{
				"a bucket info response is missing",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets = ret.Buckets[0:1]
					return ret
				}(),
			},
			{
				"extra bucket info response",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets = append(ret.Buckets, &cosiproto.DriverGrantBucketAccessResponse_AccessGrantedBucket{
						BucketId: "something",
						BucketInfo: &cosiproto.BucketInfo{
							S3: &cosiproto.S3BucketInfo{
								BucketName:      "something",
								Endpoint:        "something",
								Region:          "something",
								AddressingStyle: &cosiproto.S3AddressingStyle{Style: cosiproto.S3AddressingStyle_PATH},
							},
						},
					})
					return ret
				}(),
			},
			{
				"a bucket id missing",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketId = ""
					return ret
				}(),
			},
			{
				"a bucket info nil",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketInfo = nil
					return ret
				}(),
			},
			{
				"a bucket info adds wrong proto",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketInfo.Azure = &cosiproto.AzureBucketInfo{}
					return ret
				}(),
			},
			{
				"a bucket info expected proto nil",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketInfo.S3 = nil
					return ret
				}(),
			},
			{
				"a bucket info proto invalid",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketInfo.S3.Endpoint = "" // S3 requires endpoint to be set
					return ret
				}(),
			},
			{
				"a bucket info unknown bucket id",
				func() *cosiproto.DriverGrantBucketAccessResponse {
					ret := newBaseGrantResponse()
					ret.Buckets[0].BucketId = "something-random"
					return ret
				}(),
			},
		}

		var requestReturn *cosiproto.DriverGrantBucketAccessResponse
		revokeRequests := []*cosiproto.DriverRevokeBucketAccessRequest{}
		fakeServer := cositest.FakeProvisionerServer{
			GenerateBucketAccessIdFunc: sidecartest.OpinionatedGenerateBucketAccessIdFunc,
			GrantBucketAccessFunc: func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				return requestReturn, nil
			},
			RevokeBucketAccessFunc: func(ctx context.Context, drbar *cosiproto.DriverRevokeBucketAccessRequest) (*cosiproto.DriverRevokeBucketAccessResponse, error) {
				revokeRequests = append(revokeRequests, drbar)
				return &cosiproto.DriverRevokeBucketAccessResponse{}, nil
			},
		}

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		for _, tt := range tests {
			testRpcReturnMistake := func(t *testing.T, testDef *rpcReturnMistakeTest) (
				bootstrapped *cositest.Dependencies,
				reconciler *sidecar.BucketAccessReconciler,
			) {
				requestReturn = testDef.rpcReturn

				bootstrapped = cositest.MustBootstrap(t,
					baseAccess.DeepCopy(),
					baseClass.DeepCopy(),
					baseReadWriteClaim.DeepCopy(),
					baseReadOnlyClaim.DeepCopy(),
					cositest.OpinionatedS3BucketClass(),
				)
				ctx := bootstrapped.ContextWithLogger

				reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
				initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

				r := newReconciler(bootstrapped.Client, rpcClient)

				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.Error(t, err)
				assert.ErrorIs(t, err, reconcile.TerminalError(nil))
				assert.Empty(t, res)

				access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

				assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
				assert.Equal(t, baseAccess.Spec, access.Spec)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionedConditionType,
					Status:  metav1.ConditionFalse,
					Reason:  cosiapi.NonRetryableDriverErrorConditionReason,
					Message: "granted access",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionFailedConditionType,
					Status:  metav1.ConditionUnknown, // TODO: should be True
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ResourcesValidatedConditionType,
					Status:  metav1.ConditionUnknown,
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				{
					initCpy := initAccess.DeepCopy()
					// the account ID was persisted before the invalid grant response was received
					initCpy.Status.AccountID = "cosi-ba-zxcvbn"
					cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initCpy.Status)
				}

				// secrets should have been created to claim them, but not updated with data
				for _, s := range []*corev1.Secret{rwSec, roSec} {
					assert.Contains(t, s.GetFinalizers(), internalapi.ProtectionFinalizer)
					require.Len(t, s.OwnerReferences, 1)
					assert.Len(t, s.StringData, 0)
				}

				// buckets must not have been updated
				assert.Equal(t, initRwBucket, rwBucket)
				assert.Equal(t, initRoBucket, roBucket)

				return bootstrapped, &r
			}

			t.Run(tt.testName, func(t *testing.T) {
				t.Run("reconcile", func(t *testing.T) {
					testRpcReturnMistake(t, &tt)
				})

				t.Run("subsequent deletion", func(t *testing.T) {
					bootstrapped, r := testRpcReturnMistake(t, &tt)
					revokeRequests = nil
					testDeletionReleasesSecretsAndStatus(t, bootstrapped, r)

					// the backend account may exist, so deletion must revoke the persisted ID
					require.Len(t, revokeRequests, 1)
					assert.Equal(t, "cosi-ba-zxcvbn", revokeRequests[0].AccountId)
				})
			})
		}
	})

	t.Run("azure protocol and serviceaccount auth", func(t *testing.T) {
		grantRequests := []*cosiproto.DriverGrantBucketAccessRequest{}
		revokeRequests := []*cosiproto.DriverRevokeBucketAccessRequest{}
		fakeServer := cositest.FakeProvisionerServer{
			GenerateBucketAccessIdFunc: sidecartest.OpinionatedGenerateBucketAccessIdFunc,
			GrantBucketAccessFunc: func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				grantRequests = append(grantRequests, dgbar)
				ret := &cosiproto.DriverGrantBucketAccessResponse{
					Credentials: &cosiproto.CredentialInfo{
						Azure: &cosiproto.AzureCredentialInfo{
							// empty for ServiceAccount auth
						},
					},
					Buckets: []*cosiproto.DriverGrantBucketAccessResponse_AccessGrantedBucket{
						{
							BucketId: "cosi-bc-my-ns-readwrite-bucket",
							BucketInfo: &cosiproto.BucketInfo{
								Azure: &cosiproto.AzureBucketInfo{
									StorageAccount: "outputaccount",
								},
							},
						},
						{
							BucketId: "cosi-bc-my-ns-readonly-bucket",
							BucketInfo: &cosiproto.BucketInfo{
								Azure: &cosiproto.AzureBucketInfo{
									StorageAccount: "inputaccount",
								},
							},
						},
					},
				}
				return ret, nil
			},
			RevokeBucketAccessFunc: func(ctx context.Context, drbar *cosiproto.DriverRevokeBucketAccessRequest) (*cosiproto.DriverRevokeBucketAccessResponse, error) {
				revokeRequests = append(revokeRequests, drbar)
				return &cosiproto.DriverRevokeBucketAccessResponse{}, nil
			},
		}

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		azureAccess := cosiapi.BucketAccess{
			ObjectMeta: baseAccess.DeepCopy().ObjectMeta,
			Spec: cosiapi.BucketAccessSpec{
				Protocol:              cosiapi.ObjectProtocolAzure,
				BucketAccessClassName: "azure-class",
				ServiceAccountName:    "azure-sa",
				BucketClaims:          baseAccess.DeepCopy().Spec.BucketClaims,
			},
		}

		azureClass := cosiapi.BucketAccessClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "azure-class",
			},
			Spec: cosiapi.BucketAccessClassSpec{
				DriverName:         cositest.OpinionatedAzureBucketClass().Spec.DriverName,
				AuthenticationType: cosiapi.BucketAccessAuthenticationTypeServiceAccount,
				MultiBucketAccess:  cosiapi.MultiBucketAccessMultipleBuckets,
			},
		}

		azureRwClaim := cositest.OpinionatedAzureBucketClaim("my-ns", "readwrite-bucket")
		azureRoClaim := cositest.OpinionatedAzureBucketClaim("my-ns", "readonly-bucket")

		testAzureAndServiceAccount := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				azureAccess.DeepCopy(),
				azureClass.DeepCopy(),
				azureRwClaim.DeepCopy(),
				azureRoClaim.DeepCopy(),
				cositest.OpinionatedAzureBucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			// reconcile BucketClaims to create intermediate Buckets
			initRwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(azureRwClaim))
			require.NoError(t, err)
			initRoClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(azureRoClaim))
			require.NoError(t, err)

			// reconcile intermediate Buckets
			initRwBucket, err := sidecartest.ReconcileOpinionatedAzureBucket(t, bootstrapped, cositest.BucketNsName(initRwClaim))
			require.NoError(t, err)
			initRoBucket, err := sidecartest.ReconcileOpinionatedAzureBucket(t, bootstrapped, cositest.BucketNsName(initRoClaim))
			require.NoError(t, err)

			// reconcile BucketClaims to mirror finished status from Buckets
			initRwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(azureRwClaim))
			require.NoError(t, err)
			cositest.AssertProvisioned(t, initRwClaim.Status.Conditions)
			initRoClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(azureRoClaim))
			require.NoError(t, err)
			cositest.AssertProvisioned(t, initRoClaim.Status.Conditions)

			// initialize the BucketAccess using the COSI Controller logic
			initAccess, err := controllertest.ReconcileBucketAccess(t, bootstrapped, cositest.NsName(&azureAccess))
			require.NoError(t, err)
			require.NotEmpty(t, initAccess.Status.AccessedBuckets)

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{}   // empty the seen rpc requests
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests

			r := newReconciler(bootstrapped.Client, rpcClient)
			r.DriverInfo = sidecar.DriverInfo{
				Name:               cositest.OpinionatedAzureBucketClass().Spec.DriverName,
				SupportedProtocols: []cosiproto.ObjectProtocol_Type{cosiproto.ObjectProtocol_AZURE},
				ProvisionerClient:  rpcClient,
			}

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&azureAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			// ensure the expected RPC call was made
			require.Len(t, grantRequests, 1)
			assert.Len(t, revokeRequests, 0)
			req := grantRequests[0]
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.AuthenticationType_SERVICE_ACCOUNT, req.AuthenticationType.Type)
			assert.Equal(t, cosiproto.ObjectProtocol_AZURE, req.Protocol.Type)
			assert.Equal(t, "azure-sa", req.ServiceAccountName)
			assert.Empty(t, req.Parameters)
			require.Len(t, req.Buckets, 2) // by RPC spec, order of requested accessed buckets is random
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 initRwBucket.Status.BucketID,
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_WRITE},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 initRoBucket.Status.BucketID,
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_ONLY},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))

			access, rwBucket, roBucket, rwSec, roSec := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, azureAccess.Spec, access.Spec) // spec should not change
			assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
			assert.Equal(t, initAccess.Status.AccessedBuckets, access.Status.AccessedBuckets)
			assert.Equal(t, initAccess.Status.AuthenticationType, access.Status.AuthenticationType)
			assert.Equal(t, initAccess.Status.DriverName, access.Status.DriverName)
			assert.Empty(t, access.Status.Parameters)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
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
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)

			// ensure secrets are present with info
			for _, s := range []*corev1.Secret{rwSec, roSec} {
				assert.Contains(t, s.GetFinalizers(), internalapi.ProtectionFinalizer)
				require.Len(t, s.OwnerReferences, 1)
				assert.Equal(t, "zxcvbn", string(s.OwnerReferences[0].UID))
			}
			assert.Equal(t, "outputaccount", rwSec.StringData[string(cosiapi.BucketInfoVar_Azure_StorageAccount)])
			assert.Equal(t, "inputaccount", roSec.StringData[string(cosiapi.BucketInfoVar_Azure_StorageAccount)])

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testAzureAndServiceAccount(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testAzureAndServiceAccount(t)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{}   // empty the seen rpc requests
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&azureAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			require.Len(t, grantRequests, 0)
			require.Len(t, revokeRequests, 1)
			req := revokeRequests[0]
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.ObjectProtocol_AZURE, req.Protocol.Type)
			assert.Equal(t, cosiproto.AuthenticationType_SERVICE_ACCOUNT, req.AuthenticationType.Type)
			assert.Equal(t, "azure-sa", req.ServiceAccountName)
			require.Len(t, req.Buckets, 2)
			assert.Equal(t, "cosi-bc-my-ns-readwrite-bucket", req.Buckets[0].BucketId)
			assert.Equal(t, "cosi-bc-my-ns-readonly-bucket", req.Buckets[1].BucketId)
			assert.Empty(t, req.Parameters)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
			assert.Equal(t, initAccess.Spec, access.Spec)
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
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// secrets are deleted
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not be changed
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})
	})

	t.Run("GCS protocol", func(t *testing.T) {
		grantRequests := []*cosiproto.DriverGrantBucketAccessRequest{}
		revokeRequests := []*cosiproto.DriverRevokeBucketAccessRequest{}
		fakeServer := cositest.FakeProvisionerServer{
			GenerateBucketAccessIdFunc: sidecartest.OpinionatedGenerateBucketAccessIdFunc,
			GrantBucketAccessFunc: func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				grantRequests = append(grantRequests, dgbar)
				ret := &cosiproto.DriverGrantBucketAccessResponse{
					Credentials: &cosiproto.CredentialInfo{
						Gcs: &cosiproto.GcsCredentialInfo{
							AccessId:       "accessid",
							AccessSecret:   "accesssecret",
							PrivateKeyName: "privatekeyname",
							ServiceAccount: "serviceaccountname",
						},
					},
					Buckets: []*cosiproto.DriverGrantBucketAccessResponse_AccessGrantedBucket{
						{
							BucketId: "cosi-bc-my-ns-readwrite-bucket",
							BucketInfo: &cosiproto.BucketInfo{
								Gcs: &cosiproto.GcsBucketInfo{
									ProjectId:  "projectid",
									BucketName: "corp-cosi-bc-qwerty",
								},
							},
						},
						{
							BucketId: "cosi-bc-my-ns-readonly-bucket",
							BucketInfo: &cosiproto.BucketInfo{
								Gcs: &cosiproto.GcsBucketInfo{
									ProjectId:  "projectid",
									BucketName: "corp-cosi-bc-asdfgh",
								},
							},
						},
					},
				}
				return ret, nil
			},
			RevokeBucketAccessFunc: func(ctx context.Context, drbar *cosiproto.DriverRevokeBucketAccessRequest) (*cosiproto.DriverRevokeBucketAccessResponse, error) {
				revokeRequests = append(revokeRequests, drbar)
				return &cosiproto.DriverRevokeBucketAccessResponse{}, nil
			},
		}

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		gcsAccess := cosiapi.BucketAccess{
			ObjectMeta: baseAccess.DeepCopy().ObjectMeta,
			Spec: cosiapi.BucketAccessSpec{
				Protocol:              cosiapi.ObjectProtocolGcs,
				BucketAccessClassName: "gcs-class",
				BucketClaims:          baseAccess.DeepCopy().Spec.BucketClaims,
			},
		}

		gcsClass := cosiapi.BucketAccessClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "gcs-class",
			},
			Spec: cosiapi.BucketAccessClassSpec{
				DriverName:         cositest.OpinionatedGcsBucketClass().Spec.DriverName,
				AuthenticationType: cosiapi.BucketAccessAuthenticationTypeKey,
				MultiBucketAccess:  cosiapi.MultiBucketAccessMultipleBuckets,
				Parameters: map[string]string{
					"maxSize": "100Gi",
					"maxIops": "10",
				},
			},
		}

		gcsRwClaim := cositest.OpinionatedGcsBucketClaim("my-ns", "readwrite-bucket")
		gcsRoClaim := cositest.OpinionatedGcsBucketClaim("my-ns", "readonly-bucket")

		testGcs := func(t *testing.T) (
			bootstrapped *cositest.Dependencies,
			reconciler *sidecar.BucketAccessReconciler,
		) {
			bootstrapped = cositest.MustBootstrap(t,
				gcsAccess.DeepCopy(),
				gcsClass.DeepCopy(),
				gcsRwClaim.DeepCopy(),
				gcsRoClaim.DeepCopy(),
				cositest.OpinionatedGcsBucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger

			// reconcile BucketClaims to create intermediate Buckets
			initRwClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(gcsRwClaim))
			require.NoError(t, err)
			initRoClaim, err := controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(gcsRoClaim))
			require.NoError(t, err)

			// reconcile intermediate Buckets
			initRwBucket, err := sidecartest.ReconcileOpinionatedGcsBucket(t, bootstrapped, cositest.BucketNsName(initRwClaim))
			require.NoError(t, err)
			initRoBucket, err := sidecartest.ReconcileOpinionatedGcsBucket(t, bootstrapped, cositest.BucketNsName(initRoClaim))
			require.NoError(t, err)

			// reconcile BucketClaims to mirror finished status from Buckets
			initRwClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(gcsRwClaim))
			require.NoError(t, err)
			cositest.AssertProvisioned(t, initRwClaim.Status.Conditions)
			initRoClaim, err = controllertest.ReconcileBucketClaim(t, bootstrapped, cositest.NsName(gcsRoClaim))
			require.NoError(t, err)
			cositest.AssertProvisioned(t, initRoClaim.Status.Conditions)

			// initialize the BucketAccess using the COSI Controller logic
			initAccess, err := controllertest.ReconcileBucketAccess(t, bootstrapped, cositest.NsName(&gcsAccess))
			require.NoError(t, err)
			require.NotEmpty(t, initAccess.Status.AccessedBuckets)

			r := newReconciler(bootstrapped.Client, rpcClient)
			r.DriverInfo = sidecar.DriverInfo{
				Name: cositest.OpinionatedGcsBucketClass().Spec.DriverName,
				SupportedProtocols: []cosiproto.ObjectProtocol_Type{
					cosiproto.ObjectProtocol_S3,
					cosiproto.ObjectProtocol_GCS,
				},
				ProvisionerClient: rpcClient,
			}

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{}   // empty the seen rpc requests
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&gcsAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			// ensure the expected RPC call was made
			require.Len(t, grantRequests, 1)
			assert.Len(t, revokeRequests, 0)
			req := grantRequests[0]
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.AuthenticationType_KEY, req.AuthenticationType.Type)
			assert.Equal(t, cosiproto.ObjectProtocol_GCS, req.Protocol.Type)
			assert.Equal(t, "", req.ServiceAccountName)
			assert.Equal(t,
				map[string]string{
					"maxSize": "100Gi",
					"maxIops": "10",
				},
				req.Parameters,
			)
			require.Len(t, req.Buckets, 2) // by RPC spec, order of requested accessed buckets is random
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 initRwBucket.Status.BucketID,
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_WRITE},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))
			assert.True(t, accessedBucketRequestExists(req.Buckets, &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
				BucketId:                 initRoBucket.Status.BucketID,
				ObjectDataAccessMode:     &cosiproto.AccessMode{Mode: cosiproto.AccessMode_READ_ONLY},
				ObjectMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
				BucketMetadataAccessMode: &cosiproto.AccessMode{Mode: cosiproto.AccessMode_ANY},
			}))

			access, initRwBucket, initRoBucket, rwSec, roSec := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer)
			assert.Equal(t, gcsAccess.Spec, access.Spec) // spec should not change
			assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
			assert.Equal(t, initAccess.Status.AccessedBuckets, access.Status.AccessedBuckets)
			assert.Equal(t, initAccess.Status.AuthenticationType, access.Status.AuthenticationType)
			assert.Equal(t, initAccess.Status.DriverName, access.Status.DriverName)
			assert.Equal(t, initAccess.Status.Parameters, access.Status.Parameters)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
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

			// ensure secrets are present with info
			for _, s := range []*corev1.Secret{rwSec, roSec} {
				assert.Contains(t, s.GetFinalizers(), internalapi.ProtectionFinalizer)
				require.Len(t, s.OwnerReferences, 1)
				assert.Equal(t, "zxcvbn", string(s.OwnerReferences[0].UID))
				assert.Equal(t, "accessid", s.StringData[string(cosiapi.CredentialVar_GCS_AccessId)])
			}
			assert.Equal(t, "corp-cosi-bc-qwerty", rwSec.StringData[string(cosiapi.BucketInfoVar_GCS_BucketName)])
			assert.Equal(t, "corp-cosi-bc-asdfgh", roSec.StringData[string(cosiapi.BucketInfoVar_GCS_BucketName)])

			// buckets must not change
			assert.Equal(t, initRwBucket, initRwBucket)
			assert.Equal(t, initRoBucket, initRoBucket)

			return bootstrapped, &r
		}

		t.Run("reconcile", func(t *testing.T) {
			testGcs(t)
		})

		t.Run("subsequent deletion", func(t *testing.T) {
			bootstrapped, r := testGcs(t)
			ctx := bootstrapped.ContextWithLogger

			initAccess, initRwBucket, initRoBucket, _, _ := getAllResources(bootstrapped)

			require.NoError(t, bootstrapped.Client.Delete(ctx, initAccess.DeepCopy()))

			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{}   // empty the seen rpc requests
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{} // empty the seen rpc requests

			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&gcsAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			require.Len(t, grantRequests, 0)
			require.Len(t, revokeRequests, 1)
			req := revokeRequests[0]
			assert.Equal(t, "cosi-ba-zxcvbn", req.AccountId)
			assert.Equal(t, cosiproto.ObjectProtocol_GCS, req.Protocol.Type)
			assert.Equal(t, cosiproto.AuthenticationType_KEY, req.AuthenticationType.Type)
			assert.Equal(t, "", req.ServiceAccountName)
			require.Len(t, req.Buckets, 2)
			assert.Equal(t, "cosi-bc-my-ns-readwrite-bucket", req.Buckets[0].BucketId)
			assert.Equal(t, "cosi-bc-my-ns-readonly-bucket", req.Buckets[1].BucketId)
			assert.Equal(t,
				map[string]string{
					"maxSize": "100Gi",
					"maxIops": "10",
				},
				req.Parameters,
			)

			access, rwBucket, roBucket, _, _ := getAllResources(bootstrapped)

			assert.Contains(t, access.GetFinalizers(), internalapi.ProtectionFinalizer) // Controller still needs to clean up
			assert.Equal(t, access.Spec, access.Spec)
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
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			// secrets are deleted
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
			bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})

			// buckets must not change
			assert.Equal(t, initRwBucket, rwBucket)
			assert.Equal(t, initRoBucket, roBucket)
		})
	})

	t.Run("account ID persistence", func(t *testing.T) {
		// Stops a reconcile after status.accountID is recorded.
		const grantFailedErrMsg = "fake backend unavailable"

		generatedId := ""         // the ID DriverGenerateBucketAccessId returns
		generateErr := error(nil) // inject an error into the DriverGenerateBucketAccessId return
		grantErr := error(nil)    // inject an error into the DriverGrantBucketAccess return

		generateRequests := []*cosiproto.DriverGenerateBucketAccessIdRequest{}
		grantRequests := []*cosiproto.DriverGrantBucketAccessRequest{}
		revokeRequests := []*cosiproto.DriverRevokeBucketAccessRequest{}
		resetSeenRequests := func() {
			generateRequests = []*cosiproto.DriverGenerateBucketAccessIdRequest{}
			grantRequests = []*cosiproto.DriverGrantBucketAccessRequest{}
			revokeRequests = []*cosiproto.DriverRevokeBucketAccessRequest{}
		}

		fakeServer := cositest.FakeProvisionerServer{
			GenerateBucketAccessIdFunc: func(ctx context.Context, dgbair *cosiproto.DriverGenerateBucketAccessIdRequest) (*cosiproto.DriverGenerateBucketAccessIdResponse, error) {
				generateRequests = append(generateRequests, dgbair)
				if generateErr != nil {
					return nil, generateErr
				}
				return &cosiproto.DriverGenerateBucketAccessIdResponse{AccountId: generatedId}, nil
			},
			GrantBucketAccessFunc: func(ctx context.Context, dgbar *cosiproto.DriverGrantBucketAccessRequest) (*cosiproto.DriverGrantBucketAccessResponse, error) {
				grantRequests = append(grantRequests, dgbar)
				if grantErr != nil {
					return nil, grantErr
				}
				return newBaseGrantResponse(), nil
			},
			RevokeBucketAccessFunc: func(ctx context.Context, drbar *cosiproto.DriverRevokeBucketAccessRequest) (*cosiproto.DriverRevokeBucketAccessResponse, error) {
				revokeRequests = append(revokeRequests, drbar)
				return &cosiproto.DriverRevokeBucketAccessResponse{}, nil
			},
		}

		cleanup, serve, tmpSock, err := cositest.RpcServer(nil, &fakeServer)
		defer cleanup()
		require.NoError(t, err)
		go serve()

		conn, err := cositest.RpcClientConn(tmpSock)
		require.NoError(t, err)
		rpcClient := cosiproto.NewProvisionerClient(conn)

		t.Run("account ID persisted before access granted", func(t *testing.T) {
			// Setup: Grant fails after the ID is recorded, exposing what COSI recorded first.
			generatedId = "cosi-ba-zxcvbn"
			generateErr = nil
			grantErr = grpcstatus.Error(codes.Unavailable, grantFailedErrMsg)
			resetSeenRequests()

			bootstrapped := cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger
			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			r := newReconciler(bootstrapped.Client, rpcClient)

			// Act: reconcile, which records the account ID and then fails to grant access.
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			require.Error(t, err)
			assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
			assert.ErrorContains(t, err, grantFailedErrMsg)
			assert.Empty(t, res)

			// Validate: Grant was asked for the ID that was just recorded.
			require.Len(t, generateRequests, 1)
			assert.Equal(t, "ba-zxcvbn", generateRequests[0].AccountName)
			require.Len(t, grantRequests, 1)
			assert.Equal(t, "cosi-ba-zxcvbn", grantRequests[0].AccountId)
			assert.Len(t, revokeRequests, 0)

			// Validate: the ID outlives the failed grant, so a partly created backend access stays reachable.
			access, _, _, _, _ := getAllResources(bootstrapped)
			assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  cosiapi.ReconcilingConditionReason,
				Message: "",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be true with grantFailedErrMsg
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)

			t.Run("subsequent deletion", func(t *testing.T) {
				// The backend access may exist even though Grant failed.
				resetSeenRequests()
				bootstrapped := bootstrapped.MustCopy() // keep the parent state for the next subtest
				r := newReconciler(bootstrapped.Client, rpcClient)

				testDeletionReleasesSecretsAndStatus(t, bootstrapped, &r)

				assert.Len(t, generateRequests, 0)
				assert.Len(t, grantRequests, 0)
				require.Len(t, revokeRequests, 1)
				assert.Equal(t, "cosi-ba-zxcvbn", revokeRequests[0].AccountId)
			})

			t.Run("successful grant after", func(t *testing.T) {
				// Setup: same BucketAccess, now with Grant succeeding.
				grantErr = nil
				resetSeenRequests()

				// Act: reconcile again, resuming from the recorded ID.
				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.NoError(t, err)
				assert.Empty(t, res)

				// Validate: Generate never ran again, and Grant reused the recorded ID.
				assert.Len(t, generateRequests, 0)
				require.Len(t, grantRequests, 1)
				assert.Equal(t, "cosi-ba-zxcvbn", grantRequests[0].AccountId)
				assert.Len(t, revokeRequests, 0)

				access, _, _, _, _ := getAllResources(bootstrapped)
				assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionedConditionType,
					Status:  metav1.ConditionTrue,
					Reason:  cosiapi.SucceededConditionReason,
					Message: "BucketAccess provisioning succeeded",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ProvisionFailedConditionType,
					Status:  metav1.ConditionUnknown, // TODO: should be false
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
				cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
					Type:    cosiapi.ResourcesValidatedConditionType,
					Status:  metav1.ConditionUnknown, // TODO: should be true
					Reason:  "Reconciling",
					Message: "Reconciling",
				}, access.Status.Conditions)
			})
		})

		t.Run("access not granted if ID not persisted", func(t *testing.T) {
			// Setup: the status write recording the ID fails, so Grant must never run.
			generatedId = "cosi-ba-zxcvbn"
			generateErr = nil
			grantErr = nil
			resetSeenRequests()

			bootstrapped := cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger
			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)

			withWatch, ok := bootstrapped.Client.(client.WithWatch)
			require.True(t, ok)
			interceptedClient := interceptor.NewClient(withWatch, interceptor.Funcs{
				SubResourceUpdate: func(
					ctx context.Context, c client.Client, subResourceName string, obj client.Object,
					opts ...client.SubResourceUpdateOption,
				) error {
					return kerrors.NewConflict(
						schema.GroupResource{Group: cosiapi.GroupVersion.Group, Resource: "bucketaccesses"},
						obj.GetName(),
						fmt.Errorf("the object has been modified; please apply your changes to the latest version"),
					)
				},
			})
			r := newReconciler(interceptedClient, rpcClient)

			// Act: reconcile, which generates an ID and then fails to record it.
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			require.Error(t, err)
			assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
			assert.ErrorContains(t, err, "the object has been modified")
			assert.Empty(t, res)

			// Validate: no access was granted for an ID Kubernetes does not hold.
			assert.Len(t, generateRequests, 1)
			assert.Len(t, grantRequests, 0)
			assert.Len(t, revokeRequests, 0)

			access, _, _, _, _ := getAllResources(bootstrapped)
			assert.Empty(t, access.Status.AccountID)

			// No deletion test: every status write fails. Generation-failure cases cover this state.
		})

		t.Run("Provisioned=true with no account ID refused", func(t *testing.T) {
			// The sidecar never writes Provisioned=true without an account ID, so it must refuse it.
			generatedId = "cosi-ba-zxcvbn"
			generateErr = nil
			grantErr = nil
			resetSeenRequests()

			bootstrapped := cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger
			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			r := newReconciler(bootstrapped.Client, rpcClient)

			initAccess, _, _, _, _ := getAllResources(bootstrapped)
			meta.SetStatusCondition(&initAccess.Status.Conditions, metav1.Condition{
				Type:   cosiapi.ProvisionedConditionType,
				Status: metav1.ConditionTrue,
			})
			require.NoError(t, bootstrapped.Client.Status().Update(ctx, initAccess))

			// Act: reconcile the inconsistent BucketAccess.
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})

			// Terminal: no retry can fix a status this sidecar cannot have written.
			require.Error(t, err)
			assert.ErrorIs(t, err, reconcile.TerminalError(nil))
			assert.ErrorContains(t, err, "provisioned is true but no account ID is assigned")
			assert.Empty(t, res)

			// Validate: the refusal happened before any driver call, and is visible in status.
			assert.Len(t, generateRequests, 0)
			assert.Len(t, grantRequests, 0)
			assert.Len(t, revokeRequests, 0)

			access, _, _, _, _ := getAllResources(bootstrapped)
			assert.Empty(t, access.Status.AccountID)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
				Reason:  "",
				Message: "",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionFailedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ResourcesValidatedConditionType,
				Status:  metav1.ConditionUnknown, // TODO: should be false
				Reason:  "Reconciling",
				Message: "Reconciling",
			}, access.Status.Conditions)
			cositest.AssertStatusEqualIgnoringConditions(t, &access.Status, &initAccess.Status)

			t.Run("subsequent deletion", func(t *testing.T) {
				// No recorded ID means no backend access, so no Revoke.
				resetSeenRequests()

				require.NoError(t, bootstrapped.Client.Delete(ctx, access.DeepCopy()))
				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
				assert.NoError(t, err)
				assert.Empty(t, res)

				assert.Len(t, generateRequests, 0)
				assert.Len(t, grantRequests, 0)
				assert.Len(t, revokeRequests, 0)
				bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 0), &corev1.Secret{})
				bootstrapped.AssertResourceDoesNotExist(t, cositest.SecretNsName(&baseAccess, 1), &corev1.Secret{})
			})
		})

		t.Run("account ID generation fails", func(t *testing.T) {
			tests := []struct {
				name         string
				generatedId  string
				generateErr  error
				wantTerminal bool
				wantErrMsg   string
			}{
				// The next three rows model a non-conforming driver: account_id is REQUIRED and
				// limited to 2048 characters of [a-zA-Z0-9/._-]. The sidecar must refuse such an ID
				// before recording it, because status.accountID is immutable once set.
				{
					name:         "driver returns no ID",
					generatedId:  "",
					generateErr:  nil,
					wantTerminal: true,
					wantErrMsg:   "generated account ID missing",
				},
				{
					name:         "driver returns an ID outside the allowed characters",
					generatedId:  "has space!",
					generateErr:  nil,
					wantTerminal: true,
					wantErrMsg:   "must match pattern",
				},
				{
					name:         "driver returns an ID one character over the length limit",
					generatedId:  strings.Repeat("a", 2049),
					generateErr:  nil,
					wantTerminal: true,
					wantErrMsg:   "must be no more than 2048 characters",
				},
				{
					name:         "retryable RPC error",
					generatedId:  "",
					generateErr:  grpcstatus.Error(codes.Unavailable, "fake generate unavailable"),
					wantTerminal: false,
					wantErrMsg:   "fake generate unavailable",
				},
				{
					name:         "non-retryable RPC error",
					generatedId:  "",
					generateErr:  grpcstatus.Error(codes.InvalidArgument, "fake generate invalid"),
					wantTerminal: true,
					wantErrMsg:   "fake generate invalid",
				},
				{
					name:         "driver does not support multi-bucket access",
					generatedId:  "",
					generateErr:  grpcstatus.Error(codes.OutOfRange, "fake one bucket only"),
					wantTerminal: true,
					wantErrMsg:   "driver does not support multi-bucket access",
				},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					generatedId = tt.generatedId
					generateErr = tt.generateErr
					grantErr = nil
					resetSeenRequests()

					bootstrapped := cositest.MustBootstrap(t,
						baseAccess.DeepCopy(),
						baseClass.DeepCopy(),
						baseReadWriteClaim.DeepCopy(),
						baseReadOnlyClaim.DeepCopy(),
						cositest.OpinionatedS3BucketClass(),
					)
					ctx := bootstrapped.ContextWithLogger
					reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
					r := newReconciler(bootstrapped.Client, rpcClient)

					// Act: reconcile; ID generation must fail before Grant ever runs.
					res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
					require.Error(t, err)
					if tt.wantTerminal {
						assert.ErrorIs(t, err, reconcile.TerminalError(nil))
					} else {
						assert.NotErrorIs(t, err, reconcile.TerminalError(nil))
					}
					assert.ErrorContains(t, err, tt.wantErrMsg)
					assert.Empty(t, res)

					// Validate: no ID was recorded, no access was granted, and the error is in status.
					assert.Len(t, generateRequests, 1)
					assert.Len(t, grantRequests, 0)
					assert.Len(t, revokeRequests, 0)

					access, _, _, _, _ := getAllResources(bootstrapped)
					assert.Empty(t, access.Status.AccountID)

					t.Run("subsequent deletion", func(t *testing.T) {
						// No recorded ID means no backend access, so no Revoke.
						resetSeenRequests()

						testDeletionReleasesSecretsAndStatus(t, bootstrapped, &r)

						assert.Len(t, generateRequests, 0)
						assert.Len(t, grantRequests, 0)
						assert.Len(t, revokeRequests, 0)
					})
				})
			}
		})

		t.Run("Generate and Grant requests agree", func(t *testing.T) {
			// Generate receives the inputs Grant will, so a driver may derive the ID from any of them.
			generatedId = "cosi-ba-zxcvbn"
			generateErr = nil
			grantErr = nil
			resetSeenRequests()

			bootstrapped := cositest.MustBootstrap(t,
				baseAccess.DeepCopy(),
				baseClass.DeepCopy(),
				baseReadWriteClaim.DeepCopy(),
				baseReadOnlyClaim.DeepCopy(),
				cositest.OpinionatedS3BucketClass(),
			)
			ctx := bootstrapped.ContextWithLogger
			reconcileBucketClaimsAndAccessInitialization(t, bootstrapped)
			r := newReconciler(bootstrapped.Client, rpcClient)

			// Act: one reconcile that generates, records, and grants.
			res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: cositest.NsName(&baseAccess)})
			assert.NoError(t, err)
			assert.Empty(t, res)

			// Validate: one call each, and Grant used the ID Generate returned.
			require.Len(t, generateRequests, 1)
			require.Len(t, grantRequests, 1)
			assert.Len(t, revokeRequests, 0)
			gen, grant := generateRequests[0], grantRequests[0]

			access, _, _, _, _ := getAllResources(bootstrapped)
			assert.Equal(t, "cosi-ba-zxcvbn", access.Status.AccountID)
			cositest.AssertConditionExistsAndMatches(t, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionTrue,
				Reason:  cosiapi.SucceededConditionReason,
				Message: "BucketAccess provisioning succeeded",
			}, access.Status.Conditions)

			assert.Equal(t, "ba-zxcvbn", gen.AccountName)
			assert.Equal(t, "cosi-ba-zxcvbn", grant.AccountId)

			// Validate: every input Generate saw is the one Grant later received.
			assert.Equal(t, gen.Protocol.Type, grant.Protocol.Type)
			assert.Equal(t, gen.AuthenticationType.Type, grant.AuthenticationType.Type)
			assert.Equal(t, gen.ServiceAccountName, grant.ServiceAccountName)
			assert.Equal(t, map[string]string{"maxSize": "100Gi", "maxIops": "10"}, gen.Parameters)
			assert.Equal(t, gen.Parameters, grant.Parameters)
			require.Len(t, gen.Buckets, 2)
			require.Len(t, grant.Buckets, 2)
			for _, b := range gen.Buckets {
				assert.True(t, accessedBucketRequestExists(grant.Buckets, b), "bucket %q missing from Grant", b.BucketId)
			}
		})
	})
}

func accessedBucketRequestExists(
	requestList []*cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket,
	want *cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket,
) bool {
	for _, ab := range requestList {
		modeEq := ab.GetObjectDataAccessMode().GetMode() == want.GetObjectDataAccessMode().GetMode() &&
			ab.GetObjectMetadataAccessMode().GetMode() == want.GetObjectMetadataAccessMode().GetMode() &&
			ab.GetBucketMetadataAccessMode().GetMode() == want.GetBucketMetadataAccessMode().GetMode()
		idEq := ab.BucketId == want.BucketId
		if modeEq && idEq {
			return true
		}
	}
	return false
}
