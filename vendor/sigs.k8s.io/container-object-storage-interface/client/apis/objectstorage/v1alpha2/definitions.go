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

package v1alpha2

// Condition Types
const (
	// Provisioned indicates whether the backend resource (bucket/access) was provisioned
	// successfully by the driver. `False` indicates that provisioning failed and is not expected to
	// succeed later. Once provisioning succeeds, the status will become `True` and will not
	// transition to `False` unless there is definite loss of the backend bucket.
	ProvisionedConditionType = "Provisioned"

	// ProvisionFailed indicates when driver provisioning fails. This may represent a temporary
	// failure and transitions freely between `True` and `False`.
	ProvisionFailedConditionType = "ProvisionFailed"

	// ResourcesValidated indicates whether the Kubernetes resource is valid, including referenced
	// resources like classes and Secrets.
	ResourcesValidatedConditionType = "ResourcesValidated"
)

// Condition Reasons
const (
	// Reconciling indicates that the condition is unknown and the resource is reconciling.
	ReconcilingConditionReason = "Reconciling"

	// Succeeded indicates that the backend resource was provisioned successfully.
	SucceededConditionReason = "Succeeded"

	// Deleting indicates that the resource is being deleted.
	DeletingConditionReason = "Deleting"

	// NonRetryableInternalError indicates that an internal error occurred that is not retryable.
	// This is used for errors that may be a result of COSI internal operation or a loss of internal
	// consistency in resources, such as by ETCD corruption in the Kubernetes cluster.
	// A COSI Controller or driver's COSI Sidecar update may resolve the issue.
	NonRetryableInternalErrorConditionReason = "NonRetryableInternalError"

	// RetryableDriverError indicates that the driver encountered an error that is retryable.
	RetryableDriverErrorConditionReason = "RetryableDriverError"

	// NonRetryableDriverError indicates that the driver encountered an error that is not retryable.
	NonRetryableDriverErrorConditionReason = "NonRetryableDriverError"

	// ResourcesValid indicates that the resource and all of its references are valid.
	ResourcesValidConditionReason = "ResourcesValid"

	// ResourcesInvalid indicates that the resource or any of its references are invalid.
	ResourcesInvalidConditionReason = "ResourcesInvalid"
)

// Finalizers
const (
	// ProtectionFinalizer is applied to a COSI resource object to protect it from deletion while
	// COSI processes deletion of the object's intermediate and backend resources.
	ProtectionFinalizer = `objectstorage.k8s.io/protection`
)

// Annotations
const (
	// BucketClaimBeingDeletedAnnotation : This annotation is applied by the COSI Controller to a
	// Bucket when its BucketClaim is being deleted.
	BucketClaimBeingDeletedAnnotation = `objectstorage.k8.io/bucketclaim-being-deleted`

	// HasBucketAccessReferencesAnnotation : This annotation is applied by the COSI Controller to a
	// BucketClaim when a BucketAccess that references the BucketClaim is created. The annotation
	// remains for as long as any BucketAccess references the BucketClaim. Once all BucketAccesses
	// that reference the BucketClaim are deleted, the annotation is removed.
	HasBucketAccessReferencesAnnotation = `objectstorage.k8s.io/has-bucketaccess-references`

	// SidecarCleanupFinishedAnnotation : This annotation is applied by a COSI Sidecar to a managed
	// BucketAccess when the resources is being deleted. The Sidecar calls the Driver to perform
	// backend deletion actions and then hands off final deletion cleanup to the COSI Controller
	// by setting this annotation on the resource.
	SidecarCleanupFinishedAnnotation = `objectstorage.k8s.io/sidecar-cleanup-finished`

	// ControllerManagementOverrideAnnotation : This annotation can be applied to a resource by the
	// COSI Controller in order to reclaim management of the resource temporarily when it would
	// otherwise be managed by a COSI Sidecar. This is intended for scenarios where a bug in
	// provisioning needs to be rectified by a newer version of the COSI Controller. Once the bug is
	// resolved, the annotation should be removed to allow normal Sidecar handoff to occur.
	ControllerManagementOverrideAnnotation = `objectstorage.k8s.io/controller-management-override`
)

// Sidecar RPC definitions
const (
	// RpcEndpointDefault is the default RPC endpoint unix socket location.
	RpcEndpointDefault = "unix:///var/lib/cosi/cosi.sock"

	// RpcEndpointEnvVarName is the name of the environment variable that is expected to hold the
	// RPC endpoint unix socket location. If unspecified, RpcEndpointDefault should be used.
	RpcEndpointEnvVarName = "COSI_ENDPOINT"
)
