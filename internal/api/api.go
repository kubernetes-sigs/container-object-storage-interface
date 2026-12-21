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

// API defines COSI APIs that are internal to the project and not intended for external consumption.
// APIs may change, and COSI Administrators and COSI end users should thus not rely on these APIs.
// COSI maintainers MUST ensure that changes are backward and forward compatible between all
// supported permutations of COSI Controller and Sidecar versions.
package api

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
	BucketClaimBeingDeletedAnnotation = `objectstorage.k8s.io/bucketclaim-being-deleted`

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
