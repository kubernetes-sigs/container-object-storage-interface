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

package reconciler

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlutil "sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrlpredicate "sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	internalapi "sigs.k8s.io/container-object-storage-interface/internal/api"
	"sigs.k8s.io/container-object-storage-interface/internal/conditions"
	cosierr "sigs.k8s.io/container-object-storage-interface/internal/errors"
	cosipredicate "sigs.k8s.io/container-object-storage-interface/internal/predicate"
)

// BucketClaimReconciler reconciles a BucketClaim object
type BucketClaimReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketclaims,verbs=get;list;watch;update
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketclaims/status,verbs=get;update
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketclaims/finalizers,verbs=update
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=buckets,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *BucketClaimReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := ctrl.LoggerFrom(ctx)

	claim := &cosiapi.BucketClaim{}
	if err := r.Get(ctx, req.NamespacedName, claim); err != nil {
		if kerrors.IsNotFound(err) {
			logger.V(1).Info("not reconciling nonexistent BucketClaim")
			return ctrl.Result{}, nil
		}
		// no resource to add status to or report an event for
		logger.Error(err, "failed to get BucketClaim")
		return ctrl.Result{}, err
	}

	err := r.reconcile(ctx, logger, claim)
	if err == nil { // NO ERROR
		return reconcile.Result{}, nil
	}

	cosiErr := &cosierr.CosiError{}
	if !errors.As(err, &cosiErr) {
		return reconcile.Result{}, err
	}

	if reason, ok := cosiErr.ConditionReason(); ok {
		// When error has ConditionReason set, apply appropriate Condition Reasons.
		conds := []metav1.Condition{}

		if !cosiErr.Retryable() {
			// Apply Provisioned=False when a non-retryable error occurs to inform users that
			// reconciliation cannot succeed with this COSI/driver version.
			conds = append(conds, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  reason,
				Message: err.Error(),
			})
		} else {
			// Apply Provisioned=Unknown when a retryable errors occurs to inform users why the
			// latest reconcile failed. They can decide whether the failure requires action.
			conds = append(conds, metav1.Condition{
				Type:    cosiapi.ProvisionedConditionType,
				Status:  metav1.ConditionUnknown,
				Reason:  reason,
				Message: err.Error(),
			})
		}

		// TODO: update ProvisionFailed condition here when reason is DriverError

		if conditions.SetStatusConditions(&claim.Status.Conditions, conds...) {
			if updErr := r.Status().Update(ctx, claim); updErr != nil {
				logger.Error(err, "failed to update BucketClaim conditions after reconcile error", "updateError", updErr)
				return reconcile.Result{}, err // reconcile needs to run again to ensure status is eventually updated
			}
		}
	}

	if !cosiErr.Retryable() {
		return reconcile.Result{}, reconcile.TerminalError(err)
	}
	return reconcile.Result{}, err
}

// bucketClassNameIndexerField names the cache index that maps a BucketClass name to the BucketClaims
// that reference it. It is only a lookup key for client.MatchingFields, not a real object field.
const bucketClassNameIndexerField = "spec.bucketClassName"

// SetupWithManager sets up the controller with the Manager.
func (r *BucketClaimReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Index BucketClaims by BucketClass name so a BucketClass event can find the claims that reference it.
	err := mgr.GetFieldIndexer().IndexField(
		context.Background(), &cosiapi.BucketClaim{}, bucketClassNameIndexerField,
		func(o client.Object) []string {
			claim, ok := o.(*cosiapi.BucketClaim)
			if !ok || claim.Spec.BucketClassName == "" {
				// Don't index BucketClaims without a BucketClass.
				// For static claims, BucketClass events do not apply.
				// For dynamic claims, an empty BucketClass is invalid.
				return nil
			}
			return []string{claim.Spec.BucketClassName}
		},
	)
	if err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		// Prefer WithPredicates() over WithEventFilter().
		// Event filters gate all watched kinds whereas predicates are per-kind.
		For(&cosiapi.BucketClaim{}, builder.WithPredicates(
			ctrlpredicate.Or( //
				// this is the only bucketclaim controller and should reconcile ALL Create/Delete/Generic events
				cosipredicate.AnyCreate(),
				cosipredicate.AnyDelete(),
				cosipredicate.AnyGeneric(),
				// opt in to desired Update events
				cosipredicate.GenerationChangedInUpdateOnly(), // reconcile spec changes
				cosipredicate.DeletionTimestampAdded(),
				cosipredicate.ProtectionFinalizerRemoved(r.Scheme),              // re-add protection finalizer if removed
				cosipredicate.HasBucketAccessRefsRemovedWhileDeleting(r.Scheme), // resume blocked deletion
			),
		)).
		// Bucket has no OwnerReference back to BucketClaim, so .Owns() can't be used; map Bucket
		// events to the referencing BucketClaim instead.
		Watches(
			&cosiapi.Bucket{},
			handler.EnqueueRequestsFromMapFunc(mapBucketToBucketClaim),
			builder.WithPredicates(ctrlpredicate.Or(
				cosipredicate.AnyCreate(),
				cosipredicate.ReadinessStatusChanged[*cosiapi.Bucket](r.Scheme),
				cosipredicate.StatusConditionsChanged[*cosiapi.Bucket](r.Scheme), // mirror Bucket status conditions
				cosipredicate.AnyDelete(),
			)),
		).
		Watches(
			&cosiapi.BucketClass{},
			handler.EnqueueRequestsFromMapFunc(r.mapBucketClassToWaitingBucketClaims),
			builder.WithPredicates(cosipredicate.AnyCreate()),
		).
		// A deleting BucketClaim waits for its BucketAccesses to be deleted.
		// Requeue the BucketClaims when a BucketAccess that references them is deleted.
		Watches(
			&cosiapi.BucketAccess{},
			handler.EnqueueRequestsFromMapFunc(mapBucketAccessToBucketClaims),
			builder.WithPredicates(cosipredicate.AnyDelete()),
		).
		Named("bucketclaim").
		Complete(r)
}

// mapBucketToBucketClaim is a handler.MapFunc that, given a Bucket event, returns a reconcile.Request
// for the BucketClaim it references. This lets a Bucket watch re-trigger the BucketClaim waiting on it.
// bucketClaimRef.name/namespace are required on every Bucket (static or dynamic), so no lookup is needed.
func mapBucketToBucketClaim(ctx context.Context, obj client.Object) []reconcile.Request {
	bucket, ok := obj.(*cosiapi.Bucket)
	if !ok {
		ctrl.LoggerFrom(ctx).Error(nil, "mapBucketToBucketClaim received non-Bucket object", "obj", obj)
		return nil
	}

	claimRef := bucket.Spec.BucketClaimRef
	if claimRef.Name == "" || claimRef.Namespace == "" {
		// Shouldn't happen: the CRD schema requires both fields.
		ctrl.LoggerFrom(ctx).V(1).Info("Bucket has no bucketClaimRef name/namespace",
			"bucketName", bucket.Name, "claimRefName", claimRef.Name, "claimRefNamespace", claimRef.Namespace)
		return nil
	}

	return []reconcile.Request{
		{NamespacedName: types.NamespacedName{Name: claimRef.Name, Namespace: claimRef.Namespace}},
	}
}

// mapBucketAccessToBucketClaims is a handler.MapFunc that, given a BucketAccess event, returns a
// reconcile.Request for each BucketClaim it references. This lets a deleting BucketClaim that is
// waiting for its BucketAccesses to be deleted resume deletion.
func mapBucketAccessToBucketClaims(ctx context.Context, obj client.Object) []reconcile.Request {
	access, ok := obj.(*cosiapi.BucketAccess)
	if !ok {
		ctrl.LoggerFrom(ctx).Error(nil, "mapBucketAccessToBucketClaims received non-BucketAccess object", "obj", obj)
		return nil
	}

	var requests []reconcile.Request
	for _, ref := range access.Spec.BucketClaims {
		if ref.BucketClaimName == "" {
			continue
		}
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: ref.BucketClaimName, Namespace: access.Namespace},
		})
	}
	return requests
}

// mapBucketClassToWaitingBucketClaims is a handler.MapFunc that, given a BucketClass event,
// returns a reconcile.Request for each BucketClaim that is waiting on that BucketClass.
func (r *BucketClaimReconciler) mapBucketClassToWaitingBucketClaims(
	ctx context.Context, obj client.Object,
) []reconcile.Request {
	logger := ctrl.LoggerFrom(ctx)

	bucketClass, ok := obj.(*cosiapi.BucketClass)
	if !ok {
		logger.Error(nil, "received non-BucketClass object", "obj", obj)
		return nil
	}

	logger = logger.WithValues("bucketClassName", bucketClass.Name)

	claims := &cosiapi.BucketClaimList{}
	if err := r.List(ctx, claims, client.MatchingFields{bucketClassNameIndexerField: bucketClass.Name}); err != nil {
		logger.Error(err, "failed to list BucketClaims for BucketClass")
		return nil
	}

	var requests []reconcile.Request
	for i := range claims.Items {
		claim := &claims.Items[i]
		waiting := claim.Spec.ExistingBucketName == "" && // static claims don't use a BucketClass
			claim.Status.BoundBucketName == "" && // bound claims already created their Bucket
			claim.DeletionTimestamp.IsZero() // deleting claims won't use the class
		if !waiting {
			logger.V(2).Info("BucketClaim is not waiting on BucketClass", "claim", client.ObjectKeyFromObject(claim))
			continue
		}

		logger.V(2).Info("BucketClaim is waiting on BucketClass", "claim", client.ObjectKeyFromObject(claim))
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(claim)})
	}
	return requests
}

func (r *BucketClaimReconciler) reconcile(ctx context.Context, logger logr.Logger, claim *cosiapi.BucketClaim) error {
	if updated := conditions.SetReconciling(&claim.Status.Conditions); updated {
		if err := r.Status().Update(ctx, claim); err != nil {
			logger.Error(err, "failed to update reconciling status conditions")
			return err
		}
	}

	bucketName, err := determineBucketName(claim)
	if err != nil {
		// Opinion: It is best to not apply a missing finalizer when boundBucketName is degraded
		// (err returned here). When degraded, the user needs to delete and re-create the
		// BucketClaim to fix the degradation, which requires the finalizer be absent.
		logger.Error(err, "failed to determine Bucket name for claim")
		return cosierr.NonRetryableResourcesInvalidError(err)
	}

	logger = logger.WithValues("bucketName", bucketName)

	isStaticProvisioning := claim.Spec.ExistingBucketName != ""

	if !claim.GetDeletionTimestamp().IsZero() {
		logger.Info("beginning BucketClaim deletion")
		return r.reconcileDelete(ctx, logger, claim, bucketName, isStaticProvisioning)
	}

	logger.V(1).Info("reconciling BucketClaim")

	didAdd := ctrlutil.AddFinalizer(claim, internalapi.ProtectionFinalizer)
	if didAdd {
		if err := r.Update(ctx, claim); err != nil {
			logger.Error(err, "failed to add protection finalizer")
			return fmt.Errorf("failed to add protection finalizer: %w", err)
		}
	}

	bucket := &cosiapi.Bucket{}
	bucketNsName := types.NamespacedName{
		Name:      bucketName,
		Namespace: "", // global resource
	}
	if err := r.Get(ctx, bucketNsName, bucket); err != nil {
		if !kerrors.IsNotFound(err) {
			logger.Error(err, "failed to determine if Bucket exists")
			return err
		}

		if claim.Status.BoundBucketName != "" {
			// Recreating the intermediate bucket could lead to data loss
			// because it may have different StorageClass configurations
			logger.Error(nil, "BucketClaim is bound to a Bucket that no longer exists")
			return cosierr.NonRetryableResourcesInvalidError(fmt.Errorf(
				"unrecoverable degradation: BucketClaim is bound to Bucket %q that no longer exists",
				claim.Status.BoundBucketName))
		}

		if isStaticProvisioning {
			// Bucket not created yet. The Bucket watch (see SetupWithManager)
			// is responsible for re-enqueuing this BucketClaim once the Bucket is created.
			logger.Info("waiting for statically-provisioned Bucket to be created")
			return nil
		}

		// Claim is not bound yet, this is normal dynamic provisioning.
		logger.Info("creating intermediate Bucket")
		bucket, err = createIntermediateBucket(ctx, logger, r.Client, claim, bucketName)
		if err != nil {
			return err
		}
	}

	isBound, err := bucketIsBoundToClaim(bucket, claim)
	if err != nil {
		logger.Error(err, "Bucket binding does not match BucketClaim")
		return cosierr.NonRetryableResourcesInvalidError(err)
	}
	if !isBound {
		if isStaticProvisioning {
			if err := ensureStaticBucketBound(ctx, logger, r.Client, bucket, claim.UID); err != nil {
				return err
			}
		} else {
			logger.Error(nil, "dynamic Bucket is malformed")
			return cosierr.NonRetryableResourcesInvalidError(
				fmt.Errorf("dynamic Bucket is malformed: bucketClaimRef is not set"))
		}
	}

	// Now that Bucket exists, bind the BucketClaim to it (if not already bound).
	if claim.Status.BoundBucketName == "" {
		logger.Info("binding BucketClaim to Bucket")
		claim.Status.BoundBucketName = bucketName
		if err := r.Status().Update(ctx, claim); err != nil {
			logger.Error(err, "failed to bind BucketClaim to Bucket")
			return fmt.Errorf("failed to bind BucketClaim to Bucket: %w", err)
		}
	}

	bktProv := conditions.GetStatusConditionStatus(bucket.Status.Conditions, cosiapi.ProvisionedConditionType)
	if bktProv != metav1.ConditionTrue {
		// Bucket not yet provisioned by the driver. The Bucket watch (see SetupWithManager)
		// re-enqueues this BucketClaim once the Bucket's status is updated.

		// Give end users progress updates by copying Bucket status conditions to the BucketClaim.
		if copyConditionsToClaim(claim, bucket.Status.Conditions) {
			if err := r.Status().Update(ctx, claim); err != nil {
				logger.Error(err, "failed to update BucketClaim status conditions with Bucket conditions")
				return err
			}
		}

		logger.Info("waiting for Bucket to be provisioned")
		return nil // TODO: return CosiError indicating Waiting in the future
	}

	// Can't provision Accesses if no bucket ID is recorded.
	// The Sidecar refuses to mark a Bucket ready without an ID, so COSI cannot tell how this
	// state came about. Call it an internal error, but the true cause is ambiguous.
	if bucket.Status.BucketID == "" {
		logger.Error(nil, "provisioned Bucket has no bucket ID")
		return cosierr.NonRetryableInternalError(fmt.Errorf("provisioned Bucket has no bucket ID"))
	}

	// Can't provision Accesses if no protocols are supported. The driver reported the Bucket
	// as provisioned despite supporting no protocols, which is a driver bug.
	if len(bucket.Status.Protocols) == 0 {
		logger.Error(nil, "provisioned Bucket supports no protocols")
		return cosierr.NonRetryableDriverError(fmt.Errorf("provisioned Bucket supports no protocols"))
	}

	// TODO: can we optimize this to only Update() when something changes?
	claim.Status.Protocols = bucket.Status.Protocols
	copyConditionsToClaim(claim, bucket.Status.Conditions)
	if err := r.Status().Update(ctx, claim); err != nil {
		logger.Error(err, "failed to update BucketClaim status after successful provisioning")
		return err
	}

	return nil
}

func (r *BucketClaimReconciler) reconcileDelete(
	ctx context.Context, logger logr.Logger,
	claim *cosiapi.BucketClaim,
	bucketName string,
	isStaticProvisioning bool,
) error {
	if conditions.SetProvisionedFalse(&claim.Status.Conditions, cosiapi.DeletingConditionReason, "BucketClaim is being deleted") {
		if err := r.Status().Update(ctx, claim); err != nil {
			logger.Error(err, "failed to update BucketClaim status before deletion")
			return fmt.Errorf("failed to update BucketClaim status before deletion: %w", err)
		}
	}

	// If BucketAccesses referencing the BucketClaim still exist, block deletion.
	referencingAccessNames, err := listReferencingBucketAccessNames(ctx, r.Client, claim)
	if err != nil {
		logger.Error(err, "failed to verify BucketAccess references before BucketClaim deletion")
		return err
	}
	if len(referencingAccessNames) > 0 {
		// The BucketAccess watch requeues this BucketClaim when a referencing BucketAccess is deleted.
		logger.Info("waiting for BucketAccess cleanup before deleting BucketClaim",
			"referencingBucketAccesses", referencingAccessNames)
		return nil
	}

	// No BucketAccess references the claim, so the mark is stale. When several BucketAccesses are
	// deleted at once, each can still see the others and none removes the mark. Remove it here;
	// if a BucketAccess marks the claim meanwhile, the update conflicts and the claim is requeued.
	if hasBucketAccessReferencesAnnotation(claim) {
		delete(claim.Annotations, internalapi.HasBucketAccessReferencesAnnotation)
		if err := r.Update(ctx, claim); err != nil {
			logger.Error(err, "failed to remove stale BucketAccess reference mark from BucketClaim")
			return fmt.Errorf("failed to remove stale BucketAccess reference mark from BucketClaim: %w", err)
		}
		logger.Info("removed stale BucketAccess reference mark from BucketClaim")
	}

	bucket := &cosiapi.Bucket{}
	bucketNsName := types.NamespacedName{
		Name:      bucketName,
		Namespace: "", // global resource
	}
	if err := r.Get(ctx, bucketNsName, bucket); err != nil {
		if kerrors.IsNotFound(err) {
			// Bucket doesn't exist
			logger.Info("removing finalizer from BucketClaim with deleted or nonexistent Bucket")
			return r.removeClaimFinalizer(ctx, logger, claim)
		} else {
			logger.Error(err, "failed to determine if Bucket exists")
			return err
		}
	}

	isBound, err := bucketIsBoundToClaim(bucket, claim)
	if err != nil {
		if isStaticProvisioning {
			// BucketClaim was made with a reference to a Bucket already bound to another claim.
			// Allow the claim to delete so the user can try again.
			logger.Info(
				"removing finalizer from static BucketClaim which references a Bucket already bound to a different BucketClaim") // nolint:lll
			return r.removeClaimFinalizer(ctx, logger, claim)
		}
		// It might be safe to delete the claim, but we can't be sure. It is safest to require the
		// admin to decide what to do, to ensure no system info is lost in the worst case.
		errMsg := "administrator must resolve unexpected error: dynamic Bucket does not reference this BucketClaim"
		logger.Error(err, errMsg)
		return cosierr.NonRetryableResourcesInvalidError(fmt.Errorf("%s: %w", errMsg, err))
	}

	if !isBound { // implies static provisioning because dynamic buckets are bound at initial creation
		logger.Info("removing finalizer from static BucketClaim which references an unbound Bucket")
		return r.removeClaimFinalizer(ctx, logger, claim)
	}

	logger = logger.WithValues("bucketDeletionPolicy", cosiapi.BucketDeletionPolicyRetain)

	switch bucket.Spec.DeletionPolicy {
	case cosiapi.BucketDeletionPolicyRetain:
		if err := r.applyBucketClaimIsDeletingAnnotation(ctx, logger, bucket); err != nil {
			return err
		}
		return r.removeClaimFinalizer(ctx, logger, claim)

	case cosiapi.BucketDeletionPolicyDelete:
		// Annotate before checking the deletion timestamp. If the Bucket was deleted before this
		// reconcile, the Sidecar is waiting for this annotation before it will release the Bucket,
		// and returning early below would leave both resources stuck forever.
		if err := r.applyBucketClaimIsDeletingAnnotation(ctx, logger, bucket); err != nil {
			return err
		}

		if !bucket.DeletionTimestamp.IsZero() {
			logger.Info("still waiting for Bucket to be deleted")
			return nil
		}

		if err := r.Delete(ctx, bucket); err != nil {
			logger.Error(err, "failed to delete Bucket")
			return fmt.Errorf("failed to delete Bucket: %w", err)
		}

		logger.Info("waiting for Bucket to be deleted")
		return nil

	default:
		logger.Error(nil, "unknown Bucket deletion policy", "deletionPolicy", bucket.Spec.DeletionPolicy)
		return cosierr.NonRetryableResourcesInvalidError(fmt.Errorf("unknown Bucket deletion policy %q", bucket.Spec.DeletionPolicy))
	}
}

func hasBucketAccessReferencesAnnotation(claim *cosiapi.BucketClaim) bool {
	if claim.Annotations == nil {
		return false
	}
	_, ok := claim.Annotations[internalapi.HasBucketAccessReferencesAnnotation]
	return ok
}

func listReferencingBucketAccessNames(
	ctx context.Context,
	cl client.Client,
	claim *cosiapi.BucketClaim,
) ([]string, error) {
	accessList := cosiapi.BucketAccessList{}
	if err := cl.List(ctx, &accessList, &client.ListOptions{Namespace: claim.Namespace}); err != nil {
		return nil, fmt.Errorf("failed to list BucketAccesses in claim namespace: %w", err)
	}

	references := []string{}
	for _, access := range accessList.Items {
		for _, ref := range access.Spec.BucketClaims {
			if ref.BucketClaimName == claim.Name {
				references = append(references, access.Name)
				break
			}
		}
	}
	return references, nil
}

func (r *BucketClaimReconciler) removeClaimFinalizer(
	ctx context.Context, logger logr.Logger, claim *cosiapi.BucketClaim,
) error {
	ctrlutil.RemoveFinalizer(claim, internalapi.ProtectionFinalizer)
	if err := r.Update(ctx, claim); err != nil {
		logger.Error(err, "failed to remove finalizer")
		return fmt.Errorf("failed to remove finalizer: %w", err)
	}
	return nil
}

func (r *BucketClaimReconciler) applyBucketClaimIsDeletingAnnotation(
	ctx context.Context, logger logr.Logger, bucket *cosiapi.Bucket,
) error {
	if _, ok := bucket.Annotations[internalapi.BucketClaimBeingDeletedAnnotation]; ok {
		return nil // already annotated; no need to issue another update
	}

	if bucket.Annotations == nil {
		bucket.Annotations = map[string]string{}
	}
	bucket.Annotations[internalapi.BucketClaimBeingDeletedAnnotation] = ""
	if err := r.Update(ctx, bucket); err != nil {
		logger.Error(err, "failed to annotate Bucket to indicate BucketClaim is being deleted")
		return fmt.Errorf("failed to annotate Bucket to indicate BucketClaim is being deleted: %w", err)
	}
	return nil
}

// Determine the bucket name that should go with the claim. No errors can be retried.
func determineBucketName(claim *cosiapi.BucketClaim) (string, error) {
	name := ""

	if claim.Spec.ExistingBucketName != "" {
		// Case: Static provisioning
		name = claim.Spec.ExistingBucketName
	} else {
		// Case: Dynamic provisioning
		name = "bc-" + string(claim.UID) // DO NOT CHANGE UNLESS ABSOLUTELY NECESSARY
		// ^ boundBucketName could become the source of truth to technically allow changing this.
		// However, keeping this consistent will make it possible to recover from loss of binding info
		// due to unexpected system issues without having to perform deeper system inspection.
	}

	if name == "" { // catch developer error
		return "", fmt.Errorf("internal error: determined bucket name is empty")
	}

	// Bound name should match whatever was determined above. Divergence shouldn't happen normally.
	// In case of a disaster that lost original objects, the user may re-create them, possibly with
	// mistakes. In such a case, COSI can't be certain which name is correct.
	if claim.Status.BoundBucketName != "" && claim.Status.BoundBucketName != name {
		return "", fmt.Errorf("unrecoverable degradation: boundBucketName %q does not match determined name %q",
			claim.Status.BoundBucketName, name)
	}

	return name, nil
}

func createIntermediateBucket(
	ctx context.Context,
	logger logr.Logger,
	client client.Client,
	claim *cosiapi.BucketClaim,
	bucketName string,
) (*cosiapi.Bucket, error) {
	className := claim.Spec.BucketClassName
	if className == "" {
		logger.Error(nil, "BucketClaim cannot have empty bucketClassName")
		return nil, cosierr.NonRetryableResourcesInvalidError(fmt.Errorf("BucketClaim cannot have empty bucketClassName"))
	}

	logger = logger.WithValues("bucketClassName", className)

	class := &cosiapi.BucketClass{}
	classNsName := types.NamespacedName{
		Name:      className,
		Namespace: "", // global resource
	}
	if err := client.Get(ctx, classNsName, class); err != nil {
		if kerrors.IsNotFound(err) {
			// Stop reconciliation and wait for the BucketClass to be created.
			// Opinion: This should cause Provisioned=False (unless it's True) because the end user
			// is not able to fix the issue without deleting the claim or waiting an unknown time
			// for the admin to create the class.
			logger.Error(err, "BucketClass not found")
			return nil, cosierr.NonRetryableResourcesInvalidError(fmt.Errorf("BucketClass %q not found", className))
		}
		logger.Error(err, "failed to get BucketClass")
		return nil, err
	}

	logger.V(1).Info("using BucketClass for intermediate Bucket")

	bucket := generateIntermediateBucket(claim, class, bucketName)

	if err := client.Create(ctx, bucket); err != nil {
		if kerrors.IsAlreadyExists(err) {
			// Unlikely race condition. Error to allow the next reconcile to attempt to recover.
			logger.Error(err, "intermediate Bucket already exists")
			return nil, err
		}
		logger.Error(err, "failed to create intermediate Bucket")
		return nil, err
	}

	return bucket, nil
}

func generateIntermediateBucket(
	claim *cosiapi.BucketClaim, class *cosiapi.BucketClass, bucketName string,
) *cosiapi.Bucket {
	return &cosiapi.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name: bucketName,
			// Do not pre-apply protection finalizer here. Sidecar is responsible for the finalizer.
			// If Sidecar (driver) isn't running or driver name is incorrect, user needs to be able
			// to delete the claim, and COSI needs to delete the intermediate Bucket which hasn't
			// had any backend resources created for the Bucket.
			Finalizers: []string{ /* PURPOSEFULLY EMPTY */ },
		},
		Spec: cosiapi.BucketSpec{
			DriverName:     class.Spec.DriverName,
			DeletionPolicy: class.Spec.DeletionPolicy,
			Parameters:     class.Spec.Parameters,
			Protocols:      claim.Spec.Protocols,
			BucketClaimRef: cosiapi.BucketClaimReference{
				Name:      claim.Name,
				Namespace: claim.Namespace,
				UID:       claim.UID,
			},
		},
	}
}

func bucketIsBoundToClaim(bucket *cosiapi.Bucket, claim *cosiapi.BucketClaim) (bool, error) {
	errs := []error{}

	claimRef := bucket.Spec.BucketClaimRef

	if claimRef.Namespace != claim.Namespace {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket claim ref namespace %q does not match BucketClaim namespace %q",
			claimRef.Namespace, claim.Namespace))
	}

	if claimRef.Name != claim.Name {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket claim ref name %q does not match BucketClaim name %q",
			claimRef.Name, claim.Name))
	}

	if string(claimRef.UID) == "" { // bucket is not bound
		if len(errs) > 0 {
			return false, fmt.Errorf("unbound Bucket does not match BucketClaim: %w", errors.Join(errs...))
		}
		return false, nil
	}

	if claimRef.UID != claim.UID {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket claim ref UID %q does not match BucketClaim UID %q",
			claimRef.UID, claim.UID))
	}

	if len(errs) > 0 {
		return false, fmt.Errorf("bound Bucket does not match BucketClaim: %w", errors.Join(errs...))
	}
	return true, nil
}

func ensureStaticBucketBound(
	ctx context.Context,
	logger logr.Logger,
	client client.Client,
	bucket *cosiapi.Bucket,
	claimUID types.UID,
) error {
	claimRef := &bucket.Spec.BucketClaimRef

	// already bound to this BucketClaim
	if claimRef.UID == claimUID {
		return nil
	}

	// means the Bucket was once bound to a different BucketClaim
	// COSI explicitly (for data integrity and security) does not allow re-binding Buckets
	if claimRef.UID != "" && claimRef.UID != claimUID {
		logger.Error(nil, "Bucket claim ref UID does not match BucketClaim UID")
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		return cosierr.NonRetryableError(fmt.Errorf(
			"Bucket claim ref UID %q does not match BucketClaim UID %q",
			claimRef.UID, claimUID))
	}

	// safe to bind the Bucket to this BucketClaim
	logger.Info("binding statically-provisioned Bucket to BucketClaim", "claimUID", claimUID)
	bucket.Spec.BucketClaimRef.UID = claimUID
	if err := client.Update(ctx, bucket); err != nil {
		logger.Error(err, "failed to set bucketClaimRef.UID on Bucket")
		return fmt.Errorf("failed to set bucketClaimRef.UID on Bucket: %w", err)
	}
	return nil
}

func copyConditionsToClaim(claim *cosiapi.BucketClaim, toCopy []metav1.Condition) bool {
	copied := make([]metav1.Condition, 0, len(toCopy))
	changed := false

	for _, cond := range toCopy {
		cpy := cond.DeepCopy()
		cpy.LastTransitionTime = metav1.Time{} // do not copy transition time
		cpy.Message = "Bucket reports: " + cpy.Message

		// Special behavior for BucketClaim copying status from Bucket.
		if cpy.Type == cosiapi.ProvisionedConditionType && cpy.Status == metav1.ConditionFalse {
			changed = conditions.SetProvisionedFalse(&claim.Status.Conditions, cpy.Reason, cpy.Message) || changed
			continue
		}

		copied = append(copied, *cpy)
	}

	return conditions.SetStatusConditions(&claim.Status.Conditions, copied...) || changed
}
