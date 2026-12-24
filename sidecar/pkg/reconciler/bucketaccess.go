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
	"regexp"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlutil "sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	ctrlpredicate "sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	internalapi "sigs.k8s.io/container-object-storage-interface/internal/api"
	"sigs.k8s.io/container-object-storage-interface/internal/bucketaccess"
	"sigs.k8s.io/container-object-storage-interface/internal/conditions"
	cosierr "sigs.k8s.io/container-object-storage-interface/internal/errors"
	cosipredicate "sigs.k8s.io/container-object-storage-interface/internal/predicate"
	"sigs.k8s.io/container-object-storage-interface/internal/protocol"
	cosiproto "sigs.k8s.io/container-object-storage-interface/proto"
	"sigs.k8s.io/container-object-storage-interface/sidecar/internal/translator"
)

// BucketAccessReconciler reconciles a BucketAccess object
type BucketAccessReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	DriverInfo DriverInfo
}

// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketaccesses,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketaccesses/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=objectstorage.k8s.io,resources=bucketaccesses/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *BucketAccessReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := ctrl.LoggerFrom(ctx, "driverName", r.DriverInfo.Name)

	access := &cosiapi.BucketAccess{}
	if err := r.Get(ctx, req.NamespacedName, access); err != nil {
		if kerrors.IsNotFound(err) {
			logger.V(1).Info("not reconciling nonexistent BucketAccess")
			return ctrl.Result{}, nil
		}
		// no resource to add status to or report an event for
		logger.Error(err, "failed to get BucketAccess")
		return ctrl.Result{}, err
	}

	if !bucketaccess.ManagedBySidecar(access) {
		logger.V(1).Info("not reconciling BucketAccess that should be managed by controller")
		return ctrl.Result{}, nil
	}

	err := r.reconcile(ctx, logger, access)
	if err == nil { // NO ERROR
		return reconcile.Result{}, nil
	}

	// Because the BucketAccess status is could be managed by either Sidecar or Controller,
	// indicate that this error is coming from the Sidecar.
	err = fmt.Errorf("COSI Sidecar error: %w", err)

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

		if conditions.SetStatusConditions(&access.Status.Conditions, conds...) {
			if updErr := r.Status().Update(ctx, access); updErr != nil {
				logger.Error(err, "failed to update BucketAccess conditions after non-retryable driver error", "updateError", updErr)
				return reconcile.Result{}, err // reconcile needs to run again to ensure status is eventually updated
			}
		}
	}

	if !cosiErr.Retryable() {
		return reconcile.Result{}, reconcile.TerminalError(err)
	}
	return reconcile.Result{}, err
}

// SetupWithManager sets up the controller with the Manager.
func (r *BucketAccessReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// TODO: owns secrets, but don't reconcile secret changes made in this controller

	return ctrl.NewControllerManagedBy(mgr).
		// Prefer WithPredicates() over WithEventFilter().
		// Event filters gate all watched kinds whereas predicates are per-kind.
		For(&cosiapi.BucketAccess{}, builder.WithPredicates(
			ctrlpredicate.And(
				driverNameMatchesPredicate(r.DriverInfo.Name), // only opt in to reconciles with matching driver name
				ctrlpredicate.Or(
					// when managed by sidecar, we should reconcile ALL Create/Delete/Generic events
					cosipredicate.AnyCreate(),
					cosipredicate.AnyDelete(),
					cosipredicate.AnyGeneric(),
					// opt in to desired Update events
					cosipredicate.BucketAccessHandoffOccurred(r.Scheme), // reconcile any handoff change
					cosipredicate.DeletionTimestampAdded(),
					cosipredicate.ProtectionFinalizerRemoved(r.Scheme), // re-add protection finalizer if removed
				),
			),
		)).
		Named("bucketaccess").
		Complete(r)
}

func (r *BucketAccessReconciler) reconcile(
	ctx context.Context, logger logr.Logger, access *cosiapi.BucketAccess,
) error {
	if access.Status.DriverName != r.DriverInfo.Name {
		// keep this log to help debug any issues that might arise with predicate logic
		logger.Info("not reconciling bucketaccess with non-matching driver name", "driverName", access.Status.DriverName)
		return nil
	}

	// When access is handed off from controller to sidecar, some conditions will still be unknown.
	// For example, ProvisionFailed, which is not set until a driver RPC is made. Updating
	// reconciling here ensures users can continue to observe status to see progress. It also
	// ensures that any status conditions added to COSI in the future will be added regardless of
	// whether sidecar or controller is the reconcile owner.
	if updated := conditions.SetReconciling(&access.Status.Conditions); updated {
		if err := r.Status().Update(ctx, access); err != nil {
			logger.Error(err, "failed to update reconciling status conditions")
			return err
		}
	}

	if !access.GetDeletionTimestamp().IsZero() {
		logger.Info("beginning BucketAccess deletion")
		return r.reconcileDelete(ctx, logger, access)
	}

	initialized, err := bucketaccess.SidecarRequirementsPresent(&access.Status)
	if err != nil {
		logger.Error(err, "processed a degraded BucketAccess")
		return cosierr.NonRetryableResourcesInvalidError(fmt.Errorf("processed a degraded BucketAccess: %w", err))
	}
	if !initialized {
		// If we reach this condition, something is systemically wrong. Controller should have
		// ownership, but we determined otherwise, and the Controller will likely also determine us
		// to be the owner.
		logger.Error(nil, "processed a BucketAccess that should be managed by COSI Controller")
		return cosierr.NonRetryableInternalError(fmt.Errorf("processed a BucketAccess that should be managed by COSI Controller"))
	}

	logger.V(1).Info("reconciling BucketAccess")

	didAdd := ctrlutil.AddFinalizer(access, internalapi.ProtectionFinalizer)
	if didAdd {
		if err := r.Update(ctx, access); err != nil {
			logger.Error(err, "failed to add protection finalizer")
			return fmt.Errorf("failed to add protection finalizer: %w", err)
		}
	}

	accountID, err := getAccountIdIfSet(access)
	if err != nil {
		logger.Error(err, "failed to determine the account ID")
		return err
	}

	// If access was already granted under the recorded account ID, do not grant again: many
	// backends show a secret key only once, so a repeat call can replace credentials that
	// workloads still use. Without this, every provisioned BucketAccess is granted again
	// whenever a new Sidecar becomes leader.
	accessProv := conditions.GetStatusConditionStatus(access.Status.Conditions, cosiapi.ProvisionedConditionType)
	if accessProv == metav1.ConditionTrue && accountID != "" {
		logger.Info("not calling driver to grant access to already-provisioned BucketAccess", "accountID", accountID)
		return nil
	}

	if err := r.getAndValidateAllAccessedBuckets(ctx, access); err != nil {
		logger.Error(err, "failed to validate accessed Buckets for BucketAccess")
		return err
	}

	// Ensure COSI can write to user-selected Secrets before attempting access provisioning.
	// Avoids some hard-stop failures that might occur after RPC call is successful.
	secretsByName, err := r.reserveAccessSecrets(ctx, access)
	if err != nil {
		logger.Error(err, "failed to reserve access Secrets for BucketAccess")
		return err
	}

	grantCfg, err := newInternalGrantAccessConfig(access, secretsByName)
	if err != nil {
		logger.Error(err, "failed to build internal representation of grant-access configuration")
		return fmt.Errorf("failed to build internal representation of grant-access configuration: %w", err)
	}

	if accountID == "" {
		accountID, err = r.generateAccountID(ctx, logger, grantCfg)
		if err != nil {
			return err
		}
	}
	logger = logger.WithValues("accountID", accountID)

	if accountID == "" {
		// Having an accountId is a hard requirement for granting access.
		logger.Error(nil, "internal error: no account ID determined before granting access")
		return cosierr.NonRetryableInternalError(
			fmt.Errorf("internal error: no account ID determined before granting access"))
	}

	if access.Status.AccountID == "" {
		if err := r.recordAccountId(ctx, logger, access, accountID); err != nil {
			return err
		}
	}

	resp, err := r.DriverInfo.ProvisionerClient.DriverGrantBucketAccess(ctx,
		&cosiproto.DriverGrantBucketAccessRequest{
			AccountId:          accountID,
			Protocol:           &cosiproto.ObjectProtocol{Type: grantCfg.Protocol},
			AuthenticationType: &cosiproto.AuthenticationType{Type: grantCfg.AuthenticationType},
			ServiceAccountName: grantCfg.ServiceAccountName,
			Parameters:         grantCfg.Parameters,
			Buckets:            grantCfg.RpcGrantBucketsList(),
		},
	)
	if err != nil {
		logger.Error(err, "DriverGrantBucketAccess error")
		return wrapGrantAccessError(err)
	}

	validation := translator.ValidationConfig{
		ExpectedProtocol:   access.Spec.Protocol,
		AuthenticationType: access.Status.AuthenticationType,
	}
	grantDetails, err := translateDriverGrantBucketAccessResponseToApi(resp, &validation)
	if err != nil {
		logger.Error(err, "failed processing BucketAccess RPC response")
		return cosierr.NonRetryableDriverError(err) // invalid driver return
	}

	if err := validateGrantedAccess(grantCfg, grantDetails); err != nil {
		logger.Error(err, "granted BucketAccess is invalid")
		return cosierr.NonRetryableDriverError(err) // invalid driver return
	}

	if err := r.updateSecretsWithGrantedInfo(ctx, grantCfg, grantDetails); err != nil {
		logger.Error(err, "failed to update BucketAccess Secret(s)")
		return err
	}

	provisionedCond := metav1.Condition{
		Type:    cosiapi.ProvisionedConditionType,
		Status:  metav1.ConditionTrue,
		Reason:  cosiapi.SucceededConditionReason,
		Message: "BucketAccess provisioning succeeded",
	}
	if conditions.SetStatusConditions(&access.Status.Conditions, provisionedCond) {
		if err = r.Status().Update(ctx, access); err != nil {
			logger.Error(err, "failed to update BucketAccess status after successful access grant")
			return fmt.Errorf("failed to update BucketAccess status after successful access grant: %w", err)
		}
	}

	return nil
}

// wrapGrantAccessError classifies a grant-access RPC error as retryable or not. OutOfRange means the
// driver cannot share one credential across multiple buckets, which no retry can fix.
func wrapGrantAccessError(err error) error {
	if status.Code(err) == codes.OutOfRange {
		return cosierr.NonRetryableDriverError(fmt.Errorf("driver does not support multi-bucket access: %w", err))
	}
	if rpcErrorIsRetryable(status.Code(err)) {
		return err
	}
	return cosierr.NonRetryableDriverError(err)
}

// These duplicate the +kubebuilder:validation:MaxLength and :Pattern markers on
// BucketAccessStatus.AccountID in client/apis/objectstorage/v1alpha2/bucketaccess_types.go; markers must be
// literals, so keep the two in sync by hand.
const (
	accountIDPatternStr = `^[a-zA-Z0-9/._-]+$`
	accountIDMaxLength  = 2048
)

var accountIDPattern = regexp.MustCompile(accountIDPatternStr)

// validateAccountID checks a driver-generated account ID (DriverGenerateBucketAccessId) against the
// length and character constraints (see proto/spec.md).
// Checking here reports a non-conforming driver ID as a driver bug, rather than letting it surface
// later as an API server rejection of the status write.
func validateAccountID(id string) error {
	allErrs := []string{}

	if len(id) > accountIDMaxLength {
		allErrs = append(allErrs, fmt.Sprintf("must be no more than %d characters: length=%d", accountIDMaxLength, len(id)))
	}

	if !accountIDPattern.MatchString(id) {
		allErrs = append(allErrs, fmt.Sprintf("must match pattern %q", accountIDPatternStr))
	}

	if len(allErrs) > 0 {
		return fmt.Errorf("account ID %q is invalid: %v", id, allErrs)
	}
	return nil
}

// generateAccountID calls DriverGenerateBucketAccessId. The caller must persist the returned ID to
// status.accountID before granting access (recordAccountId): this guarantees that any backend
// access granted by DriverGrantBucketAccess is reachable by an ID already recorded in Kubernetes,
// even if the sidecar crashes between the two calls.
func (r *BucketAccessReconciler) generateAccountID(
	ctx context.Context,
	logger logr.Logger,
	grantCfg *internalGrantAccessConfig,
) (string, error) {
	// The input parameters given here are the same parameters later used to grant access,
	// so a driver may use any of them when determining account_id. See proto/spec.md.
	resp, err := r.DriverInfo.ProvisionerClient.DriverGenerateBucketAccessId(ctx,
		&cosiproto.DriverGenerateBucketAccessIdRequest{
			AccountName:        grantCfg.AccountName,
			Protocol:           &cosiproto.ObjectProtocol{Type: grantCfg.Protocol},
			AuthenticationType: &cosiproto.AuthenticationType{Type: grantCfg.AuthenticationType},
			ServiceAccountName: grantCfg.ServiceAccountName,
			Parameters:         grantCfg.Parameters,
			Buckets:            grantCfg.RpcGrantBucketsList(),
		},
	)
	if err != nil {
		logger.Error(err, "DriverGenerateBucketAccessId error")
		return "", wrapGrantAccessError(err)
	}

	if resp.AccountId == "" {
		logger.Error(nil, "generated account ID missing")
		// driver behavior is unlikely to change if the request is retried
		return "", cosierr.NonRetryableDriverError(fmt.Errorf("generated account ID missing"))
	}

	if err := validateAccountID(resp.AccountId); err != nil {
		logger.Error(err, "generated account ID is invalid", "accountID", resp.AccountId)
		return "", cosierr.NonRetryableDriverError(err)
	}

	return resp.AccountId, nil
}

// getAccountIdIfSet returns the account ID that Kubernetes already holds for this BucketAccess, or
// an empty string when it holds none and the driver must generate one.
func getAccountIdIfSet(access *cosiapi.BucketAccess) (string, error) {
	prov := meta.FindStatusCondition(access.Status.Conditions, cosiapi.ProvisionedConditionType)
	if prov != nil && prov.Status == metav1.ConditionTrue && access.Status.AccountID == "" {
		// A BucketAccess that has not been assigned an ID cannot have been granted, so this sidecar
		// never writes this combination.
		return "", cosierr.NonRetryableInternalError( // call this an internal error, but true cause is ambiguous
			fmt.Errorf("invalid BucketAccess status: provisioned is true but no account ID is assigned"))
	}

	return access.Status.AccountID, nil
}

// recordAccountId persists the account ID to status.accountID. This runs before any backend
// access exists.
func (r *BucketAccessReconciler) recordAccountId(
	ctx context.Context, logger logr.Logger, access *cosiapi.BucketAccess, accountID string,
) error {
	access.Status.AccountID = accountID

	if err := r.Status().Update(ctx, access); err != nil {
		logger.Error(err, "failed to update BucketAccess status with the account ID")
		return fmt.Errorf("failed to update BucketAccess status with the account ID: %w", err)
	}
	logger.Info("recorded account ID")

	return nil
}

func (r *BucketAccessReconciler) reconcileDelete(
	ctx context.Context, logger logr.Logger, access *cosiapi.BucketAccess,
) error {
	if conditions.SetProvisionedFalse(&access.Status.Conditions, cosiapi.DeletingConditionReason, "BucketAccess is being deleted") {
		if err := r.Status().Update(ctx, access); err != nil {
			logger.Error(err, "failed to update BucketAccess status before deletion")
			return fmt.Errorf("failed to update BucketAccess status before deletion: %w", err)
		}
	}

	if err := r.deleteOwnedAccessSecrets(ctx, logger, access); err != nil {
		logger.Error(err, "failed to ensure deletion of access Secrets")
		return err
	}

	if access.Status.AccountID != "" {
		logger.Info("calling driver to revoke access", "accountID", access.Status.AccountID)
		if err := driverRevokeAccess(ctx, logger, r.DriverInfo.ProvisionerClient, access); err != nil {
			return err
		}
	} else {
		logger.Info("not calling driver to revoke access with no recorded accountID")
	}

	// Do not remove finalizer here; Controller still has work to do
	if access.Annotations == nil {
		access.Annotations = make(map[string]string)
	}
	access.Annotations[internalapi.SidecarCleanupFinishedAnnotation] = "" // handoff/hand-back annotation
	if err := r.Update(ctx, access); err != nil {
		logger.Error(err, "failed to update BucketAccess after successful access revocation")
		return fmt.Errorf("failed to update BucketAccess after successful access revocation: %w", err)
	}

	return nil
}

// Call the driver to revoke access.
func driverRevokeAccess(
	ctx context.Context,
	logger logr.Logger,
	rpcClient cosiproto.ProvisionerClient,
	access *cosiapi.BucketAccess,
) error {
	revokeCfg, err := newInternalRevokeAccessConfig(access)
	if err != nil {
		logger.Error(err, "failed to build internal representation of revoke-access configuration")
		return fmt.Errorf("failed to build internal representation of revoke-access configuration: %w", err)
	}

	_, err = rpcClient.DriverRevokeBucketAccess(ctx,
		&cosiproto.DriverRevokeBucketAccessRequest{
			AccountId:          access.Status.AccountID,
			Protocol:           &cosiproto.ObjectProtocol{Type: revokeCfg.Protocol},
			AuthenticationType: &cosiproto.AuthenticationType{Type: revokeCfg.AuthenticationType},
			ServiceAccountName: revokeCfg.ServiceAccountName,
			Parameters:         revokeCfg.Parameters,
			Buckets:            revokeCfg.RevokeBucketList,
		},
	)
	if err != nil {
		logger.Error(err, "DriverRevokeBucketAccess error")
		if rpcErrorIsRetryable(status.Code(err)) {
			return err
		}
		// Do not proceed with k8s resource cleanup after a non-retryable error. Proceeding would
		// risk leaving backend resources orphaned without any clear indication to administrators
		// that they need to do manual cleanup if desired. If this is a sidecar or driver error, an
		// update could resolve the issue to allow a future deletion to succeed.
		return cosierr.NonRetryableDriverError(err)
	}

	return nil
}

// Internal representation of access configuration shared by grant/revoke.
type internalAccessConfig struct {
	Protocol           cosiproto.ObjectProtocol_Type
	AuthenticationType cosiproto.AuthenticationType_Type
	ServiceAccountName string
	Parameters         map[string]string
}

// Internal representation of grant-access configuration.
type internalGrantAccessConfig struct {
	internalAccessConfig

	AccountName             string
	AccessConfigsByBucketId map[string]bucketGrantAccessConfig

	SecretsByName map[string]*corev1.Secret
}

// Internal grant-access configuration for a specific bucket.
type bucketGrantAccessConfig struct {
	ObjectDataMode     cosiproto.AccessMode_Mode
	ObjectMetadataMode cosiproto.AccessMode_Mode
	BucketMetadataMode cosiproto.AccessMode_Mode
	AccessSecretName   string
}

// Internal representation of revoke-access configuration.
type internalRevokeAccessConfig struct {
	internalAccessConfig

	AccountID        string
	RevokeBucketList []*cosiproto.DriverRevokeBucketAccessRequest_AccessedBucket
}

// Parse the access, and compile a new internal access config struct.
func newInternalAccessConfig(access *cosiapi.BucketAccess) (*internalAccessConfig, error) {
	proto, err := protocol.ObjectProtocolTranslator{}.ApiToRpc(access.Spec.Protocol)
	if err != nil {
		return nil, cosierr.NonRetryableResourcesInvalidError(err)
	}

	authType, err := translator.AuthenticationTypeToRpc(access.Status.AuthenticationType)
	if err != nil {
		return nil, cosierr.NonRetryableResourcesInvalidError(err)
	}

	// Only use ServiceAccount name in the driver RPC request if auth type is ServiceAccount
	svcAcct := ""
	if authType == cosiproto.AuthenticationType_SERVICE_ACCOUNT {
		svcAcct = access.Spec.ServiceAccountName
	}

	ret := &internalAccessConfig{
		Protocol:           proto,
		AuthenticationType: authType,
		ServiceAccountName: svcAcct,
		Parameters:         access.Status.Parameters,
	}
	return ret, nil
}

// Parse the access, and compile a new internal grant-access config struct.
func newInternalGrantAccessConfig(
	access *cosiapi.BucketAccess,
	secretsByName map[string]*corev1.Secret,
) (*internalGrantAccessConfig, error) {
	sharedCfg, err := newInternalAccessConfig(access)
	if err != nil {
		return nil, err
	}

	acctName := "ba-" + string(access.UID) // DO NOT CHANGE

	accessConfigsByBucketId, err := generateInternalAccessedBucketConfigs(access)
	if err != nil {
		return nil, err
	}

	d := &internalGrantAccessConfig{
		internalAccessConfig: *sharedCfg,

		AccountName:             acctName,
		AccessConfigsByBucketId: accessConfigsByBucketId,

		SecretsByName: secretsByName,
	}
	return d, nil
}

// Parse the referenced BucketClaims and accessed Buckets, then cross-reference and collate the info
// into a form that makes internal operations easier.
// The implementation uses maps to simplify lookups and avoid having to search slices for entries
// repeatedly. This is less for efficiency and more for ease of coding.
func generateInternalAccessedBucketConfigs(
	access *cosiapi.BucketAccess,
) (accessConfigsByBucketId map[string]bucketGrantAccessConfig, err error) {
	errs := []error{}

	bucketIdsByClaimName := make(map[string]string, len(access.Status.AccessedBuckets))
	for _, ab := range access.Status.AccessedBuckets {
		bucketIdsByClaimName[ab.BucketClaimName] = ab.BucketID
	}

	accessConfigsByBucketId = make(map[string]bucketGrantAccessConfig, len(access.Spec.BucketClaims))
	for _, claimRef := range access.Spec.BucketClaims {
		claimName := claimRef.BucketClaimName
		bucketID, ok := bucketIdsByClaimName[claimName]
		if !ok {
			// Should not happen as long as COSI Controller created status.accessedBuckets correctly.
			errs = append(errs, cosierr.NonRetryableInternalError(
				fmt.Errorf("could not map BucketClaim %q to any accessed Bucket", claimName)))
			continue
		}

		if !bucketaccess.HasAnyAccessMode(claimRef.AccessModes) {
			errs = append(errs, cosierr.NonRetryableResourcesInvalidError(
				fmt.Errorf("BucketClaim %q has no access modes set", claimRef.BucketClaimName)))
			continue
		}

		objectDataMode, errObjData := translator.AccessModeToRpc(claimRef.AccessModes.ObjectData)
		objectMetadataMode, errObjMetaData := translator.AccessModeToRpc(claimRef.AccessModes.ObjectMetadata)
		bucketMetadataMode, errBktMetaData := translator.AccessModeToRpc(claimRef.AccessModes.BucketMetadata)
		if err := errors.Join(errObjData, errObjMetaData, errBktMetaData); err != nil {
			errs = append(errs, cosierr.NonRetryableResourcesInvalidError(
				fmt.Errorf("failed to parse access mode for BucketClaim %q: %w", claimRef.BucketClaimName, err)))
			continue
		}

		cfg := bucketGrantAccessConfig{
			ObjectDataMode:     objectDataMode,
			ObjectMetadataMode: objectMetadataMode,
			BucketMetadataMode: bucketMetadataMode,
			AccessSecretName:   claimRef.AccessSecretName,
		}

		accessConfigsByBucketId[bucketID] = cfg
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("failed to generate internal access configuration: %w", errors.Join(errs...))
	}
	return accessConfigsByBucketId, nil
}

// Build the list of accessed bucket requests for the grant-access RPC.
func (d *internalGrantAccessConfig) RpcGrantBucketsList() []*cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket {
	out := make([]*cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket, len(d.AccessConfigsByBucketId))

	i := 0
	for id, cfg := range d.AccessConfigsByBucketId {
		// Map iteration order in go is not predictable. This means the returned output order will
		// differ between repeated reconciles. This is desirable because it ensures that drivers
		// must not implicitly rely on element ordering.
		out[i] = &cosiproto.DriverGrantBucketAccessRequest_AccessRequestedBucket{
			BucketId: id,
			ObjectDataAccessMode: &cosiproto.AccessMode{
				Mode: cfg.ObjectDataMode,
			},
			ObjectMetadataAccessMode: &cosiproto.AccessMode{
				Mode: cfg.ObjectMetadataMode,
			},
			BucketMetadataAccessMode: &cosiproto.AccessMode{
				Mode: cfg.BucketMetadataMode,
			},
		}
		i++
	}

	return out
}

// Parse the access, and compile a new internal revoke-access config struct.
func newInternalRevokeAccessConfig(access *cosiapi.BucketAccess) (*internalRevokeAccessConfig, error) {
	sharedCfg, err := newInternalAccessConfig(access)
	if err != nil {
		return nil, err
	}

	if access.Status.AccountID == "" {
		return nil, cosierr.NonRetryableInternalError(
			fmt.Errorf("cannot revoke access for BucketAccess with no account ID"))
	}

	revokeList := make([]*cosiproto.DriverRevokeBucketAccessRequest_AccessedBucket, len(access.Status.AccessedBuckets))
	for i, ab := range access.Status.AccessedBuckets {
		if ab.BucketID == "" {
			// Malformed the accessedBuckets entry. Controller error?
			return nil, cosierr.NonRetryableInternalError( // call it internal, but cause is ambiguous
				fmt.Errorf("unrecoverable degradation: accessedBucket for BucketClaim %q is missing bucket ID",
					ab.BucketClaimName))
		}
		revokeList[i] = &cosiproto.DriverRevokeBucketAccessRequest_AccessedBucket{
			BucketId: ab.BucketID,
		}
	}

	d := &internalRevokeAccessConfig{
		internalAccessConfig: *sharedCfg,

		AccountID:        access.Status.AccountID,
		RevokeBucketList: revokeList,
	}
	return d, nil
}

// Internal API-domain details about a successfully-granted access.
type grantedAccessApiDetails struct {
	SharedCredentialInfo map[string]string
	BucketInfoByBucketId map[string]map[string]string
}

// Translate an RPC grant-access response to internal API-domain details.
func translateDriverGrantBucketAccessResponseToApi(
	resp *cosiproto.DriverGrantBucketAccessResponse,
	validation *translator.ValidationConfig,
) (*grantedAccessApiDetails, error) {
	errs := []error{}

	credInfo, err := translator.CredentialsToApi(resp.Credentials, *validation)
	if err != nil {
		errs = append(errs, fmt.Errorf("shared credentials are invalid: %w", err))
	}

	bucketInfoByBucketId := map[string]map[string]string{}
	for i, accessBktInfo := range resp.Buckets {
		id := accessBktInfo.BucketId
		if id == "" {
			errs = append(errs, fmt.Errorf("missing bucket ID at index %d", i))
			continue
		}

		_, info, err := translator.BucketInfoToApi(accessBktInfo.BucketInfo, validation)
		if err != nil {
			errs = append(errs, fmt.Errorf("invalid bucket info at index %d: %w", i, err))
			continue
		}

		bucketInfoByBucketId[id] = info
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("granted access response is invalid: %w", errors.Join(errs...))
	}

	d := &grantedAccessApiDetails{
		SharedCredentialInfo: credInfo,
		BucketInfoByBucketId: bucketInfoByBucketId,
	}
	return d, nil
}

// Even with a granted access response that translates successfully, there could be other errors
// related to the granted access not matching what was requested.
func validateGrantedAccess(grantCfg *internalGrantAccessConfig, granted *grantedAccessApiDetails) error {
	errs := []error{}

	for bucketId := range grantCfg.AccessConfigsByBucketId {
		if _, ok := granted.BucketInfoByBucketId[bucketId]; !ok {
			errs = append(errs, fmt.Errorf("granted access missing for bucket ID %q", bucketId))
		}
	}

	for bucketId := range granted.BucketInfoByBucketId {
		if _, ok := grantCfg.AccessConfigsByBucketId[bucketId]; !ok {
			errs = append(errs, fmt.Errorf("granted access to unknown bucket with ID %q", bucketId))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("granted access is invalid: %w", errors.Join(errs...))
	}
	return nil
}

// Update BucketAccess Secret(s)'s data fields with credential and bucket info.
func (r *BucketAccessReconciler) updateSecretsWithGrantedInfo(
	ctx context.Context,
	grantCfg *internalGrantAccessConfig,
	granted *grantedAccessApiDetails,
) error {
	errs := []error{}

	for bucketId, bucketInfo := range granted.BucketInfoByBucketId {
		cfg, ok := grantCfg.AccessConfigsByBucketId[bucketId]
		if !ok {
			// Should not happen, as checked in validateGrantedAccess()
			errs = append(errs,
				cosierr.NonRetryableInternalError(fmt.Errorf("unknown bucket ID %q", bucketId)))
			continue
		}

		sec, ok := grantCfg.SecretsByName[cfg.AccessSecretName]
		if !ok {
			// Should not happen except developer error in this controller.
			errs = append(errs,
				cosierr.NonRetryableInternalError(fmt.Errorf("failed internal lookup for Secret with name %q", cfg.AccessSecretName)))
			continue
		}

		data := map[string]string{}
		translator.MergeApiInfoIntoStringMap(granted.SharedCredentialInfo, data)
		translator.MergeApiInfoIntoStringMap(bucketInfo, data)
		sec.StringData = data

		if err := r.Update(ctx, sec); err != nil {
			errs = append(errs, fmt.Errorf("failed to update BucketAccess Secret %q with bucket and credential info", sec.Name))
			continue
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("failed to update one or more BucketAccess Secrets: %w", errors.Join(errs...))
	}
	return nil
}

// Get all Buckets from BucketAccess status. Error if any Bucket Get() fails.
// Validate that all gotten buckets are ready for access.
func (r *BucketAccessReconciler) getAndValidateAllAccessedBuckets(
	ctx context.Context, access *cosiapi.BucketAccess,
) error {
	errs := []error{}

	for _, ab := range access.Status.AccessedBuckets {
		nsName := types.NamespacedName{
			Namespace: "", // global resource
			Name:      ab.BucketName,
		}

		bkt := &cosiapi.Bucket{}
		err := r.Client.Get(ctx, nsName, bkt)
		if err != nil {
			if kerrors.IsNotFound(err) {
				errs = append(errs, cosierr.NonRetryableResourcesInvalidError(err))
				continue
			}

			// other errors will likely resolve
			errs = append(errs, err)
			continue
		}

		if err := r.validateBucketIsReadyForAccess(bkt, ab.BucketID); err != nil {
			errs = append(errs, cosierr.NonRetryableResourcesInvalidError(err))
			continue
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("failed to get accessed Buckets: %w", errors.Join(errs...))
	}

	return nil
}

func (r *BucketAccessReconciler) validateBucketIsReadyForAccess(b *cosiapi.Bucket, expectedBucketID string) error {
	errs := []error{}

	if _, ok := b.Annotations[internalapi.BucketClaimBeingDeletedAnnotation]; ok {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("BucketClaim for Bucket %q is deleting", b.Name))
	}

	if !b.DeletionTimestamp.IsZero() {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket %q is deleting", b.Name))
	}

	if b.Status.BucketID == "" {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket %q has no bucketID", b.Name))
	}

	if b.Status.BucketID != expectedBucketID {
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket %q ID %q does not match expected ID %q",
			b.Name, b.Status.BucketID, expectedBucketID))
	}

	if b.Spec.DriverName != r.DriverInfo.Name {
		// A Bucket must never be granted access by a driver other than the one that
		// provisioned it, even if a BucketAccessClass claims to use this driver.
		//nolint:staticcheck // ST1005: okay to capitalize resource kind
		errs = append(errs, fmt.Errorf("Bucket %q driverName %q does not match expected driverName %q",
			b.Name, b.Spec.DriverName, r.DriverInfo.Name))
	}

	if len(errs) > 0 {
		return fmt.Errorf("cannot generate access for one or more Buckets: %w", errors.Join(errs...))
	}
	return nil
}

// Before access is provisioned, reserve all spec.bucketClaims access Secrets by creating new ones
// controller-owned by the BucketAccess. Additionally, update existing Secret metadata as needed.
func (r *BucketAccessReconciler) reserveAccessSecrets(
	ctx context.Context, access *cosiapi.BucketAccess,
) (secretsByName map[string]*corev1.Secret, err error) {
	errs := []error{}
	secretsByName = map[string]*corev1.Secret{}

	for _, claimRef := range access.Spec.BucketClaims {
		secretName := claimRef.AccessSecretName

		if _, ok := secretsByName[secretName]; ok {
			errs = append(errs, cosierr.NonRetryableResourcesInvalidError(
				fmt.Errorf("multiple referenced BucketClaims use the same accessSecretName %q", secretName)))
			continue
		}

		nsName := types.NamespacedName{
			Namespace: access.Namespace,
			Name:      secretName,
		}
		existingSecret := &corev1.Secret{}
		err := r.Get(ctx, nsName, existingSecret)
		if err != nil {
			if !kerrors.IsNotFound(err) {
				errs = append(errs, err)
				continue
			}

			newSecret, err := r.createNewOwnedAccessSecret(ctx, r.Client, secretName, access)
			if err != nil {
				errs = append(errs, err)
				continue
			}

			secretsByName[secretName] = newSecret
			continue
		}

		if err := r.updateExistingAccessSecretMetadata(ctx, existingSecret, access); err != nil {
			errs = append(errs, err)
			continue
		}

		secretsByName[secretName] = existingSecret
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("failed to reserve one or more Secrets for access info: %w", errors.Join(errs...))
	}

	if len(secretsByName) != len(access.Spec.BucketClaims) {
		// Should never happen, but double check to avoid propagating internal errors.
		return nil, fmt.Errorf("did not reserve one or more access Secrets, but no errors observed")
	}

	return secretsByName, nil
}

// Create a new BucketAccess access Secret without setting data fields.
func (r *BucketAccessReconciler) createNewOwnedAccessSecret(
	ctx context.Context, client client.Client,
	secretName string, owningAccess *cosiapi.BucketAccess,
) (*corev1.Secret, error) {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: owningAccess.Namespace,
			Name:      secretName,
		},
	}

	// Controller reference identifies the Secret as being controlled exclusively by the BucketAccess
	err := ctrlutil.SetControllerReference(owningAccess, s, r.Scheme, ctrlutil.WithBlockOwnerDeletion(true))
	if err != nil {
		return nil, err
	}

	setAccessSecretRequiredMetadata(s)

	err = client.Create(ctx, s)
	if err != nil {
		return nil, err
	}

	return s, nil
}

// Update an existing BucketAccess access Secret metadata to ensure it matches latest expectations.
// For example, add the protection finalizer if it is removed.
func (r *BucketAccessReconciler) updateExistingAccessSecretMetadata(
	ctx context.Context,
	secret *corev1.Secret,
	owningAccess *cosiapi.BucketAccess,
) error {
	if !metav1.IsControlledBy(secret, owningAccess) {
		// Do not modify Secrets aren't controlled by this BucketAccess
		return cosierr.NonRetryableResourcesInvalidError(
			fmt.Errorf("existing access Secret %q does not belong to BucketAccess", secret.Name))
	}

	setAccessSecretRequiredMetadata(secret)

	if err := r.Update(ctx, secret); err != nil {
		return err
	}

	return nil
}

// Set required metadata on a BucketAccess's access Secret.
// Importantly (but not exclusively), ensure the protection finalizer is present.
func setAccessSecretRequiredMetadata(secret *corev1.Secret) {
	ctrlutil.AddFinalizer(secret, internalapi.ProtectionFinalizer)

	// TODO: Consider using Secret type to help hint about COSI usage and the object protocol type?
	secret.Type = corev1.SecretTypeOpaque
}

func (r *BucketAccessReconciler) deleteOwnedAccessSecrets(
	ctx context.Context, logger logr.Logger,
	access *cosiapi.BucketAccess,
) error {
	errs := []error{}

	for _, claimRef := range access.Spec.BucketClaims {
		secretName := claimRef.AccessSecretName

		nsName := types.NamespacedName{
			Namespace: access.Namespace,
			Name:      secretName,
		}
		secret := &corev1.Secret{}
		err := r.Get(ctx, nsName, secret)
		if err != nil {
			if kerrors.IsNotFound(err) {
				logger.V(1).Info("access Secret already deleted", "secretName", secretName)
				continue
			}
			errs = append(errs, err)
			continue
		}

		if !metav1.IsControlledBy(secret, access) {
			logger.V(1).Info("not deleting access Secret not belonging to BucketAccess", "secretName", secretName)
			// Returning an error here would prevent BucketAccess deletion when a pre-existing
			// Secret is specified in a spec.bucketClaims.accessSecretName.
			continue
		}

		ctrlutil.RemoveFinalizer(secret, internalapi.ProtectionFinalizer)
		if err := r.Update(ctx, secret); err != nil {
			errs = append(errs, fmt.Errorf("failed to remove protection finalizer from access Secret: %w", err))
			continue
		}

		if err := r.Delete(ctx, secret); err != nil {
			errs = append(errs, err)
			continue
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("failed to ensure deletion of one or more access Secrets: %w", errors.Join(errs...))
	}
	return nil
}
