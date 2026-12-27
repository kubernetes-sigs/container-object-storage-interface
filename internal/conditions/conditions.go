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

package conditions

import (
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
)

// maxMessageLength is the number of characters (not bytes) kept in a condition message.
const maxMessageLength = 32767

var allConditions = []string{
	cosiapi.ProvisionedConditionType,
	cosiapi.ProvisionFailedConditionType,
	cosiapi.ResourcesValidatedConditionType,
}

// Helper that ensures COSI-specific Condition-setting behavior is  consistently followed.
// Allows setting Provisioned=False. DO NOT EXPORT!
func setStatusCondition(conditions *[]metav1.Condition, newCondition metav1.Condition) bool {
	// COSI currently does not and should not set ObservedGeneration. This may change in the
	// future, but at present the value it offers is low, and validating it across unit and
	// e2e tests adds complexity that will slow release.
	newCondition.ObservedGeneration = 0

	// Message max length is 32768 characters, not bytes. Truncate to 32767 to avoid potential
	// off-by-1 errors. Compare and cut the same unit (runes): a message with multi-byte characters
	// can be over the limit in bytes while being under it in characters.
	if runes := []rune(newCondition.Message); len(runes) > maxMessageLength {
		logger := ctrl.Log.WithName("conditions")
		logger.Info("truncating condition message to 32767 characters",
			"originalLength", len(runes),
			"originalMessage", newCondition.Message,
		)
		newCondition.Message = string(runes[:maxMessageLength]) // don't split multi-byte chars
	}

	return meta.SetStatusCondition(conditions, newCondition)
}

// SetStatusConditions is a COSI-specific helper that wraps meta.SetStatusCondition().
// In COSI, use this in favor of calling meta.SetStatusCondition() directly.
//
//   - Does not allow changing Provisioned=True to any other value, preserving monotonicity of the
//     condition's status. Update Provisioned=True to False explicitly using SetProvisionedFalse().
//   - Forces observed generation to 0 as COSI does not currently manage it.
//   - Truncates the condition message to 32767 chars.
//
// Like meta.SetStatusCondition(), this sets the corresponding condition in conditions to
// newCondition and returns true if the conditions are changed by this call. conditions must be
// non-nil.
//
//  1. if the condition of the specified type already exists (all fields of the existing condition
//     are updated to newCondition, LastTransitionTime is set to now if the new status differs
//     from the old status)
//  2. if a condition of the specified type does not exist (LastTransitionTime is set to now() if
//     unset, and newCondition is appended)
func SetStatusConditions(conditions *[]metav1.Condition, newConditions ...metav1.Condition) bool {
	anyChanged := false

	for _, newCondition := range newConditions {
		// Provisioned==True should always be applied, even over a prior True value
		if newCondition.Type == cosiapi.ProvisionedConditionType && newCondition.Status != metav1.ConditionTrue {
			// If new Provisioned condition is NOT True, check existing condition to preserve monotonicity.
			existingProvisionedCond := meta.FindStatusCondition(*conditions, cosiapi.ProvisionedConditionType)
			if existingProvisionedCond != nil && existingProvisionedCond.Status == metav1.ConditionTrue {
				continue // DO NOT OVERWRITE Provisioned=True unless new is also True
			}
		}

		changed := setStatusCondition(conditions, newCondition) // not inline w/ below to avoid short circuit 'optimization'
		anyChanged = anyChanged || changed
	}

	return anyChanged
}

// SetProvisionedFalse sets the Provisioned condition to False with the given reason and message.
func SetProvisionedFalse(conditions *[]metav1.Condition, reason, message string) bool {
	provFalse := metav1.Condition{
		Type:    cosiapi.ProvisionedConditionType,
		Status:  metav1.ConditionFalse,
		Reason:  reason,
		Message: message,
	}
	return setStatusCondition(conditions, provFalse)
}

// SetReconciling sets all nonexistent conditions to the reconciling state. It does not modify any
// conditions in non-reconciling states.
func SetReconciling(conditions *[]metav1.Condition) bool {
	anyChanged := false

	if *conditions == nil {
		*conditions = []metav1.Condition{}
	}

	for _, condType := range allConditions {
		newCond := metav1.Condition{
			Type:    condType,
			Status:  metav1.ConditionUnknown,
			Reason:  cosiapi.ReconcilingConditionReason,
			Message: cosiapi.ReconcilingConditionReason,
			// LastTransitionTime handled by SetStatusCondition() below
		}

		currentCond := meta.FindStatusCondition(*conditions, condType)

		if currentCond != nil && currentCond.Reason != cosiapi.ReconcilingConditionReason {
			// exists but is not in reconciling state, DO NOT overwrite it
			continue
		}

		// This helper can set the observed generation, leading to changed=true, so it's important
		// to consistently manage generation. For now, COSI should only use generation=0.
		changed := SetStatusConditions(conditions, newCond)
		anyChanged = anyChanged || changed
	}

	return anyChanged
}

// GetStatusConditionStatus returns the status of the condition with the given type, with default
// ConditionUnknown. Avoids nil checks of meta.FindStatusCondition().
// Use this only for COSI conditions that are expected to be present.
func GetStatusConditionStatus(conditions []metav1.Condition, conditionType string) metav1.ConditionStatus {
	cond := meta.FindStatusCondition(conditions, conditionType)
	if cond == nil {
		return metav1.ConditionUnknown
	}

	return cond.Status
}
