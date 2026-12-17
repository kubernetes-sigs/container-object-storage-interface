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

// COSI internal error types.
package errors

import (
	"errors"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
)

const (
	baseNonRetryableErrorType = "baseNonRetryableErrorNotUsableAsStatusConditionReason"
)

type CosiError struct {
	error            // wrapped error
	retryable bool   // true means the error is retryable, false means it is non-retryable
	reason    string // COSI API Status Condition Reason associated with the error, if available
}

// Retryable returns true if the error represents a retryable condition. False otherwise.
func (e *CosiError) Retryable() bool {
	return e.retryable
}

// ConditionReason returns the COSI API Status Condition Reason associated with the non-retryable
// error, if available, along with a boolean ok indicating its presence.
// When available, the Reason string is returned with a true bool ok value.
// When unavailable, the empty string is returned with a false bool ok value.
func (e *CosiError) ConditionReason() (string, bool) {
	if e.reason == "" {
		return "", false
	}
	return e.reason, true
}

// NonRetryableError is a generic CosiError that should NOT be retried and has no associated Status
// Condition Reason.
func NonRetryableError(wrapped error) *CosiError {
	return &CosiError{
		error:     wrapped,
		retryable: false,
		reason:    "", // no specific condition reason for generic non-retryable errors
	}
}

// RetryableDriverError indicates the source of the error is the third party COSI driver and that
// the error SHOULD be retried.
func RetryableDriverError(wrapped error) *CosiError {
	return &CosiError{
		error:     wrapped,
		retryable: true,
		reason:    cosiapi.RetryableDriverErrorConditionReason,
	}
}

// NonRetryableDriverError indicates the source of the error is the third party COSI driver and that
// the error should NOT be retried.
func NonRetryableDriverError(wrapped error) *CosiError {
	return &CosiError{
		error:     wrapped,
		retryable: false,
		reason:    cosiapi.NonRetryableDriverErrorConditionReason,
	}
}

// NonRetryableInternalError indicates the source of the error is internal to the COSI system and
// that the error should NOT be retried.
func NonRetryableInternalError(wrapped error) *CosiError {
	return &CosiError{
		error:     wrapped,
		retryable: false,
		reason:    cosiapi.NonRetryableInternalErrorConditionReason,
	}
}

// NonRetryableResourcesInvalidError indicates that the error is due to invalid resource(s) spec(s)
// and that the error should NOT be retried.
func NonRetryableResourcesInvalidError(wrapped error) *CosiError {
	return &CosiError{
		error:     wrapped,
		retryable: false,
		reason:    cosiapi.ResourcesInvalidConditionReason,
	}
}

// Error implements Go's error interface.
func (e *CosiError) Error() string {
	return e.error.Error()
}

// This function will return nil if e.error is nil.
func (e *CosiError) Unwrap() error {
	return e.error
}

func (e *CosiError) Is(target error) bool {
	nre := &CosiError{}
	if !errors.As(target, &nre) {
		return false
	}
	if e.retryable != nre.retryable {
		return false
	}
	return nre.reason == e.reason
}
