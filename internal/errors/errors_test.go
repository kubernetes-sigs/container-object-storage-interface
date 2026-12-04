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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
)

func TestCosiErrors(t *testing.T) {
	baseErr := errors.New("base error")
	assert.True(t, errors.Is(baseErr, baseErr))
	assert.False(t, errors.Is(baseErr, NonRetryableError(nil)))
	assert.False(t, errors.Is(baseErr, NonRetryableDriverError(nil)))
	assert.False(t, errors.Is(baseErr, NonRetryableInternalError(nil)))

	t.Run("NonRetryableError", func(t *testing.T) {
		nre := NonRetryableError(baseErr)
		assert.True(t, errors.Is(nre, baseErr))
		assert.True(t, errors.Is(nre, NonRetryableError(nil)))
		assert.False(t, errors.Is(nre, NonRetryableDriverError(nil)))
		assert.False(t, errors.Is(nre, NonRetryableInternalError(nil)))

		nreWrap := fmt.Errorf("wrapped: %w", nre)
		assert.True(t, errors.Is(nreWrap, baseErr))
		assert.True(t, errors.Is(nreWrap, NonRetryableError(nil)))
		assert.False(t, errors.Is(nreWrap, NonRetryableDriverError(nil)))
		assert.False(t, errors.Is(nreWrap, NonRetryableInternalError(nil)))

		as := &CosiError{}
		require.True(t, errors.As(nreWrap, &as))
		assert.False(t, as.Retryable())
		reas, ok := as.ConditionReason()
		assert.Equal(t, "", reas)
		assert.False(t, ok)
	})

	t.Run("NonRetryableDriverError", func(t *testing.T) {
		nrde := NonRetryableDriverError(baseErr)
		assert.True(t, errors.Is(nrde, baseErr))
		assert.False(t, errors.Is(nrde, NonRetryableError(nil)))
		assert.True(t, errors.Is(nrde, NonRetryableDriverError(nil)))
		assert.False(t, errors.Is(nrde, NonRetryableInternalError(nil)))

		nrdeWrap := fmt.Errorf("wrapped: %w", nrde)
		assert.True(t, errors.Is(nrdeWrap, baseErr))
		assert.False(t, errors.Is(nrdeWrap, NonRetryableError(nil)))
		assert.True(t, errors.Is(nrdeWrap, NonRetryableDriverError(nil)))
		assert.False(t, errors.Is(nrdeWrap, NonRetryableInternalError(nil)))

		as := &CosiError{}
		require.True(t, errors.As(nrdeWrap, &as))
		assert.False(t, as.Retryable())
		reas, ok := as.ConditionReason()
		assert.Equal(t, cosiapi.NonRetryableDriverErrorConditionReason, reas)
		assert.True(t, ok)
	})

	t.Run("NonRetryableInternalError", func(t *testing.T) {
		nrie := NonRetryableInternalError(baseErr)
		assert.True(t, errors.Is(nrie, baseErr))
		assert.False(t, errors.Is(nrie, NonRetryableError(nil)))
		assert.False(t, errors.Is(nrie, NonRetryableDriverError(nil)))
		assert.True(t, errors.Is(nrie, NonRetryableInternalError(nil)))

		nrieWrap := fmt.Errorf("wrapped: %w", nrie)
		assert.True(t, errors.Is(nrieWrap, baseErr))
		assert.False(t, errors.Is(nrieWrap, NonRetryableError(nil)))
		assert.False(t, errors.Is(nrieWrap, NonRetryableDriverError(nil)))
		assert.True(t, errors.Is(nrieWrap, NonRetryableInternalError(nil)))

		as := &CosiError{}
		require.True(t, errors.As(nrieWrap, &as))
		assert.False(t, as.Retryable())
		reas, ok := as.ConditionReason()
		assert.Equal(t, cosiapi.NonRetryableInternalErrorConditionReason, reas)
		assert.True(t, ok)
	})
}
