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

package predicate

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	cosiapi "sigs.k8s.io/container-object-storage-interface/client/apis/objectstorage/v1alpha2"
	internalapi "sigs.k8s.io/container-object-storage-interface/internal/api"
)

func Test_toTypedOrLogError(t *testing.T) {
	// ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	// logger := ctrl.Log.WithName("predicate")
	logger := logr.Discard() // comment this and uncomment above to locally test log messages

	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	t.Run("matching type", func(t *testing.T) {
		access := &cosiapi.BucketAccess{
			ObjectMeta: meta.ObjectMeta{
				Namespace: "ns",
				Name:      "name",
			},
		}
		accessObj := client.Object(access)

		gotObj, ok := toTypedOrLogError[*cosiapi.BucketAccess](logger, scheme, accessObj)
		assert.Equal(t, access, gotObj)
		assert.True(t, ok)
	})

	t.Run("nonmatching type", func(t *testing.T) {
		claim := &cosiapi.BucketClaim{
			ObjectMeta: meta.ObjectMeta{
				Namespace: "ns",
				Name:      "name",
			},
		}
		claimObj := client.Object(claim)

		gotObj, ok := toTypedOrLogError[*cosiapi.BucketAccess](logger, scheme, claimObj)
		assert.Empty(t, gotObj)
		assert.False(t, ok)
	})
}

func TestDeletionTimestampAdded(t *testing.T) {
	deletionTimestamp := meta.Now()
	old := &cosiapi.BucketAccess{}
	deleting := old.DeepCopy()
	deleting.DeletionTimestamp = &deletionTimestamp

	predicate := DeletionTimestampAdded()

	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: deleting}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: deleting, ObjectNew: deleting.DeepCopy()}))
}

func TestBucketClaimBeingDeletedAnnotationAdded(t *testing.T) {
	old := &cosiapi.Bucket{}
	annotated := old.DeepCopy()
	annotated.Annotations = map[string]string{internalapi.BucketClaimBeingDeletedAnnotation: ""}

	predicate := BucketClaimBeingDeletedAnnotationAdded()

	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: annotated}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: annotated, ObjectNew: annotated.DeepCopy()}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: old.DeepCopy()}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: annotated, ObjectNew: old}))
}

func Test_handoffOccurred(t *testing.T) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	logger := ctrl.Log.WithName("predicate")
	// logger := logr.Discard() // comment this and uncomment above to locally test log messages

	t.Run("no handoff", func(t *testing.T) {
		old := &cosiapi.BucketAccess{}
		new := &cosiapi.BucketAccess{}

		assert.False(t, handoffOccurred(logger, old, new))
	})

	t.Run("handoff", func(t *testing.T) {
		old := &cosiapi.BucketAccess{}
		new := &cosiapi.BucketAccess{
			Status: cosiapi.BucketAccessStatus{
				DriverName: "something",
			},
		}

		assert.True(t, handoffOccurred(logger, old, new))
	})

}

func TestReadinessStatusChanged(t *testing.T) {
	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	// Test functionality using the Bucket type
	predicate := ReadinessStatusChanged[*cosiapi.Bucket](scheme)

	_ = ReadinessStatusChanged[*cosiapi.BucketClaim](scheme)  // compile check for BucketClaim
	_ = ReadinessStatusChanged[*cosiapi.BucketAccess](scheme) // compile check for BucketAccess

	// newBucketWithProvisioned returns a Bucket whose Provisioned condition has the given status.
	// An empty status returns a Bucket with no conditions (treated the same as Unknown).
	newBucketWithProvisioned := func(status meta.ConditionStatus) *cosiapi.Bucket {
		b := &cosiapi.Bucket{}
		if status != "" {
			b.Status.Conditions = []meta.Condition{
				{
					Type:               cosiapi.ProvisionedConditionType,
					Status:             status,
					Reason:             "TestReason",
					Message:            "test message",
					LastTransitionTime: meta.Now(),
				},
			}
		}
		return b
	}

	nilCondBucket := newBucketWithProvisioned("") // no Provisioned condition: treated as Unknown
	unknownBucket := newBucketWithProvisioned(meta.ConditionUnknown)
	falseBucket := newBucketWithProvisioned(meta.ConditionFalse)
	trueBucket := newBucketWithProvisioned(meta.ConditionTrue)

	// all permutations of provisioning status changes; a missing condition is treated as Unknown
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondBucket, ObjectNew: nilCondBucket.DeepCopy()}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondBucket, ObjectNew: unknownBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondBucket, ObjectNew: falseBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondBucket, ObjectNew: trueBucket}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownBucket, ObjectNew: nilCondBucket}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownBucket, ObjectNew: unknownBucket.DeepCopy()}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownBucket, ObjectNew: falseBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownBucket, ObjectNew: trueBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseBucket, ObjectNew: nilCondBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseBucket, ObjectNew: unknownBucket}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: falseBucket, ObjectNew: falseBucket.DeepCopy()}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseBucket, ObjectNew: trueBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: nilCondBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: unknownBucket}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: falseBucket}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: trueBucket.DeepCopy()}))

	// other status fields changing alone is ignored
	bucketWithDetails := trueBucket.DeepCopy()
	bucketWithDetails.Status.BucketID = "some-bucket-id"
	bucketWithDetails.Status.Protocols = []cosiapi.ObjectProtocol{cosiapi.ObjectProtocolS3}
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: bucketWithDetails}))

	// reason/message changing without a status change is ignored
	bucketWithMessage := trueBucket.DeepCopy()
	bucketWithMessage.Status.Conditions[0].Reason = "SomeOtherReason"
	bucketWithMessage.Status.Conditions[0].Message = "some other message"
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: bucketWithMessage}))

	// non-Bucket objects are ignored
	claim := &cosiapi.BucketClaim{}
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: claim, ObjectNew: trueBucket}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueBucket, ObjectNew: claim}))

	// non-Update events are ignored
	assert.False(t, predicate.Create(event.CreateEvent{Object: trueBucket}))
	assert.False(t, predicate.Delete(event.DeleteEvent{Object: trueBucket}))
	assert.False(t, predicate.Generic(event.GenericEvent{Object: trueBucket}))
}

func TestStatusConditionsChanged(t *testing.T) {
	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	// Test functionality using the Bucket type
	predicate := StatusConditionsChanged[*cosiapi.Bucket](scheme)

	_ = StatusConditionsChanged[*cosiapi.BucketClaim](scheme)  // compile check for BucketClaim
	_ = StatusConditionsChanged[*cosiapi.BucketAccess](scheme) // compile check for BucketAccess

	// build one of COSI's three condition types with the given status
	newCondition := func(condType string, status meta.ConditionStatus) meta.Condition {
		return meta.Condition{
			Type:               condType,
			Status:             status,
			Reason:             "TestReason",
			Message:            "test message",
			LastTransitionTime: meta.Now(),
		}
	}

	// create a Bucket whose status has exactly the given conditions.
	newBucketWithConditions := func(conds ...meta.Condition) *cosiapi.Bucket {
		bucket := &cosiapi.Bucket{}
		if len(conds) > 0 {
			bucket.Status.Conditions = conds
		}
		return bucket
	}

	// deep copy the bucket where the given condition type has the given status.
	withConditionStatus := func(bucket *cosiapi.Bucket, condType string, status meta.ConditionStatus) *cosiapi.Bucket {
		cpy := bucket.DeepCopy()
		for i, cond := range cpy.Status.Conditions {
			if cond.Type == condType {
				cpy.Status.Conditions[i].Status = status
				return cpy
			}
		}
		require.FailNowf(t, "condition not found", "bucket has no %s condition", condType)
		return nil
	}

	// return predicate result, and assert that old/new objects are not modified by reference
	update := func(old, new client.Object) bool {
		oldSnapshot := old.DeepCopyObject()
		newSnapshot := new.DeepCopyObject()

		result := predicate.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: new})

		assert.Equal(t, oldSnapshot, old, "predicate must not modify the old object of the update event")
		assert.Equal(t, newSnapshot, new, "predicate must not modify the new object of the update event")
		return result
	}

	// a Bucket in a mid-reconcile state with all three COSI conditions, and one with none
	empty := newBucketWithConditions()
	reconciling := newBucketWithConditions(
		newCondition(cosiapi.ProvisionedConditionType, meta.ConditionUnknown),
		newCondition(cosiapi.ProvisionFailedConditionType, meta.ConditionFalse),
		newCondition(cosiapi.ResourcesValidatedConditionType, meta.ConditionTrue),
	)

	// identical conditions are not a change
	assert.False(t, update(empty, empty.DeepCopy()))
	assert.False(t, update(reconciling, reconciling.DeepCopy()))

	// a status change of any of the three COSI condition types is a change
	assert.True(t, update(
		newBucketWithConditions(newCondition(cosiapi.ProvisionedConditionType, meta.ConditionFalse)),
		newBucketWithConditions(newCondition(cosiapi.ProvisionedConditionType, meta.ConditionTrue))))
	assert.True(t, update(
		newBucketWithConditions(newCondition(cosiapi.ProvisionFailedConditionType, meta.ConditionFalse)),
		newBucketWithConditions(newCondition(cosiapi.ProvisionFailedConditionType, meta.ConditionTrue))))
	assert.True(t, update(
		newBucketWithConditions(newCondition(cosiapi.ResourcesValidatedConditionType, meta.ConditionFalse)),
		newBucketWithConditions(newCondition(cosiapi.ResourcesValidatedConditionType, meta.ConditionTrue))))

	// a status change of one condition among many is a change
	assert.True(t, update(reconciling, withConditionStatus(reconciling, cosiapi.ProvisionedConditionType, meta.ConditionTrue)))
	assert.True(t, update(reconciling, withConditionStatus(reconciling, cosiapi.ProvisionFailedConditionType, meta.ConditionTrue)))
	assert.True(t, update(reconciling, withConditionStatus(reconciling, cosiapi.ResourcesValidatedConditionType, meta.ConditionFalse)))

	// conditions added or removed are changes
	assert.True(t, update(empty, reconciling))
	assert.True(t, update(reconciling, empty))
	provisionedOnly := newBucketWithConditions(newCondition(cosiapi.ProvisionedConditionType, meta.ConditionUnknown))
	assert.True(t, update(provisionedOnly, reconciling))
	assert.True(t, update(reconciling, provisionedOnly))

	// same number of conditions but different condition types is still a change
	provisionFailedOnly := newBucketWithConditions(newCondition(cosiapi.ProvisionFailedConditionType, meta.ConditionUnknown))
	assert.True(t, update(provisionedOnly, provisionFailedOnly))

	// reordered conditions are not a change
	reordered := newBucketWithConditions(
		reconciling.Status.Conditions[1],
		reconciling.Status.Conditions[2],
		reconciling.Status.Conditions[0],
	)
	assert.False(t, update(reconciling, reordered))

	// changed reason or message without a status change is a change
	// (reconciling's conditions[0] is the Provisioned condition)
	changedMessage := reconciling.DeepCopy()
	changedMessage.Status.Conditions[0].Reason = "SomeOtherReason"
	changedMessage.Status.Conditions[0].Message = "some other message"
	assert.True(t, update(reconciling, changedMessage))

	// a changed LastTransitionTime alone is not a change
	laterTransitionTime := reconciling.DeepCopy()
	laterTransitionTime.Status.Conditions[0].LastTransitionTime = meta.Time{
		Time: laterTransitionTime.Status.Conditions[0].LastTransitionTime.Add(time.Hour),
	}
	assert.False(t, update(reconciling, laterTransitionTime))

	// Provisioned=False -> True is a change (normal provisioning success). The reverse is not:
	// COSI never overwrites Provisioned=True (monotonicity of the condition's status), so the
	// SetStatusConditions() comparison used by the predicate reports no change for True -> False.
	provisionedFalse := newBucketWithConditions(newCondition(cosiapi.ProvisionedConditionType, meta.ConditionFalse))
	provisionedTrue := newBucketWithConditions(newCondition(cosiapi.ProvisionedConditionType, meta.ConditionTrue))
	assert.True(t, update(provisionedFalse, provisionedTrue))
	assert.False(t, update(provisionedTrue, provisionedFalse))

	// other status fields changing alone is ignored
	bucketWithDetails := reconciling.DeepCopy()
	bucketWithDetails.Status.BucketID = "some-bucket-id"
	bucketWithDetails.Status.Protocols = []cosiapi.ObjectProtocol{cosiapi.ObjectProtocolS3}
	assert.False(t, update(reconciling, bucketWithDetails))

	// non-Bucket objects are ignored
	claim := &cosiapi.BucketClaim{}
	assert.False(t, update(claim, reconciling))
	assert.False(t, update(reconciling, claim))

	// non-Update events are ignored
	assert.False(t, predicate.Create(event.CreateEvent{Object: reconciling}))
	assert.False(t, predicate.Delete(event.DeleteEvent{Object: reconciling}))
	assert.False(t, predicate.Generic(event.GenericEvent{Object: reconciling}))
}

func TestHasBucketAccessRefsRemovedWhileDeleting(t *testing.T) {
	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	predicate := HasBucketAccessRefsRemovedWhileDeleting(scheme)

	deletionTimestamp := meta.Now()

	unmarked := &cosiapi.BucketClaim{}
	unmarked.DeletionTimestamp = &deletionTimestamp

	marked := unmarked.DeepCopy()
	marked.Annotations = map[string]string{internalapi.HasBucketAccessReferencesAnnotation: ""}

	notDeleting := &cosiapi.BucketClaim{}
	notDeletingMarked := notDeleting.DeepCopy()
	notDeletingMarked.Annotations = map[string]string{internalapi.HasBucketAccessReferencesAnnotation: ""}

	// reconcile if annotation removed
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: marked, ObjectNew: unmarked}))

	// no reconcile if annotation added
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unmarked, ObjectNew: marked}))

	// no reconcile if annotation unchanged
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: marked, ObjectNew: marked.DeepCopy()}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unmarked, ObjectNew: unmarked.DeepCopy()}))

	// no reconcile if not deleting and even if mark removed
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: notDeletingMarked, ObjectNew: notDeleting}))

	// non-BucketClaim objects are ignored
	bucket := &cosiapi.Bucket{}
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: bucket, ObjectNew: unmarked}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unmarked, ObjectNew: bucket}))

	// non-Update events are ignored
	assert.False(t, predicate.Create(event.CreateEvent{Object: unmarked}))
	assert.False(t, predicate.Delete(event.DeleteEvent{Object: unmarked}))
	assert.False(t, predicate.Generic(event.GenericEvent{Object: unmarked}))
}
