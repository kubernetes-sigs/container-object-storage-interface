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
	annotated.Annotations = map[string]string{cosiapi.BucketClaimBeingDeletedAnnotation: ""}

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

func TestBucketReadinessStatusChanged(t *testing.T) {
	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	predicate := BucketReadinessStatusChanged(scheme)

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

func TestBucketClaimReadinessStatusChanged(t *testing.T) {
	scheme := runtime.NewScheme()
	err := cosiapi.AddToScheme(scheme)
	require.NoError(t, err)

	predicate := BucketClaimReadinessStatusChanged(scheme)

	// newClaimWithProvisioned returns a BucketClaim whose Provisioned condition has the given
	// status. An empty status returns a BucketClaim with no conditions (treated as Unknown).
	newClaimWithProvisioned := func(status meta.ConditionStatus) *cosiapi.BucketClaim {
		c := &cosiapi.BucketClaim{}
		if status != "" {
			c.Status.Conditions = []meta.Condition{
				{
					Type:               cosiapi.ProvisionedConditionType,
					Status:             status,
					Reason:             "TestReason",
					Message:            "test message",
					LastTransitionTime: meta.Now(),
				},
			}
		}
		return c
	}

	nilCondClaim := newClaimWithProvisioned("") // no Provisioned condition: treated as Unknown
	unknownClaim := newClaimWithProvisioned(meta.ConditionUnknown)
	falseClaim := newClaimWithProvisioned(meta.ConditionFalse)
	trueClaim := newClaimWithProvisioned(meta.ConditionTrue)

	// all permutations of provisioning status changes; a missing condition is treated as Unknown
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondClaim, ObjectNew: nilCondClaim.DeepCopy()}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondClaim, ObjectNew: unknownClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondClaim, ObjectNew: falseClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: nilCondClaim, ObjectNew: trueClaim}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownClaim, ObjectNew: nilCondClaim}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownClaim, ObjectNew: unknownClaim.DeepCopy()}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownClaim, ObjectNew: falseClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: unknownClaim, ObjectNew: trueClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseClaim, ObjectNew: nilCondClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseClaim, ObjectNew: unknownClaim}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: falseClaim, ObjectNew: falseClaim.DeepCopy()}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: falseClaim, ObjectNew: trueClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: nilCondClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: unknownClaim}))
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: falseClaim}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: trueClaim.DeepCopy()}))

	// other status fields changing alone is ignored
	boundClaim := trueClaim.DeepCopy()
	boundClaim.Status.BoundBucketName = "some-bucket"
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: boundClaim}))

	// non-BucketClaim objects are ignored
	bucket := &cosiapi.Bucket{}
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: bucket, ObjectNew: trueClaim}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: trueClaim, ObjectNew: bucket}))

	// non-Update events are ignored
	assert.False(t, predicate.Create(event.CreateEvent{Object: trueClaim}))
	assert.False(t, predicate.Delete(event.DeleteEvent{Object: trueClaim}))
	assert.False(t, predicate.Generic(event.GenericEvent{Object: trueClaim}))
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
	marked.Annotations = map[string]string{cosiapi.HasBucketAccessReferencesAnnotation: ""}

	notDeleting := &cosiapi.BucketClaim{}
	notDeletingMarked := notDeleting.DeepCopy()
	notDeletingMarked.Annotations = map[string]string{cosiapi.HasBucketAccessReferencesAnnotation: ""}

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
