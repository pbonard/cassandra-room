package dc

import (
	"context"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/pbonard/cassandra-room/internal/operator/names"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// Volume expansion (cass-operator's): a StatefulSet's volume claim
// templates cannot change, so when storage.size grows the operator expands
// each claim of the rack itself (the storage class must allow it), then
// deletes the StatefulSet leaving its pods and claims (orphan), and
// creates it again with the new template. The pods keep running: the new
// StatefulSet adopts them, and as its pod template is the same, does not
// restart them. The volumes' file systems grow online.

const defaultClassAnnotation = "storageclass.kubernetes.io/is-default-class"

// volumeSize is the data volumes' size.
func volumeSize(dc *v1.CassandraRoomDatacenter) resource.Quantity {
	if dc.Spec.Storage.Size != nil {
		return *dc.Spec.Storage.Size
	}
	return resource.MustParse("10Gi")
}

func claimSize(spec corev1.PersistentVolumeClaimSpec) resource.Quantity {
	return spec.Resources.Requests[corev1.ResourceStorage]
}

// expandVolumes grows the racks' volumes to storage.size. It reports
// whether StatefulSets are being recreated.
func (r *Reconciler) expandVolumes(ctx context.Context, dc *v1.CassandraRoomDatacenter, racks []v1.Rack, status *v1.CassandraRoomDatacenterStatus) (bool, error) {
	want := volumeSize(dc)
	cond := metav1.Condition{Type: v1.ConditionVolumesExpanded, Status: metav1.ConditionTrue, Reason: "Expanded",
		Message: "the volumes have " + want.String(), ObservedGeneration: dc.Generation}
	defer func() { meta.SetStatusCondition(&status.Conditions, cond) }()
	recreating := false
	var problems []string
	for _, rack := range racks {
		s := &appsv1.StatefulSet{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: dc.Namespace, Name: names.StatefulSet(dc, rack.Name)}, s); apierrors.IsNotFound(err) {
			continue
		} else if err != nil {
			return false, err
		}
		if !s.DeletionTimestamp.IsZero() {
			recreating = true
			continue
		}
		if len(s.Spec.VolumeClaimTemplates) == 0 {
			continue
		}
		have := claimSize(s.Spec.VolumeClaimTemplates[0].Spec)
		if have.Cmp(want) >= 0 {
			continue
		}
		if dc.Status.Phase != v1.PhaseReady && dc.Status.Phase != v1.PhaseStopped {
			// Once nodes are no longer joining or leaving.
			cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Waiting", "the volumes grow to "+want.String()+" once the data center is ready"
			continue
		}
		done, problem, err := r.expandClaims(ctx, dc, rack, want)
		if err != nil {
			return false, err
		}
		if problem != "" {
			problems = append(problems, problem)
			continue
		}
		if !done {
			continue
		}
		// Recreated with the new template by reconcileRacks, once gone.
		if err := r.Delete(ctx, s, client.PropagationPolicy(metav1.DeletePropagationOrphan)); err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		recreating = true
		r.Recorder.Eventf(dc, corev1.EventTypeNormal, "VolumesExpanded", "expanded the volumes of rack %s to %s; recreating its StatefulSet", rack.Name, want.String())
	}
	switch {
	case len(problems) > 0:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "CannotExpand", strings.Join(problems, "; ")
		for _, p := range problems {
			r.Recorder.Event(dc, corev1.EventTypeWarning, "CannotExpandVolumes", p)
		}
	case recreating:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "Expanding", "expanding the volumes to "+want.String()
	}
	return recreating, nil
}

// expandClaims grows a rack's claims to want; done once all have it.
// problem says why they cannot grow.
func (r *Reconciler) expandClaims(ctx context.Context, dc *v1.CassandraRoomDatacenter, rack v1.Rack, want resource.Quantity) (bool, string, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.InNamespace(dc.Namespace),
		client.MatchingLabels{names.LabelDCObject: dc.Name, names.LabelRack: names.Sanitize(rack.Name)}); err != nil {
		return false, "", err
	}
	checked := map[string]bool{}
	for i := range pvcs.Items {
		p := &pvcs.Items[i]
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		size := claimSize(p.Spec)
		if size.Cmp(want) >= 0 {
			continue
		}
		class, err := r.storageClass(ctx, p)
		if err != nil {
			return false, "", err
		}
		if class == nil {
			return false, fmt.Sprintf("volume %s has no storage class: it cannot be expanded", p.Name), nil
		}
		if !checked[class.Name] {
			if class.AllowVolumeExpansion == nil || !*class.AllowVolumeExpansion {
				return false, fmt.Sprintf("storage class %s does not allow volume expansion (allowVolumeExpansion)", class.Name), nil
			}
			checked[class.Name] = true
		}
		patch := client.MergeFrom(p.DeepCopy())
		p.Spec.Resources.Requests[corev1.ResourceStorage] = want
		if err := r.Patch(ctx, p, patch); err != nil {
			if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
				return false, fmt.Sprintf("volume %s cannot be expanded: %v", p.Name, err), nil
			}
			return false, "", err
		}
	}
	return true, "", nil
}

// storageClass is a claim's storage class (the default one if it names
// none); nil if there is none.
func (r *Reconciler) storageClass(ctx context.Context, p *corev1.PersistentVolumeClaim) (*storagev1.StorageClass, error) {
	if p.Spec.StorageClassName != nil && *p.Spec.StorageClassName != "" {
		sc := &storagev1.StorageClass{}
		err := r.Get(ctx, types.NamespacedName{Name: *p.Spec.StorageClassName}, sc)
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return sc, err
	}
	list := &storagev1.StorageClassList{}
	if err := r.List(ctx, list); err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].Annotations[defaultClassAnnotation] == "true" {
			return &list.Items[i], nil
		}
	}
	return nil, nil
}
