package dc

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/pbonard/cassandra-room/internal/operator/names"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// A data center's replication (k8ssandra's dc-replication annotation and
// rebuild): once the data center is ready, the keyspaces get the factor
// spec.replication asks here, and the data of those whose factor grew is
// streamed to it by a one-off repair run, coordinated by its nodes. The
// repair compares every replica of each range, in every data center, and
// streams to the new replicas what they lack.

// ReplicationChange is a keyspace whose replication is to be altered.
type ReplicationChange struct {
	Keyspace string
	From, To int32
	// Replication is the keyspace's new replication.
	Replication map[string]string
}

// Factors are the replication factors of keyspaces in a data center:
// those using NetworkTopologyStrategy that replicate to it.
func Factors(dcName string, keyspaces map[string]map[string]string) map[string]int32 {
	out := map[string]int32{}
	for ks, repl := range keyspaces {
		if !isNTS(repl) {
			continue
		}
		if f, err := strconv.Atoi(repl[dcName]); err == nil && f > 0 {
			out[ks] = int32(f)
		}
	}
	return out
}

func isNTS(repl map[string]string) bool {
	return strings.HasSuffix(repl["class"], "NetworkTopologyStrategy")
}

// PlanReplication compares the keyspaces' replication in a data center of
// size nodes with what it asks (keyspace or "*" -> factor). It returns
// the keyspaces to alter, in order, and the reasons it cannot alter
// others.
func PlanReplication(dcName string, size int32, want map[string]int32, keyspaces map[string]map[string]string) ([]ReplicationChange, []string) {
	var changes []ReplicationChange
	var problems []string
	current := Factors(dcName, keyspaces)
	for _, ks := range slices.Sorted(maps.Keys(keyspaces)) {
		repl := keyspaces[ks]
		f, explicit := want[ks]
		if !explicit {
			var ok bool
			if f, ok = want[v1.AllKeyspaces]; !ok {
				continue
			}
		}
		if !isNTS(repl) {
			if explicit {
				problems = append(problems, fmt.Sprintf("keyspace %s does not use NetworkTopologyStrategy: alter it to replicate by data center first", ks))
			}
			continue
		}
		if current[ks] == f {
			continue
		}
		if f > size {
			problems = append(problems, fmt.Sprintf("keyspace %s cannot have %d replicas in %s, which has %d nodes", ks, f, dcName, size))
			continue
		}
		next := maps.Clone(repl)
		if f == 0 {
			delete(next, dcName)
			if !slices.ContainsFunc(slices.Collect(maps.Keys(next)), func(k string) bool { return k != "class" }) {
				problems = append(problems, fmt.Sprintf("keyspace %s replicates only to %s: it cannot be removed from it", ks, dcName))
				continue
			}
		} else {
			next[dcName] = strconv.Itoa(int(f))
		}
		changes = append(changes, ReplicationChange{Keyspace: ks, From: current[ks], To: f, Replication: next})
	}
	return changes, problems
}

// reconcileReplication reads the keyspaces' replication and, if alter,
// alters those spec.replication asks, having the data of those whose
// factor grows streamed here. It returns the keyspaces, the reasons some
// were not altered, and whether to come back soon.
func (r *Reconciler) reconcileReplication(ctx context.Context, dc *v1.CassandraRoomDatacenter, nodes []*node,
	status *v1.CassandraRoomDatacenterStatus, alter bool) (map[string]map[string]string, []string, error) {
	var hosts []string
	for _, n := range nodes {
		if n.ready {
			hosts = append(hosts, n.pod.Status.PodIP)
		}
	}
	conn, user, password, err := SuperuserConn(ctx, r.Client, dc, hosts)
	if err != nil {
		return nil, nil, err
	}
	conn.Port = names.NativePort
	keyspaces, err := r.Roles.Replication(ctx, conn, user, password)
	if err != nil {
		return nil, nil, err
	}
	name := dc.DCName()
	var problems []string
	if alter {
		var changes []ReplicationChange
		changes, problems = PlanReplication(name, dc.Spec.Size, dc.Spec.Replication, keyspaces)
		for _, p := range problems {
			r.Recorder.Event(dc, corev1.EventTypeWarning, "ReplicationNotChanged", p)
		}
		for _, c := range changes {
			if c.To > c.From {
				// Asked first: a rebuild of a keyspace the alteration then
				// misses only repairs it.
				if err := r.requestRebuild(ctx, dc, c.Keyspace); err != nil {
					return nil, nil, err
				}
			}
			if err := r.Roles.AlterReplication(ctx, conn, user, password, c.Keyspace, c.Replication); err != nil {
				// Refused while ranges of the keyspace move, for instance.
				problems = append(problems, err.Error())
				continue
			}
			keyspaces[c.Keyspace] = c.Replication
			r.Recorder.Eventf(dc, corev1.EventTypeNormal, "ReplicationChanged", "keyspace %s: %d replicas in %s (was %d)", c.Keyspace, c.To, name, c.From)
		}
	}
	status.Replication = Factors(name, keyspaces)
	if len(status.Replication) == 0 {
		status.Replication = nil
	}
	return keyspaces, problems, nil
}

// replicatedCondition sums up the replication: altered as asked, and the
// data streamed.
func replicatedCondition(dc *v1.CassandraRoomDatacenter, status *v1.CassandraRoomDatacenterStatus, problems []string) {
	cond := metav1.Condition{Type: v1.ConditionReplicated, Status: metav1.ConditionTrue, Reason: "Replicated", ObservedGeneration: dc.Generation}
	switch {
	case len(problems) > 0:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "NotChanged", strings.Join(problems, "; ")
	case status.Rebuild != nil:
		cond.Status, cond.Reason = metav1.ConditionFalse, "Streaming"
		cond.Message = "streaming the data of " + strings.Join(status.Rebuild.Keyspaces, ", ")
		if status.Rebuild.Message != "" {
			cond.Message += ": " + status.Rebuild.Message
		}
	}
	meta.SetStatusCondition(&status.Conditions, cond)
}

// The rebuild is a one-off RepairSchedule of the keyspaces to stream,
// which holds its state: the keyspaces asked while a run goes on wait in
// an annotation for the next run, started by runRequestedAt (as is a
// retry). Kept in the schedule alone, each change is checked against its
// resource version, so that a stale read cannot run a rebuild twice.
const (
	annotationPending  = names.Group + "/pending-keyspaces"
	annotationAttempts = names.Group + "/attempts"
)

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// requestRebuild has the rebuild stream a keyspace.
func (r *Reconciler) requestRebuild(ctx context.Context, dc *v1.CassandraRoomDatacenter, ks string) error {
	key := types.NamespacedName{Namespace: dc.Namespace, Name: names.Rebuild(dc)}
	rs := &v1.RepairSchedule{}
	err := r.Get(ctx, key, rs)
	if apierrors.IsNotFound(err) {
		rs = &v1.RepairSchedule{ObjectMeta: objMeta(dc, key.Name), Spec: v1.RepairScheduleSpec{Datacenter: dc.Name, Once: true,
			RepairScheduleSettings: v1.RepairScheduleSettings{Keyspaces: []string{ks}}}}
		rs.Annotations = map[string]string{annotationAttempts: "1"}
		if err := controllerutil.SetControllerReference(dc, rs, r.Scheme); err != nil {
			return err
		}
		if err := r.Create(ctx, rs); err != nil {
			return err
		}
		r.Recorder.Eventf(dc, corev1.EventTypeNormal, "Rebuilding", "streaming the data of %s to %s (repair %s)", ks, dc.DCName(), key.Name)
		return nil
	} else if err != nil {
		return err
	}
	if !rs.DeletionTimestamp.IsZero() {
		return fmt.Errorf("the rebuild %s is being deleted", key.Name)
	}
	if notStarted(rs) {
		if slices.Contains(rs.Spec.Keyspaces, ks) {
			return nil
		}
		rs.Spec.Keyspaces = append(rs.Spec.Keyspaces, ks)
		sort.Strings(rs.Spec.Keyspaces)
		return r.Update(ctx, rs)
	}
	pending := splitList(rs.Annotations[annotationPending])
	if slices.Contains(pending, ks) {
		return nil
	}
	pending = append(pending, ks)
	sort.Strings(pending)
	rs.Annotations[annotationPending] = strings.Join(pending, ",")
	return r.Update(ctx, rs)
}

// notStarted reports whether a rebuild's run is still to start.
func notStarted(rs *v1.RepairSchedule) bool {
	return rs.Status.Current == nil && (len(rs.Status.History) == 0 || rs.Spec.RunRequestedAt != rs.Status.LastRunRequest)
}

// reconcileRebuild follows the rebuild: once its run is done, it runs
// again for the keyspaces asked meanwhile, or goes; a failed run is
// retried after attempts minutes (at most 30). status.rebuild shows it.
// keyspaces are the cluster's, with their replication: one dropped, or no
// longer replicated here (its factor back to 0), is no longer streamed.
func (r *Reconciler) reconcileRebuild(ctx context.Context, dc *v1.CassandraRoomDatacenter, status *v1.CassandraRoomDatacenterStatus,
	keyspaces map[string]map[string]string) error {
	key := types.NamespacedName{Namespace: dc.Namespace, Name: names.Rebuild(dc)}
	rs := &v1.RepairSchedule{}
	if err := r.Get(ctx, key, rs); apierrors.IsNotFound(err) {
		status.Rebuild = nil
		return nil
	} else if err != nil {
		return err
	}
	if rs.Annotations == nil {
		rs.Annotations = map[string]string{}
	}
	exists := func(ks string) bool { return replicates(keyspaces[ks], dc.DCName()) }
	pending := splitList(rs.Annotations[annotationPending])
	attempts, _ := strconv.Atoi(rs.Annotations[annotationAttempts])
	all := slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(rs.Spec.Keyspaces), pending...))))
	rb := &v1.RebuildStatus{Keyspaces: all, RepairSchedule: key.Name, Attempts: int32(attempts)}
	status.Rebuild = rb
	if !rs.DeletionTimestamp.IsZero() || rs.Status.Current != nil {
		return nil
	}
	if notStarted(rs) {
		if kept := slices.DeleteFunc(slices.Clone(rs.Spec.Keyspaces), func(ks string) bool { return !exists(ks) }); len(kept) < len(rs.Spec.Keyspaces) {
			if len(kept) == 0 {
				// The keyspaces asked meanwhile, if any, take their place.
				kept = slices.DeleteFunc(pending, func(ks string) bool { return !exists(ks) })
				delete(rs.Annotations, annotationPending)
			}
			if len(kept) == 0 {
				status.Rebuild = nil
				return client.IgnoreNotFound(r.Delete(ctx, rs))
			}
			rs.Spec.Keyspaces = kept
			return r.Update(ctx, rs)
		}
		return nil
	}
	run := rs.Status.History[0]
	again := func(keyspaces []string) error {
		rs.Spec.Keyspaces = slices.DeleteFunc(keyspaces, func(ks string) bool { return !exists(ks) })
		delete(rs.Annotations, annotationPending)
		if len(rs.Spec.Keyspaces) == 0 {
			status.Rebuild = nil
			return client.IgnoreNotFound(r.Delete(ctx, rs))
		}
		rs.Spec.RunRequestedAt = strconv.Itoa(attempts + 1)
		rs.Annotations[annotationAttempts] = strconv.Itoa(attempts + 1)
		return r.Update(ctx, rs)
	}
	if run.State == v1.RepairDone {
		r.Recorder.Eventf(dc, corev1.EventTypeNormal, "Rebuilt", "streamed the data of %s to %s", strings.Join(rs.Spec.Keyspaces, ", "), dc.DCName())
		if len(pending) == 0 {
			status.Rebuild = nil
			return client.IgnoreNotFound(r.Delete(ctx, rs))
		}
		return again(pending)
	}
	rb.Message = fmt.Sprintf("repair run %s: %s, %d of %d segments failed", run.ID, run.State, run.Failed, run.Segments)
	if run.Message != "" {
		rb.Message += ": " + run.Message
	}
	if run.FinishedAt != nil && time.Since(run.FinishedAt.Time) < time.Duration(min(attempts, 30))*time.Minute {
		return nil
	}
	r.Recorder.Eventf(dc, corev1.EventTypeWarning, "RebuildRetried", "%s; retrying", rb.Message)
	return again(all)
}

// replicates reports whether a keyspace's replication puts replicas in
// the data center dc (a factor above 0; "3/1" counts transient ones).
func replicates(replication map[string]string, dc string) bool {
	full, _, _ := strings.Cut(replication[dc], "/")
	n, err := strconv.Atoi(strings.TrimSpace(full))
	return err == nil && n > 0
}

// maxFactor is the largest replication factor of a keyspace here.
func maxFactor(factors map[string]int32) (string, int32) {
	var ks string
	var f int32
	for k, v := range factors {
		if v > f || v == f && k < ks {
			ks, f = k, v
		}
	}
	return ks, f
}
