package broker

import (
	"context"
	"io"
	"time"

	"github.com/estuary/flow/go/gazette/allocator"
	"github.com/estuary/flow/go/gazette/broker/fragment"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pbx "github.com/estuary/flow/go/gazette/broker/protocol/ext"
	"github.com/estuary/flow/go/gazette/broker/stores"
	"github.com/estuary/flow/go/gazette/keyspace"
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// AutoSuspend journals which have no local fragments.
var AutoSuspend bool = false

// replica is a runtime instance of a journal which is assigned to this broker.
type replica struct {
	journal pb.Journal
	// Context tied to processing lifetime of this replica by this broker.
	// Cancelled when this broker is no longer responsible for the replica.
	ctx    context.Context
	cancel context.CancelFunc
	// Index of all known Fragments of the replica.
	index *fragment.Index
	// spoolCh synchronizes access to the single Spool of the replica.
	spoolCh chan fragment.Spool
	// pipelineCh synchronizes access to the single pipeline of the replica.
	pipelineCh chan *pipeline
	// appendFlowControl manages flow control state of the journal. It's accessed
	// by an Append RPC which is in appendFSM stateStreamContent (and there can be
	// at most one such RPC).
	appendFlowControl appendFlowControl
}

func newReplica(journal pb.Journal) *replica {
	var ctx, cancel = context.WithCancel(context.Background())

	var r = &replica{
		journal:    journal,
		ctx:        ctx,
		cancel:     cancel,
		index:      fragment.NewIndex(ctx),
		spoolCh:    make(chan fragment.Spool, 1),
		pipelineCh: make(chan *pipeline, 1),
	}

	r.spoolCh <- fragment.NewSpool(journal, struct {
		*fragment.Index
		*fragment.Persister
	}{r.index, sharedPersister})

	r.pipelineCh <- nil

	return r
}

// fragmentRefreshDaemon periodically refreshes the local index of replica
// fragments from configured remote stores, at configured intervals.
func fragmentRefreshDaemon(ks *keyspace.KeySpace, r *replica) {
	var refresh fragment.RefreshState
	var timer = time.NewTimer(0) // Fires immediately.
	defer timer.Stop()

	// The spec of the last successful scan of fragment stores, and when it completed.
	var scanned *pb.JournalSpec
	var scannedAt time.Time

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-timer.C:
		}

		var spec *pb.JournalSpec

		ks.Mu.RLock()
		if item, ok := allocator.LookupItem(ks, r.journal.String()); ok {
			spec = item.ItemValue.(*pb.JournalSpec)
		}
		ks.Mu.RUnlock()

		if spec == nil {
			log.WithField("name", r.journal).
				Error("failed to refresh remote fragments (JournalSpec not found)")
			return
		}

		if skipFragmentScan(r.ctx, spec, scanned, scannedAt, r.index) {
			r.index.SkipScan(spec.Fragment.Stores)
		} else if set, err := refresh.WalkAllStores(r.ctx, spec); err == nil {
			r.index.ReplaceRemote(set)
			scanned, scannedAt = spec, timeNow()
		} else {
			log.WithFields(log.Fields{
				"name":     spec.Name,
				"err":      err,
				"interval": spec.Fragment.RefreshInterval,
			}).Warn("failed to refresh remote fragments (will retry)")
		}
		timer.Reset(spec.Fragment.RefreshInterval)
	}
}

// skipFragmentScan returns whether this refresh can skip listing the fragment
// stores. A PARTIAL journal gets no new writes. Once all its data is listed,
// only retention deleting the oldest fragments can change the listing, so we
// check that the first fragment still exists, and list once a day.
//
// Until the next daily listing, we accept that:
//   - A fragment deleted while an earlier one survives stays in the index,
//     and reads of it fail.
//   - Fragments uploaded long after the others, or by anything but a broker,
//     go unseen.
func skipFragmentScan(ctx context.Context, spec, scanned *pb.JournalSpec, scannedAt time.Time, index *fragment.Index) bool {
	var _, end, lastModTime = index.Summary()

	return spec.Equal(scanned) &&
		spec.Suspend.GetLevel() == pb.JournalSpec_Suspend_PARTIAL &&
		spec.Flags.MayWrite() && // Not a read-only cordon, as during a migration.
		!index.HasLocal() &&
		end == spec.Suspend.GetOffset() &&
		// Readers may jump a gap once the fragment after it is this old, so
		// require a listing from after then, in case a late upload fills it.
		scannedAt.Sub(time.Unix(lastModTime, 0)) >= fragment.OffsetJumpAgeThreshold &&
		timeNow().Sub(scannedAt) < pb.MaxRefreshInterval &&
		firstFragmentExists(ctx, index) // Last, as it asks the store.
}

// firstFragmentExists returns whether the first fragment of the index is still
// in its store. Retention deletes the oldest fragments, which come first.
func firstFragmentExists(ctx context.Context, index *fragment.Index) bool {
	var frag, ok = index.First()
	if !ok {
		return false
	}
	var exists, err = stores.Get(frag.BackingStore).Exists(ctx, frag.ContentPath())
	return err == nil && exists
}

// pulseDaemon performs periodic and on-demand invocations of a zero-byte
// append FSM sequence. This action drives re-establishment of advertised
// consistency in Etcd, and these pulses ensure that process happens even in
// the absence of client-initiated Append RPCs. On-demand pulses are performed
// on changes to the replica Route. Additional periodic pulses ensure problems
// with the peer set (eg, half-broken connections) are detected proactively.
func pulseDaemon(svc *Service, r *replica) {
	var (
		invalidateCh <-chan struct{}    // Signaled upon routing changes.
		stableTicks  int                // Number of health checks since the last routing change.
		timer        = time.NewTimer(0) // Health-check interval timer.
	)
	<-timer.C // Dequeue first fire.
	defer timer.Stop()

	for {
		var ctx, cancel = context.WithTimeout(r.ctx, healthCheckInterval)

		// If AutoSuspend is enabled, use the SUSPEND_IF_FLUSHED control flag
		// only after a number of stable `healthCheckInterval`s have elapsed.
		// We do this for a few reasons:
		// * There's a natural startup race with the client(s) which resumed
		//   and intend to append to the journal.
		// * We may be both primary and newly-added to the topology.
		//   There may be fragments which are or have persisted, which we
		//   haven't yet observed while awaiting the next fragment refresh.
		// * If journal topologies are changing rapidly for some reason,
		//   we don't want to compound the problem by suspending journals,
		//   which changes their effective replication factor.
		var suspend = pb.AppendRequest_SUSPEND_NO_RESUME
		if AutoSuspend && stableTicks >= 15 {
			suspend = pb.AppendRequest_SUSPEND_IF_FLUSHED
		}

		var fsm = appendFSM{
			svc: svc,
			ctx: ctx,
			claims: pb.Claims{
				Selector: pb.LabelSelector{
					Include: pb.MustLabelSet("name", r.journal.String()),
				},
				Capability: pb.Capability_APPEND,
			},
			req: pb.AppendRequest{
				Journal:    r.journal,
				DoNotProxy: true,
				Suspend:    suspend,
			},
		}
		if fsm.runTo(stateStreamContent) {
			fsm.onStreamContent(&pb.AppendRequest{}, nil) // Intend to commit.
			fsm.onStreamContent(nil, io.EOF)              // Commit.
			fsm.onReadAcknowledgements()
		}
		fsm.returnPipeline()

		if fsm.state == stateFinished {
			// We're done.
		} else if fsm.resolved.status == pb.Status_NOT_JOURNAL_PRIMARY_BROKER ||
			fsm.resolved.status == pb.Status_NO_JOURNAL_PRIMARY_BROKER {
			// Only the primary pulses the journal. No-op.
		} else if fsm.resolved.status == pb.Status_JOURNAL_NOT_FOUND {
			// Journal was deleted while we waited.
		} else if fsm.resolved.status == pb.Status_SUSPENDED {
			// Journal was suspended.
		} else if errors.Cause(fsm.err) == context.Canceled {
			// Replica is shutting down.
		} else if errors.Cause(fsm.err) == errResolverStopped {
			// We've been asked to stop serving local replicas.
		} else {
			log.WithFields(log.Fields{
				"err":     fsm.err,
				"status":  fsm.resolved.status.String(),
				"journal": r.journal,
			}).Warn("journal pulse failed (will retry)")
		}
		cancel()

		// Loop again if the current topology changes.
		if fsm.resolved != nil {
			invalidateCh = fsm.resolved.invalidateCh
		}
		// Or if `healthCheckInterval` elapses.
		timer.Reset(healthCheckInterval)

		select {
		case <-r.ctx.Done():
			return
		case <-timer.C:
			stableTicks += 1
		case <-invalidateCh:
			invalidateCh = nil
			stableTicks = 0
		}
	}
}

// shutDownReplica drains replica pipeline & spool channels and cancels its context.
// done is called when shutdown is complete.
func shutDownReplica(r *replica, done func()) {
	if pln := <-r.pipelineCh; pln != nil {
		pln.shutdown(false)
	}
	var sp = <-r.spoolCh

	// Roll the Spool forward to finalize & persist its current Fragment.
	var fragment = sp.Fragment.Fragment
	fragment.Begin, fragment.Sum = fragment.End, pb.SHA1Sum{}
	sp.MustApply(&pb.ReplicateRequest{Proposal: &fragment, Registers: &sp.Registers})

	// We intentionally don't return the pipeline or spool to their channels.
	// Cancelling the replica Context will immediately fail any current or
	// future attempts to deque either.
	r.cancel()
	done()
}

// updateAssignments values to reflect the Route implied by |assignments|,
// as an Etcd transaction.
func updateAssignments(ctx context.Context, assignments keyspace.KeyValues, etcd clientv3.KV) (int64, error) {
	var rt pb.Route
	pbx.Init(&rt, assignments)

	// Construct an Etcd transaction which asserts |assignments| are unchanged
	// and updates non-equivalent values to the |rt| Route serialization,
	// bringing them to a state of advertised consistency.
	var cmp []clientv3.Cmp
	var ops []clientv3.Op
	var value = rt.MarshalString()

	for _, kv := range assignments {
		var key = string(kv.Raw.Key)

		if !rt.Equivalent(kv.Decoded.(allocator.Assignment).AssignmentValue.(*pb.Route)) {
			ops = append(ops, clientv3.OpPut(key, value, clientv3.WithIgnoreLease()))
		}
		cmp = append(cmp, clientv3.Compare(clientv3.ModRevision(key), "=", kv.Raw.ModRevision))
	}

	if len(ops) == 0 {
		return 0, nil // Trivial success. No |assignment| values need to be updated.
	} else if ctx.Err() != nil {
		return 0, ctx.Err() // Fail-fast: gRPC writes to wire even if |ctx| is Done.
	} else if resp, err := etcd.Txn(ctx).If(cmp...).Then(ops...).Commit(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return 0, err
	} else {
		// Note that transactions may not succeed under regular operation.
		// For example, a call to updateAssignments may race against the
		// allocator's compaction of those assignment slots, and lose.
		// We expect to converge quickly via another attempt.
		return resp.Header.Revision, nil
	}
}

func updateJournalSpec(
	ctx context.Context,
	item keyspace.KeyValue,
	assignments keyspace.KeyValues,
	update pb.JournalSpec,
	etcd clientv3.KV,
) (int64, error) {

	// Construct an Etcd transaction which asserts `item` and `assignments` are
	// unchanged, and which updates `item` to have value `update`.
	var cmp []clientv3.Cmp
	var ops []clientv3.Op
	var itemKey = string(item.Raw.Key)

	cmp = append(cmp, clientv3.Compare(clientv3.ModRevision(itemKey), "=", item.Raw.ModRevision))
	ops = append(ops, clientv3.OpPut(itemKey, update.MarshalString()))

	for _, kv := range assignments {
		var key = string(kv.Raw.Key)
		cmp = append(cmp, clientv3.Compare(clientv3.ModRevision(key), "=", kv.Raw.ModRevision))
	}

	// Attempt a transaction which may win or lose its race.
	// The caller reads through the returned revision to determine the outcome.
	if resp, err := etcd.Txn(ctx).If(cmp...).Then(ops...).Commit(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return 0, err
	} else {
		return resp.Header.Revision, nil
	}
}

// maybeRollFragment returns either the current Fragment, or an empty Fragment
// which has been "rolled" to an offset at or after the current Spool End,
// and which reflects the latest |spec|.
func maybeRollFragment(cur fragment.Spool, rollToOffset int64, spec pb.JournalSpec_Fragment) pb.Fragment {
	var flushFragment bool

	if cl := cur.ContentLength(); cl == 0 {
		flushFragment = true // Empty fragment is trivially rolled.
	} else if cl > spec.Length {
		flushFragment = true // Roll if over the target Fragment length.
	} else if rollToOffset != 0 && rollToOffset != cur.Begin {
		flushFragment = true // Roll to a requested larger offset.
	}

	// If the flush interval of the fragment differs from current number of
	// intervals since the epoch, the fragment needs to be flushed as it
	// contains data that belongs to an old flush interval.
	if interval := int64(spec.FlushInterval.Seconds()); interval > 0 {
		var first = cur.FirstAppendTime.Unix() / interval
		if now := timeNow().Unix() / interval; first != now {
			flushFragment = true
		}
	}

	// Return a new proposal which will prompt a flush of the current fragment to the backing store.
	if flushFragment {
		var next = cur.Fragment.Fragment

		if rollToOffset != 0 {
			if next.End > rollToOffset {
				panic("invalid rollToOffset")
			}
			next.End = rollToOffset
		}
		next.Begin = next.End
		next.Sum = pb.SHA1Sum{}
		next.CompressionCodec = spec.CompressionCodec

		return next
	}

	return cur.Fragment.Fragment
}

var sharedPersister *fragment.Persister

// SetSharedPersister sets the Persister instance used by the `broker` package.
func SetSharedPersister(p *fragment.Persister) { sharedPersister = p }

var (
	timeNow             = time.Now
	healthCheckInterval = time.Minute
)
