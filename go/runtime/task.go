package runtime

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path"
	"runtime/pprof"
	"sync/atomic"
	"time"

	"github.com/estuary/flow/go/bindings"
	"github.com/estuary/flow/go/flow"
	"github.com/estuary/flow/go/gazette/allocator"
	"github.com/estuary/flow/go/gazette/broker/client"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/consumer"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/gazette/consumer/recoverylog"
	"github.com/estuary/flow/go/gazette/keyspace"
	"github.com/estuary/flow/go/gazette/message"
	"github.com/estuary/flow/go/labels"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/estuary/flow/go/protocols/ops"
	pr "github.com/estuary/flow/go/protocols/runtime"
	"github.com/estuary/flow/go/shuffle"
	"github.com/gogo/protobuf/proto"
	"github.com/gogo/protobuf/types"
	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// taskService is the subset of bindings.TaskService / bindings.TaskServiceV2
// behavior consumed by taskBase, so a single struct can host either runtime.
type taskService interface {
	Conn() *grpc.ClientConn
	Drop()
}

type taskBase[TaskSpec pf.Task] struct {
	container    atomic.Pointer[pr.Container]            // Current Container of this shard, or nil.
	networkPorts atomic.Pointer[[]*pf.NetworkPort]       // Network ports of the current term's TaskSpec.
	extractFn    func(*sql.DB, string) (TaskSpec, error) // Extracts a TaskSpec from a build DB.
	host         *FlowConsumer                           // Host Consumer application of the shard.
	opsCancel    context.CancelFunc                      // Cancels ops.Publisher context.
	opsPublisher *OpsPublisher                           // ops.Publisher of task ops.Logs and ops.Stats.
	recorder     *recoverylog.Recorder                   // Recorder of the shard's recovery log.
	svc          taskService                             // Associated Rust runtime service (legacy or V2).
	term         taskTerm[TaskSpec]                      // Current task term.
	termCount    int                                     // Number of initialized task terms.
}

type taskTerm[TaskSpec pf.Task] struct {
	cancel    context.CancelFunc // Cancel the task term.
	ctx       context.Context    // Context for the task term.
	labels    ops.ShardLabeling  // Shard labels of this task term.
	shardSpec *pf.ShardSpec      // Term ShardSpec of the task.
	// Raw etcd value of shardSpec, which defines this term: it ends when these
	// bytes change or the key is deleted, but not on a byte-identical re-PUT.
	specBytes []byte
	taskSpec  TaskSpec // Term TaskSpec of the task.
}

type taskReader[TaskSpec pf.Task] struct {
	*taskBase[TaskSpec]

	coordinator *shuffle.Coordinator                // Coordinator of shuffled reads for this task.
	readBuilder atomic.Pointer[shuffle.ReadBuilder] // Builder of reads under the current term.
}

func newTaskBase[TaskSpec pf.Task](
	host *FlowConsumer,
	shard consumer.Shard,
	recorder *recoverylog.Recorder,
	extractFn func(*sql.DB, string) (TaskSpec, error),
) (*taskBase[TaskSpec], error) {

	var opsCtx, opsCancel = context.WithCancel(host.opsContext)
	opsCtx = pprof.WithLabels(opsCtx, pprof.Labels(
		"shard", shard.Spec().Id.String(), // Same label set by consumer framework.
	))
	var opsPublisher = NewOpsPublisher(message.NewPublisher(
		client.NewAppendService(opsCtx, host.service.Journals), nil))

	term, err := newTaskTerm[TaskSpec](nil, extractFn, host, opsPublisher, shard)
	if err != nil {
		opsCancel()
		return nil, err
	}

	svc, err := bindings.NewTaskService(
		pr.TaskServiceConfig{
			ContainerNetwork: host.config.Flow.Network,
			TaskName:         term.labels.TaskName,
			UdsPath:          path.Join(recorder.Dir(), "socket"),
			Plane:            host.config.Plane(),
		},
		opsPublisher.PublishLog,
	)
	if err != nil {
		opsCancel()
		return nil, fmt.Errorf("creating task service: %w", err)
	}

	var base = &taskBase[TaskSpec]{
		container:    atomic.Pointer[pr.Container]{},
		extractFn:    extractFn,
		host:         host,
		opsCancel:    opsCancel,
		opsPublisher: opsPublisher,
		recorder:     recorder,
		svc:          svc,
		term:         *term,
	}
	base.storeNetworkPorts()

	return base, nil
}

// newTaskBaseV2 mirrors newTaskBase but instantiates the runtime-next
// (V2) TaskService. The legacy and V2 services are independently linked
// CGO services with distinct gRPC surfaces; only the constructor differs.
func newTaskBaseV2[TaskSpec pf.Task](
	host *FlowConsumer,
	shard consumer.Shard,
	recorder *recoverylog.Recorder,
	extractFn func(*sql.DB, string) (TaskSpec, error),
) (*taskBase[TaskSpec], error) {

	var opsCtx, opsCancel = context.WithCancel(host.opsContext)
	opsCtx = pprof.WithLabels(opsCtx, pprof.Labels(
		"shard", shard.Spec().Id.String(),
	))
	var opsPublisher = NewOpsPublisher(message.NewPublisher(
		client.NewAppendService(opsCtx, host.service.Journals), nil))

	term, err := newTaskTerm[TaskSpec](nil, extractFn, host, opsPublisher, shard)
	if err != nil {
		opsCancel()
		return nil, err
	}

	svc, err := bindings.NewTaskServiceV2(
		pr.TaskServiceConfig{
			ContainerNetwork: host.config.Flow.Network,
			TaskName:         term.labels.TaskName,
			Plane:            host.config.Plane(),
			Process:          host.localProcessSpec(),
		},
		opsPublisher.PublishLog,
	)
	if err != nil {
		opsCancel()
		return nil, fmt.Errorf("creating V2 task service: %w", err)
	}

	var base = &taskBase[TaskSpec]{
		container:    atomic.Pointer[pr.Container]{},
		extractFn:    extractFn,
		host:         host,
		opsCancel:    opsCancel,
		opsPublisher: opsPublisher,
		recorder:     recorder,
		svc:          svc,
		term:         *term,
	}
	base.storeNetworkPorts()

	// V2 shards bypass Gazette's consumer transaction loop, which is what
	// stores periodic primary FSMHints of V1 shards. Stand in for it here, as
	// hints would otherwise never be written over the lifetime of a
	// long-running primary.
	if recorder != nil {
		go base.storeHintsLoop(shard)
	}

	return base, nil
}

func (t *taskBase[TaskSpec]) initTerm(shard consumer.Shard) error {
	var next, err = newTaskTerm[TaskSpec](&t.term, t.extractFn, t.host, t.opsPublisher, shard)
	if err != nil {
		return err
	}

	ops.PublishLog(t.opsPublisher, ops.Log_info,
		"initialized catalog task term",
		"nextLabels", next.labels,
		"prevLabels", t.term.labels,
		"assignment", shard.Assignment().Decoded,
	)

	t.term.cancel()
	t.term = *next
	t.termCount += 1
	t.storeNetworkPorts()

	return nil
}

// storeNetworkPorts publishes the current term's network ports to ProxyHook,
// which is called concurrently with term transitions.
func (t *taskBase[TaskSpec]) storeNetworkPorts() {
	var ports = t.term.taskSpec.TaskNetworkPorts()
	t.networkPorts.Store(&ports)
}

func (t *taskBase[TaskSpec]) ProxyHook() (*pr.Container, []*pf.NetworkPort, ops.Publisher) {
	return t.container.Load(), *t.networkPorts.Load(), t.opsPublisher
}

func (t *taskBase[TaskSpec]) drop() {
	t.svc.Drop()
}

// removeRecoveryDir reclaims the shard's recovery-log playback directory.
//
// A stream which sent a RocksDBDescriptor gave the directory away: the Rust
// shard removes it as the stream ends, and RemoveAll is a no-op. What remains
// are the cases with no such handover — derive-sqlite (a nil descriptor; the
// directory travels through Task.sqlite_vfs_uri instead), a task which failed
// before its SessionLoop was sent, and a SessionLoop the serve loop never
// consumed.
//
// Call only after drop(): derive-sqlite's directory is never handed away, so
// the Rust runtime's SQLite handles on it live until its task service drops.
func (t *taskBase[TaskSpec]) removeRecoveryDir() {
	if t.recorder == nil {
		return // Shards may run without a recovery log.
	}
	if err := os.RemoveAll(t.recorder.Dir()); err != nil {
		logrus.WithFields(logrus.Fields{
			"dir": t.recorder.Dir(),
			"err": err,
		}).Error("failed to remove shard recovery directory")
	}
}

func newTaskTerm[TaskSpec pf.Task](
	prev *taskTerm[TaskSpec],
	extractFn func(*sql.DB, string) (TaskSpec, error),
	host *FlowConsumer,
	publisher *OpsPublisher,
	shard consumer.Shard,
) (*taskTerm[TaskSpec], error) {
	var ks = host.service.State.KS
	var key = shard.FQN()

	// Read the decoded ShardSpec and its raw value from the same KeyValue under
	// one lock, so a watch update can't tear them across revisions. Retaining
	// Raw.Value without copying is safe: KeySpace replaces KeyValues wholesale
	// rather than mutating value bytes in place.
	var shardSpec *pf.ShardSpec
	var specBytes []byte
	ks.Mu.RLock()
	if ind, ok := ks.Search(key); ok {
		var kv = ks.KeyValues[ind]
		shardSpec = kv.Decoded.(allocator.Item).ItemValue.(*pf.ShardSpec)
		specBytes = kv.Raw.Value
	}
	ks.Mu.RUnlock()

	if shardSpec == nil {
		return nil, fmt.Errorf("shard %s is not present in the KeySpace (it's being deleted)", key)
	}

	// Create a term Context which is cancelled if:
	// - The shard's Context is cancelled, or
	// - The ShardSpec's etcd value bytes change (or the key is deleted).
	// A cancellation of the term's Context doesn't invalidate the shard,
	// but does mean the current task term is done and a new one should be started.
	var termCtx, termCancel = context.WithCancel(shard.Context())
	go signalOnSpecUpdate(termCtx, termCancel, ks, key, specBytes)

	var labels, err = labels.ParseShardLabels(&shardSpec.LabelSet)
	if err != nil {
		return nil, fmt.Errorf("parsing task shard labels: %w", err)
	}

	var taskSpec TaskSpec

	// Reuse the prior term's TaskSpec if the ShardSpec value is unchanged.
	// Compare bytes rather than decoded-pointer identity: a no-op re-PUT
	// re-mints the pointer mid-term, and would needlessly re-open the build DB.
	if prev != nil && bytes.Equal(prev.specBytes, specBytes) {
		taskSpec = prev.taskSpec
	} else {
		// The ShardSpec has changed. Pull its build and extract its TaskSpec.
		var build = host.builds.Open(labels.Build)
		defer build.Close() // TODO(johnny): Remove build caching.

		if err = build.Extract(func(db *sql.DB) error {
			if taskSpec, err = extractFn(db, labels.TaskName); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return nil, err
		}

		if err = publisher.UpdateLabels(labels); err != nil {
			return nil, fmt.Errorf("creating ops publisher: %w", err)
		}
	}

	return &taskTerm[TaskSpec]{
		cancel:    termCancel,
		ctx:       termCtx,
		labels:    labels,
		shardSpec: shardSpec,
		specBytes: specBytes,
		taskSpec:  taskSpec,
	}, nil
}

func newTaskReader[TaskSpec pf.Task](
	base *taskBase[TaskSpec],
	shard consumer.Shard,
) *taskReader[TaskSpec] {
	var coordinator = shuffle.NewCoordinator(
		shard.Context(),
		base.opsPublisher,
		shard.JournalClient(),
	)
	return &taskReader[TaskSpec]{
		taskBase:    base,
		coordinator: coordinator,
		readBuilder: atomic.Pointer[shuffle.ReadBuilder]{},
	}
}

func (t *taskReader[TaskSpec]) initTerm(shard consumer.Shard) error {
	if err := t.taskBase.initTerm(shard); err != nil {
		return err
	}
	var readBuilder, err = shuffle.NewReadBuilder(
		t.term.ctx,
		shard.JournalClient(),
		t.term.labels.Build,
		t.opsPublisher,
		t.host.service,
		t.term.shardSpec.Id,
		t.term.taskSpec,
	)
	if err != nil {
		return fmt.Errorf("shuffle.NewReadBuilder: %w", err)
	}
	t.readBuilder.Store(readBuilder)

	return nil
}

// StartReadingMessages delegates to shuffle.StartReadingMessages.
func (t *taskReader[TaskSpec]) StartReadingMessages(
	shard consumer.Shard,
	cp *pc.Checkpoint,
	tp *flow.Timepoint,
	ch chan<- consumer.EnvelopeOrError,
) {
	shuffle.StartReadingMessages(shard.Context(), t.readBuilder.Load(), cp, tp, ch)
}

// ReplayRange delegates to shuffle's StartReplayRead.
func (t *taskReader[TaskSpec]) ReplayRange(
	shard consumer.Shard,
	journal pb.Journal,
	begin pb.Offset,
	end pb.Offset,
) message.Iterator {
	return shuffle.StartReplayRead(shard.Context(), t.readBuilder.Load(), journal, begin, end)
}

// ReadThrough maps `offsets` to the offsets read by this derivation.
// It delegates to readBuilder.ReadThrough.
func (t *taskReader[TaskSpec]) ReadThrough(offsets pb.Offsets) (pb.Offsets, error) {
	return t.readBuilder.Load().ReadThrough(offsets)
}

func (t *taskReader[TaskSpec]) Coordinator() *shuffle.Coordinator { return t.coordinator }

// heartbeatLoop is a long-lived routine which writes stats at regular intervals,
// and then logs the final exit status of the shard.
func (t *taskBase[TaskSpec]) heartbeatLoop(shard consumer.Shard) {
	var (
		// Period between regularly-published stat intervals.
		// This period must cleanly divide into one hour!
		period = 3 * time.Minute
		// Jitters when interval stats are written cluster-wide.
		jitter = intervalJitter(period, shard.FQN())
		// Op notified when the shard fails.
		op       = shard.PrimaryLoop()
		taskName = t.term.taskSpec.TaskName()
	)
	for {
		select {
		case now := <-time.After(jitter + durationToNextInterval(time.Now(), period)):
			var usageRate float32 = 0
			if container := t.container.Load(); container != nil {
				usageRate = container.UsageRate
			}
			_ = t.opsPublisher.PublishStats(
				*intervalStats(now, period, t.opsPublisher.Labels(), usageRate),
				t.opsPublisher.logsPublisher.PublishCommitted,
			)

		case <-op.Done():
			var err = op.Err()

			if err == nil || errors.Is(err, context.Canceled) {
				return
			}

			// This is no ordinary log. The `eventType` identifies it as an
			// event that will be delivered by the ops catalog to the control
			// plane, which will take action in response.
			ops.PublishLog(
				t.opsPublisher,
				ops.Log_error,
				"shard failed",
				"error", err,
				"assignment", shard.Assignment().Decoded,
				"eventType", "shardFailure",
				"eventTarget", taskName,
			)
			return
		}
	}
}

// storeHintsLoop is a stand-in for the part of Gazette's consumer transaction
// loop that periodically writes FSM hints between transactions. The consumer
// transaction loop is bypassed in Runtime V2 shards, so this is currently
// needed for hints to be written at any time other than graceful restarts.
//
// The loop body transcribes gazette's `<-hintsCh` handler of
// consumer.runTransactions (consumer/transaction.go) and the unexported
// consumer.storeRecordedHints it calls (consumer/recovery.go), rebuilt from
// exported API. Deviations:
//   - We block on our own five-minute ticker; gazette's equivalent is private
//     to its transaction loop and observed only in-between transactions,
//     which V2 shards never run.
//   - Errors which gazette fails the shard over are logged and retried at
//     the next interval: a detached goroutine cannot fail the shard, and
//     hints are advisory (recovery and log-pruning efficiency, not
//     correctness).
func (t *taskBase[TaskSpec]) storeHintsLoop(shard consumer.Shard) {
	var ticker = time.NewTicker(5 * time.Minute) // Gazette's storeHintsInterval.
	defer ticker.Stop()
	var done = shard.PrimaryLoop().Done()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}

		var hints, err = t.recorder.BuildHints()

		// The remainder mirrors consumer.storeRecordedHints.
		var key = shard.Spec().HintPrimaryKey()
		var asn = shard.Assignment()

		var val []byte
		if err == nil {
			if val, err = json.Marshal(hints); err != nil {
				err = fmt.Errorf("json.Marshal(hints): %w", err)
			}
		}
		if err == nil {
			_, err = t.host.service.Etcd.Txn(shard.Context()).
				// Verify our Assignment is still in effect (eg, we're still primary), then write |hints| to HintPrimaryKey.
				// Compare CreateRevision to allow for a raced ReplicaState update.
				If(clientv3.Compare(clientv3.CreateRevision(string(asn.Raw.Key)), "=", asn.Raw.CreateRevision)).
				Then(clientv3.OpPut(key, string(val))).
				Commit()
		}

		if err == nil || shard.Context().Err() != nil {
			continue
		} else if etcdErr, ok := err.(rpctypes.EtcdError); ok && etcdErr.Code() == codes.Unavailable {
			// Recorded hints are advisory and can generally tolerate omitted
			// updates. It's also annoying for temporary Etcd partitions to abort
			// an otherwise-fine shard primary. So, log but allow shard processing
			// to continue; we'll retry on the next hints flush interval.
			logrus.WithFields(logrus.Fields{"key": key, "err": err}).
				Warn("failed to store recorded FSMHints (will retry)")
		} else {
			// Gazette aborts the shard primary here. We cannot from this
			// routine, so error loudly and retry at the next interval.
			logrus.WithFields(logrus.Fields{"key": key, "err": err}).
				Error("failed to store recorded FSMHints (will retry)")
		}
	}
}

// intervalStats returns an ops.Stats for a task's current time interval.
func intervalStats(now time.Time, period time.Duration, labels ops.ShardLabeling, usageRate float32) *ops.Stats {
	var ts, err = types.TimestampProto(now)
	if err != nil {
		panic(err)
	}

	return &ops.Stats{
		Shard:     ops.NewShardRef(labels),
		Timestamp: ts,
		Interval: &ops.Stats_Interval{
			UptimeSeconds: uint32(math.Round(period.Seconds())),
			UsageRate:     usageRate,
		},
	}
}

// durationToNextInterval returns the amount of time to wait before the next heartbeat interval.
func durationToNextInterval(now time.Time, period time.Duration) time.Duration {
	// Map `now` into its number of `period`'s since the epoch.
	var num = now.Unix() / int64(period.Seconds())
	// Determine when the next period begins, relative to the epoch and `offset`.
	var next = time.Unix(0, 0).Add(period * time.Duration(num+1))

	return next.Sub(now)
}

// intervalJitter returns a globally consistent, unique jitter offset for `name`
// so that heartbeats are uniformly distributed over time, in aggregate.
func intervalJitter(period time.Duration, name string) time.Duration {
	var w = fnv.New32()
	w.Write([]byte(name))
	return time.Duration(w.Sum32()%uint32(period.Seconds())) * time.Second
}

// signalOnSpecUpdate cancels a task term (via the deferred cb) when the shard's
// ShardSpec value changes or its key is deleted. The term is bound to specBytes
// rather than to a decoded pointer, which any re-decode re-mints: a re-PUT of
// identical bytes -- as the control plane's activation path can emit -- must not
// cancel an otherwise-healthy term.
func signalOnSpecUpdate(
	ctx context.Context,
	cb func(),
	ks *keyspace.KeySpace,
	key string,
	specBytes []byte,
) {
	defer cb()

	ks.Mu.RLock()
	defer ks.Mu.RUnlock()

	for {
		// Pluck the current raw value out of the KeySpace, rather than using
		// shard.Spec(), to avoid a re-entrant read lock.
		var ind, ok = ks.Search(key)
		if !ok || !bytes.Equal(ks.KeyValues[ind].Raw.Value, specBytes) {
			return // Key deleted, or its value changed.
		} else if err := ks.WaitForRevision(ctx, ks.Header.Revision+1); err != nil {
			return
		}
	}
}

func doSend[
	Response any,
	Request proto.Message,
	ResponsePtr interface {
		*Response
		proto.Message
	},
	Stream interface {
		Recv() (*Response, error)
		Send(Request) error
	},
](client Stream, request Request) error {
	if err := client.Send(request); err == io.EOF {
		_, err = doRecv[Response, ResponsePtr, Stream](client) // Read to obtain the *actual* error.
		return err
	} else if err != nil {
		panic(err) // gRPC client contract means this never happens
	}
	return nil
}

func doRecv[
	Response any,
	ResponsePtr interface {
		*Response
		proto.Message
	},
	Stream interface {
		Recv() (*Response, error)
	},
](client Stream) (*Response, error) {
	if r, err := client.Recv(); err != nil {
		return nil, pf.UnwrapGRPCError(err)
	} else {
		return r, nil
	}
}
