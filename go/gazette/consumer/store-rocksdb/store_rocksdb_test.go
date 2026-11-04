package store_rocksdb

import (
	"os"
	"testing"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/gazette/consumer/recoverylog"
	"github.com/stretchr/testify/require"
)

func TestStoreWriteAndReadKeysAndOffsets(t *testing.T) {
	var bk, cleanup = newBrokerAndLog(t)
	defer cleanup()

	var fsm, _ = recoverylog.NewFSM(&recoverylog.FSMHints{Log: aRecoveryLog})
	var rep = newTestReplica(t, bk)
	var recorder = recoverylog.NewRecorder(aRecoveryLog, fsm, rep.author, rep.tmpdir, rep.client)
	recorder.DisableRegisterChecks()
	var store = NewStore(recorder)
	require.NoError(t, store.Open())

	store.WriteBatch.Put([]byte("foo"), []byte("bar"))
	store.WriteBatch.Put([]byte("baz"), []byte("bing"))

	require.NoError(t, store.StartCommit(nil, &pc.Checkpoint{
		Sources: map[pb.Journal]*pc.Checkpoint_Source{
			"journal/A": {ReadThrough: 1234},
		},
	}, nil).Err())

	r, err := store.DB.Get(store.ReadOptions, []byte("foo"))
	require.NoError(t, err)
	require.Equal(t, []byte("bar"), r.Data())
	r.Free()

	require.NoError(t, store.StartCommit(nil, &pc.Checkpoint{
		Sources: map[pb.Journal]*pc.Checkpoint_Source{
			"journal/B": {ReadThrough: 5678},
		},
	}, nil).Err())

	cp, err := store.RestoreCheckpoint(nil)
	require.NoError(t, err)
	require.Equal(t, &pc.Checkpoint{
		Sources: map[pb.Journal]*pc.Checkpoint_Source{
			"journal/B": {ReadThrough: 5678},
		},
	}, cp)

	store.Destroy()

	// Assert the store directory was removed.
	_, err = os.Stat(recorder.Dir())
	require.True(t, os.IsNotExist(err))
}
