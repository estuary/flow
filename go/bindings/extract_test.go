package bindings

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"path"
	"strconv"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/flow/go/gazette/message"
	"github.com/estuary/flow/go/protocols/catalog"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	"github.com/estuary/flow/go/protocols/flow"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/estuary/flow/go/protocols/ops"
	"github.com/gogo/protobuf/jsonpb"
	"github.com/stretchr/testify/require"
)

func TestExtractorBasic(t *testing.T) {
	var ex, err = NewExtractor(localPublisher)
	require.NoError(t, err)
	require.NoError(t, ex.Configure("/0", []string{"/1", "/2", "/3"}, nil,
		[]flow.Projection{
			{Ptr: "/1", Inference: pf.Inference{}},
			{Ptr: "/2", Inference: pf.Inference{}},
			{Ptr: "/3", Inference: pf.Inference{}},
		}))
	ex.Document([]byte(`["9f2952f3-c6a3-11ea-8802-080607050309", 42, "a-string", [true, null]]`))
	ex.Document([]byte(`["9f2952f3-c6a3-12fb-8801-080607050309", 52, "other-string", {"k": "v"}]`))

	uuids, packed, err := ex.Extract()
	require.NoError(t, err)

	var tuples []tuple.Tuple
	for _, p := range packed {
		var tuple, err = tuple.Unpack(p)
		require.NoError(t, err)
		tuples = append(tuples, tuple)
	}

	require.Equal(t, []pf.UUIDParts{
		{
			Node:  0x0806070503090000 + uint64(message.Flag_ACK_TXN),
			Clock: 0x1eac6a39f2952f32,
		},
		{
			Node:  0x0806070503090000 + uint64(message.Flag_CONTINUE_TXN),
			Clock: 0x2fbc6a39f2952f32,
		},
	}, uuids)

	require.EqualValues(t, []tuple.Tuple{
		[]tuple.TupleElement{int64(42), "a-string", []byte("[true,null]")},
		[]tuple.TupleElement{int64(52), "other-string", []byte(`{"k":"v"}`)},
	}, tuples)
}

func TestExtractorValidation(t *testing.T) {
	var args = catalog.BuildArgs{
		Context:  context.Background(),
		FileRoot: "./testdata",
		BuildAPI_Config: pf.BuildAPI_Config{
			BuildId:    "8888888888888888",
			BuildDb:    path.Join(t.TempDir(), "build-db"),
			Source:     "file:///int-string.flow.yaml",
			SourceType: pf.ContentType_CATALOG,
		}}
	require.NoError(t, catalog.Build(args))

	var collection *pf.CollectionSpec

	require.NoError(t, catalog.Extract(args.BuildDb, func(db *sql.DB) (err error) {
		if collection, err = catalog.LoadCollection(db, "int-string"); err != nil {
			return fmt.Errorf("loading collection: %w", err)
		}
		return nil
	}))

	var opsLogs = make(chan ops.Log)
	var ex, err = NewExtractor(newChanPublisher(opsLogs, ops.Log_warn))
	require.NoError(t, err)
	require.NoError(t, ex.Configure("/uuid", []string{"/s"}, collection.WriteSchemaJson, collection.Projections))

	ex.Document([]byte(`{"uuid": "9f2952f3-c6a3-12fb-8801-080607050309", "i": 32, "s": "valid"}`))         // Valid.
	ex.Document([]byte(`{"uuid": "9f2952f3-c6a3-11ea-8802-080607050309", "i": "not a string but ACK"}`))   // Invalid but ACK.
	ex.Document([]byte(`{"uuid": "9f2952f3-c6a3-12fb-8801-080607050309", "i": "not a string and fails"}`)) // Invalid.

	_, _, err = ex.Extract()

	var opsLog = <-opsLogs
	opsLog.Timestamp = nil
	opsLogStr, _ := (&jsonpb.Marshaler{}).MarshalToString(&opsLog)
	cupaloy.SnapshotT(t, err, opsLogStr)
}

func TestExtractorIntegerBoundaryCases(t *testing.T) {
	var ex, err = NewExtractor(localPublisher)
	require.NoError(t, err)
	require.NoError(t, ex.Configure("/0", []string{"/1"}, nil,
		[]flow.Projection{{Ptr: "/1", Inference: pf.Inference{}}}))

	var minInt64 = strconv.FormatInt(math.MinInt64, 10)
	var maxInt64 = strconv.FormatInt(math.MaxInt64, 10)
	var maxUint64 = strconv.FormatUint(math.MaxUint64, 10)

	ex.Document([]byte(`["9f2952f3-c6a3-11ea-8802-080607050309", 0]`))
	ex.Document([]byte(`["9f2952f3-c6a3-11ea-8802-080607050309", ` + minInt64 + `]`))
	ex.Document([]byte(`["9f2952f3-c6a3-11ea-8802-080607050309", ` + maxInt64 + `]`))
	ex.Document([]byte(`["9f2952f3-c6a3-11ea-8802-080607050309", ` + maxUint64 + `]`))

	_, packed, err := ex.Extract()
	require.NoError(t, err)

	var tuples []tuple.Tuple
	for _, p := range packed {
		var tuple, err = tuple.Unpack(p)
		require.NoError(t, err)
		tuples = append(tuples, tuple)
	}

	require.EqualValues(t, []tuple.Tuple{
		[]tuple.TupleElement{int64(0)},
		[]tuple.TupleElement{int64(math.MinInt64)},
		[]tuple.TupleElement{int64(math.MaxInt64)},
		[]tuple.TupleElement{uint64(math.MaxUint64)},
	}, tuples)
}

func TestExtractorEmpty(t *testing.T) {
	var ex, err = NewExtractor(localPublisher)
	require.NoError(t, err)
	require.NoError(t, ex.Configure("/0", []string{"/1"}, nil,
		[]flow.Projection{{Ptr: "/1", Inference: pf.Inference{}}}))

	uuids, packed, err := ex.Extract()
	require.NoError(t, err)
	require.Empty(t, uuids)
	require.Empty(t, packed)
}
