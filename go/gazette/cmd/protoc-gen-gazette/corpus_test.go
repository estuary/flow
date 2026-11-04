package main_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/gazette/consumer/recoverylog"
	"github.com/estuary/flow/go/gazette/protosupport"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
)

// message is the method set of generated messages which the corpus exercises.
type message interface {
	protosupport.WireMapper
	Marshal() ([]byte, error)
	Unmarshal([]byte) error
	ProtoSize() int
	String() string
}

// TestCorpus snapshots the encodings of a corpus of generated messages.
// Its binary encodings and `String` outputs matched those of the
// gogo/protobuf code which protoc-gen-gazette replaced.
func TestCorpus(t *testing.T) {
	var w bytes.Buffer
	for i, msg := range corpus() {
		var b, err = msg.Marshal()
		require.NoError(t, err)
		require.Equal(t, len(b), msg.ProtoSize())

		var decoded = reflect.New(reflect.TypeOf(msg).Elem()).Interface().(message)
		require.NoError(t, decoded.Unmarshal(b))

		js, err := protosupport.MarshalJSON(protojson.MarshalOptions{UseProtoNames: true}, msg)
		require.NoError(t, err)
		// protojson randomizes its whitespace.
		var compact bytes.Buffer
		require.NoError(t, json.Compact(&compact, js))

		fmt.Fprintf(&w, "#%d %T\n", i, msg)
		fmt.Fprintf(&w, "  bytes:   %x\n", b)
		fmt.Fprintf(&w, "  string:  %s\n", msg.String())
		if s := decoded.String(); s != msg.String() {
			fmt.Fprintf(&w, "  decoded: %s\n", s)
		}
		fmt.Fprintf(&w, "  json:    %s\n", compact.String())

		if eq, ok := msg.(interface{ Equal(interface{}) bool }); ok {
			fmt.Fprintf(&w, "  equal:   %v\n", eq.Equal(decoded))
		}
	}
	cupaloy.SnapshotT(t, w.String())
}

func corpus() []message {
	var hdr = pb.Header{
		ProcessId: pb.ProcessSpec_ID{Zone: "zone-a", Suffix: "broker-1"},
		Route: pb.Route{
			Members:   []pb.ProcessSpec_ID{{Zone: "zone-a", Suffix: "broker-1"}, {Zone: "zone-b", Suffix: "broker-2"}},
			Primary:   1,
			Endpoints: []pb.Endpoint{"http://a", "http://b"},
		},
		Etcd: pb.Header_Etcd{ClusterId: 12, MemberId: 34, Revision: 56, RaftTerm: 78},
	}
	// Not a valid LabelSet, but exercises text escaping.
	var labels = pb.LabelSet{Labels: []pb.Label{
		{Name: "app.gazette.dev/x", Value: "q\"uo\\te\n\x01é"},
		{Name: "baz", Prefix: true},
		{Name: "foo", Value: "bar"},
	}}
	var journalSpec = pb.JournalSpec{
		Name:        "acmeCo/a/journal",
		Replication: 3,
		LabelSet:    labels,
		Fragment: pb.JournalSpec_Fragment{
			Length:              1 << 20,
			CompressionCodec:    pb.CompressionCodec_SNAPPY,
			Stores:              []pb.FragmentStore{"s3://bucket/a/", "gs://bucket/b/"},
			RefreshInterval:     5 * time.Minute,
			Retention:           -(36*time.Hour + 1500*time.Millisecond),
			FlushInterval:       0,
			PathPostfixTemplate: "date={{.Spool.FirstAppendTime.Format \"2006-01-02\"}}",
		},
		Flags:         pb.JournalSpec_O_RDWR,
		MaxAppendRate: 1 << 30,
		Suspend:       &pb.JournalSpec_Suspend{Level: pb.JournalSpec_Suspend_FULL, Offset: 1234},
	}
	var frag = pb.Fragment{
		Journal:          "acmeCo/a/journal",
		Begin:            100,
		End:              200,
		Sum:              pb.SHA1Sum{Part1: 0xffffffffffffffff, Part2: 1, Part3: 0xfffffff0},
		CompressionCodec: pb.CompressionCodec_GZIP,
		BackingStore:     "s3://bucket/a/",
		ModTime:          1700000000,
		PathPostfix:      "date=2024-01-01",
	}
	var signTTL = 90 * time.Second

	var shardSpec = pc.ShardSpec{
		Id: "shard/a",
		Sources: []pc.ShardSpec_Source{
			{Journal: "acmeCo/a", MinOffset: 100},
			{Journal: "acmeCo/b"},
		},
		RecoveryLogPrefix: "recovery/logs",
		HintPrefix:        "/hints",
		HintBackups:       2,
		MaxTxnDuration:    time.Second + 500*time.Millisecond,
		Disable:           true,
		HotStandbys:       1,
		LabelSet:          labels,
		DisableWaitForAck: true,
		RingBufferSize:    1024,
		ReadChannelSize:   2048,
	}
	var hints = recoverylog.FSMHints{
		Log: "recovery/logs/a",
		LiveNodes: []recoverylog.FnodeSegments{
			{Fnode: 12, Segments: []recoverylog.Segment{
				{Author: 0xffffffff, FirstSeqNo: 1, FirstOffset: 2, FirstChecksum: 3, LastSeqNo: 4, LastOffset: 5, Log: "recovery/logs/a"},
				{Author: 1, FirstSeqNo: 6},
			}},
			{Fnode: 99},
		},
		Properties: []recoverylog.Property{{Path: "/IDENTITY", Content: "abc\n"}},
	}
	var checkpoint = pc.Checkpoint{
		Sources: map[pb.Journal]pc.Checkpoint_Source{
			"zzz/b": {ReadThrough: 100, Producers: []pc.Checkpoint_Source_ProducerEntry{
				{Id: []byte{1, 2, 3, 4, 5, 6}, State: pc.Checkpoint_ProducerState{LastAck: 0xffffffffffffffff, Begin: -1}},
				{Id: []byte("abcdef")},
			}},
			"aaa/a": {},
			"mmm/c": {ReadThrough: 5},
		},
		AckIntents: map[pb.Journal][]byte{
			"ack/b": []byte("intent-b"),
			"ack/a": nil,
		},
	}
	var readThrough = map[pb.Journal]pb.Offset{"j/b": 2, "j/a": 1, "j/c": 0}

	return []message{
		// Broker messages.
		&pb.Label{},
		&pb.Label{Name: "a", Value: "b", Prefix: true},
		&pb.LabelSet{},
		&labels,
		&pb.LabelSelector{Include: labels},
		&journalSpec,
		&pb.JournalSpec{},
		&pb.JournalSpec{Name: "x", Flags: 7, Suspend: &pb.JournalSpec_Suspend{}},
		&pb.ProcessSpec{Id: pb.ProcessSpec_ID{Zone: "z", Suffix: "s"}, Endpoint: "http://e"},
		&pb.BrokerSpec{ProcessSpec: pb.ProcessSpec{Endpoint: "http://e"}, JournalLimit: 10, Exiting: true},
		&frag,
		&pb.ReadRequest{Header: &hdr, Journal: "j", Offset: -1, Block: true, DoNotProxy: true, MetadataOnly: true, EndOffset: 99, BeginModTime: 5, MinEtcdRevision: 7},
		&pb.ReadResponse{Status: pb.Status_OFFSET_NOT_YET_AVAILABLE, Header: &hdr, Offset: 1, WriteHead: 2, Fragment: &frag, FragmentUrl: "http://f", Content: []byte("hello\x00\xff\n")},
		&pb.ReadResponse{Status: pb.Status(999), Content: []byte{}},
		&pb.AppendRequest{Header: &hdr, Journal: "j", DoNotProxy: true, Offset: 5, CheckRegisters: &pb.LabelSelector{Exclude: labels}, UnionRegisters: &labels, SubtractRegisters: &pb.LabelSet{}, Suspend: pb.AppendRequest_SUSPEND_NOW, MinEtcdRevision: 3},
		&pb.AppendRequest{Content: bytes.Repeat([]byte("x"), 300)},
		&pb.AppendResponse{Status: pb.Status_OK, Header: hdr, Commit: &frag, Registers: &labels, TotalChunks: 5, DelayedChunks: 2, StoreHealthError: "err"},
		&pb.AppendResponse{},
		&pb.ReplicateRequest{Header: &hdr, Proposal: &frag, Registers: &labels, Acknowledge: true, DeprecatedJournal: "j", Content: []byte("c"), ContentDelta: 9},
		&pb.ReplicateResponse{Status: pb.Status_WRONG_ROUTE, Header: &hdr, Fragment: &frag, Registers: &labels},
		&pb.ListRequest{Selector: pb.LabelSelector{Include: labels}, Watch: true, WatchResume: &hdr},
		&pb.ListResponse{Header: hdr, Journals: []pb.ListResponse_Journal{{Spec: journalSpec, ModRevision: 4, Route: hdr.Route, CreateRevision: 2}, {}}},
		&pb.ApplyRequest{Changes: []pb.ApplyRequest_Change{{ExpectModRevision: 1, Upsert: &journalSpec}, {Delete: "j"}}},
		&pb.ApplyResponse{Status: pb.Status_ETCD_TRANSACTION_FAILED, Header: hdr},
		&pb.FragmentsRequest{Header: &hdr, Journal: "j", BeginModTime: 1, EndModTime: 2, NextPageToken: 3, PageLimit: 4, SignatureTTL: &signTTL, DoNotProxy: true},
		&pb.FragmentsResponse{Header: hdr, Fragments: []pb.FragmentsResponse__Fragment{{Spec: frag, SignedUrl: "http://s"}}, NextPageToken: 5},
		&pb.Route{Primary: -1},
		&hdr,
		&pb.FragmentStoreHealthRequest{FragmentStore: "s3://b/", CheckDelete: true, CheckDeletePrefix: "p/"},
		&pb.FragmentStoreHealthResponse{Status: pb.Status_FRAGMENT_STORE_UNHEALTHY, Header: hdr, StoreHealthError: "e"},

		// Consumer messages.
		&pc.ShardSpec{},
		&shardSpec,
		&pc.ShardSpec_Source{Journal: "j", MinOffset: -1},
		&pc.ConsumerSpec{ProcessSpec: pb.ProcessSpec{Id: pb.ProcessSpec_ID{Zone: "z", Suffix: "s"}, Endpoint: "http://e"}, ShardLimit: 10, Exiting: true},
		&pc.ReplicaStatus{Code: pc.ReplicaStatus_FAILED, Errors: []string{"one", "two"}},
		&pc.ReplicaStatus{Code: pc.ReplicaStatus_Code(42)},
		&pc.Checkpoint{},
		&checkpoint,
		&pc.ListRequest{Selector: pb.LabelSelector{Include: labels}, Extension: []byte("ext")},
		&pc.ListResponse{Status: pc.Status_SHARD_NOT_FOUND, Header: hdr, Shards: []pc.ListResponse_Shard{
			{Spec: shardSpec, ModRevision: 3, Route: hdr.Route, Status: []pc.ReplicaStatus{{Code: pc.ReplicaStatus_PRIMARY}, {}}, CreateRevision: 2},
			{},
		}, Extension: []byte{0}},
		&pc.ApplyRequest{Changes: []pc.ApplyRequest_Change{
			{ExpectModRevision: 1, Upsert: &shardSpec, PrimaryHints: &hints},
			{ExpectModRevision: -1, Delete: "shard/b"},
		}},
		&pc.ApplyResponse{Status: pc.Status_ETCD_TRANSACTION_FAILED, Header: hdr},
		&pc.StatRequest{Header: &hdr, Shard: "shard/a", ReadThrough: readThrough, Extension: []byte("x")},
		&pc.StatResponse{Status: pc.Status_OK, Header: hdr, ReadThrough: readThrough, PublishAt: map[pb.Journal]pb.Offset{"p/a": 7}},
		&pc.GetHintsRequest{Shard: "shard/a"},
		&pc.GetHintsResponse{Status: pc.Status_NOT_SHARD_PRIMARY, Header: hdr,
			PrimaryHints: pc.GetHintsResponse_ResponseHints{Hints: &hints},
			BackupHints:  []pc.GetHintsResponse_ResponseHints{{}, {Hints: &recoverylog.FSMHints{Log: "l"}}}},
		&pc.UnassignRequest{Shards: []pc.ShardID{"a", "b"}, OnlyFailed: true, DryRun: true},
		&pc.UnassignResponse{Status: pc.Status_SHARD_STOPPED, Shards: []pc.ShardID{"a"}},

		// Recovery log messages.
		&recoverylog.RecordedOp{},
		&recoverylog.RecordedOp{SeqNo: 1, Checksum: 0xfedcba98, Author: 0x12345678, FirstOffset: 10, LastOffset: 20, Log: "recovery/logs/a",
			Create: &recoverylog.RecordedOp_Create{Path: "/a/b"}},
		&recoverylog.RecordedOp{SeqNo: 2, Link: &recoverylog.RecordedOp_Link{Fnode: 3, Path: "/c"}, Unlink: &recoverylog.RecordedOp_Link{}},
		&recoverylog.RecordedOp{SeqNo: 3, Write: &recoverylog.RecordedOp_Write{Fnode: 3, Offset: 1 << 40, Length: 4096}},
		&recoverylog.RecordedOp{SeqNo: 4, Property: &recoverylog.Property{Path: "/p", Content: "c"}},
		&hints,
	}
}
