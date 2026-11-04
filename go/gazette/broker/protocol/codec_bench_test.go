package protocol_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
)

type codecMessage interface {
	Marshal() ([]byte, error)
	Unmarshal([]byte) error
	Reset()
}

func benchHeader() pb.Header {
	return pb.Header{
		ProcessId: pb.ProcessSpec_ID{Zone: "us-central1-a", Suffix: "gazette-broker-7c9f8d-xk2lp"},
		Route: pb.Route{
			Members: []pb.ProcessSpec_ID{
				{Zone: "us-central1-a", Suffix: "gazette-broker-7c9f8d-xk2lp"},
				{Zone: "us-central1-b", Suffix: "gazette-broker-7c9f8d-q8wzn"},
				{Zone: "us-central1-c", Suffix: "gazette-broker-7c9f8d-m3vtr"},
			},
			Primary: 0,
			Endpoints: []pb.Endpoint{
				"http://10.0.1.17:8080", "http://10.0.2.33:8080", "http://10.0.3.9:8080",
			},
		},
		Etcd: pb.Header_Etcd{ClusterId: 0x1234, MemberId: 0x5678, Revision: 123456789, RaftTerm: 42},
	}
}

func benchSpec(i int) pb.JournalSpec {
	return pb.JournalSpec{
		Name:        pb.Journal(fmt.Sprintf("acmeCo/some/collection/pivot=%08d", i)),
		Replication: 3,
		LabelSet: pb.MustLabelSet(
			"app.gazette.dev/message-type", "json",
			"content-type", "application/x-ndjson",
			"estuary.dev/collection", "acmeCo/some/collection",
			"estuary.dev/key-begin", "00000000",
			"estuary.dev/key-end", "ffffffff",
		),
		Fragment: pb.JournalSpec_Fragment{
			Length:           1 << 29,
			CompressionCodec: pb.CompressionCodec_GZIP,
			Stores:           []pb.FragmentStore{"gs://acme-bucket/collection-data/"},
			RefreshInterval:  5 * time.Minute,
			FlushInterval:    24 * time.Hour,
		},
		Flags: pb.JournalSpec_O_RDWR,
	}
}

func benchFragment() pb.Fragment {
	return pb.Fragment{
		Journal:          "acmeCo/some/collection/pivot=00000000",
		Begin:            1 << 30,
		End:              1<<30 + 1<<20,
		Sum:              pb.SHA1Sum{Part1: 0x0123456789abcdef, Part2: 0xfedcba9876543210, Part3: 0xdeadbeef},
		CompressionCodec: pb.CompressionCodec_GZIP,
		BackingStore:     "gs://acme-bucket/collection-data/",
		ModTime:          1700000000,
	}
}

func BenchmarkCodec(b *testing.B) {
	var hdr = benchHeader()
	var frag = benchFragment()
	var labels = pb.MustLabelSet("estuary.dev/producer", "0123456789ab")
	var content = bytes.Repeat([]byte("0123456789abcdef"), 2048) // 32KiB.

	var list = &pb.ListResponse{Header: hdr}
	for i := 0; i != 100; i++ {
		list.Journals = append(list.Journals, pb.ListResponse_Journal{
			Spec: benchSpec(i), ModRevision: int64(i), Route: hdr.Route, CreateRevision: int64(i),
		})
	}
	var spec = benchSpec(0)

	var cases = []struct {
		name string
		msg  codecMessage
		new  func() codecMessage
	}{
		{"AppendRequest/content-32k", &pb.AppendRequest{Content: content},
			func() codecMessage { return new(pb.AppendRequest) }},
		{"AppendRequest/first", &pb.AppendRequest{Header: &hdr, Journal: frag.Journal, CheckRegisters: &pb.LabelSelector{Include: labels}},
			func() codecMessage { return new(pb.AppendRequest) }},
		{"ReplicateRequest/content-32k", &pb.ReplicateRequest{Content: content, ContentDelta: 1 << 20},
			func() codecMessage { return new(pb.ReplicateRequest) }},
		{"ReplicateRequest/proposal", &pb.ReplicateRequest{Header: &hdr, Proposal: &frag, Registers: &labels, Acknowledge: true},
			func() codecMessage { return new(pb.ReplicateRequest) }},
		{"ReadResponse/content-32k", &pb.ReadResponse{Offset: 1 << 30, Content: content},
			func() codecMessage { return new(pb.ReadResponse) }},
		{"ReadResponse/metadata", &pb.ReadResponse{Header: &hdr, Offset: 1 << 30, WriteHead: 1 << 31, Fragment: &frag},
			func() codecMessage { return new(pb.ReadResponse) }},
		{"JournalSpec", &spec,
			func() codecMessage { return new(pb.JournalSpec) }},
		{"ListResponse/100-journals", list,
			func() codecMessage { return new(pb.ListResponse) }},
	}

	for _, tc := range cases {
		var encoded, err = tc.msg.Marshal()
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/marshal", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))
			for b.Loop() {
				if _, err := tc.msg.Marshal(); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/unmarshal", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(encoded)))
			for b.Loop() {
				if err := tc.new().Unmarshal(encoded); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
