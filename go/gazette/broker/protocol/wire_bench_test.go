package protocol_test

import (
	"bytes"
	"testing"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"google.golang.org/protobuf/proto"
)

// Splits the cost of generated Marshal into conversion vs canonical encoding.
func BenchmarkWireSplit(b *testing.B) {
	var hdr = benchHeader()
	var frag = benchFragment()
	var spec = benchSpec(0)
	var content = bytes.Repeat([]byte("0123456789abcdef"), 2048)

	var meta = &pb.ReadResponse{Header: &hdr, Offset: 1 << 30, WriteHead: 1 << 31, Fragment: &frag}
	var chunk = &pb.AppendRequest{Content: content}

	b.Run("ReadResponse/metadata/to-wire", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = meta.ToWire()
		}
	})
	var metaWire = meta.ToWire()
	b.Run("ReadResponse/metadata/canonical-marshal", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = proto.Marshal(metaWire)
		}
	})
	b.Run("JournalSpec/to-wire", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = spec.ToWire()
		}
	})
	var specWire = spec.ToWire()
	b.Run("JournalSpec/canonical-marshal", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = proto.Marshal(specWire)
		}
	})
	var chunkWire = chunk.ToWire()
	b.Run("AppendRequest/content-32k/canonical-marshal", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = proto.Marshal(chunkWire)
		}
	})
}
