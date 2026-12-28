// The Go half of the recorder crate's tests. It plays back a recovery log into
// a directory and takes it over, as a reactor does. It then records a file of
// its own, exports its Recorder, and writes the exported state to stdout.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"os"
	"path/filepath"

	"github.com/estuary/flow/go/gazette/broker/client"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/consumer/recoverylog"
	mbp "github.com/estuary/flow/go/gazette/mainboilerplate"
)

func main() {
	var config mbp.ClientConfig
	flag.StringVar((*string)(&config.Address), "broker", "", "broker endpoint")
	flag.StringVar(&config.AuthKeys, "auth-keys", "", "broker auth keys")
	var dir = flag.String("dir", "", "directory to play back into")
	var log = flag.String("log", "", "recovery log to record, which may differ from that of the hints")
	flag.Parse()

	pb.RegisterGRPCDispatcher("local")
	var ctx = pb.WithDispatchDefault(context.Background())
	var ajc = client.NewAppendService(ctx, config.MustRoutedJournalClient(ctx))

	// Hints to play back are the protobuf content of stdin.
	var hints recoverylog.FSMHints
	b, err := io.ReadAll(os.Stdin)
	mbp.Must(err, "reading hints")
	mbp.Must(hints.Unmarshal(b), "decoding hints")

	var author = recoverylog.NewRandomAuthor()
	var player = recoverylog.NewPlayer()
	player.InjectHandoff(author)
	mbp.Must(player.Play(ctx, hints, *dir, ajc), "playing recovery log")

	var recorder = recoverylog.NewRecorder(pb.Journal(*log), player.Resolved.FSM, author, *dir, ajc)

	var path = filepath.Join(*dir, "from-go")
	_ = os.Remove(path) // Don't write to its other links, if any.
	mbp.Must(os.WriteFile(path, []byte("recorded by Go"), 0600), "writing file")
	recorder.RecordWriteAt(recorder.RecordCreate(path), []byte("recorded by Go"), 0)

	state, err := recorder.Export()
	mbp.Must(err, "exporting recorder")
	encoded, err := state.Hints.Marshal()
	mbp.Must(err, "encoding hints")
	fence, err := state.Fence.Marshal()
	mbp.Must(err, "encoding fence")

	mbp.Must(json.NewEncoder(os.Stdout).Encode(map[string]any{
		"hints":        toInts(encoded),
		"links":        state.Links,
		"nextSeqNo":    state.NextSeqNo,
		"nextChecksum": state.NextChecksum,
		"author":       state.Author,
		"fence":        toInts(fence),
		"writeHead":    state.WriteHead,
	}), "writing state")
}

// toInts maps to a JSON array of numbers, which is how serde reads bytes.
func toInts(b []byte) []int {
	var out = make([]int, len(b))
	for i := range b {
		out[i] = int(b[i])
	}
	return out
}
