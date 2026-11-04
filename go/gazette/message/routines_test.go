package message

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/labels"
	"github.com/stretchr/testify/require"
)

func TestFramingDetermination(t *testing.T) {
	var _, err = FramingByContentType(labels.ContentType_JSONLines)
	require.NoError(t, err)
	_, err = FramingByContentType(labels.ContentType_ProtoFixed)
	require.NoError(t, err)

	_, err = FramingByContentType(labels.ContentType_RecoveryLog) // Not a valid message framing.
	require.EqualError(t, err, `unrecognized `+labels.ContentType+` (`+labels.ContentType_RecoveryLog+`)`)
}

func TestLineUnpackingCases(t *testing.T) {
	const bsize = 16
	var buf = bytes.NewBufferString("a line\n" + strings.Repeat("x", bsize*3/2) + "\nextra")
	var br = bufio.NewReaderSize(buf, bsize)

	var p, _ = br.Peek(1)

	// Case 1: line fits in buffer.
	var line, err = UnpackLine(br)
	require.NoError(t, err)
	require.Equal(t, cap(p), cap(line)) // |line| references internal buffer.

	// Case 2: line doesn't fit in buffer.
	line, err = UnpackLine(br)
	require.NoError(t, err)
	require.Equal(t, strings.Repeat("x", bsize*3/2)+"\n", string(line))
	require.NotEqual(t, cap(p), cap(line)) // |line| *does not* reference internal buffer.

	// Case 3: EOF without newline and read content is mapped to ErrUnexpectedEOF.
	line, err = UnpackLine(br)
	require.Equal(t, io.ErrUnexpectedEOF, err)
	require.Equal(t, "extra", string(line))

	// Case 4: EOF without any read content is passed through.
	line, err = UnpackLine(br)
	require.Equal(t, io.EOF, err)
	require.Equal(t, "", string(line))
}

func buildPartitionsFuncFixture(count int) PartitionsFunc {
	var parts = new(pb.ListResponse)
	for i := 0; i != count; i++ {
		parts.Journals = append(parts.Journals, &pb.ListResponse_Journal{
			Spec: &pb.JournalSpec{
				Name:     pb.Journal(fmt.Sprintf("a/topic/part-%03d", i)),
				LabelSet: *pb.MustLabelSet(labels.ContentType, labels.ContentType_JSONLines),
			},
		})
	}
	return func() *pb.ListResponse { return parts }
}

func TestRandomMapping(t *testing.T) {
	var parts = buildPartitionsFuncFixture(100)
	var mapping = RandomMapping(parts)
	var results = make(map[pb.Journal]struct{})

	for i := 0; i != 101; i++ {
		var j, ct, err = mapping(&testMsg{Str: "foobar"})
		require.NoError(t, err)
		require.Equal(t, labels.ContentType_JSONLines, ct)
		results[j] = struct{}{}
	}
	// Probabilistic test; chance of failure is 1e-200.
	require.True(t, len(results) > 1)
}

func TestModuloMappingRegressionFixtures(t *testing.T) {
	var parts = buildPartitionsFuncFixture(443) // Prime number.
	var mappingKey = func(msg Mappable, w io.Writer) { _, _ = w.Write([]byte(msg.(*testMsg).Str)) }
	var mapping = ModuloMapping(mappingKey, parts)

	// Expect distributed and *stable* routing across partitions.
	for key, expectedPartition := range map[string]int{
		"It always":               119,
		"seems":                   54,
		"impossible":              308,
		"until":                   97,
		"it is done.":             179,
		"- Nelson Mandela":        437,
		"Shall I compare":         84,
		"thee to":                 300,
		"a summer's day?":         214,
		"Thou art more":           135,
		"lovely and more":         118,
		"temperate - Shakespeare": 228,
	} {
		var j, ct, err = mapping(&testMsg{Str: key})
		require.NoError(t, err)
		require.Equal(t, labels.ContentType_JSONLines, ct)
		require.Equal(t, fmt.Sprintf("%s-a/topic/part-%03d", key, expectedPartition), key+"-"+j.String())
	}
}

func TestRendezvousMappingRegressionFixtures(t *testing.T) {
	var mappingKey = func(msg Mappable, w io.Writer) { _, _ = w.Write([]byte(msg.(*testMsg).Str)) }

	var verify = func(mapping MappingFunc) {
		for key, expectedPartition := range map[string]int{
			"It always":               21,
			"seems":                   179,
			"impossible":              50,
			"until":                   13,
			"it is done.":             337,
			"- Nelson Mandela":        29,
			"Shall I compare":         110,
			"thee to":                 395,
			"a summer's day?":         192,
			"Thou art more":           394,
			"lovely and more":         344,
			"temperate - Shakespeare": 75,
		} {
			var j, ct, err = mapping(&testMsg{Str: key})
			require.NoError(t, err)
			require.Equal(t, labels.ContentType_JSONLines, ct)
			require.Equal(t, fmt.Sprintf("%s-a/topic/part-%03d", key, expectedPartition), key+"-"+j.String())
		}
	}
	// Rendezvous hashing minimizes re-assignments which should occur due to
	// altered partition counts. Expect our fixture happens to be stable despite
	// modest changes to total partitions.
	verify(RendezvousMapping(mappingKey, buildPartitionsFuncFixture(400)))
	verify(RendezvousMapping(mappingKey, buildPartitionsFuncFixture(500)))
}
