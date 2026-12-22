package gazctlcmd

import (
	"testing"
	"time"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/stretchr/testify/require"
)

func TestPrunableFragments(t *testing.T) {
	var fragments = []pb.FragmentsResponse__Fragment{
		{Spec: pb.Fragment{Begin: 0, End: 4, ModTime: 10}},
		{Spec: pb.Fragment{Begin: 4, End: 8, ModTime: 60}},
		{Spec: pb.Fragment{Begin: 8, End: 12, ModTime: 90}},
		{Spec: pb.Fragment{Begin: 12, End: 16, ModTime: 0}},
	}
	var spec = pb.JournalSpec{LabelSet: pb.MustLabelSet("boundary", "04", "within", "0b", "unpersisted", "0c")}

	for _, tc := range []struct {
		floorLabel string
		retention  time.Duration
		expectEnds []pb.Offset
	}{
		{"", 50 * time.Second, []pb.Offset{4}},
		{"", 0, nil},
		{"boundary", 0, []pb.Offset{4}},
		{"within", 0, []pb.Offset{4, 8}},
		{"unpersisted", 0, nil},
	} {
		spec.Fragment.Retention = tc.retention
		var cmd = cmdJournalsPrune{FloorLabel: tc.floorLabel}

		var ends []pb.Offset
		for _, f := range cmd.prunableFragments(spec, fragments, time.Unix(100, 0), new(journalsPruneMetrics)) {
			ends = append(ends, f.End)
		}
		require.Equal(t, tc.expectEnds, ends, "%+v", tc)
	}
}
