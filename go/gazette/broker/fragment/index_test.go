package fragment

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/broker/stores"
	"github.com/stretchr/testify/require"
)

func TestSimpleRemoteAndLocalQueries(t *testing.T) {
	var ind = NewIndex(context.Background())

	var set = buildSet(t, 100, 150, 150, 200, 200, 250)
	ind.ReplaceRemote(set[:2])

	var resp, file, err = ind.Query(context.Background(), &pb.ReadRequest{Offset: 110, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    110,
		WriteHead: 200,
		Fragment:  &pb.Fragment{Begin: 100, End: 150},
	}, resp)
	require.Nil(t, file)
	require.NoError(t, err)

	// Add a local fragment with backing file. Expect we can query it.
	set[2].File = os.Stdin
	ind.SpoolCommit(set[2])

	resp, file, err = ind.Query(context.Background(), &pb.ReadRequest{Offset: 210, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    210,
		WriteHead: 250,
		Fragment:  &pb.Fragment{Begin: 200, End: 250},
	}, resp)
	require.Equal(t, os.Stdin, file)
	require.NoError(t, err)
}

func TestRemoteReplacesLocal(t *testing.T) {
	var ind = NewIndex(context.Background())
	var _, ok = ind.First()
	require.False(t, ok)

	var set = buildSet(t, 100, 200)
	set[0].File = os.Stdin
	ind.SpoolCommit(set[0])

	// Precondition: local fragment is queryable.
	var resp, file, err = ind.Query(context.Background(), &pb.ReadRequest{Offset: 110, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    110,
		WriteHead: 200,
		Fragment:  &pb.Fragment{Begin: 100, End: 200},
	}, resp)
	require.Equal(t, os.Stdin, file)
	require.NoError(t, err)

	// Update remote to cover the same span with more fragments. CoverSet seeks to
	// return the longest overlapping fragment, but as we've removed local
	// fragments covered by remote ones, we should see remote fragments only.
	set = buildSet(t, 100, 150, 150, 200)
	ind.ReplaceRemote(set)

	first, ok := ind.First()
	require.True(t, ok)
	require.Equal(t, set[0].Fragment, first)

	resp, file, err = ind.Query(context.Background(), &pb.ReadRequest{Offset: 110, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    110,
		WriteHead: 200,
		Fragment:  &pb.Fragment{Begin: 100, End: 150},
	}, resp)
	require.Nil(t, file)
	require.NoError(t, err)
}

func TestQueryAtHead(t *testing.T) {
	var ind = NewIndex(context.Background())
	ind.SpoolCommit(buildSet(t, 100, 200)[0])

	var req = &pb.ReadRequest{Offset: -1}
	var resp, _, err = ind.Query(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, pb.Status_INDEX_NOT_YET_LOADED, resp.Status)
	require.Equal(t, int64(-1), resp.Offset)

	ind.ReplaceRemote(CoverSet{})
	resp, _, err = ind.Query(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, &pb.ReadResponse{
		Status:    pb.Status_OFFSET_NOT_YET_AVAILABLE,
		Offset:    200,
		WriteHead: 200,
	}, resp)

	go ind.SpoolCommit(buildSet(t, 200, 250)[0])

	resp, _, err = ind.Query(context.Background(), &pb.ReadRequest{Offset: 200, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    200,
		WriteHead: 250,
		Fragment:  &pb.Fragment{Begin: 200, End: 250},
	}, resp)
	require.NoError(t, err)
}

func TestQueryAtMissingByteZero(t *testing.T) {
	var ind = NewIndex(context.Background())
	var now = time.Now().Unix()

	// Establish local fragment fixtures.
	var set = buildSet(t, 100, 200, 200, 300)
	ind.ReplaceRemote(CoverSet{})
	ind.SpoolCommit(set[0])

	// A read from byte zero cannot proceed.
	var resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 0, Block: false})
	require.Equal(t, pb.Status_OFFSET_NOT_YET_AVAILABLE, resp.Status)

	// Set ModTime, marking the fragment as very recently persisted.
	// A read from byte zero now skips forward.
	set[0].ModTime = now
	ind.ReplaceRemote(set)

	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 0, Block: false})
	require.Equal(t, &pb.ReadResponse{
		Offset:    100,
		WriteHead: 300,
		Fragment:  &pb.Fragment{Begin: 100, End: 200, ModTime: now},
	}, resp)
}

func TestQueryAtMissingMiddle(t *testing.T) {
	var ind = NewIndex(context.Background())
	var baseTime = time.Unix(1500000000, 0)

	// Fix |timeNow| to |baseTime|.
	defer func() { timeNow = time.Now }()
	timeNow = func() time.Time { return baseTime }

	// Establish fixture with zero'd Fragment ModTimes.
	var set = buildSet(t, 100, 200, 300, 400)
	ind.SpoolCommit(set[0])
	ind.SpoolCommit(set[1])

	var resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 110, Block: false})
	require.Equal(t, pb.Status_OK, resp.Status)
	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 210, Block: false})
	require.Equal(t, pb.Status_INDEX_NOT_YET_LOADED, resp.Status)
	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 310, Block: false})
	require.Equal(t, pb.Status_OK, resp.Status)

	set[0].ModTime, set[1].ModTime = baseTime.Unix(), baseTime.Unix()
	ind.ReplaceRemote(set)

	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 210, Block: false})
	require.Equal(t, pb.Status_OFFSET_NOT_YET_AVAILABLE, resp.Status)

	// Perform a blocking query, and arrange for a satisfying Fragment to be added.
	// Expect it's returned.
	go ind.SpoolCommit(buildSet(t, 200, 250)[0])

	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 210, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    210,
		WriteHead: 400,
		Fragment:  &pb.Fragment{Begin: 200, End: 250},
	}, resp)

	// Perform a blocking query at the present time, and asynchronously tick
	// time forward and wake the read with an unrelated Fragment update (eg,
	// due to a local commit or remote store refresh). Expect the returned read
	// jumps forward to the next Fragment.
	go func() {
		ind.mu.Lock() // Synchronize |timeNow| access with Query.
		timeNow = func() time.Time { return baseTime.Add(OffsetJumpAgeThreshold + time.Second) }
		ind.mu.Unlock()
		ind.SpoolCommit(buildSet(t, 0, 1)[0]) // Wake query, if it's blocked.
	}()

	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 250, Block: true})
	require.Equal(t, &pb.ReadResponse{
		Offset:    300,
		WriteHead: 400,
		Fragment:  &pb.Fragment{Begin: 300, End: 400, ModTime: baseTime.Unix()},
	}, resp)

	// As the time horizon has been reached, non-blocking reads also offset jump immediately.
	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 250, Block: false})
	require.Equal(t, pb.Status_OK, resp.Status)
}

func TestSkipScanKeepsStoresAndWakesQueries(t *testing.T) {
	stores.RegisterProviders(map[string]stores.Constructor{
		"s3": func(ep *url.URL) (stores.Store, error) { return stores.NewMemoryStore(ep), nil },
	})
	var fs = []pb.FragmentStore{"s3://one/", "s3://two/"}
	for _, f := range fs {
		stores.Get(f)
	}
	require.Equal(t, 0, stores.Sweep()) // Clear marks set on creation.

	var ind = NewIndex(context.Background())
	var condCh = ind.condCh // Blocked queries wait on this.
	ind.SkipScan(fs)

	select {
	case <-condCh:
	default:
		t.Fatal("SkipScan didn't wake blocked queries")
	}
	require.Equal(t, 0, stores.Sweep()) // SkipScan marked both stores.
	require.Equal(t, 2, stores.Sweep()) // Unmarked since, so swept.
}

func TestQueryWithBeginModTimeConstraint(t *testing.T) {
	const beginTime int64 = 1500000000

	var set = buildSet(t, 100, 200, 200, 300, 300, 400, 400, 500, 500, 600)
	set[0].ModTime = beginTime - 10  // 100-200 not matched.
	set[1].ModTime = beginTime       // 200-300 matched
	set[2].ModTime = beginTime - 1   // 300-400 not matched.
	set[3].ModTime = beginTime + 100 // 400-500 matched.

	var ind = NewIndex(context.Background())
	ind.ReplaceRemote(set[:4])
	ind.SpoolCommit(set[4]) // 500-600 has no ModTime.

	for _, tc := range []struct {
		offset, ind int64
	}{
		{50, 1},
		{150, 1},
		{200, 1},
		{350, 3},
		{400, 3},
		{500, 4},
	} {
		var resp, _, _ = ind.Query(context.Background(),
			&pb.ReadRequest{Offset: tc.offset, BeginModTime: beginTime})
		require.Equal(t, &pb.ReadResponse{
			Offset:    set[tc.ind].Begin,
			WriteHead: 600,
			Fragment: &pb.Fragment{
				Begin:   set[tc.ind].Begin,
				End:     set[tc.ind].End,
				ModTime: set[tc.ind].ModTime,
			},
		}, resp)
	}
}

func TestBlockedContextCancelled(t *testing.T) {
	var indCtx, indCancel = context.WithCancel(context.Background())
	var reqCtx, reqCancel = context.WithCancel(context.Background())

	var ind = NewIndex(indCtx)
	ind.SpoolCommit(buildSet(t, 100, 200)[0])

	// Cancel the request context. Expect the query returns immediately.
	go reqCancel()

	var resp, _, err = ind.Query(reqCtx, &pb.ReadRequest{Offset: -1, Block: true})
	require.Nil(t, resp)
	require.Equal(t, context.Canceled, err)

	// Cancel the Index's context. Same deal.
	reqCtx = context.Background()
	go indCancel()

	resp, _, err = ind.Query(reqCtx, &pb.ReadRequest{Offset: -1, Block: true})
	require.Nil(t, resp)
	require.Equal(t, context.Canceled, err)
}

func TestWalkStoresAndURLSigning(t *testing.T) {
	stores.RegisterProviders(map[string]stores.Constructor{
		"s3": func(ep *url.URL) (stores.Store, error) {

			var ms = stores.NewMemoryStore(ep)

			switch ep.Host {
			case "one":
				ms.Content = map[string][]byte{
					"a/journal/0000000000000000-0000000000000111-0000000000000000000000000000000000000111":     {},
					"a/journal/0000000000000111-0000000000000222-0000000000000000000000000000000000000222.raw": {},
					"a/journal/0000000000000222-0000000000000255-0000000000000000000000000000000000000333.sz":  {}, // Covered.
				}
			case "two":
				ms.Content = map[string][]byte{
					"a/journal/0000000000000222-0000000000000333-0000000000000000000000000000000000000444.gz": {},
					"a/journal/0000000000000444-0000000000000555-0000000000000000000000000000000000000555.gz": {},
				}
			}
			return ms, nil
		},
	})

	var ctx = context.Background()
	var ind = NewIndex(ctx)
	var refresh RefreshState

	var spec = &pb.JournalSpec{Name: "a/journal"}
	spec.Fragment.Stores = []pb.FragmentStore{"s3://empty/", "s3://fallback/"}
	var set, err = refresh.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	require.Equal(t, CoverSet(nil), set)
	require.Zero(t, refresh.lastCheck[0], "always list the primary")

	// A new replica sees a late fallback write before the original replica rechecks it.
	var checked = refresh.lastCheck[1]
	var late = pb.Fragment{Journal: spec.Name, End: 1, CompressionCodec: pb.CompressionCodec_NONE}
	require.NoError(t, stores.Get("s3://fallback/").Put(ctx, late.ContentPath(), strings.NewReader("x"), 1, ""))
	stores.Sweep()
	set, err = refresh.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	require.Empty(t, set)
	require.Equal(t, checked, refresh.lastCheck[1])
	require.Zero(t, stores.Sweep(), "skipped stores must stay active")

	var replacement RefreshState
	set, err = replacement.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	require.Len(t, set, 1)

	refresh.lastCheck[1] = checked.Add(-pb.MaxRefreshInterval)
	set, err = refresh.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	require.Len(t, set, 1)
	require.Zero(t, refresh.lastCheck[1])

	// Gather fixture Fragments from "one" store.
	spec = &pb.JournalSpec{Name: "a/journal"}
	spec.Fragment.Stores = []pb.FragmentStore{"s3://one/", "s3://empty/", "s3://fallback/"}
	set, err = refresh.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	require.NotZero(t, refresh.lastCheck[1])
	require.Zero(t, refresh.lastCheck[2], "a fully covered secondary is still nonempty")
	ind.ReplaceRemote(set)

	// Expect first remote load has completed.
	<-ind.FirstRefreshCh()

	require.Len(t, ind.set, 3)
	var bo, eo, _ = ind.Summary()
	require.Equal(t, int64(0x0), bo)
	require.Equal(t, int64(0x255), eo)

	// Expect "one" provides Fragment 222-255.
	var resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 0x223})
	require.Equal(t, pb.Status_OK, resp.Status)
	require.Equal(t,
		"memory://one/a/journal/0000000000000222-0000000000000255-0000000000000000000000000000000000000333.sz",
		resp.FragmentUrl)

	spec = &pb.JournalSpec{Name: "a/journal"}
	spec.Fragment.Stores = []pb.FragmentStore{"s3://one/", "s3://two/", "s3://empty/"}
	set, err = refresh.WalkAllStores(ctx, spec)
	require.NoError(t, err)
	ind.ReplaceRemote(set)

	require.Len(t, ind.set, 4) // Combined Fragments are reflected.
	bo, eo, _ = ind.Summary()
	require.Equal(t, int64(0x0), bo)
	require.Equal(t, int64(0x555), eo)

	// Expect "two" now provides Fragment 222-333.
	resp, _, _ = ind.Query(context.Background(), &pb.ReadRequest{Offset: 0x223})
	require.Equal(t, pb.Status_OK, resp.Status)
	require.Equal(t,
		"memory://two/a/journal/0000000000000222-0000000000000333-0000000000000000000000000000000000000444.gz",
		resp.FragmentUrl)

	// An error in the last store invalidates the empty listing from this walk.
	spec = &pb.JournalSpec{Name: "a/journal"}
	spec.Fragment.Stores = []pb.FragmentStore{"s3://one/", "s3://empty/", "gs://unregistered/"}
	_, err = refresh.WalkAllStores(ctx, spec)
	require.Error(t, err)
	require.Zero(t, refresh.lastCheck[1])
}

func TestRefreshStateShouldSkipStoreListing(t *testing.T) {
	var checked = time.Unix(0, 0)
	var due = checked.Add(pb.MaxRefreshInterval)
	var refresh = RefreshState{lastCheck: []time.Time{{}, checked}}
	require.False(t, refresh.shouldSkipStoreListing(0, checked))
	require.True(t, refresh.shouldSkipStoreListing(1, checked.Add(5*time.Minute)))
	require.True(t, refresh.shouldSkipStoreListing(1, due.Add(-time.Nanosecond)))
	require.False(t, refresh.shouldSkipStoreListing(1, due))
}

func TestInspectCases(t *testing.T) {
	// Case: request context is cancelled before refresh.
	var ind = NewIndex(context.Background())
	var ctx, cancel = context.WithCancel(context.Background())
	cancel()

	require.Equal(t, context.Canceled, ind.Inspect(ctx, func(CoverSet) error {
		panic("not called")
	}))

	// Case: index context is cancelled before refresh.
	ctx, cancel = context.WithCancel(context.Background())
	ind = NewIndex(ctx)
	cancel()

	require.Equal(t, context.Canceled, ind.Inspect(ctx, func(CoverSet) error {
		panic("not called")
	}))

	// Case: index refreshes after call starts.
	var set = buildSet(t, 100, 150, 150, 200, 200, 250)
	ind = NewIndex(context.Background())
	go ind.ReplaceRemote(set)

	require.NoError(t, ind.Inspect(context.Background(), func(s CoverSet) error {
		require.Equal(t, set, s)
		return nil
	}))
}

func buildSet(t *testing.T, offsets ...int64) CoverSet {
	var set CoverSet
	var ok bool

	for i := 0; i < len(offsets); i += 2 {
		var frag = pb.Fragment{Begin: offsets[i], End: offsets[i+1]}

		if set, ok = set.Add(Fragment{Fragment: frag}); !ok {
			t.Fatalf("invalid offset @%d (%d, %d)", i, offsets[i], offsets[i+1])
		}
	}
	return set
}
