package mainboilerplate

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGatewayJSONRoundTrip(t *testing.T) {
	var j = NewGatewayJSON()

	var spec = pc.ShardSpec{
		Id:             "shard/a",
		Sources:        []pc.ShardSpec_Source{{Journal: "a/journal", MinOffset: 12}},
		MaxTxnDuration: 1500 * time.Millisecond,
		LabelSet:       pb.MustLabelSet("foo", "bar"),
	}
	var b, err = j.Marshal(&spec)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"id": "shard/a",
		"sources": [{"journal": "a/journal", "minOffset": "12"}],
		"recoveryLogPrefix": "", "hintPrefix": "", "hintBackups": 0,
		"maxTxnDuration": "1.500s", "minTxnDuration": "0s",
		"disable": false, "hotStandbys": 0,
		"labels": {"labels": [{"name": "foo", "value": "bar", "prefix": false}]},
		"disableWaitForAck": false, "ringBufferSize": 0, "readChannelSize": 0
	}`, string(b))

	var decoded pc.ShardSpec
	require.NoError(t, j.NewDecoder(bytes.NewReader(b)).Decode(&decoded))
	require.Equal(t, spec, decoded)

	// Unknown fields are ignored.
	require.NoError(t, j.Unmarshal([]byte(`{"id": "other", "unknown": 1}`), &decoded))
	require.Equal(t, pc.ShardSpec{Id: "other"}, decoded)
}

func TestGatewayJSONServesStreams(t *testing.T) {
	var mux = NewGatewayMux()
	require.NoError(t, pb.RegisterJournalHandlerClient(context.Background(), mux, listClient{
		responses: []*pb.ListResponse{
			{Journals: []pb.ListResponse_Journal{{Spec: pb.JournalSpec{Name: "a/journal"}}}},
		},
		err: status.Error(codes.Unavailable, "boom"),
	}))

	var rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/journals/list",
		bytes.NewReader([]byte(`{"selector": {"include": {"labels": [{"name": "foo", "value": "bar"}]}}}`))))

	var lines = bytes.Split(bytes.TrimSpace(rec.Body.Bytes()), []byte("\n"))
	require.Len(t, lines, 2)
	require.Contains(t, string(lines[0]), `"result"`)
	require.Contains(t, string(lines[0]), `"a/journal"`)
	require.JSONEq(t, `{"error": {"grpcCode": 14, "httpCode": 503, "message": "boom", "httpStatus": "Service Unavailable", "details": []}}`,
		string(lines[1]))
}

// listClient serves fixed List responses, followed by an error.
type listClient struct {
	pb.JournalClient
	responses []*pb.ListResponse
	err       error
}

func (c listClient) List(ctx context.Context, req *pb.ListRequest, _ ...grpc.CallOption) (pb.Journal_ListClient, error) {
	if len(req.Selector.Include.Labels) != 1 {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected request %s", req)
	}
	return &listStream{responses: c.responses, err: c.err}, nil
}

type listStream struct {
	grpc.ClientStream
	responses []*pb.ListResponse
	err       error
}

func (s *listStream) Recv() (*pb.ListResponse, error) {
	if len(s.responses) == 0 {
		return nil, s.err
	}
	var r = s.responses[0]
	s.responses = s.responses[1:]
	return r, nil
}

func (s *listStream) Header() (metadata.MD, error) { return nil, nil }
func (s *listStream) Trailer() metadata.MD         { return nil }
