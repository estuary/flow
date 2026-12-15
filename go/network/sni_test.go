package network

import (
	"context"
	"fmt"
	"testing"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/labels"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func TestParseSNI(t *testing.T) {
	testCases := []struct {
		name      string
		input     string
		expect    parsedSNI
		expectErr string // Expected error string, empty if no error
	}{
		{
			name:  "valid two-part SNI",
			input: "hostname123-8080",
			expect: parsedSNI{
				hostname: "hostname123",
				port:     "8080",
			},
			expectErr: "",
		},
		{
			name:  "valid four-part SNI",
			input: "hostxyz-keybegin-rclockbegin-443",
			expect: parsedSNI{
				hostname:    "hostxyz",
				port:        "443",
				keyBegin:    "keybegin",
				rClockBegin: "rclockbegin",
			},
			expectErr: "",
		},
		{
			name:      "invalid SNI - too few parts",
			input:     "hostnameonly",
			expectErr: "expected two or four subdomain components, not 1",
		},
		{
			name:      "invalid SNI - too many parts",
			input:     "a-b-c-d-e",
			expectErr: "expected two or four subdomain components, not 5",
		},
		{
			name:      "invalid SNI - three parts",
			input:     "a-b-c",
			expectErr: "expected two or four subdomain components, not 3",
		},
		{
			name:      "invalid SNI - non-numeric port",
			input:     "hostname123-portabc",
			expectErr: "failed to parse subdomain port number",
		},
		{
			name:      "invalid SNI - non-numeric port in four-part",
			input:     "hostname123-key-rclock-portabc",
			expectErr: "failed to parse subdomain port number",
		},
		{
			name:      "invalid two-part SNI - empty hostname",
			input:     "-12345",
			expectErr: "hostname is empty",
		},
		{
			name:      "invalid four-part SNI - empty keyBegin",
			input:     "h---1",
			expectErr: "keyBegin is empty",
		},
		{
			name:      "invalid four-part SNI - empty hostname",
			input:     "-key1-rclock1-123",
			expectErr: "hostname is empty",
		},
		{
			name:      "invalid four-part SNI - empty rClockBegin",
			input:     "host1-key1--123",
			expectErr: "rClockBegin is empty",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := parseSNI(tc.input)

			if tc.expectErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.expectErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.expect, parsed)
				// Test round-tripping
				require.Equal(t, tc.input, parsed.String(), fmt.Sprintf("String() representation mismatch for input: %s", tc.input))
			}
		})
	}
}

func TestResolveSNIMapping(t *testing.T) {
	var (
		parsed = parsedSNI{
			hostname: "abcdefg",
			port:     "8080",
		}
		shard = pc.ShardSpec{
			Id: "capture/AcmeCo/My/Capture/source-http-ingest/0f05593ad1800023/00000000-00000000",
			LabelSet: pb.MustLabelSet(
				labels.ExposePort, "8080",
				labels.Hostname, "abcdefg",
				labels.PortProtoPrefix+"8080", "leet",
				labels.PortPublicPrefix+"8080", "true",
			),
		}
	)
	var resolved, err = resolveSNI(parsed, []pc.ListResponse_Shard{{Spec: shard}})
	require.NoError(t, err)
	require.Equal(t, resolvedSNI{
		shardIDPrefix: "capture/AcmeCo/My/Capture/source-http-ingest/",
		portProtocol:  "leet",
		portIsPublic:  true,
	}, resolved)
}

func TestResolveSNI(t *testing.T) {
	var shard = func(id, task, hostname, keyBegin string, ports ...string) pc.ListResponse_Shard {
		var set = pb.MustLabelSet(
			labels.Hostname, hostname,
			labels.KeyBegin, keyBegin,
			labels.RClockBegin, "00000000",
			labels.TaskName, task,
		)
		for _, port := range ports {
			set.AddValue(labels.ExposePort, port)
		}
		return pc.ListResponse_Shard{Spec: pc.ShardSpec{Id: pc.ShardID(id), LabelSet: set}}
	}
	var (
		one      = shard("capture/acmeCo/one/0000000000000001/00000000-00000000", "acmeCo/one", "shared", "00000000", "8080", "9090")
		oneSplit = shard("capture/acmeCo/one/0000000000000001/80000000-00000000", "acmeCo/one", "shared", "80000000", "8080", "9090")
		// The same task, after it was reset.
		oneReset = shard("capture/acmeCo/one/0000000000000002/00000000-00000000", "acmeCo/one", "shared", "00000000", "8080")
		// Tasks which share a hostname with `one`, with and without its port.
		two      = shard("capture/acmeCo/two/0000000000000003/00000000-00000000", "acmeCo/two", "shared", "00000000", "8080")
		twoPorts = shard("materialize/acmeCo/two/0000000000000003/80000000-00000000", "acmeCo/two", "shared", "80000000", "7070")
		noPorts  = shard("derivation/acmeCo/three/0000000000000004/00000000-00000000", "acmeCo/three", "shared", "00000000")
	)

	const noMatch = "the requested subdomain does not match a known task and port combination"
	const ambiguous = "the requested subdomain does not identify a single task"

	for _, tc := range []struct {
		name   string
		sni    string
		shards []pc.ListResponse_Shard
		err    string
		tasks  []string
	}{
		{"one shard", "shared-8080", []pc.ListResponse_Shard{one}, "", nil},
		{"shards of one task", "shared-9090", []pc.ListResponse_Shard{one, oneSplit}, "", nil},
		{"generations of one task", "shared-8080", []pc.ListResponse_Shard{one, oneReset}, "", nil},
		{"explicit shard", "shared-80000000-00000000-8080", []pc.ListResponse_Shard{one, oneSplit}, "", nil},
		{"no shards", "shared-8080", nil, noMatch, nil},
		{"invalid label value", "\xff {-8080", []pc.ListResponse_Shard{one}, noMatch, nil},
		{"unknown port", "shared-7070", []pc.ListResponse_Shard{one}, noMatch, nil},
		{"unknown explicit shard", "shared-80000000-00000000-8080", []pc.ListResponse_Shard{one}, noMatch, nil},
		{"two tasks with the port", "shared-8080", []pc.ListResponse_Shard{one, two}, ambiguous, []string{"acmeCo/one", "acmeCo/two"}},
		{"two tasks in the other order", "shared-8080", []pc.ListResponse_Shard{two, one}, ambiguous, []string{"acmeCo/two", "acmeCo/one"}},
		{"two tasks with different ports", "shared-8080", []pc.ListResponse_Shard{one, twoPorts}, ambiguous, []string{"acmeCo/one", "acmeCo/two"}},
		{"two tasks, one without ports", "shared-8080", []pc.ListResponse_Shard{one, noPorts}, ambiguous, []string{"acmeCo/one", "acmeCo/three"}},
		{"explicit shard of two tasks", "shared-00000000-00000000-8080", []pc.ListResponse_Shard{one, twoPorts}, ambiguous, []string{"acmeCo/one", "acmeCo/two"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var parsed, err = parseSNI(tc.sni)
			require.NoError(t, err)

			resolved, err := resolveSNI(parsed, tc.shards)
			if tc.err == "" {
				require.NoError(t, err)
				require.Equal(t, resolvedSNI{
					shardIDPrefix: "capture/acmeCo/one/",
					portProtocol:  protoHTTP11,
					taskName:      "acmeCo/one",
				}, resolved)
				return
			}
			require.EqualError(t, err, tc.err)
			require.Equal(t, resolvedSNI{}, resolved)

			var asAmbiguous *ambiguousHostnameError
			if tc.tasks == nil {
				require.NotErrorAs(t, err, &asAmbiguous)
			} else {
				require.ErrorAs(t, err, &asAmbiguous)
				require.Equal(t, tc.tasks, asAmbiguous.tasks)
			}
		})
	}
}

// fakeShardClient serves List from a fixed set of shard specs.
type fakeShardClient struct {
	pc.ShardClient
	specs []pc.ShardSpec
}

func (c *fakeShardClient) List(_ context.Context, req *pc.ListRequest, _ ...grpc.CallOption) (*pc.ListResponse, error) {
	var resp = &pc.ListResponse{Status: pc.Status_OK}

	for _, spec := range c.specs {
		if req.Selector.Matches(spec.LabelSetExt(pb.LabelSet{})) {
			resp.Shards = append(resp.Shards, pc.ListResponse_Shard{Spec: spec})
		}
	}
	return resp, nil
}
