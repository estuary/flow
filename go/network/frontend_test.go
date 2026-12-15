package network

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/labels"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// serveConnErr is the best-effort error path taken by connections that never
// reach the HTTP handler: a raw-address probe with no matching SNI (exactly
// what a security scanner hits) is answered here, not through serveConnHTTP.
// These responses must still carry the HSTS header, so exercise the real
// method and parse the bytes it writes to the connection.
func TestServeConnErrSetsHSTS(t *testing.T) {
	// The 404 (no matching SNI) and 503 (shard dial failure) paths are served
	// over TLS; 421 is served over the raw connection. All flow through here.
	for _, status := range []int{http.StatusNotFound, http.StatusServiceUnavailable, http.StatusMisdirectedRequest} {
		var server, client = net.Pipe()

		go (&Frontend{}).serveConnErr(server, status, "an error occurred\n")

		var resp, err = http.ReadResponse(bufio.NewReader(client), nil)
		if err != nil {
			t.Fatalf("status %d: reading response: %v", status, err)
		}
		// Drain the body so serveConnErr's Write completes and it closes `server`.
		var body, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if got := resp.Header.Get("Strict-Transport-Security"); got != hstsHeaderValue {
			t.Errorf("status %d: HSTS header = %q, want %q", status, got, hstsHeaderValue)
		}
		if resp.StatusCode != status {
			t.Errorf("status code = %d, want %d", resp.StatusCode, status)
		}
		if string(body) != "an error occurred\n" {
			t.Errorf("status %d: body = %q, want the error text", status, body)
		}
	}
}

// Connect to a served Frontend with a hostname that two tasks share. Connections are refused without disclosing either task, and resolve
// once the hostname again identifies a single task.
func TestFrontendRefusesSharedHostname(t *testing.T) {
	var spec = func(id, task string) pc.ShardSpec {
		return pc.ShardSpec{
			Id: pc.ShardID(id),
			LabelSet: pb.MustLabelSet(
				labels.ExposePort, "8080",
				labels.Hostname, "shared",
				labels.TaskName, task,
			),
		}
	}
	var one = spec("capture/acmeCo/one/0000000000000001/00000000-00000000", "acmeCo/one")
	var two = spec("capture/acmeCo/two/0000000000000002/00000000-00000000", "acmeCo/two")
	var shards = &fakeShardClient{specs: []pc.ShardSpec{one, two}}

	// Borrow the self-signed certificate of an httptest.Server.
	var certs = httptest.NewTLSServer(http.NotFoundHandler())
	defer certs.Close()

	var raw, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var tap = NewTap()
	_, err = tap.Wrap(raw, &tls.Config{Certificates: certs.TLS.Certificates})
	require.NoError(t, err)
	defer tap.Close()

	frontend, err := NewFrontend(tap, "reactor.example", nil, nil, nil, shards, nil)
	require.NoError(t, err)
	go frontend.Serve(context.Background())

	var get = func() (int, string) {
		var conn, err = tls.Dial("tcp", raw.Addr().String(), &tls.Config{
			ServerName:         "shared-8080.reactor.example",
			InsecureSkipVerify: true,
		})
		require.NoError(t, err)
		defer conn.Close()

		// A refused connection is sent its error without awaiting a request.
		_, _ = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: shared-8080.reactor.example\r\nConnection: close\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		require.NoError(t, err)
		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(body)
	}

	var refusals = handshakeCounter.WithLabelValues("ErrAmbiguous")
	var before = testutil.ToFloat64(refusals)

	var status, body = get()
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, "Failed to match the connection to a task:\n\tthe requested subdomain does not identify a single task\n", body)
	require.Equal(t, before+1, testutil.ToFloat64(refusals))
	require.Zero(t, frontend.sniCache.Len())

	// A client which doesn't support HTTP/1.1 fails its handshake, which is also counted.
	_, err = tls.Dial("tcp", raw.Addr().String(), &tls.Config{
		ServerName:         "shared-8080.reactor.example",
		InsecureSkipVerify: true,
		NextProtos:         []string{"h2"},
	})
	require.Error(t, err)
	require.Eventually(t, func() bool { return testutil.ToFloat64(refusals) == before+2 }, 5*time.Second, time.Millisecond)

	// The refusal wasn't cached: `one` is resolved, and its private port requires authorization.
	shards.specs = []pc.ShardSpec{one}
	status, body = get()
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, "missing authorization\n", body)
	require.Equal(t, before+2, testutil.ToFloat64(refusals))
	require.Equal(t, 1, frontend.sniCache.Len())
}
