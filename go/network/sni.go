package network

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/labels"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// Parsed portions of the TLS ServerName which are used to map to a shard.
type parsedSNI struct {
	hostname    string
	port        string
	keyBegin    string
	rClockBegin string
}

// Resolved task shard metadata which allow us to complete TLS handshake.
type resolvedSNI struct {
	portIsPublic  bool
	portProtocol  string
	shardIDPrefix string
	taskName      string
}

// parseSNI parses a `target` into a parsedSNI.
// We accept two forms of targets:
// * d7f4a9d02b48c1a-6789 (hostname and port)
// * d7f4a9d02b48c1a-00000000-80000000-6789 (hostname, key begin, r-clock begin, and port).
func parseSNI(target string) (parsedSNI, error) {
	var parts = strings.Split(target, "-")
	var hostname, port, keyBegin, rClockBegin string

	if len(parts) == 2 {
		hostname = parts[0]
		port = parts[1]
	} else if len(parts) == 4 {
		hostname = parts[0]
		keyBegin = parts[1]
		rClockBegin = parts[2]
		port = parts[3]

		if keyBegin == "" {
			return parsedSNI{}, fmt.Errorf("keyBegin is empty")
		} else if rClockBegin == "" {
			return parsedSNI{}, fmt.Errorf("rClockBegin is empty")
		}
	} else {
		return parsedSNI{}, fmt.Errorf("expected two or four subdomain components, not %d", len(parts))
	}

	if hostname == "" {
		return parsedSNI{}, fmt.Errorf("hostname is empty")
	}

	var _, err = strconv.ParseUint(port, 10, 16)
	if err != nil {
		return parsedSNI{}, fmt.Errorf("failed to parse subdomain port number: %w", err)
	}

	return parsedSNI{
		hostname:    hostname,
		port:        port,
		keyBegin:    keyBegin,
		rClockBegin: rClockBegin,
	}, nil
}

func (p parsedSNI) String() string {
	if p.keyBegin == "" {
		return fmt.Sprintf("%s-%s", p.hostname, p.port)
	} else {
		return fmt.Sprintf("%s-%s-%s-%s", p.hostname, p.keyBegin, p.rClockBegin, p.port)
	}
}

// ambiguousHostnameError is returned when shards of more than one task have the
// requested hostname, and we cannot know which task the client intends.
type ambiguousHostnameError struct {
	tasks []string // Names of two such tasks. There may be more.
}

// Error is served to unauthenticated clients, and must not disclose task names.
func (e *ambiguousHostnameError) Error() string {
	return "the requested subdomain does not identify a single task"
}

// shardLabels are the labels which a shard must have to match `p`.
func (p parsedSNI) shardLabels() pb.LabelSet {
	// Don't use MustLabelSet, which panics if a value isn't a valid label.
	// These values are sent by clients.
	var set pb.LabelSet
	set.SetValue(labels.ExposePort, p.port)
	set.SetValue(labels.Hostname, p.hostname)

	if p.keyBegin != "" {
		set.SetValue(labels.KeyBegin, p.keyBegin)
	}
	if p.rClockBegin != "" {
		set.SetValue(labels.RClockBegin, p.rClockBegin)
	}
	return set
}

// resolveSNI resolves `parsed` given all `shards` having its hostname.
// The hostname must identify exactly one task, regardless of the ports and
// shard ranges which the tasks sharing it happen to have.
func resolveSNI(parsed parsedSNI, shards []pc.ListResponse_Shard) (resolvedSNI, error) {
	var selector = pb.LabelSelector{Include: parsed.shardLabels()}
	var shard *pc.ShardSpec // First shard matching `parsed`.

	for i := range shards {
		var spec = &shards[i].Spec
		var first = shards[0].Spec.LabelSet.ValueOf(labels.TaskName)
		var task = spec.LabelSet.ValueOf(labels.TaskName)

		if task != first {
			return resolvedSNI{}, &ambiguousHostnameError{tasks: []string{first, task}}
		}
		if shard == nil && selector.Matches(spec.LabelSet) {
			shard = spec
		}
	}
	if shard == nil {
		return resolvedSNI{}, errors.New("the requested subdomain does not match a known task and port combination")
	}

	var shardIDPrefix = shard.Id.String()

	// Strip final Shard ID suffix, like `00000000-00000000`.
	if ind := strings.LastIndexByte(shardIDPrefix, '/'); ind != -1 {
		shardIDPrefix = shardIDPrefix[:ind]
	}
	// Strip embedded creation publication ID, like `0123457890abcdef`.
	// If we didn't do this, resetting a task would break our resolution
	// index cache.
	if ind := strings.LastIndexByte(shardIDPrefix, '/'); ind != -1 {
		shardIDPrefix = shardIDPrefix[:ind+1] // Retain trailing '/'.
	}

	var portProtocol = shard.LabelSet.ValueOf(labels.PortProtoPrefix + parsed.port)
	var portIsPublic = shard.LabelSet.ValueOf(labels.PortPublicPrefix+parsed.port) == "true"

	// HTTP/1.1 is the only protocol which we reverse proxy. It's the assumed
	// protocol if none is specified, and is required if the port is private.
	if portProtocol == "" || !portIsPublic {
		portProtocol = protoHTTP11
	}

	return resolvedSNI{
		shardIDPrefix: shardIDPrefix,
		portProtocol:  portProtocol,
		portIsPublic:  portIsPublic,
		taskName:      shard.LabelSet.ValueOf(labels.TaskName),
	}, nil
}

func listShards(ctx context.Context, shards pc.ShardClient, include pb.LabelSet) ([]pc.ListResponse_Shard, error) {
	var resp, err = shards.List(
		pb.WithDispatchDefault(ctx),
		&pc.ListRequest{
			Selector: pb.LabelSelector{Include: include},
		},
	)
	if err == nil && resp.Status != pc.Status_OK {
		err = errors.New(resp.Status.String())
	}
	if err != nil {
		return nil, pf.UnwrapGRPCError(err)
	}

	return resp.Shards, nil
}

const (
	protoHTTP11 = "http/1.1"
	protoHTTP2  = "h2"
)
