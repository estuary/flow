package runtime

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/estuary/flow/go/bindings"
	"github.com/estuary/flow/go/flow"
	"github.com/estuary/flow/go/gazette/allocator"
	"github.com/estuary/flow/go/gazette/auth"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/consumer"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/gazette/consumer/recoverylog"
	"github.com/estuary/flow/go/gazette/mainboilerplate/runconsumer"
	"github.com/estuary/flow/go/gazette/message"
	"github.com/estuary/flow/go/labels"
	"github.com/estuary/flow/go/network"
	pcn "github.com/estuary/flow/go/protocols/connector"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/estuary/flow/go/protocols/ops"
	pr "github.com/estuary/flow/go/protocols/runtime"
	"github.com/estuary/flow/go/shuffle"
	"github.com/sirupsen/logrus"
)

// FlowConsumerConfig configures the Flow consumer application.
type FlowConsumerConfig struct {
	runconsumer.BaseConfig
	Flow struct {
		AllowLocal    bool        `long:"allow-local" env:"ALLOW_LOCAL" description:"Allow local connectors. True for local stacks, and false otherwise."`
		BuildsRoot    string      `long:"builds-root" required:"true" env:"BUILDS_ROOT" description:"Base URL for fetching Flow catalog builds"`
		AgentURL      pb.Endpoint `long:"agent-url" env:"AGENT_URL" description:"Base URL of the agent API"`
		DashboardURL  pb.Endpoint `long:"dashboard-url" env:"DASHBOARD_URL" description:"Base URL of the Estuary dashboard"`
		DataPlaneFQDN string      `long:"data-plane-fqdn" env:"DATA_PLANE_FQDN" description:"Fully-qualified domain name of the data-plane to which this reactor belongs"`
		Network       string      `long:"network" env:"NETWORK" description:"The Docker network that connector containers are given access to. Defaults to the bridge network"`
		ProxyRuntimes int         `long:"proxy-runtimes" default:"2" description:"Deprecated and ignored. Connectors are proxied through the connector.Connector service"`
		SidecarPort   uint16      `long:"sidecar-port" env:"SIDECAR_PORT" description:"Port of the runtime-sidecar co-located on every reactor machine (fleet-wide, fixed). Required when any task uses the runtime-v2 feature flag."`

		// TRANSITIONAL(flow-url-names): legacy names of AgentURL and DashboardURL.
		// runtime-next also reads FLOW_CONTROL_API from the environment.
		LegacyControlAPI pb.Endpoint `long:"control-api" env:"CONTROL_API" hidden:"true"`
		LegacyDashboard  pb.Endpoint `long:"dashboard" env:"DASHBOARD" hidden:"true"`
	} `group:"flow" namespace:"flow" env-namespace:"FLOW"`
}

// Execute delegates to runconsumer.Cmd.Execute.
func (c *FlowConsumerConfig) Execute(args []string) error {
	var app = &FlowConsumer{
		tap: network.NewTap(),
	}
	return runconsumer.Cmd{
		Cfg:          c,
		App:          app,
		WrapListener: app.tap.Wrap,
	}.Execute(args)
}

// SidecarEndpoint maps a reactor's `ProcessSpec.Endpoint` to the dial-able URL
// of the runtime-sidecar co-located with that reactor. The sidecar listens on a
// fixed fleet-wide port (--sidecar-port); we preserve the reactor URL's scheme
// (TLS choice mirrors the reactor) and substitute the host's port.
func (c *FlowConsumerConfig) SidecarEndpoint(reactor pb.Endpoint) (string, error) {
	if c.Flow.SidecarPort == 0 {
		return "", fmt.Errorf("--sidecar-port (or env SIDECAR_PORT) is required for runtime-v2 tasks")
	}
	var u = reactor.URL()
	u.Host = fmt.Sprintf("%s:%d", u.Hostname(), c.Flow.SidecarPort)
	return u.String(), nil
}

// Plane returns the data-plane context in which this FlowConsumerConfig is running.
func (c *FlowConsumerConfig) Plane() pr.Plane {
	// AllowLocal flag is only passed in allowed local contexts.
	if c.Flow.AllowLocal {
		return pr.Plane_LOCAL
	}

	// Determine if we're running in a public or private data-plane.
	// Today, we don't pass the data-plane name as a command-line argument,
	// so this is a hack, but a sound one. We're leveraging the fact that private
	// plans ALWAYS have an obfuscated FQDN built from a hex-encoded hash,
	// while public planes ALWAYS have a human-readable FQDN which encodes its hyphen
	// separated provider, region, and cluster number.
	// * `aws-eu-west-1-c1.dp.estuary-data.com` is public
	// * `f7002c61f85f2b5e.dp.estuary-data.com` is private
	//
	// The hash is formatted without zero-padding (see `create_data_plane`),
	// so ~1/16 of private planes have fewer than 16 hex chars.
	// We accept as few as 8. Fewer would require 8 leading zero nibbles,
	// which is far less likely than a short all-hex public name.

	if m, _ := regexp.Match("^[0-9a-f]{8,16}\\.", []byte(c.Flow.DataPlaneFQDN)); m {
		return pr.Plane_PRIVATE
	}
	return pr.Plane_PUBLIC
}

// FlowConsumer implements the Estuary Consumer.
type FlowConsumer struct {
	// Configuration of this FlowConsumer.
	config *FlowConsumerConfig
	// Running consumer.service.
	service *consumer.Service
	// Shared catalog builds.
	builds *flow.BuildService
	// timepoint that regulates shuffled reads of started shards.
	timepoint struct {
		Now *flow.Timepoint
		Mu  sync.Mutex
	}
	// opsContext to use when appending messages to ops collections.
	// It's important that we use a Context that's scoped to the life of the process,
	// rather than the lives of individual shards, so we don't lose logs.
	opsContext context.Context
	// Network listener tap.
	tap *network.Tap
	// This reactor's advertised gRPC endpoint.
	address pb.Endpoint
	// Singleton V2 task service backing `connectorProxyV2`. Its connectors are
	// named by their requests, so it hosts no task of its own.
	proxySvcV2 *bindings.TaskServiceV2
}

// localProcessSpec describes this reactor process: its allocator member ID and
// the endpoint peers dial it on. It's reported as
// `connector.Response.Started.process`, telling a caller which reactor its
// proxied connector landed on.
//
// The ID is read from `State.LocalKey` — `<root>/members/<zone>#<suffix>`, per
// `allocator.MemberKey` — rather than from the member's Etcd announcement,
// because this is also called during InitApplication, before the allocator has
// announced us.
func (f *FlowConsumer) localProcessSpec() *pb.ProcessSpec {
	var spec = &pb.ProcessSpec{Endpoint: f.address}
	var key = f.service.State.LocalKey

	if i := strings.LastIndex(key, allocator.MembersPrefix); i != -1 {
		var member = key[i+len(allocator.MembersPrefix):]
		if j := strings.Index(member, allocator.Sep); j != -1 {
			spec.Id = pb.ProcessSpec_ID{Zone: member[:j], Suffix: member[j+len(allocator.Sep):]}
		}
	}
	return spec
}

// application is the interface implemented by Flow shard task stores.
type application interface {
	consumer.Store
	shuffle.Store

	BeginTxn(consumer.Shard) error
	ConsumeMessage(consumer.Shard, message.Envelope, *message.Publisher) error
	FinalizeTxn(consumer.Shard, *message.Publisher) error
	FinishedTxn(consumer.Shard, consumer.OpFuture)

	StartReadingMessages(consumer.Shard, pc.Checkpoint, *flow.Timepoint, chan<- consumer.EnvelopeOrError)
	ReplayRange(_ consumer.Shard, _ pb.Journal, begin, end pb.Offset) message.Iterator
	ReadThrough(pb.Offsets) (pb.Offsets, error)

	// ProxyHook exposes a current Container, the network ports of the
	// current task spec, and an ops.Publisher for use by network.ProxyServer.
	ProxyHook() (*pr.Container, []*pf.NetworkPort, ops.Publisher)
}

var _ consumer.Application = (*FlowConsumer)(nil)
var _ consumer.BeginFinisher = (*FlowConsumer)(nil)
var _ consumer.MessageProducer = (*FlowConsumer)(nil)
var _ runconsumer.Application = (*FlowConsumer)(nil)

// NewStore selects an implementing Application for the shard, and returns a new instance.
func (f *FlowConsumer) NewStore(shard consumer.Shard, rec *recoverylog.Recorder) (consumer.Store, error) {
	var err = CompleteSplit(f.service, shard, rec)
	if err != nil {
		return nil, fmt.Errorf("completing shard split: %w", err)
	}

	// Note that the if/else blocks below are REQUIRED.
	// We cannot return a *Capture directly, because it may be nil but a
	// naive return would convert it into a non-nil consumer.Store holding
	// a dynamic instance of (*Capture)(nil).

	var taskType = shard.Spec().LabelSet.ValueOf(labels.TaskType)
	switch taskType {
	case ops.TaskType_capture.String():
		if useRuntimeV2(shard.Spec().LabelSet) {
			if c, err := newCaptureAppV2(f, shard, rec); err != nil {
				return nil, err
			} else {
				return c, nil
			}
		} else {
			if c, err := newCaptureApp(f, shard, rec); err != nil {
				return nil, err
			} else {
				return c, nil
			}
		}
	case ops.TaskType_derivation.String():
		if useRuntimeV2(shard.Spec().LabelSet) {
			if d, err := newDeriveAppV2(f, shard, rec); err != nil {
				return nil, err
			} else {
				return d, nil
			}
		} else {
			if d, err := newDeriveApp(f, shard, rec); err != nil {
				return nil, err
			} else {
				return d, nil
			}
		}
	case ops.TaskType_materialization.String():
		if useRuntimeV2(shard.Spec().LabelSet) {
			if m, err := newMaterializeAppV2(f, shard, rec); err != nil {
				return nil, err
			} else {
				return m, nil
			}
		} else {
			if m, err := newMaterializeApp(f, shard, rec); err != nil {
				return nil, err
			} else {
				return m, nil
			}
		}
	default:
		return nil, fmt.Errorf("don't know how to serve catalog task type %q", taskType)
	}
}

// runtimeV2Flag is the shard-label flag selecting the runtime-next (V2) path.
const runtimeV2Flag = labels.FlagPrefix + "enable-runtime-v2"

// useRuntimeV2 reports whether the shard's labels select the runtime-next path.
//
// Captures and materializations have ratcheted past opt-in: they run V2
// unless the flag is explicitly "false", which is now the only way to hold
// them on V1. Derivations remain opt-in, requiring an explicit "true".
func useRuntimeV2(set pf.LabelSet) bool {
	var flag = set.ValueOf(runtimeV2Flag)

	switch set.ValueOf(labels.TaskType) {
	case ops.TaskType_capture.String(), ops.TaskType_materialization.String():
		return flag != "false"
	}
	return flag == "true"
}

// NewMessage panics if called.
func (f *FlowConsumer) NewMessage(*pb.JournalSpec) (message.Message, error) {
	panic("NewMessage is never called")
}

// ConsumeMessage delegates to the Application.
func (f *FlowConsumer) ConsumeMessage(shard consumer.Shard, store consumer.Store, env message.Envelope, pub *message.Publisher) error {
	return store.(application).ConsumeMessage(shard, env, pub)
}

// FinalizeTxn delegates to the Application.
func (f *FlowConsumer) FinalizeTxn(shard consumer.Shard, store consumer.Store, pub *message.Publisher) error {
	return store.(application).FinalizeTxn(shard, pub)
}

// BeginTxn delegates to the Application.
func (f *FlowConsumer) BeginTxn(shard consumer.Shard, store consumer.Store) error {
	return store.(application).BeginTxn(shard)
}

// FinishedTxn delegates to the Application.
func (f *FlowConsumer) FinishedTxn(shard consumer.Shard, store consumer.Store, future consumer.OpFuture) {
	store.(application).FinishedTxn(shard, future)
}

// StartReadingMessages delegates to the Application.
func (f *FlowConsumer) StartReadingMessages(shard consumer.Shard, store consumer.Store, checkpoint pc.Checkpoint, envOrErr chan<- consumer.EnvelopeOrError) {
	f.timepoint.Mu.Lock()
	var tp = f.timepoint.Now
	f.timepoint.Mu.Unlock()

	store.(application).StartReadingMessages(shard, checkpoint, tp, envOrErr)
}

// ReplayRange delegates to the Application.
func (f *FlowConsumer) ReplayRange(shard consumer.Shard, store consumer.Store, journal pb.Journal, begin, end pb.Offset) message.Iterator {
	return store.(application).ReplayRange(shard, journal, begin, end)
}

// ReadThrough delgates to the Application.
func (f *FlowConsumer) ReadThrough(shard consumer.Shard, store consumer.Store, args consumer.ResolveArgs) (pb.Offsets, error) {
	return store.(application).ReadThrough(args.ReadThrough)
}

// NewConfig returns a new config instance.
func (f *FlowConsumer) NewConfig() runconsumer.Config { return new(FlowConsumerConfig) }

func (f *FlowConsumer) tickTimepoint(wallTime time.Time) {
	// Advance the |wallTime| by a synthetic positive delta,
	// which may be non-zero in testing contexts (only).
	var delta = time.Duration(atomic.LoadInt64((*int64)(&f.service.PublishClockDelta)))
	var now = wallTime.Add(delta)

	f.timepoint.Mu.Lock()
	f.timepoint.Now.Next.Resolve(now)
	f.timepoint.Now = f.timepoint.Now.Next
	f.timepoint.Mu.Unlock()
}

// InitApplication starts shared services of the flow-consumer.
func (f *FlowConsumer) InitApplication(args runconsumer.InitArgs) error {
	bindings.RegisterPrometheusCollector()
	var config = *args.Config.(*FlowConsumerConfig)

	// TRANSITIONAL(flow-url-names): FLOW_CONTROL_API and FLOW_DASHBOARD are
	// accepted until deployments use FLOW_AGENT_URL and FLOW_DASHBOARD_URL.
	if config.Flow.LegacyControlAPI != "" {
		logrus.Warn("FLOW_CONTROL_API is deprecated: use FLOW_AGENT_URL")
		if config.Flow.AgentURL == "" {
			config.Flow.AgentURL = config.Flow.LegacyControlAPI
		}
	}
	if config.Flow.LegacyDashboard != "" {
		logrus.Warn("FLOW_DASHBOARD is deprecated: use FLOW_DASHBOARD_URL")
		if config.Flow.DashboardURL == "" {
			config.Flow.DashboardURL = config.Flow.LegacyDashboard
		}
	}

	var builds, err = flow.NewBuildService(config.Flow.BuildsRoot)
	if err != nil {
		return fmt.Errorf("catalog builds service: %w", err)
	}

	var controlPlane *controlPlane
	var localAuthorizer = args.Service.Authorizer

	if keyedAuth, ok := localAuthorizer.(*auth.KeyedAuth); ok {
		controlPlane = newControlPlane(
			keyedAuth,
			config.Flow.DataPlaneFQDN,
			config.Flow.AgentURL,
		)

		// Wrap the underlying KeyedAuth Authorizer to use the control-plane's Authorize API.
		// Next unwrap the raw JournalClient from its current AuthJournalClient,
		// and then replace it with one built using our wrapped Authorizer.
		args.Service.Authorizer = newControlPlaneAuthorizer(controlPlane)
		var rawClient = args.Service.Journals.(*pb.ComposedRoutedJournalClient).JournalClient.(*pb.AuthJournalClient).Inner
		args.Service.Journals.(*pb.ComposedRoutedJournalClient).JournalClient = pb.NewAuthJournalClient(rawClient, args.Service.Authorizer)
	}

	// Wrap Shard Hints RPC to support the Flow shard splitting workflow.
	args.Service.ShardAPI.GetHints = func(ctx context.Context, claims pb.Claims, svc *consumer.Service, req *pc.GetHintsRequest) (*pc.GetHintsResponse, error) {
		return shardGetHints(ctx, claims, svc, req)
	}

	f.config = &config
	f.service = args.Service
	f.address = args.Server.Endpoint()
	f.builds = builds
	f.timepoint.Now = flow.NewTimepoint(time.Now())
	f.opsContext = args.Context

	// Start a ticker of the shared *Timepoint.
	go func() {
		for t := range time.Tick(time.Second) {
			f.tickTimepoint(t)
		}
	}()

	pr.RegisterShufflerServer(args.Server.GRPCServer,
		pr.NewVerifiedShufflerServer(shuffle.NewAPI(args.Service.Resolver), f.service.Verifier))

	// TaskControl is reached by users as a hand-written REST/NDJSON endpoint,
	// sharing the CORS treatment of gazette's grpc-gateway `/v1/` mux (Go's
	// ServeMux prefers the more specific pattern). Its gRPC server carries
	// only the proxy hop to a peer front door which is the task's primary.
	var taskControl = &taskControl{service: args.Service}

	pr.RegisterTaskControlServer(args.Server.GRPCServer,
		pr.NewVerifiedTaskControlServer(taskControl, f.service.Verifier))
	args.Server.HTTPMux.Handle(TaskControlSyncNowPath,
		config.Consumer.CORSWrapper(&taskControlHTTP{relay: taskControl, verifier: f.service.Verifier}))

	pf.RegisterNetworkProxyServer(args.Server.GRPCServer,
		pf.NewVerifiedNetworkProxyServer(&network.ProxyServer{Resolver: args.Service.Resolver}, f.service.Verifier))

	// One V2 task service for every proxied connector of this reactor. Its
	// `TaskName` labels only the service's own tracing — connectors are named
	// by the requests which start them — and it hosts no shard.
	f.proxySvcV2, err = bindings.NewTaskServiceV2(
		pr.TaskServiceConfig{
			ContainerNetwork: config.Flow.Network,
			TaskName:         "connector-proxy",
			Plane:            config.Plane(),
			Process:          f.localProcessSpec(),
		},
		func(log ops.Log) { ops.LogToLogrus(log, "connector-proxy") },
	)
	if err != nil {
		return fmt.Errorf("creating V2 connector proxy task service: %w", err)
	}
	pcn.RegisterConnectorServer(args.Server.GRPCServer,
		&connectorProxyV2{conn: f.proxySvcV2.Conn()})

	// Drop the singleton on shutdown. Closing its client connection aborts any
	// in-flight proxied RPCs first, so this doesn't wait on a long-running
	// connector.
	args.Tasks.Queue("connector-proxy-v2", func() error {
		<-args.Tasks.Context().Done()
		f.proxySvcV2.Drop()
		return nil
	})

	networkProxy, err := network.NewFrontend(
		f.tap,
		config.Consumer.Host,
		config.Flow.AgentURL.URL(),
		config.Flow.DashboardURL.URL(),
		pf.NewAuthNetworkProxyClient(pf.NewNetworkProxyClient(args.Server.GRPCLoopback), localAuthorizer),
		pc.NewAuthShardClient(pc.NewShardClient(args.Server.GRPCLoopback), localAuthorizer),
		args.Service.Verifier,
	)
	if err != nil {
		return fmt.Errorf("failed to build network proxy: %w", err)
	}
	args.Tasks.Queue("network-proxy-frontend", func() error {
		var err = networkProxy.Serve(args.Tasks.Context())
		if args.Tasks.Context().Err() != nil {
			err = nil // Squelch accept error if we're tearing down.
		}
		return err
	})

	return nil
}
