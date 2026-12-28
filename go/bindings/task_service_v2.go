package bindings

// #include "../../crates/bindings/flow_bindings.h"
import "C"
import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"reflect"
	"syscall"
	"unsafe"

	pr "github.com/estuary/flow/go/protocols/runtime"
	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TaskServiceV2 wraps the runtime-next CGO `TaskService`. Its lifecycle and
// UDS plumbing mirrors `TaskService` exactly; the symbols differ so
// the two runtimes can be linked side-by-side during the V2 rollout.
type TaskServiceV2 struct {
	config pr.TaskServiceConfig
	cSvc   *C.TaskServiceV2
	conn   *grpc.ClientConn
}

func NewTaskServiceV2(config pr.TaskServiceConfig) (*TaskServiceV2, error) {

	// We must ignore SIGPIPE!
	//
	// This implementation uses a graceful shutdown where it will block on Drop
	// waiting for all client RPCs to complete. HOWEVER, Rust's hyper crate will
	// *NOT* wait for the complete shutdown of any underlying transports,
	// and will immediately close their descriptors. This can cause EPIPE errors
	// when the HTTP/2 transport coroutines attempt reads or writes over those
	// transports -- both from Go and also from Rust.
	//
	// So, we must mask SIGPIPE so that these become EPIPE errno results, which
	// both Go and Rust handle reasonably.
	signal.Ignore(syscall.SIGPIPE)

	udsFile, err := os.CreateTemp("", "run-sock")
	if err != nil {
		return nil, fmt.Errorf("creating task service socket file: %w", err)
	}
	config.UdsPath = udsFile.Name()

	// Rust service will re-create the path.
	if err = udsFile.Close(); err != nil {
		return nil, fmt.Errorf("closing task service socket file: %w", err)
	}
	if err = os.Remove(config.UdsPath); err != nil {
		return nil, fmt.Errorf("removing task service socket file: %w", err)
	}

	configBytes, err := config.Marshal()
	if err != nil {
		return nil, err
	}
	var h = (*reflect.SliceHeader)(unsafe.Pointer(&configBytes))

	var svc = &TaskServiceV2{
		config: config,
		cSvc: C.new_task_service_v2(
			(*C.uint8_t)(unsafe.Pointer(h.Data)),
			C.uint32_t(h.Len),
		),
	}

	if err := svc.err(); err != nil {
		svc.Drop()
		return nil, err
	}

	svc.conn, err = grpc.DialContext(
		context.Background(),
		"unix://"+config.UdsPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(grpc_prometheus.UnaryClientInterceptor),
		grpc.WithStreamInterceptor(grpc_prometheus.StreamClientInterceptor),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageSize), grpc.MaxCallSendMsgSize(maxMessageSize)),
	)

	if err != nil {
		svc.Drop()
		return nil, err
	}

	return svc, nil
}

func (s *TaskServiceV2) Conn() *grpc.ClientConn {
	return s.conn
}

func (s *TaskServiceV2) Drop() {
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
	if s.cSvc != nil {
		C.task_service_v2_drop(s.cSvc)
		s.cSvc = nil
	}
	_ = os.Remove(s.config.UdsPath) // Best effort.
}

func (s *TaskServiceV2) err() error {
	var err error
	if s.cSvc.err_len != 0 {
		err = errors.New(C.GoStringN(
			(*C.char)(unsafe.Pointer(s.cSvc.err_ptr)),
			C.int(s.cSvc.err_len)))
	}
	return err
}
