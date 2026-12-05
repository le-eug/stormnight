package h2grpc

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"

	"money-module/internal/transport/iouring"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	defaultMaxRecvMsgSize = 4 << 20 // 4 MiB, matching google.golang.org/grpc default
	defaultMaxSendMsgSize = math.MaxInt32
	defaultJobQueueCap    = 65536
)

type registeredMethod struct {
	impl any
	desc grpc.MethodDesc
}

type rpcJob struct {
	connID   iouring.ConnID
	streamID uint32
	method   registeredMethod
	ctx      context.Context
	payload  []byte
}

type rpcResult struct {
	connID   iouring.ConnID
	streamID uint32
	framed   []byte  // 5-byte gRPC header + marshaled protobuf payload
	pooled   *[]byte // backing pooled buffer returned after reactor copies to outBuf
	st       *status.Status
}

var respBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

func getRespBuf() *[]byte {
	return respBufPool.Get().(*[]byte)
}

func putRespBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > 65536 {
		return
	}
	*bp = (*bp)[:0]
	respBufPool.Put(bp)
}

// Option customizes Server behavior.
type Option func(*Server)

// WithWorkers sets the number of concurrent RPC worker goroutines.
func WithWorkers(n int) Option {
	return func(s *Server) {
		if n > 0 {
			s.workers = n
		}
	}
}

// WithMaxRecvMsgSize sets the maximum inbound protobuf message size in bytes.
func WithMaxRecvMsgSize(n int) Option {
	return func(s *Server) {
		if n > 0 {
			s.maxRecvMsgSize = n
		}
	}
}

// WithMaxSendMsgSize sets the maximum outbound protobuf message size in bytes.
func WithMaxSendMsgSize(n int) Option {
	return func(s *Server) {
		if n > 0 {
			s.maxSendMsgSize = n
		}
	}
}

// WithUnaryInterceptor registers an optional gRPC unary server interceptor.
func WithUnaryInterceptor(i grpc.UnaryServerInterceptor) Option {
	return func(s *Server) {
		s.unaryInterceptor = i
	}
}

// WithPanicRecovery controls whether panics in RPC handlers are recovered into
// codes.Internal instead of crashing the server process (enabled by default).
func WithPanicRecovery(enabled bool) Option {
	return func(s *Server) {
		s.recoverPanics = enabled
	}
}

// Server is a lightweight unary gRPC-over-HTTP/2 server implementing
// grpc.ServiceRegistrar and iouring.Handler.
type Server struct {
	workers          int
	maxRecvMsgSize   int
	maxSendMsgSize   int
	unaryInterceptor grpc.UnaryServerInterceptor
	recoverPanics    bool

	methods map[string]registeredMethod

	// Reactor-thread-only connection map.
	reactor iouring.Reactor
	baseCtx context.Context
	conns   map[iouring.ConnID]*h2Conn

	// Async worker dispatch and completion queue.
	jobs         chan rpcJob
	doneMu       sync.Mutex
	done         []rpcResult
	dirtyConns   []*h2Conn
	dirtySeen    map[iouring.ConnID]struct{}
}

// Compile-time assertions.
var (
	_ grpc.ServiceRegistrar = (*Server)(nil)
	_ iouring.Handler       = (*Server)(nil)
)

// DefaultWorkerCount returns a worker pool size tuned for high-concurrency TigerBeetle + WAL RPCs.
func DefaultWorkerCount() int {
	if v := strings.TrimSpace(os.Getenv("MM_WORKERS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return max(runtime.NumCPU()*64, 128)
}

// NewServer creates a new gRPC-over-HTTP/2 server ready for RegisterService calls.
func NewServer(opts ...Option) *Server {
	s := &Server{
		workers:        DefaultWorkerCount(),
		maxRecvMsgSize: defaultMaxRecvMsgSize,
		maxSendMsgSize: defaultMaxSendMsgSize,
		recoverPanics:  true,
		methods:        make(map[string]registeredMethod),
		conns:          make(map[iouring.ConnID]*h2Conn),
		dirtySeen:      make(map[iouring.ConnID]struct{}, 64),
		baseCtx:        context.Background(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// WorkerCount returns the configured worker pool size.
func (s *Server) WorkerCount() int { return s.workers }

// RegisterService implements grpc.ServiceRegistrar so generated
// pb.Register*Server functions work without modification.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	for _, m := range desc.Methods {
		fullMethod := fmt.Sprintf("/%s/%s", desc.ServiceName, m.MethodName)
		s.methods[fullMethod] = registeredMethod{
			impl: impl,
			desc: m,
		}
	}
}

// Serve runs the worker pool and the underlying reactor until ctx is cancelled.
func (s *Server) Serve(ctx context.Context, reactor iouring.Reactor) error {
	s.reactor = reactor
	s.baseCtx = ctx
	s.jobs = make(chan rpcJob, defaultJobQueueCap)

	var wg sync.WaitGroup
	wg.Add(s.workers)
	for i := 0; i < s.workers; i++ {
		go func() {
			defer wg.Done()
			s.workerLoop()
		}()
	}

	err := reactor.Serve(ctx)

	close(s.jobs)
	wg.Wait()
	return err
}

func (s *Server) lookupMethod(fullMethod string) (registeredMethod, bool) {
	m, ok := s.methods[fullMethod]
	return m, ok
}

func (s *Server) enqueueJob(job rpcJob) bool {
	select {
	case s.jobs <- job:
		return true
	default:
		return false
	}
}

// --- iouring.Handler callbacks (reactor thread only) ---

func (s *Server) OnAccept(id iouring.ConnID) {
	s.conns[id] = newH2Conn(id, s)
}

func (s *Server) OnData(id iouring.ConnID, data []byte) {
	if c, ok := s.conns[id]; ok {
		c.onData(data)
	}
}

func (s *Server) OnWriteReady(id iouring.ConnID) {
	if c, ok := s.conns[id]; ok {
		c.onWriteReady()
	}
}

func (s *Server) OnClose(id iouring.ConnID) {
	if c, ok := s.conns[id]; ok {
		c.onClose()
		delete(s.conns, id)
	}
}

func (s *Server) OnWake() {
	s.doneMu.Lock()
	if len(s.done) == 0 {
		s.doneMu.Unlock()
		return
	}
	batch := s.done
	s.done = nil
	s.doneMu.Unlock()

	s.dirtyConns = s.dirtyConns[:0]
	clear(s.dirtySeen)

	for _, res := range batch {
		c, ok := s.conns[res.connID]
		if !ok {
			if res.pooled != nil {
				putRespBuf(res.pooled)
			}
			continue
		}
		c.onRPCResult(res)
		if _, marked := s.dirtySeen[res.connID]; !marked {
			s.dirtySeen[res.connID] = struct{}{}
			s.dirtyConns = append(s.dirtyConns, c)
		}
	}

	// Flush once per connection after coalescing all completed streams in the batch.
	for _, c := range s.dirtyConns {
		c.flush()
	}
	s.dirtyConns = s.dirtyConns[:0]
}

// --- Async RPC worker pool ---

func (s *Server) workerLoop() {
	for job := range s.jobs {
		res := s.executeJob(job)
		s.doneMu.Lock()
		s.done = append(s.done, res)
		s.doneMu.Unlock()
		s.reactor.Wake()
	}
}

func (s *Server) executeJob(job rpcJob) (res rpcResult) {
	res = rpcResult{
		connID:   job.connID,
		streamID: job.streamID,
	}

	if s.recoverPanics {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("h2grpc: recovered panic in %s: %v\n%s", job.method.desc.MethodName, r, debug.Stack())
				if res.pooled != nil {
					putRespBuf(res.pooled)
					res.pooled = nil
				}
				res.framed = nil
				res.st = status.New(codes.Internal, "internal server error")
			}
		}()
	}

	// The request may have waited in the job queue past its deadline, or the
	// client may have reset the stream. Running it anyway would spend worker
	// time on a response nobody will read and slow down every live request.
	if err := job.ctx.Err(); err != nil {
		res.st = status.FromContextError(err)
		return res
	}

	dec := func(v any) error {
		msg, ok := v.(proto.Message)
		if !ok {
			return status.Errorf(codes.Internal, "request type %T does not implement proto.Message", v)
		}
		if err := proto.Unmarshal(job.payload, msg); err != nil {
			return status.Errorf(codes.Internal, "grpc: error unmarshaling request: %v", err)
		}
		return nil
	}

	resp, err := job.method.desc.Handler(job.method.impl, job.ctx, dec, s.unaryInterceptor)
	if err != nil {
		if st, ok := status.FromError(err); ok {
			res.st = st
		} else if ctxErr := status.FromContextError(err); ctxErr.Code() != codes.Unknown {
			res.st = ctxErr
		} else {
			res.st = status.New(codes.Unknown, err.Error())
		}
		return res
	}

	msg, ok := resp.(proto.Message)
	if !ok {
		res.st = status.Newf(codes.Internal, "response type %T does not implement proto.Message", resp)
		return res
	}

	bp := getRespBuf()
	buf := (*bp)[:0]
	// Reserve 5 bytes for the gRPC Length-Prefixed-Message header.
	buf = append(buf, 0, 0, 0, 0, 0)
	buf, err = (proto.MarshalOptions{}).MarshalAppend(buf, msg)
	if err != nil {
		*bp = buf
		putRespBuf(bp)
		res.st = status.Newf(codes.Internal, "grpc: error marshaling response: %v", err)
		return res
	}
	payloadLen := len(buf) - 5
	if payloadLen > s.maxSendMsgSize {
		*bp = buf
		putRespBuf(bp)
		res.st = status.Newf(
			codes.ResourceExhausted,
			"grpc: trying to send message larger than max (%d vs. %d)",
			payloadLen,
			s.maxSendMsgSize,
		)
		return res
	}
	binary.BigEndian.PutUint32(buf[1:5], uint32(payloadLen))
	*bp = buf
	res.framed = buf
	res.pooled = bp
	return res
}
