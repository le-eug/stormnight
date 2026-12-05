package h2grpc

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"money-module/internal/transport/iouring"
	pb "warchest/protos/mm_pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type mockMoneyModule struct {
	pb.UnimplementedMoneyModuleServer

	mu         sync.Mutex
	lastMD     metadata.MD
	sleep      time.Duration
	panicOnID  byte
	transferN  int
	errToThrow error
}

func (m *mockMoneyModule) ReadAccount(ctx context.Context, req *pb.GetWalletDetailsRequest) (*pb.WalletDetailsResponse, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		m.mu.Lock()
		m.lastMD = md.Copy()
		m.mu.Unlock()
	}
	if m.sleep > 0 {
		select {
		case <-time.After(m.sleep):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.errToThrow != nil {
		return nil, m.errToThrow
	}
	if len(req.GetId().GetValue()) != 16 {
		return nil, status.Error(codes.InvalidArgument, "id must be a 16-byte UUID (got 100% invalid)")
	}
	if m.panicOnID != 0 && req.GetId().GetValue()[15] == m.panicOnID {
		panic("simulated invariant panic")
	}
	return &pb.WalletDetailsResponse{
		Id:         req.GetId(),
		OwnerType:  pb.OwnerType_ORG,
		OwnerId:    &pb.UUID{Value: bytes.Repeat([]byte{0xab}, 16)},
		WalletType: pb.WalletType_ACCOUNT,
		WalletName: "Operating Account",
		IsArchived: false,
	}, nil
}

func (m *mockMoneyModule) GetAccountTransfers(ctx context.Context, req *pb.TransfersRequest) (*pb.TransfersResponse, error) {
	n := m.transferN
	if n == 0 {
		n = 10
	}
	transfers := make([]*pb.Transfer, n)
	for i := 0; i < n; i++ {
		id := make([]byte, 16)
		id[0] = byte(i >> 8)
		id[1] = byte(i)
		transfers[i] = &pb.Transfer{
			TransferId:  &pb.UUID{Value: id},
			Sender:      req.GetId(),
			Receiver:    &pb.UUID{Value: bytes.Repeat([]byte{0xcd}, 16)},
			Description: fmt.Sprintf("transfer-%04d", i),
		}
	}
	return &pb.TransfersResponse{Transfers: transfers}, nil
}

func startTestServer(t *testing.T, impl pb.MoneyModuleServer, opts ...Option) (pb.MoneyModuleClient, func()) {
	t.Helper()

	srv := NewServer(opts...)
	pb.RegisterMoneyModuleServer(srv, impl)

	cfg := iouring.DefaultConfig("127.0.0.1:0")
	cfg.Mode = "auto"
	cfg.Listeners = 2
	cfg.RecvBufCount = 256
	cfg.SendBufCount = 64

	reactor, err := iouring.NewReactor(cfg, srv)
	if err != nil {
		t.Fatalf("NewReactor: %v", err)
	}
	t.Logf("test server running on %s via %s", reactor.Addr(), reactor.TransportName())

	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, reactor)
	}()

	conn, err := grpc.NewClient(
		reactor.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		cancel()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		cancel()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("Serve returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("server did not shut down cleanly")
		}
	}

	return pb.NewMoneyModuleClient(conn), cleanup
}

func TestH2GRPC_UnarySuccessAndErrors(t *testing.T) {
	mock := &mockMoneyModule{panicOnID: 0xff}
	client, cleanup := startTestServer(t, mock, WithWorkers(8))
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Happy path with incoming metadata.
	idBytes := bytes.Repeat([]byte{0x11}, 16)
	mdCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-request-id", "storm-42"))
	resp, err := client.ReadAccount(mdCtx, &pb.GetWalletDetailsRequest{
		Id: &pb.UUID{Value: idBytes},
	})
	if err != nil {
		t.Fatalf("ReadAccount failed: %v", err)
	}
	if resp.GetWalletName() != "Operating Account" || resp.GetOwnerType() != pb.OwnerType_ORG {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if !bytes.Equal(resp.GetId().GetValue(), idBytes) {
		t.Fatalf("UUID roundtrip mismatch")
	}
	mock.mu.Lock()
	gotHeader := mock.lastMD.Get("x-request-id")
	mock.mu.Unlock()
	if len(gotHeader) != 1 || gotHeader[0] != "storm-42" {
		t.Fatalf("expected metadata x-request-id=storm-42, got %v", gotHeader)
	}

	// 2. InvalidArgument with percent-encoded character ('%').
	_, err = client.ReadAccount(ctx, &pb.GetWalletDetailsRequest{
		Id: &pb.UUID{Value: []byte{1, 2, 3}},
	})
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
	if st.Message() != "id must be a 16-byte UUID (got 100% invalid)" {
		t.Fatalf("unexpected error message: %q", st.Message())
	}

	// 3. Unimplemented RPC (handled by embedded UnimplementedMoneyModuleServer).
	_, err = client.ArchiveAccount(ctx, &pb.ArchiveWalletRequest{
		Id: &pb.UUID{Value: idBytes},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %v", err)
	}

	// 4. Panic recovery converts panic into codes.Internal without killing server.
	panicID := append(bytes.Repeat([]byte{0x22}, 15), 0xff)
	_, err = client.ReadAccount(ctx, &pb.GetWalletDetailsRequest{
		Id: &pb.UUID{Value: panicID},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal on recovered panic, got %v", err)
	}

	// Verify server stays healthy after panic recovery.
	if _, err := client.ReadAccount(ctx, &pb.GetWalletDetailsRequest{
		Id: &pb.UUID{Value: idBytes},
	}); err != nil {
		t.Fatalf("server unhealthy after panic recovery: %v", err)
	}
}

func TestH2GRPC_LargeResponseFlowControl(t *testing.T) {
	// 3,000 transfers ≈ 210 KB: exceeds default 64 KB initial HTTP/2 window,
	// 16 KB peer MAX_FRAME_SIZE, and 64 KB io_uring send slab.
	mock := &mockMoneyModule{transferN: 3000}
	client, cleanup := startTestServer(t, mock, WithWorkers(4))
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	idBytes := bytes.Repeat([]byte{0x33}, 16)
	resp, err := client.GetAccountTransfers(ctx, &pb.TransfersRequest{
		Id: &pb.UUID{Value: idBytes},
	})
	if err != nil {
		t.Fatalf("GetAccountTransfers failed: %v", err)
	}
	if len(resp.GetTransfers()) != 3000 {
		t.Fatalf("expected 3000 transfers, got %d", len(resp.GetTransfers()))
	}
	if got := resp.GetTransfers()[2999].GetDescription(); got != "transfer-2999" {
		t.Fatalf("expected last transfer 'transfer-2999', got %q", got)
	}
}

func TestH2GRPC_ConcurrentMultiplexedStreams(t *testing.T) {
	mock := &mockMoneyModule{}
	client, cleanup := startTestServer(t, mock, WithWorkers(16))
	defer cleanup()

	const total = 200
	var wg sync.WaitGroup
	errCh := make(chan error, total)

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			id := make([]byte, 16)
			id[0] = byte(i >> 8)
			id[1] = byte(i)
			resp, err := client.ReadAccount(ctx, &pb.GetWalletDetailsRequest{
				Id: &pb.UUID{Value: id},
			})
			if err != nil {
				errCh <- fmt.Errorf("rpc %d: %w", i, err)
				return
			}
			if !bytes.Equal(resp.GetId().GetValue(), id) {
				errCh <- fmt.Errorf("rpc %d: id mismatch", i)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestH2GRPC_DeadlineExceeded(t *testing.T) {
	mock := &mockMoneyModule{sleep: 500 * time.Millisecond}
	client, cleanup := startTestServer(t, mock, WithWorkers(4))
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	_, err := client.ReadAccount(ctx, &pb.GetWalletDetailsRequest{
		Id: &pb.UUID{Value: bytes.Repeat([]byte{0x44}, 16)},
	})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}
