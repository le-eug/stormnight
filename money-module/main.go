package main

import (
	ctx "context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	constants "money-module/internal/config"
	handlers "money-module/internal/grpc"
	"money-module/internal/repository"
	service "money-module/internal/service"
	"money-module/internal/storage/wal"
	"money-module/internal/transport/h2grpc"
	"money-module/internal/transport/iouring"

	pb "warchest/protos/mm_pb"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

func init_tb() (tb.Client, error) {
	tbAddress := os.Getenv("TIGERBEETLE_ADDRESS")
	if len(tbAddress) == 0 {
		tbAddress = os.Getenv("TB_ADDRESS")
	}
	if len(tbAddress) == 0 {
		tbAddress = "3000"
	} else if strings.Contains(tbAddress, ":") {
		// TigerBeetle's C client requires a raw IP:port, not a DNS hostname.
		resolved, err := net.ResolveTCPAddr("tcp4", tbAddress)
		if err != nil {
			log.Printf("Error resolving TigerBeetle address %q: %v", tbAddress, err)
			return nil, err
		}
		tbAddress = resolved.String()
	}
	client, err := tb.NewClient(tb.ToUint128(0),
		[]string{tbAddress})
	if err != nil {
		log.Printf("Error creating client: %s", err)
		return nil, err
	}

	// boot-strap system accounts
	systemAccounts := []tb.Account{
		{
			ID:     constants.GetRealLedgerLiquidityBookId(),
			Ledger: constants.RealAccountLedger,
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetRealLedgerWorldBookId(),
			Ledger: constants.RealAccountLedger,
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetVirtualLedgerLiquidityBookId(),
			Ledger: constants.VirtualAccountLedger,
			Code:   constants.VirtualAccountCode,
		},
	}
	results, err := client.CreateAccounts(systemAccounts)

	if err != nil {
		log.Printf("Error creating accounts: %v", err)
		return nil, err
	}

	for _, result := range results {
		// If the account already exists or it has been created we are fine
		if result.Status != tb.AccountExists && result.Status != tb.AccountCreated {
			client.Close()
			return nil, fmt.Errorf(
				"issue with world account creating accounts: %v",
				result.Status.String(),
			)
		}
	}
	return client, nil
}

// tigerBeetleTimeoutFromEnv reads MM_TB_TIMEOUT_MS; unset or invalid values
// fall back to service.DefaultTigerBeetleTimeout.
func tigerBeetleTimeoutFromEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv("MM_TB_TIMEOUT_MS"))
	if raw == "" {
		return service.DefaultTigerBeetleTimeout
	}
	ms, err := strconv.Atoi(raw)
	if err != nil || ms <= 0 {
		log.Printf("ignoring invalid MM_TB_TIMEOUT_MS=%q; using %s", raw, service.DefaultTigerBeetleTimeout)
		return service.DefaultTigerBeetleTimeout
	}
	return time.Duration(ms) * time.Millisecond
}

func main() {
	initCtx, cancel := ctx.WithTimeout(ctx.Background(), 10*time.Second)
	defer cancel()

	bankEncryptionKey, err := constants.BankEncryptionKeyFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	walPath := os.Getenv("MM_WAL_PATH")
	if walPath == "" {
		walPath = "/data/meta/metadata.wal"
	}

	walStore, err := wal.Open(walPath)
	if err != nil {
		log.Fatalf("Failed to open WAL store at %s: %v", walPath, err)
	}
	defer walStore.Close()

	accountRepo := repository.NewWALAccountRepository(walStore)
	if err = accountRepo.SeedSystemAccounts(initCtx); err != nil {
		log.Fatalf("Failed to seed system accounts in WAL: %v", err)
	}

	tbClient, err := init_tb()
	if err != nil {
		log.Fatalf("Error initialising tb client: %v", err)
	}
	defer tbClient.Close()

	service := &service.MoneyModuleService{
		Tb:                tbClient,
		Queries:           accountRepo,
		BankEncryptionKey: bankEncryptionKey,
		TbTimeout:         tigerBeetleTimeoutFromEnv(),
	}

	handler := &handlers.MoneyModuleHandler{
		Svc: service,
	}
	srv := h2grpc.NewServer()
	pb.RegisterMoneyModuleServer(srv, handler)

	port := os.Getenv("MM_PORT")
	if port == "" {
		port = "6767"
	}

	reactorCfg := iouring.ConfigFromEnv("0.0.0.0:" + port)
	reactor, err := iouring.NewReactor(reactorCfg, srv)
	if err != nil {
		log.Fatalf("Failed to initialise transport reactor on :%s: %v", port, err)
	}

	runCtx, stop := signal.NotifyContext(ctx.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf(
		"MoneyModule gRPC server listening on %s (transport=%s, wal=%s [%s], workers=%d)...",
		reactor.Addr(),
		reactor.TransportName(),
		walStore.EngineName(),
		walStore.Path(),
		srv.WorkerCount(),
	)
	if err = srv.Serve(runCtx, reactor); err != nil {
		log.Fatalf("gRPC server failed: %v", err)
	}
}
