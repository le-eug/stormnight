package service

import (
	"context"
	"errors"
	"testing"
	"time"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// hangingTBClient never answers, like the real client while the cluster is
// unreachable.
type hangingTBClient struct {
	tb.Client
	release chan struct{}
}

func (h *hangingTBClient) CreateTransfers([]tb.Transfer) ([]tb.CreateTransferResult, error) {
	<-h.release
	return nil, errors.New("released")
}

func TestTigerBeetleCallsAreBoundedByTimeout(t *testing.T) {
	client := &hangingTBClient{release: make(chan struct{})}
	defer close(client.release)
	svc := MoneyModuleService{Tb: client, TbTimeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := svc.executeTransfers(context.Background(), []tb.Transfer{{ID: tb.ID()}})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want an error wrapping context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("call took %v; the timeout was not enforced", elapsed)
	}
}

func TestTigerBeetleCallsStopWhenCallerGivesUp(t *testing.T) {
	client := &hangingTBClient{release: make(chan struct{})}
	defer close(client.release)
	svc := MoneyModuleService{Tb: client, TbTimeout: time.Minute}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.executeTransfers(ctx, []tb.Transfer{{ID: tb.ID()}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want an error wrapping context.Canceled", err)
	}
}
