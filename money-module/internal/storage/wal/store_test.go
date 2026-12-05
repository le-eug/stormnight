package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func makeID(tag, n byte) [16]byte {
	return [16]byte{0xde, 0xad, 0xbe, 0xef, tag, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, n}
}

func TestWAL_PersistAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Logf("WAL engine: %s", s.EngineName())

	socID := makeID(1, 1)
	accID := makeID(2, 1)
	budID := makeID(2, 2)
	ownerID := makeID(3, 1)
	txID := makeID(4, 1)

	socCreated, err := s.CreateSociety(ctx, socID, "DevSoc")
	if err != nil {
		t.Fatalf("CreateSociety: %v", err)
	}
	if socCreated.RealLedgerID != 100 || socCreated.VirtualLedgerID != 101 {
		t.Fatalf("unexpected ledger IDs: %+v", socCreated)
	}
	if err := s.CreateAccount(ctx, AccountRecord{
		ID:          accID,
		SocietyID:   socID,
		OwnerID:     ownerID,
		AccountType: AccountTypeReal,
		OwnerType:   OwnerTypeOrganisation,
		AccountName: "Main Operating",
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	if err := s.CreateAccount(ctx, AccountRecord{
		ID:          budID,
		SocietyID:   socID,
		OwnerID:     ownerID,
		AccountType: AccountTypeVirtual,
		OwnerType:   OwnerTypeUser,
		AccountName: "Events Budget",
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if err := s.UpdateAccount(ctx, accID, ownerID, OwnerTypeOrganisation, "Treasury"); err != nil {
		t.Fatalf("UpdateAccount: %v", err)
	}
	if err := s.ArchiveAccount(ctx, budID); err != nil {
		t.Fatalf("ArchiveAccount: %v", err)
	}
	if err := s.RecordTransfer(ctx, TransferRecord{
		TransferID:   txID,
		SocietyID:    socID,
		Sender:       accID,
		Receiver:     budID,
		TransferType: AccountTypeReal,
		Description:  "funding",
	}); err != nil {
		t.Fatalf("RecordTransfer: %v", err)
	}
	if _, err := s.ArchiveSociety(ctx, socID); err != nil {
		t.Fatalf("ArchiveSociety: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk and verify every record survived identically.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer s2.Close()

	soc, err := s2.ReadSociety(socID)
	if err != nil || soc.Name != "DevSoc" || !soc.IsArchived || soc.RealLedgerID != 100 || soc.VirtualLedgerID != 101 {
		t.Fatalf("unexpected replayed society: %+v, err=%v", soc, err)
	}
	// Creating another society after reopen must allocate fresh non-overlapping ledger IDs.
	soc2, err := s2.CreateSociety(ctx, makeID(1, 2), "CSESoc")
	if err != nil {
		t.Fatalf("CreateSociety #2: %v", err)
	}
	if soc2.RealLedgerID != 102 || soc2.VirtualLedgerID != 103 {
		t.Fatalf("expected ledger IDs 102/103 after reopen, got %+v", soc2)
	}
	acc, err := s2.ReadAccount(accID)
	if err != nil || acc.AccountName != "Treasury" || acc.SocietyID != socID || acc.IsArchived {
		t.Fatalf("unexpected replayed account: %+v, err=%v", acc, err)
	}
	bud, err := s2.ReadAccount(budID)
	if err != nil || bud.AccountType != AccountTypeVirtual || !bud.IsArchived {
		t.Fatalf("unexpected replayed budget: %+v, err=%v", bud, err)
	}
	if list := s2.ListSocietyAccounts(socID); len(list) != 2 {
		t.Fatalf("expected 2 society accounts, got %d", len(list))
	}
	txs := s2.ListSocietyTransfers(socID)
	if len(txs) != 1 || txs[0].TransferID != txID || txs[0].Description != "funding" {
		t.Fatalf("unexpected replayed transfers: %+v", txs)
	}
}

func TestWAL_PhysicalShredOnDeleteAndUpdate(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	accID := makeID(5, 1)
	ct1 := []byte("ENCRYPTED-BANK-BLOB-VERSION-ONE-0001")
	ct2 := []byte("ENCRYPTED-BANK-BLOB-VERSION-TWO-0002")

	if err := s.PutBankDetails(ctx, accID, ct1, makeID(6, 1), BankAuditCreate); err != nil {
		t.Fatalf("PutBankDetails v1: %v", err)
	}

	// Verify v1 ciphertext is physically on disk.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Contains(raw, ct1) {
		t.Fatalf("expected v1 ciphertext in WAL before update")
	}

	// Update -> v1 must be physically zero-shredded on disk.
	if err := s.PutBankDetails(ctx, accID, ct2, makeID(6, 2), BankAuditUpdate); err != nil {
		t.Fatalf("PutBankDetails v2: %v", err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile after update: %v", err)
	}
	if bytes.Contains(raw, ct1) {
		t.Fatalf("v1 ciphertext was NOT physically shredded on update")
	}
	if !bytes.Contains(raw, ct2) {
		t.Fatalf("expected v2 ciphertext in WAL after update")
	}

	// Delete -> v2 must be physically zero-shredded on disk (APP 11.2).
	if err := s.DeleteBankDetails(ctx, accID, makeID(6, 3)); err != nil {
		t.Fatalf("DeleteBankDetails: %v", err)
	}
	if _, err := s.ReadBankDetails(accID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile after delete: %v", err)
	}
	if bytes.Contains(raw, ct1) || bytes.Contains(raw, ct2) {
		t.Fatalf("destroyed bank ciphertext still present on disk")
	}

	// Verify WAL replays cleanly after shredding and retains audit trail.
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen after shred: %v", err)
	}
	defer s2.Close()

	if _, err := s2.ReadBankDetails(accID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after reopen, got %v", err)
	}
	audits := s2.ListBankAudits(accID)
	if len(audits) != 3 {
		t.Fatalf("expected 3 immutable audit entries (create/update/archive), got %d", len(audits))
	}
}

func TestWAL_TornTailCrashRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	soc1 := makeID(7, 1)
	if _, err := s.CreateSociety(ctx, soc1, "BeforeCrash"); err != nil {
		t.Fatalf("CreateSociety: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Append partial garbage simulating a mid-write crash.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.Write([]byte{recordMagic, OpCreateSociety, 0, 0, 99, 0, 0, 0, 1, 2, 3}); err != nil {
		t.Fatalf("append garbage: %v", err)
	}
	_ = f.Close()

	// Reopen should recover soc1, truncate torn tail, and accept new writes.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen after crash: %v", err)
	}
	if soc, err := s2.ReadSociety(soc1); err != nil || soc.Name != "BeforeCrash" {
		t.Fatalf("lost committed society across torn tail recovery: %+v, err=%v", soc, err)
	}
	soc2 := makeID(7, 2)
	if _, err := s2.CreateSociety(ctx, soc2, "AfterRecovery"); err != nil {
		t.Fatalf("CreateSociety after recovery: %v", err)
	}
	_ = s2.Close()

	s3, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen #3: %v", err)
	}
	defer s3.Close()
	if soc, err := s3.ReadSociety(soc2); err != nil || soc.Name != "AfterRecovery" {
		t.Fatalf("post-recovery write did not persist: %+v, err=%v", soc, err)
	}
}

func TestWAL_ConcurrentGroupCommit(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const n = 64
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := makeID(9, byte(i+1))
			if err := s.CreateAccount(ctx, AccountRecord{
				ID:          id,
				AccountType: AccountTypeReal,
				OwnerType:   OwnerTypeUser,
				AccountName: "ConcurrentWallet",
			}); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CreateAccount failed: %v", err)
	}

	// Verify duplicate-ID rejection even under concurrent writers.
	dupID := makeID(9, 200)
	var dupOK, dupConflict int
	var mu sync.Mutex
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := s.CreateAccount(ctx, AccountRecord{
				ID:          dupID,
				AccountType: AccountTypeReal,
				OwnerType:   OwnerTypeUser,
				AccountName: "Dup",
			})
			mu.Lock()
			if err == nil {
				dupOK++
			} else if errors.Is(err, ErrAlreadyExists) {
				dupConflict++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if dupOK != 1 || dupConflict != 7 {
		t.Fatalf("expected 1 success + 7 conflicts, got %d ok / %d conflict", dupOK, dupConflict)
	}

	_ = s.Close()

	s2, err := Open(path)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer s2.Close()
	for i := 0; i < n; i++ {
		if _, err := s2.ReadAccount(makeID(9, byte(i+1))); err != nil {
			t.Fatalf("missing account %d after reopen: %v", i+1, err)
		}
	}
}
