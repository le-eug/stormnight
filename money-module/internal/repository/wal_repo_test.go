package repository

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	"money-module/internal/storage/wal"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestWALAccountRepository_SeedSocietiesBankDetailsAndCRUD(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	store, err := wal.Open(path)
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	repo := NewWALAccountRepository(store)

	// Seeding twice must be idempotent and seed Default Society + 3 system accounts.
	if err := repo.SeedSystemAccounts(ctx); err != nil {
		t.Fatalf("SeedSystemAccounts #1: %v", err)
	}
	if err := repo.SeedSystemAccounts(ctx); err != nil {
		t.Fatalf("SeedSystemAccounts #2: %v", err)
	}

	defSoc, err := repo.ReadSociety(ctx, pgtype.UUID{Bytes: constants.DefaultSocietyID, Valid: true})
	if err != nil {
		t.Fatalf("ReadSociety(default): %v", err)
	}
	if defSoc.RealLedgerID != 67 || defSoc.VirtualLedgerID != 69 || defSoc.IsArchived {
		t.Fatalf("unexpected default society: %+v", defSoc)
	}

	// Create + Read + Archive a custom society.
	socID := pgtype.UUID{Bytes: [16]byte{0xaa, 1}, Valid: true}
	soc, err := repo.CreateSociety(ctx, db.CreateSocietyParams{ID: socID, Name: "DevSoc"})
	if err != nil {
		t.Fatalf("CreateSociety: %v", err)
	}
	if soc.RealLedgerID != 100 || soc.VirtualLedgerID != 101 {
		t.Fatalf("unexpected society ledger IDs: %+v", soc)
	}

	// Missing records must return pgx.ErrNoRows for service compatibility.
	missing := pgtype.UUID{Bytes: [16]byte{0x99}, Valid: true}
	if _, err := repo.ReadAccount(ctx, missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for account, got %v", err)
	}
	if _, err := repo.ReadSociety(ctx, missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for society, got %v", err)
	}
	if _, err := repo.ReadBankDetails(ctx, missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows for bank details, got %v", err)
	}

	// Create account under custom society + ListSocietyAccounts.
	accID := pgtype.UUID{Bytes: [16]byte{1, 2, 3, 4}, Valid: true}
	ownerID := pgtype.UUID{Bytes: [16]byte{9, 8, 7, 6}, Valid: true}
	if err := repo.CreateAccount(ctx, db.CreateAccountParams{
		ID:          accID,
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		AccountName: "Operating",
		OwnerType:   db.OwnerTypeORGANISATION,
		OwnerID:     ownerID,
		SocietyID:   socID,
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	list, err := repo.ListSocietyAccounts(ctx, socID)
	if err != nil || len(list) != 1 || list[0].ID.Bytes != accID.Bytes {
		t.Fatalf("unexpected ListSocietyAccounts: %+v, err=%v", list, err)
	}

	// Encrypted bank details CRUA + audit trail.
	ct1 := []byte("ciphertext-v1")
	ct2 := []byte("ciphertext-v2")
	if err := repo.CreateBankDetails(ctx, db.CreateBankDetailsParams{
		AccountID:        accID,
		EncryptedDetails: ct1,
	}); err != nil {
		t.Fatalf("CreateBankDetails: %v", err)
	}
	bd, err := repo.ReadBankDetails(ctx, accID)
	if err != nil || !bytes.Equal(bd.EncryptedDetails, ct1) {
		t.Fatalf("ReadBankDetails #1: %+v, err=%v", bd, err)
	}
	if err := repo.UpdateBankDetails(ctx, db.UpdateBankDetailsParams{
		AccountID:        accID,
		EncryptedDetails: ct2,
	}); err != nil {
		t.Fatalf("UpdateBankDetails: %v", err)
	}
	bd, err = repo.ReadBankDetails(ctx, accID)
	if err != nil || !bytes.Equal(bd.EncryptedDetails, ct2) {
		t.Fatalf("ReadBankDetails #2: %+v, err=%v", bd, err)
	}
	if err := repo.ArchiveBankDetails(ctx, accID); err != nil {
		t.Fatalf("ArchiveBankDetails: %v", err)
	}
	if _, err := repo.ReadBankDetails(ctx, accID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows after ArchiveBankDetails, got %v", err)
	}
	if audits := store.ListBankAudits(accID.Bytes); len(audits) != 5 {
		t.Fatalf("expected 5 audit logs (CREATE, READ, UPDATE, READ, ARCHIVE), got %d", len(audits))
	}

	// Archive account & society, close & reopen, verify full durability.
	if err := repo.ArchiveAccount(ctx, accID); err != nil {
		t.Fatalf("ArchiveAccount: %v", err)
	}
	if err := repo.ArchiveSociety(ctx, socID); err != nil {
		t.Fatalf("ArchiveSociety: %v", err)
	}
	_ = store.Close()

	store2, err := wal.Open(path)
	if err != nil {
		t.Fatalf("wal.Open #2: %v", err)
	}
	defer store2.Close()
	repo2 := NewWALAccountRepository(store2)

	gotAcc, err := repo2.ReadAccount(ctx, accID)
	if err != nil || !gotAcc.ArchivedAt.Valid || gotAcc.SocietyID.Bytes != socID.Bytes {
		t.Fatalf("unexpected account after reopen: %+v, err=%v", gotAcc, err)
	}
	gotSoc, err := repo2.ReadSociety(ctx, socID)
	if err != nil || !gotSoc.IsArchived || gotSoc.RealLedgerID != 100 {
		t.Fatalf("unexpected society after reopen: %+v, err=%v", gotSoc, err)
	}
	if _, err := repo2.ReadBankDetails(ctx, accID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("destroyed bank details resurrected after reopen: %v", err)
	}
}
