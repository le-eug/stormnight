package repository

import (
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

func TestWALAccountRepository_SeedAndCRUD(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata.wal")

	store, err := wal.Open(path)
	if err != nil {
		t.Fatalf("wal.Open: %v", err)
	}
	repo := NewWALAccountRepository(store)

	// Seeding twice must be idempotent.
	if err := repo.SeedSystemAccounts(ctx); err != nil {
		t.Fatalf("SeedSystemAccounts #1: %v", err)
	}
	if err := repo.SeedSystemAccounts(ctx); err != nil {
		t.Fatalf("SeedSystemAccounts #2: %v", err)
	}

	worldID := pgtype.UUID{Bytes: constants.GetRealLedgerWorldBookId().Bytes(), Valid: true}
	world, err := repo.ReadAccount(ctx, worldID)
	if err != nil {
		t.Fatalf("ReadAccount(world): %v", err)
	}
	if world.AccountType.AccountType != db.AccountTypeREAL || world.OwnerType != db.OwnerTypeWORLD {
		t.Fatalf("unexpected world account: %+v", world)
	}

	// Missing account must return pgx.ErrNoRows for service compatibility.
	missing := pgtype.UUID{Bytes: [16]byte{0x99}, Valid: true}
	if _, err := repo.ReadAccount(ctx, missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows, got %v", err)
	}

	// Create + Archive + Restart persistence.
	accID := pgtype.UUID{Bytes: [16]byte{1, 2, 3, 4}, Valid: true}
	ownerID := pgtype.UUID{Bytes: [16]byte{9, 8, 7, 6}, Valid: true}
	if err := repo.CreateAccount(ctx, db.CreateAccountParams{
		ID:          accID,
		AccountType: db.NullAccountType{AccountType: db.AccountTypeVIRTUAL, Valid: true},
		AccountName: "Food Budget",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     ownerID,
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	if err := repo.ArchiveAccount(ctx, accID); err != nil {
		t.Fatalf("ArchiveAccount: %v", err)
	}
	_ = store.Close()

	store2, err := wal.Open(path)
	if err != nil {
		t.Fatalf("wal.Open #2: %v", err)
	}
	defer store2.Close()
	repo2 := NewWALAccountRepository(store2)

	got, err := repo2.ReadAccount(ctx, accID)
	if err != nil {
		t.Fatalf("ReadAccount after reopen: %v", err)
	}
	if got.AccountName != "Food Budget" || !got.ArchivedAt.Valid || got.AccountType.AccountType != db.AccountTypeVIRTUAL {
		t.Fatalf("unexpected account after reopen: %+v", got)
	}
}
