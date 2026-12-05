package repository

import (
	"context"
	"errors"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	"money-module/internal/storage/wal"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// WALAccountRepository adapts wal.Store to the existing service.AccountStore
// contract (and AccountRepository) while also exposing society, encrypted bank
// details, audit log, and society-transfer storage directly from the io_uring WAL.
type WALAccountRepository struct {
	store *wal.Store
}

func NewWALAccountRepository(store *wal.Store) *WALAccountRepository {
	return &WALAccountRepository{store: store}
}

// Store returns the underlying WAL store for society, bank details, and transfer index operations.
func (r *WALAccountRepository) Store() *wal.Store {
	return r.store
}

// SeedSystemAccounts idempotently seeds the 3 permanent TigerBeetle system accounts
// (matching money-module/internal/config/money_module_constants.go and vm/init_db.sql).
func (r *WALAccountRepository) SeedSystemAccounts(ctx context.Context) error {
	worldID := constants.GetRealLedgerWorldBookId().Bytes()
	realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
	virtualLP := constants.GetVirtualLedgerLiquidityBookId().Bytes()

	seeds := []wal.AccountRecord{
		{
			ID:          worldID,
			OwnerID:     worldID,
			AccountType: wal.AccountTypeReal,
			OwnerType:   wal.OwnerTypeWorld,
			AccountName: "Real Ledger World Account",
		},
		{
			ID:          realLP,
			OwnerID:     worldID,
			AccountType: wal.AccountTypeReal,
			OwnerType:   wal.OwnerTypePlatform,
			AccountName: "Real Ledger Liquidity Pool",
		},
		{
			ID:          virtualLP,
			OwnerID:     worldID,
			AccountType: wal.AccountTypeVirtual,
			OwnerType:   wal.OwnerTypePlatform,
			AccountName: "Virtual Ledger Liquidity Pool",
		},
	}
	for _, rec := range seeds {
		if err := r.store.SeedAccount(ctx, rec); err != nil {
			return err
		}
	}
	return nil
}

// CreateAccount implements service.AccountStore.
func (r *WALAccountRepository) CreateAccount(ctx context.Context, arg db.CreateAccountParams) error {
	rec := wal.AccountRecord{
		ID:          arg.ID.Bytes,
		OwnerID:     arg.OwnerID.Bytes,
		AccountType: toWALAccountType(arg.AccountType),
		OwnerType:   toWALOwnerType(arg.OwnerType),
		AccountName: arg.AccountName,
	}
	return r.store.CreateAccount(ctx, rec)
}

// ReadAccount implements service.AccountStore, mapping wal.ErrNotFound to
// pgx.ErrNoRows to preserve exact service-layer error handling.
func (r *WALAccountRepository) ReadAccount(_ context.Context, id pgtype.UUID) (db.Account, error) {
	rec, err := r.store.ReadAccount(id.Bytes)
	if err != nil {
		if errors.Is(err, wal.ErrNotFound) {
			return db.Account{}, pgx.ErrNoRows
		}
		return db.Account{}, err
	}
	out := db.Account{
		ID:          pgtype.UUID{Bytes: rec.ID, Valid: true},
		AccountType: fromWALAccountType(rec.AccountType),
		AccountName: rec.AccountName,
		OwnerType:   fromWALOwnerType(rec.OwnerType),
		OwnerID:     pgtype.UUID{Bytes: rec.OwnerID, Valid: true},
	}
	if rec.IsArchived {
		out.ArchivedAt = pgtype.Timestamptz{Time: rec.ArchivedAt, Valid: true}
	}
	return out, nil
}

// ArchiveAccount implements service.AccountStore.
func (r *WALAccountRepository) ArchiveAccount(ctx context.Context, id pgtype.UUID) error {
	return r.store.ArchiveAccount(ctx, id.Bytes)
}

func toWALAccountType(t db.NullAccountType) uint8 {
	if !t.Valid {
		return wal.AccountTypeReal
	}
	switch t.AccountType {
	case db.AccountTypeVIRTUAL:
		return wal.AccountTypeVirtual
	default:
		return wal.AccountTypeReal
	}
}

func fromWALAccountType(t uint8) db.NullAccountType {
	switch t {
	case wal.AccountTypeVirtual:
		return db.NullAccountType{AccountType: db.AccountTypeVIRTUAL, Valid: true}
	default:
		return db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true}
	}
}

func toWALOwnerType(t db.OwnerType) uint8 {
	switch t {
	case db.OwnerTypeORGANISATION:
		return wal.OwnerTypeOrganisation
	case db.OwnerTypePLATFORM:
		return wal.OwnerTypePlatform
	case db.OwnerTypeWORLD:
		return wal.OwnerTypeWorld
	default:
		return wal.OwnerTypeUser
	}
}

func fromWALOwnerType(t uint8) db.OwnerType {
	switch t {
	case wal.OwnerTypeOrganisation:
		return db.OwnerTypeORGANISATION
	case wal.OwnerTypePlatform:
		return db.OwnerTypePLATFORM
	case wal.OwnerTypeWorld:
		return db.OwnerTypeWORLD
	default:
		return db.OwnerTypeUSER
	}
}
