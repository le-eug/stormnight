package repository

import (
	"context"
	"errors"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	"money-module/internal/service"
	"money-module/internal/storage/wal"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// WALAccountRepository adapts wal.Store to service.AccountStore, backing
// societies, accounts/budgets, encrypted bank details (with APP 11.2 physical
// zero-shredding and APP 11.1 immutable audit logs), and society lookups on
// the Linux io_uring binary WAL.
type WALAccountRepository struct {
	store *wal.Store
}

func NewWALAccountRepository(store *wal.Store) *WALAccountRepository {
	return &WALAccountRepository{store: store}
}

// Store returns the underlying WAL store.
func (r *WALAccountRepository) Store() *wal.Store {
	return r.store
}

// SeedSystemAccounts idempotently seeds the Default Society (ledgers 67/69)
// and the 3 permanent TigerBeetle system accounts on startup.
func (r *WALAccountRepository) SeedSystemAccounts(ctx context.Context) error {
	defaultSoc := wal.SocietyRecord{
		ID:              constants.DefaultSocietyID,
		Name:            "Default Society",
		RealLedgerID:    int32(constants.RealAccountLedger),
		VirtualLedgerID: int32(constants.VirtualAccountLedger),
	}
	if err := r.store.SeedSociety(ctx, defaultSoc); err != nil {
		return err
	}

	worldID := constants.GetRealLedgerWorldBookId().Bytes()
	realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
	virtualLP := constants.GetVirtualLedgerLiquidityBookId().Bytes()

	seeds := []wal.AccountRecord{
		{
			ID:          worldID,
			SocietyID:   constants.DefaultSocietyID,
			OwnerID:     worldID,
			AccountType: wal.AccountTypeReal,
			OwnerType:   wal.OwnerTypeWorld,
			AccountName: "Real Ledger World Account",
		},
		{
			ID:          realLP,
			SocietyID:   constants.DefaultSocietyID,
			OwnerID:     worldID,
			AccountType: wal.AccountTypeReal,
			OwnerType:   wal.OwnerTypePlatform,
			AccountName: "Real Ledger Liquidity Pool",
		},
		{
			ID:          virtualLP,
			SocietyID:   constants.DefaultSocietyID,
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

// --- Accounts & Budgets ---

func (r *WALAccountRepository) CreateAccount(ctx context.Context, arg db.CreateAccountParams) error {
	socID := constants.DefaultSocietyID
	if arg.SocietyID.Valid {
		socID = arg.SocietyID.Bytes
	}
	rec := wal.AccountRecord{
		ID:          arg.ID.Bytes,
		SocietyID:   socID,
		OwnerID:     arg.OwnerID.Bytes,
		AccountType: toWALAccountType(arg.AccountType),
		OwnerType:   toWALOwnerType(arg.OwnerType),
		AccountName: arg.AccountName,
	}
	return r.store.CreateAccount(ctx, rec)
}

func (r *WALAccountRepository) ReadAccount(_ context.Context, id pgtype.UUID) (db.Account, error) {
	rec, err := r.store.ReadAccount(id.Bytes)
	if err != nil {
		if errors.Is(err, wal.ErrNotFound) {
			return db.Account{}, pgx.ErrNoRows
		}
		return db.Account{}, err
	}
	return walAccountToDB(rec), nil
}

func (r *WALAccountRepository) ArchiveAccount(ctx context.Context, id pgtype.UUID) error {
	return r.store.ArchiveAccount(ctx, id.Bytes)
}

func (r *WALAccountRepository) ListSocietyAccounts(_ context.Context, societyID pgtype.UUID) ([]db.Account, error) {
	recs := r.store.ListSocietyAccounts(societyID.Bytes)
	out := make([]db.Account, 0, len(recs))
	for _, rec := range recs {
		out = append(out, walAccountToDB(rec))
	}
	return out, nil
}

// --- Societies ---

func (r *WALAccountRepository) CreateSociety(ctx context.Context, arg db.CreateSocietyParams) (db.Society, error) {
	rec, err := r.store.CreateSociety(ctx, arg.ID.Bytes, arg.Name)
	if err != nil {
		return db.Society{}, err
	}
	return walSocietyToDB(rec), nil
}

func (r *WALAccountRepository) ReadSociety(_ context.Context, id pgtype.UUID) (db.Society, error) {
	rec, err := r.store.ReadSociety(id.Bytes)
	if err != nil {
		if errors.Is(err, wal.ErrNotFound) {
			return db.Society{}, pgx.ErrNoRows
		}
		return db.Society{}, err
	}
	return walSocietyToDB(rec), nil
}

func (r *WALAccountRepository) ArchiveSociety(ctx context.Context, id pgtype.UUID) error {
	_, err := r.store.ArchiveSociety(ctx, id.Bytes)
	if errors.Is(err, wal.ErrNotFound) {
		return pgx.ErrNoRows
	}
	return err
}

// --- Encrypted Bank Details (APP 11.1 Audit + APP 11.2 Physical Shredding) ---

func (r *WALAccountRepository) CreateBankDetails(ctx context.Context, arg db.CreateBankDetailsParams) error {
	err := r.store.CreateBankDetails(ctx, arg.AccountID.Bytes, arg.EncryptedDetails, tb.ID().Bytes())
	if errors.Is(err, wal.ErrAlreadyExists) {
		return service.ErrAlreadyExists
	}
	return err
}

func (r *WALAccountRepository) ReadBankDetails(ctx context.Context, accountID pgtype.UUID) (db.BankDetails, error) {
	ct, err := r.store.ReadBankDetailsAudited(ctx, accountID.Bytes, tb.ID().Bytes())
	if err != nil {
		if errors.Is(err, wal.ErrNotFound) {
			return db.BankDetails{}, pgx.ErrNoRows
		}
		return db.BankDetails{}, err
	}
	return db.BankDetails{
		AccountID:        pgtype.UUID{Bytes: accountID.Bytes, Valid: true},
		EncryptedDetails: ct,
	}, nil
}

func (r *WALAccountRepository) UpdateBankDetails(ctx context.Context, arg db.UpdateBankDetailsParams) error {
	err := r.store.UpdateBankDetails(ctx, arg.AccountID.Bytes, arg.EncryptedDetails, tb.ID().Bytes())
	if errors.Is(err, wal.ErrNotFound) {
		return pgx.ErrNoRows
	}
	return err
}

func (r *WALAccountRepository) ArchiveBankDetails(ctx context.Context, accountID pgtype.UUID) error {
	err := r.store.DeleteBankDetails(ctx, accountID.Bytes, tb.ID().Bytes())
	if errors.Is(err, wal.ErrNotFound) {
		return pgx.ErrNoRows
	}
	return err
}

// --- Type Conversions ---

func walAccountToDB(rec wal.AccountRecord) db.Account {
	out := db.Account{
		ID:          pgtype.UUID{Bytes: rec.ID, Valid: true},
		AccountType: fromWALAccountType(rec.AccountType),
		AccountName: rec.AccountName,
		OwnerType:   fromWALOwnerType(rec.OwnerType),
		OwnerID:     pgtype.UUID{Bytes: rec.OwnerID, Valid: true},
		SocietyID:   pgtype.UUID{Bytes: rec.SocietyID, Valid: true},
	}
	if rec.IsArchived {
		out.ArchivedAt = pgtype.Timestamptz{Time: rec.ArchivedAt, Valid: true}
	}
	return out
}

func walSocietyToDB(rec wal.SocietyRecord) db.Society {
	return db.Society{
		ID:              pgtype.UUID{Bytes: rec.ID, Valid: true},
		Name:            rec.Name,
		IsArchived:      rec.IsArchived,
		RealLedgerID:    rec.RealLedgerID,
		VirtualLedgerID: rec.VirtualLedgerID,
	}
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
