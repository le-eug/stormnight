package service

import (
	"context"
	"errors"
	"fmt"
	db "money-module/db/postgres/generated"
	"strings"
	"sync"
	"time"

	pb "warchest/protos/mm_pb"

	constants "money-module/internal/config"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// Bring service layer expectations of repo so we can override for tests
type AccountStore interface {
	CreateAccount(ctx context.Context, arg db.CreateAccountParams) error
	ReadAccount(ctx context.Context, id pgtype.UUID) (db.Account, error)
	ArchiveAccount(ctx context.Context, id pgtype.UUID) error
	CreateBankDetails(ctx context.Context, arg db.CreateBankDetailsParams) error
	ReadBankDetails(ctx context.Context, accountID pgtype.UUID) (db.BankDetails, error)
	UpdateBankDetails(ctx context.Context, arg db.UpdateBankDetailsParams) error
	ArchiveBankDetails(ctx context.Context, accountID pgtype.UUID) error
	CreateSociety(ctx context.Context, arg db.CreateSocietyParams) (db.Society, error)
	ReadSociety(ctx context.Context, id pgtype.UUID) (db.Society, error)
	ArchiveSociety(ctx context.Context, id pgtype.UUID) error
	ListSocietyAccounts(ctx context.Context, societyID pgtype.UUID) ([]db.Account, error)
}

type MoneyModuleService struct {
	Tb                tb.Client
	Pg                *pgxpool.Pool
	Queries           AccountStore
	BankEncryptionKey []byte
	// TbTimeout bounds each TigerBeetle call; zero means DefaultTigerBeetleTimeout.
	TbTimeout time.Duration
}

var (
	ErrSocietyNotFound    = errors.New("society not found")
	ErrSocietyArchived    = errors.New("society is archived")
	ErrSocietyMismatch    = errors.New("wallets belong to different societies")
	ErrWalletWrongType    = errors.New("wallet has unexpected account type")
	ErrNameTooLong        = fmt.Errorf("name exceeds %d bytes", MaxNameBytes)
	ErrAlreadyExists      = errors.New("record already exists")
)

// MaxNameBytes caps society and wallet names. Names are persisted with a
// 16-bit length prefix, so the store cannot hold anything longer; the limit is
// enforced here so oversize input is rejected as InvalidArgument up front.
const MaxNameBytes = 4096

func (MMS MoneyModuleService) queries() AccountStore {
	if MMS.Queries != nil {
		return MMS.Queries
	}
	return db.New(MMS.Pg)
}

// Public methods for CRUA on specific accounts
type AccountService interface {
	CreateAccount(ctx context.Context, uuid [16]byte) error
	ReadAccount(
		ctx context.Context,
		uuid [16]byte,
		accountType constants.AccountType,
	) (pb.OwnerType, *pb.UUID, pb.WalletType, string, bool, error)
	UpdateAccount(
		ctx context.Context,
		uuid [16]byte,
		ownerType string,
		owerId [16]byte,
		walletName string,
		accountType constants.AccountType,
	) error
	ArchiveAccount(ctx context.Context, uuid [16]byte) error
}

// Public methods for various types of transactions.
type TransactionService interface {
	AccountToBudget(
		ctx context.Context,
		accountUuid [16]byte,
		budgetUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	BudgetToAccount(
		ctx context.Context,
		accountUuid [16]byte,
		budgetUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	AccountToAccount(
		ctx context.Context,
		payer [16]byte,
		payee [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	BudgetToBudget(
		ctx context.Context,
		payer [16]byte,
		payee [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	RootAccountToAccount(
		ctx context.Context,
		accountUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	AccountToRootAccount(
		ctx context.Context,
		accountUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	GetAllAccountTransfers(
		ctx context.Context,
		accountUuid [16]byte,
	) ([]tb.Transfer, constants.TransactionStatus, error)
	GetAllBudgetTransfers(
		ctx context.Context,
		budgetUuid [16]byte,
	) ([]tb.Transfer, constants.TransactionStatus, error)
}

func (MMS MoneyModuleService) CreateAccount(
	ctx context.Context,
	uuid [16]byte,
	name string,
	ownerType string,
	accountType constants.AccountType,
) error {
	return MMS.CreateAccountForSociety(
		ctx, uuid, name, ownerType, accountType, constants.DefaultSocietyID,
	)
}

func (MMS MoneyModuleService) CreateAccountForSociety(
	ctx context.Context,
	uuid [16]byte,
	name string,
	ownerType string,
	accountType constants.AccountType,
	societyID [16]byte,
) error {
	return MMS.CreateWalletForSociety(ctx, uuid, [16]byte{}, name, ownerType, accountType, societyID)
}

func (MMS MoneyModuleService) CreateWalletForSociety(
	ctx context.Context,
	uuid [16]byte,
	ownerID [16]byte,
	name string,
	ownerType string,
	accountType constants.AccountType,
	societyID [16]byte,
) error {
	if len(name) > MaxNameBytes {
		return ErrNameTooLong
	}
	society, err := MMS.readActiveSociety(ctx, societyID)
	if err != nil {
		return err
	}

	var pgOwnerType db.OwnerType
	switch strings.ToUpper(ownerType) {
	case "USER":
		ownerType = string(db.OwnerTypeUSER)
	case "ORG", "ORGANISATION":
		ownerType = string(db.OwnerTypeORGANISATION)
	default:
		return fmt.Errorf("unsupported owner type: %s", ownerType)
	}
	if err := pgOwnerType.Scan(ownerType); err != nil {
		return err
	}

	// create in metadata db
	queries := MMS.queries()
	queryInfo := db.CreateAccountParams{
		ID:          pgtype.UUID{Bytes: uuid, Valid: true},
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		AccountName: name,
		OwnerType:   pgOwnerType,
		OwnerID:     pgtype.UUID{Bytes: ownerID, Valid: true},
		SocietyID:   pgtype.UUID{Bytes: societyID, Valid: true},
	}
	ledger := uint32(society.RealLedgerID)
	code := constants.RealAccountCode
	if accountType == constants.BUDGET {
		queryInfo.AccountType = db.NullAccountType{
			AccountType: db.AccountTypeVIRTUAL,
			Valid:       true,
		}
		ledger = uint32(society.VirtualLedgerID)
		code = constants.VirtualAccountCode
	}
	if err := queries.CreateAccount(ctx, queryInfo); err != nil {
		return err
	}

	// User accounts and budgets are credit-normal (balance = credits - debits).
	// Setting DebitsMustNotExceedCredits guarantees TigerBeetle rejects any transfer
	// that would push the balance below 0 (world/liquidity pool accounts use Flags: 0).
	newAccount := tb.Account{
		ID:     tb.BytesToUint128(uuid),
		Ledger: ledger,
		Code:   code,
		Flags:  tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16(),
	}
	results, err := callTigerBeetle(ctx, MMS.TbTimeout, "create account",
		func() ([]tb.CreateAccountResult, error) {
			return MMS.Tb.CreateAccounts([]tb.Account{newAccount})
		})
	if err != nil {
		return err
	}
	for _, res := range results {
		if res.Status != tb.AccountCreated && res.Status != tb.AccountExists {
			return fmt.Errorf("create TigerBeetle account %x: %s", uuid, res.Status.String())
		}
	}
	return nil
}

func (MMS MoneyModuleService) CreateSociety(
	ctx context.Context,
	name string,
) (db.Society, error) {
	if strings.TrimSpace(name) == "" {
		return db.Society{}, errors.New("society name cannot be empty")
	}
	if len(name) > MaxNameBytes {
		return db.Society{}, ErrNameTooLong
	}
	id := tb.ID().Bytes()
	society, err := MMS.queries().CreateSociety(ctx, db.CreateSocietyParams{
		ID:   pgtype.UUID{Bytes: id, Valid: true},
		Name: name,
	})
	if err != nil {
		return db.Society{}, fmt.Errorf("create society: %w", err)
	}
	if err := MMS.createSocietySystemAccounts(ctx, society); err != nil {
		return db.Society{}, err
	}
	return society, nil
}

func (MMS MoneyModuleService) ReadSociety(
	ctx context.Context,
	id [16]byte,
) (db.Society, error) {
	society, err := MMS.queries().ReadSociety(ctx, pgtype.UUID{Bytes: id, Valid: true})
	if err != nil {
		return db.Society{}, err
	}
	return society, nil
}

func (MMS MoneyModuleService) ArchiveSociety(
	ctx context.Context,
	id [16]byte,
) (db.Society, error) {
	pgID := pgtype.UUID{Bytes: id, Valid: true}
	if _, err := MMS.queries().ReadSociety(ctx, pgID); err != nil {
		return db.Society{}, err
	}
	if err := MMS.queries().ArchiveSociety(ctx, pgID); err != nil {
		return db.Society{}, err
	}
	return MMS.queries().ReadSociety(ctx, pgID)
}

func (MMS MoneyModuleService) createSocietySystemAccounts(
	ctx context.Context,
	society db.Society,
) error {
	societyID := society.ID.Bytes
	accounts := []tb.Account{
		{
			ID:     constants.GetSocietySystemAccountID(societyID, "real-liquidity"),
			Ledger: uint32(society.RealLedgerID),
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetSocietySystemAccountID(societyID, "world"),
			Ledger: uint32(society.RealLedgerID),
			Code:   constants.RealAccountCode,
		},
		{
			ID:     constants.GetSocietySystemAccountID(societyID, "virtual-liquidity"),
			Ledger: uint32(society.VirtualLedgerID),
			Code:   constants.VirtualAccountCode,
		},
	}
	results, err := callTigerBeetle(ctx, MMS.TbTimeout, "create society accounts",
		func() ([]tb.CreateAccountResult, error) { return MMS.Tb.CreateAccounts(accounts) })
	if err != nil {
		return fmt.Errorf("initialize TigerBeetle accounts for society %x: %w", societyID, err)
	}
	if len(results) != len(accounts) {
		return fmt.Errorf(
			"initialize TigerBeetle accounts for society %x: expected %d results, got %d",
			societyID,
			len(accounts),
			len(results),
		)
	}
	for _, result := range results {
		if result.Status != tb.AccountCreated && result.Status != tb.AccountExists {
			return fmt.Errorf(
				"initialize TigerBeetle account for society %x: %s",
				societyID,
				result.Status.String(),
			)
		}
	}
	return nil
}

func (MMS MoneyModuleService) readActiveSociety(
	ctx context.Context,
	id [16]byte,
) (db.Society, error) {
	society, err := MMS.queries().ReadSociety(ctx, pgtype.UUID{Bytes: id, Valid: true})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Society{}, fmt.Errorf("%w: %x", ErrSocietyNotFound, id)
		}
		return db.Society{}, fmt.Errorf("read society %x: %w", id, err)
	}
	if society.IsArchived {
		return db.Society{}, ErrSocietyArchived
	}
	return society, nil
}

// toProtoOwnerType converts a stored owner type to the API enum. Platform and
// world owners belong to internal system accounts, which the API has no enum
// value for, so they report ok=false.
func toProtoOwnerType(t db.OwnerType) (pb.OwnerType, bool) {
	switch t {
	case db.OwnerTypeUSER:
		return pb.OwnerType_USER, true
	case db.OwnerTypeORGANISATION:
		return pb.OwnerType_ORG, true
	default:
		return pb.OwnerType_USER, false
	}
}

func (MMS MoneyModuleService) ReadAccount(
	ctx context.Context,
	uuid [16]byte,
	accountType constants.AccountType,
) (pb.OwnerType, *pb.UUID, pb.WalletType, string, bool, error) {
	ownerType, ownerID, walletType, walletName, isArchived, _, err :=
		MMS.ReadWallet(ctx, uuid, accountType)
	return ownerType, ownerID, walletType, walletName, isArchived, err
}

func (MMS MoneyModuleService) ReadWallet(
	ctx context.Context,
	uuid [16]byte,
	accountType constants.AccountType,
) (pb.OwnerType, *pb.UUID, pb.WalletType, string, bool, [16]byte, error) {
	id := pgtype.UUID{Bytes: uuid, Valid: true}
	account, err := MMS.queries().ReadAccount(ctx, id)
	if err != nil {
		return pb.OwnerType_USER, nil, pb.WalletType_ACCOUNT, "", false, [16]byte{}, err
	}
	wantType := db.AccountTypeREAL
	walletType := pb.WalletType_ACCOUNT
	if accountType == constants.BUDGET {
		wantType = db.AccountTypeVIRTUAL
		walletType = pb.WalletType_BUDGET
	}
	if !account.AccountType.Valid || account.AccountType.AccountType != wantType {
		return pb.OwnerType_USER, nil, walletType, "", false, [16]byte{},
			fmt.Errorf("%w: wallet %x", ErrWalletWrongType, uuid)
	}
	ownerType, ok := toProtoOwnerType(account.OwnerType)
	if !ok {
		// Internal system accounts are not exposed through the wallet API.
		return pb.OwnerType_USER, nil, walletType, "", false, [16]byte{},
			fmt.Errorf("wallet %x is a system account: %w", uuid, pgx.ErrNoRows)
	}
	ownerID := &pb.UUID{Value: account.OwnerID.Bytes[:]}
	return ownerType,
		ownerID,
		walletType,
		account.AccountName,
		account.ArchivedAt.Valid,
		account.SocietyID.Bytes,
		nil
}

func (MMS MoneyModuleService) UpdateAccount(
	ctx context.Context,
	uuid [16]byte,
	ownerType string,
	owerId [16]byte,
	walletName string,
	accountType constants.AccountType,
) error {
	return errors.New("Unimplemented")
}

func (MMS MoneyModuleService) ArchiveAccount(ctx context.Context, uuid [16]byte) error {
	return MMS.queries().ArchiveAccount(ctx, pgtype.UUID{Bytes: uuid, Valid: true})
}

// --- Public Transaction Methods ---

// Transfer from two accounts (i.e two accounts within the real ledger)
func (MMS MoneyModuleService) AccountToAccount(
	ctx context.Context,
	payer [16]byte,
	payee [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		payer,
		payee,
		amount,
		db.AccountTypeREAL,
	)
}

// Transfer from two budgets (i.e two accounts within the virtual ledger)
func (MMS MoneyModuleService) BudgetToBudget(
	ctx context.Context,
	payer [16]byte,
	payee [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		payer,
		payee,
		amount,
		db.AccountTypeVIRTUAL,
	)
}

// Transfer from account to budget, note we go over a ledger for this
func (MMS MoneyModuleService) AccountToBudget(
	ctx context.Context,
	accountUuid [16]byte,
	budgetUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.crossLedgerTransfer(
		ctx, accountUuid, budgetUuid, amount, db.AccountTypeREAL, db.AccountTypeVIRTUAL,
	)
}

// Transfer from budget to account, note we go over a ledger for this
func (MMS MoneyModuleService) BudgetToAccount(
	ctx context.Context,
	accountUuid [16]byte,
	budgetUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.crossLedgerTransfer(
		ctx, budgetUuid, accountUuid, amount, db.AccountTypeVIRTUAL, db.AccountTypeREAL,
	)
}

func (MMS MoneyModuleService) RootAccountToAccount(
	ctx context.Context,
	accountUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.rootTransfer(ctx, accountUuid, amount, true)
}

func (MMS MoneyModuleService) AccountToRootAccount(
	ctx context.Context,
	accountUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.rootTransfer(ctx, accountUuid, amount, false)
}

func (MMS MoneyModuleService) GetAllAccountTransfers(
	ctx context.Context,
	accountUuid [16]byte,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	return MMS.getAccountTransfers(ctx, accountUuid, db.AccountTypeREAL, "account")
}

func (MMS MoneyModuleService) GetAllBudgetTransfers(
	ctx context.Context,
	budgetUuid [16]byte,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	return MMS.getAccountTransfers(ctx, budgetUuid, db.AccountTypeVIRTUAL, "budget")
}

func (MMS MoneyModuleService) GetAllSocietyTransfers(
	ctx context.Context,
	societyID [16]byte,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	if _, err := MMS.ReadSociety(ctx, societyID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, constants.TransactionAccountNotFound, fmt.Errorf(
				"%w: %x",
				ErrSocietyNotFound,
				societyID,
			)
		}
		return nil, constants.TransactionInternalError, err
	}
	accounts, err := MMS.queries().ListSocietyAccounts(
		ctx,
		pgtype.UUID{Bytes: societyID, Valid: true},
	)
	if err != nil {
		return nil, constants.TransactionInternalError,
			fmt.Errorf("list society accounts: %w", err)
	}

	perAccount := make([][]tb.Transfer, len(accounts))
	if len(accounts) <= 1 {
		for i, account := range accounts {
			transfers, err := MMS.fetchAccountTransfers(ctx, account.ID.Bytes)
			if err != nil {
				return nil, constants.TransactionInternalError,
					fmt.Errorf("fetch transfers for society account %x: %w", account.ID.Bytes, err)
			}
			perAccount[i] = transfers
		}
	} else {
		const maxParallel = 16
		sem := make(chan struct{}, min(len(accounts), maxParallel))
		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		for i, account := range accounts {
			sem <- struct{}{}
			wg.Add(1)
			go func(idx int, accID [16]byte) {
				defer wg.Done()
				defer func() { <-sem }()
				transfers, err := MMS.fetchAccountTransfers(ctx, accID)
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("fetch transfers for society account %x: %w", accID, err)
					}
					errMu.Unlock()
					return
				}
				perAccount[idx] = transfers
			}(i, account.ID.Bytes)
		}
		wg.Wait()
		if firstErr != nil {
			return nil, constants.TransactionInternalError, firstErr
		}
	}

	uniqueTransfers := make(map[[16]byte]tb.Transfer)
	transferOrder := make([][16]byte, 0)
	for _, transfers := range perAccount {
		for _, transfer := range transfers {
			transactionID := transfer.UserData128.Bytes()
			if transactionID == ([16]byte{}) {
				transactionID = transfer.ID.Bytes()
			}
			if _, exists := uniqueTransfers[transactionID]; !exists {
				transferOrder = append(transferOrder, transactionID)
				uniqueTransfers[transactionID] = transfer
			}
		}
	}

	result := make([]tb.Transfer, 0, len(transferOrder))
	for _, id := range transferOrder {
		result = append(result, uniqueTransfers[id])
	}
	return result, constants.TransactionSuccess, nil
}

// --- Shared Transaction Helpers ---

type ledgerEndpoint struct {
	id     [16]byte
	ledger uint32
	code   uint16
	poolID tb.Uint128
}

func (MMS MoneyModuleService) getAccountTransfers(
	ctx context.Context,
	id [16]byte,
	expectedType db.AccountType,
	role string,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	_, status, err := MMS.validateAccount(
		ctx,
		id,
		expectedType,
		role,
		constants.TransactionAccountNotFound,
		constants.TransactionAccountArchived,
	)
	if err != nil {
		return nil, status, err
	}

	transfers, err := MMS.fetchAccountTransfers(ctx, id)
	if err != nil {
		return nil,
			constants.TransactionInternalError,
			fmt.Errorf("failed to fetch %s transfers: %w", role, err)
	}
	return transfers, constants.TransactionSuccess, nil
}

// fetchAccountTransfers returns up to TigerBeetle's per-query limit of debits
// and credits for one account, bounded by TbTimeout.
func (MMS MoneyModuleService) fetchAccountTransfers(
	ctx context.Context,
	id [16]byte,
) ([]tb.Transfer, error) {
	filter := tb.AccountFilter{
		AccountID: tb.BytesToUint128(id),
		Limit:     8189,
		Flags: tb.AccountFilterFlags{
			Debits:  true,
			Credits: true,
		}.ToUint32(),
	}
	return callTigerBeetle(ctx, MMS.TbTimeout, "get account transfers",
		func() ([]tb.Transfer, error) { return MMS.Tb.GetAccountTransfers(filter) })
}

// helper to validate that a transfer has valid arguments
func validateTransferArgs(
	payer, payee [16]byte,
	amount uint64,
) (constants.TransactionStatus, error) {
	if amount == 0 {
		return constants.TransactionInvalidAmount,
			errors.New("transfer amount must be greater than zero")
	}
	if payer == payee {
		return constants.TransactionSameAccount,
			errors.New("payer and payee accounts must be different")
	}
	return constants.TransactionSuccess, nil
}

// helper to check that an account/budget exists, is not archived,
// and matches expectedType
func (MMS MoneyModuleService) validateAccount(
	ctx context.Context,
	id [16]byte,
	expectedType db.AccountType,
	role string,
	notFoundStatus constants.TransactionStatus,
	archivedStatus constants.TransactionStatus,
) (db.Account, constants.TransactionStatus, error) {
	pgID := pgtype.UUID{Bytes: id, Valid: true}
	details, err := MMS.queries().ReadAccount(ctx, pgID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Account{}, notFoundStatus, fmt.Errorf("%s account not found: %w", role, err)
		}
		return db.Account{}, constants.TransactionInternalError,
			fmt.Errorf("failed to read %s account: %w", role, err)
	}
	if details.ArchivedAt.Valid {
		return db.Account{}, archivedStatus, fmt.Errorf("%s account is archived", role)
	}
	if !details.AccountType.Valid {
		panic(fmt.Sprintf(
			"invariant violation: %s account_type is NULL in postgres",
			role,
		))
	}
	if details.AccountType.AccountType != expectedType {
		return db.Account{}, constants.TransactionInvalidAccountType, fmt.Errorf(
			"%s account has invalid type %s (expected %s)",
			role,
			details.AccountType.AccountType,
			expectedType,
		)
	}
	_, err = MMS.readActiveSociety(ctx, details.SocietyID.Bytes)
	if err != nil {
		if errors.Is(err, ErrSocietyArchived) {
			return db.Account{}, constants.TransactionSocietyArchived, err
		}
		return db.Account{}, constants.TransactionInternalError,
			fmt.Errorf("read society for %s account: %w", role, err)
	}
	return details, constants.TransactionSuccess, nil
}

func (MMS MoneyModuleService) sameLedgerTransfer(
	ctx context.Context,
	payer, payee [16]byte,
	amount uint64,
	expectedType db.AccountType,
) ([16]byte, constants.TransactionStatus, error) {
	if status, err := validateTransferArgs(payer, payee, amount); err != nil {
		return [16]byte{}, status, err
	}
	payerAccount, status, err := MMS.validateAccount(
		ctx,
		payer,
		expectedType,
		"payer",
		constants.TransactionPayerNotFound,
		constants.TransactionPayerArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	payeeAccount, status, err := MMS.validateAccount(
		ctx,
		payee,
		expectedType,
		"payee",
		constants.TransactionPayeeNotFound,
		constants.TransactionPayeeArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	if payerAccount.SocietyID.Bytes != payeeAccount.SocietyID.Bytes {
		return [16]byte{}, constants.TransactionSocietyMismatch, ErrSocietyMismatch
	}
	society, err := MMS.readActiveSociety(ctx, payerAccount.SocietyID.Bytes)
	if err != nil {
		return [16]byte{}, constants.TransactionInternalError, err
	}
	ledger, code := societyLedger(society, expectedType)

	txID := tb.ID()
	status, err = MMS.executeTransfers(ctx, []tb.Transfer{
		{
			ID:              txID,
			DebitAccountID:  tb.BytesToUint128(payer),
			CreditAccountID: tb.BytesToUint128(payee),
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          ledger,
			Code:            code,
		},
	})
	if err != nil {
		return [16]byte{}, status, err
	}
	return txID.Bytes(), status, nil
}

// Helper to transfer between two ledgers
func (MMS MoneyModuleService) crossLedgerTransfer(
	ctx context.Context,
	fromID, toID [16]byte,
	amount uint64,
	fromType, toType db.AccountType,
) ([16]byte, constants.TransactionStatus, error) {
	// In TigerBeetle, accounts cannot transfer to accounts on other ledgers.
	// Each ledger has a dedicated "liquidity pool" account acting as a bridge.
	// Say we are transferring between accounts A and B in ledgers 1 and 2:
	// we begin by transferring A into ledger 1's liquidity pool; if valid,
	// we transfer from ledger 2's liquidity pool into B.
	// If either transfer is invalid, TigerBeetle rolls back both atomically.
	if status, err := validateTransferArgs(fromID, toID, amount); err != nil {
		return [16]byte{}, status, err
	}
	fromAccount, status, err := MMS.validateAccount(
		ctx,
		fromID,
		fromType,
		"payer",
		constants.TransactionPayerNotFound,
		constants.TransactionPayerArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	toAccount, status, err := MMS.validateAccount(
		ctx,
		toID,
		toType,
		"payee",
		constants.TransactionPayeeNotFound,
		constants.TransactionPayeeArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	if fromAccount.SocietyID.Bytes != toAccount.SocietyID.Bytes {
		return [16]byte{}, constants.TransactionSocietyMismatch, ErrSocietyMismatch
	}
	society, err := MMS.readActiveSociety(ctx, fromAccount.SocietyID.Bytes)
	if err != nil {
		return [16]byte{}, constants.TransactionInternalError, err
	}
	from := societyLedgerEndpoint(society, fromAccount.SocietyID.Bytes, fromID, fromType)
	to := societyLedgerEndpoint(society, toAccount.SocietyID.Bytes, toID, toType)
	fromPool := from.poolID
	toPool := to.poolID

	// Shared logical transaction ID stored in UserData128 on both linked legs
	// so both TigerBeetle transfers correlate to a single transaction_id.
	txID := tb.ID()
	status, err = MMS.executeTransfers(ctx, []tb.Transfer{
		{
			ID:              tb.ID(),
			DebitAccountID:  tb.BytesToUint128(from.id),
			CreditAccountID: fromPool,
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          from.ledger,
			Code:            from.code,
			// Linked=true links this transfer atomically with the next one.
			Flags: tb.TransferFlags{Linked: true}.ToUint16(),
		},
		{
			ID:              tb.ID(),
			DebitAccountID:  toPool,
			CreditAccountID: tb.BytesToUint128(to.id),
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          to.ledger,
			Code:            to.code,
		},
	})
	if err != nil {
		return [16]byte{}, status, err
	}
	return txID.Bytes(), status, nil
}

func societyLedger(society db.Society, accountType db.AccountType) (uint32, uint16) {
	if accountType == db.AccountTypeVIRTUAL {
		return uint32(society.VirtualLedgerID), constants.VirtualAccountCode
	}
	return uint32(society.RealLedgerID), constants.RealAccountCode
}

func societyLedgerEndpoint(
	society db.Society,
	societyID [16]byte,
	id [16]byte,
	accountType db.AccountType,
) ledgerEndpoint {
	ledger, code := societyLedger(society, accountType)
	poolRole := "real-liquidity"
	if accountType == db.AccountTypeVIRTUAL {
		poolRole = "virtual-liquidity"
	}
	return ledgerEndpoint{
		id:     id,
		ledger: ledger,
		code:   code,
		poolID: constants.GetSocietySystemAccountID(societyID, poolRole),
	}
}

func (MMS MoneyModuleService) rootTransfer(
	ctx context.Context,
	accountID [16]byte,
	amount uint64,
	rootPays bool,
) ([16]byte, constants.TransactionStatus, error) {
	if amount == 0 {
		return [16]byte{}, constants.TransactionInvalidAmount,
			errors.New("transfer amount must be greater than zero")
	}
	account, txStatus, err := MMS.validateAccount(
		ctx,
		accountID,
		db.AccountTypeREAL,
		"account",
		constants.TransactionAccountNotFound,
		constants.TransactionAccountArchived,
	)
	if err != nil {
		return [16]byte{}, txStatus, err
	}
	society, err := MMS.readActiveSociety(ctx, account.SocietyID.Bytes)
	if err != nil {
		return [16]byte{}, constants.TransactionInternalError, err
	}
	worldID := constants.GetSocietySystemAccountID(account.SocietyID.Bytes, "world")
	debitID, creditID := tb.BytesToUint128(accountID), worldID
	if rootPays {
		debitID, creditID = worldID, tb.BytesToUint128(accountID)
	}
	txID := tb.ID()
	txStatus, err = MMS.executeTransfers(ctx, []tb.Transfer{{
		ID:              txID,
		DebitAccountID:  debitID,
		CreditAccountID: creditID,
		Amount:          tb.ToUint128(amount),
		UserData128:     txID,
		Ledger:          uint32(society.RealLedgerID),
		Code:            constants.RealAccountCode,
	}})
	if err != nil {
		return [16]byte{}, txStatus, err
	}
	return txID.Bytes(), txStatus, nil
}

func (MMS MoneyModuleService) executeTransfers(
	ctx context.Context,
	transfers []tb.Transfer,
) (constants.TransactionStatus, error) {
	results, err := callTigerBeetle(ctx, MMS.TbTimeout, "create transfers",
		func() ([]tb.CreateTransferResult, error) { return MMS.Tb.CreateTransfers(transfers) })
	if err != nil {
		return constants.TransactionInternalError,
			fmt.Errorf("failed to execute tigerbeetle transfer: %w", err)
	}
	if len(results) != len(transfers) {
		panic(fmt.Sprintf(
			"invariant violation: expected %d tigerbeetle transfer results, got %d",
			len(transfers),
			len(results),
		))
	}

	var rootCause tb.CreateTransferStatus
	allCreated := true
	foundCause := false
	for _, res := range results {
		if res.Status != tb.TransferCreated {
			allCreated = false
			if res.Status != tb.TransferLinkedEventFailed && !foundCause {
				rootCause = res.Status
				foundCause = true
			}
		}
	}
	if allCreated {
		return constants.TransactionSuccess, nil
	}
	if !foundCause {
		panic("invariant violation: linked transfer failed without root cause")
	}

	switch rootCause {
	case tb.TransferExceedsCredits, tb.TransferExceedsDebits:
		return constants.TransactionInsufficientFunds,
			fmt.Errorf("insufficient funds: %s", rootCause.String())
	case tb.TransferDebitAccountNotFound,
		tb.TransferCreditAccountNotFound,
		tb.TransferDebitAccountAlreadyClosed,
		tb.TransferCreditAccountAlreadyClosed,
		tb.TransferAccountsMustHaveTheSameLedger,
		tb.TransferTransferMustHaveTheSameLedgerAsAccounts:
		panic(fmt.Sprintf("postgres/tigerbeetle desync: %s", rootCause.String()))
	case tb.TransferAccountsMustBeDifferent,
		tb.TransferExists,
		tb.TransferLinkedEventChainOpen:
		panic(fmt.Sprintf("invariant violation: %s", rootCause.String()))
	default:
		return constants.TransactionTransferFailed,
			fmt.Errorf("tigerbeetle transfer failed: %s", rootCause.String())
	}
}
