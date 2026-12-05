package service

import (
	"context"
	"errors"
	"testing"
	"time"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// --- Fakes ---

type fakeAccountStore struct {
	accounts    map[[16]byte]db.Account
	societies   map[[16]byte]db.Society
	bankDetails map[[16]byte]db.BankDetails
	bankAudits  []string
	readErrors  map[[16]byte]error
	createErr   error
	archiveErr  error

	createdParams []db.CreateAccountParams
	archivedIDs   [][16]byte
}

func newFakeAccountStore() *fakeAccountStore {
	return &fakeAccountStore{
		accounts:    make(map[[16]byte]db.Account),
		societies:   make(map[[16]byte]db.Society),
		bankDetails: make(map[[16]byte]db.BankDetails),
		readErrors:  make(map[[16]byte]error),
	}
}

func (f *fakeAccountStore) CreateAccount(
	_ context.Context,
	arg db.CreateAccountParams,
) error {
	f.createdParams = append(f.createdParams, arg)
	if f.createErr != nil {
		return f.createErr
	}
	f.accounts[arg.ID.Bytes] = db.Account{
		ID:          arg.ID,
		AccountType: arg.AccountType,
		AccountName: arg.AccountName,
		OwnerType:   arg.OwnerType,
		OwnerID:     arg.OwnerID,
		SocietyID:   arg.SocietyID,
	}
	return nil
}

func (f *fakeAccountStore) ReadAccount(
	_ context.Context,
	id pgtype.UUID,
) (db.Account, error) {
	if err, ok := f.readErrors[id.Bytes]; ok {
		return db.Account{}, err
	}
	acc, ok := f.accounts[id.Bytes]
	if !ok {
		return db.Account{}, pgx.ErrNoRows
	}
	return acc, nil
}

func (f *fakeAccountStore) CreateSociety(
	_ context.Context,
	arg db.CreateSocietyParams,
) (db.Society, error) {
	society := db.Society{
		ID:              arg.ID,
		Name:            arg.Name,
		RealLedgerID:    100,
		VirtualLedgerID: 101,
	}
	f.societies[arg.ID.Bytes] = society
	return society, nil
}

func (f *fakeAccountStore) ReadSociety(
	_ context.Context,
	id pgtype.UUID,
) (db.Society, error) {
	if society, ok := f.societies[id.Bytes]; ok {
		return society, nil
	}
	if id.Bytes == constants.DefaultSocietyID {
		return db.Society{
			ID:              id,
			Name:            "Default Society",
			RealLedgerID:    int32(constants.RealAccountLedger),
			VirtualLedgerID: int32(constants.VirtualAccountLedger),
		}, nil
	}
	return db.Society{}, pgx.ErrNoRows
}

func (f *fakeAccountStore) ArchiveSociety(
	_ context.Context,
	id pgtype.UUID,
) error {
	society, err := f.ReadSociety(context.Background(), id)
	if err != nil {
		return err
	}
	society.IsArchived = true
	f.societies[id.Bytes] = society
	return nil
}

func (f *fakeAccountStore) ListSocietyAccounts(
	_ context.Context,
	societyID pgtype.UUID,
) ([]db.Account, error) {
	accounts := make([]db.Account, 0)
	for _, account := range f.accounts {
		if account.SocietyID.Bytes == societyID.Bytes {
			accounts = append(accounts, account)
		}
	}
	return accounts, nil
}

func (f *fakeAccountStore) ArchiveAccount(
	_ context.Context,
	id pgtype.UUID,
) error {
	f.archivedIDs = append(f.archivedIDs, id.Bytes)
	if f.archiveErr != nil {
		return f.archiveErr
	}
	if acc, ok := f.accounts[id.Bytes]; ok {
		acc.ArchivedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
		f.accounts[id.Bytes] = acc
	}
	return nil
}

func (f *fakeAccountStore) CreateBankDetails(
	_ context.Context,
	arg db.CreateBankDetailsParams,
) error {
	f.bankDetails[arg.AccountID.Bytes] = db.BankDetails{
		AccountID:        arg.AccountID,
		EncryptedDetails: append([]byte(nil), arg.EncryptedDetails...),
	}
	f.bankAudits = append(f.bankAudits, "CREATE")
	return nil
}

func (f *fakeAccountStore) ReadBankDetails(
	_ context.Context,
	accountID pgtype.UUID,
) (db.BankDetails, error) {
	record, ok := f.bankDetails[accountID.Bytes]
	if !ok {
		return db.BankDetails{}, pgx.ErrNoRows
	}
	f.bankAudits = append(f.bankAudits, "READ")
	record.EncryptedDetails = append([]byte(nil), record.EncryptedDetails...)
	return record, nil
}

func (f *fakeAccountStore) UpdateBankDetails(
	_ context.Context,
	arg db.UpdateBankDetailsParams,
) error {
	if _, ok := f.bankDetails[arg.AccountID.Bytes]; !ok {
		return pgx.ErrNoRows
	}
	f.bankDetails[arg.AccountID.Bytes] = db.BankDetails{
		AccountID:        arg.AccountID,
		EncryptedDetails: append([]byte(nil), arg.EncryptedDetails...),
	}
	f.bankAudits = append(f.bankAudits, "UPDATE")
	return nil
}

func (f *fakeAccountStore) ArchiveBankDetails(
	_ context.Context,
	accountID pgtype.UUID,
) error {
	if _, ok := f.bankDetails[accountID.Bytes]; !ok {
		return pgx.ErrNoRows
	}
	delete(f.bankDetails, accountID.Bytes)
	f.bankAudits = append(f.bankAudits, "ARCHIVE")
	return nil
}

type fakeTBClient struct {
	tb.Client // embed interface so only used methods need implementation

	createAccountsRes []tb.CreateAccountResult
	createAccountsErr error
	createdAccounts   []tb.Account

	createTransfersRes []tb.CreateTransferResult
	createTransfersErr error
	createdTransfers   []tb.Transfer

	accountTransfersRes  []tb.Transfer
	accountTransfersErr  error
	lastAccountFilter    tb.AccountFilter
	accountTransfersByID map[[16]byte][]tb.Transfer
}

func (f *fakeTBClient) CreateAccounts(
	accounts []tb.Account,
) ([]tb.CreateAccountResult, error) {
	f.createdAccounts = append(f.createdAccounts, accounts...)
	if f.createAccountsErr != nil {
		return nil, f.createAccountsErr
	}
	return f.createAccountsRes, nil
}

func (f *fakeTBClient) CreateTransfers(
	transfers []tb.Transfer,
) ([]tb.CreateTransferResult, error) {
	f.createdTransfers = append(f.createdTransfers, transfers...)
	if f.createTransfersErr != nil {
		return nil, f.createTransfersErr
	}
	return f.createTransfersRes, nil
}

func (f *fakeTBClient) GetAccountTransfers(
	filter tb.AccountFilter,
) ([]tb.Transfer, error) {
	f.lastAccountFilter = filter
	if f.accountTransfersErr != nil {
		return nil, f.accountTransfersErr
	}
	if transfers, ok := f.accountTransfersByID[filter.AccountID.Bytes()]; ok {
		return transfers, nil
	}
	return f.accountTransfersRes, nil
}

// --- Helpers ---

func testUUID(lastByte byte) [16]byte {
	return [16]byte{
		0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x47, 0x88,
		0x89, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, lastByte,
	}
}

func makeAccount(
	id [16]byte,
	accType db.AccountType,
	archived bool,
) db.Account {
	acc := db.Account{
		ID:          pgtype.UUID{Bytes: id, Valid: true},
		AccountType: db.NullAccountType{AccountType: accType, Valid: true},
		AccountName: "test-account",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgtype.UUID{Bytes: testUUID(0x99), Valid: true},
		SocietyID:   pgtype.UUID{Bytes: constants.DefaultSocietyID, Valid: true},
	}
	if archived {
		acc.ArchivedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
	}
	return acc
}

func tbResults(statuses ...tb.CreateTransferStatus) []tb.CreateTransferResult {
	out := make([]tb.CreateTransferResult, len(statuses))
	for i, s := range statuses {
		out[i] = tb.CreateTransferResult{Status: s}
	}
	return out
}

func seedLiquidityPools(store *fakeAccountStore) {
	realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
	virtualLP := constants.GetVirtualLedgerLiquidityBookId().Bytes()
	store.accounts[realLP] = makeAccount(realLP, db.AccountTypeREAL, false)
	store.accounts[virtualLP] = makeAccount(virtualLP, db.AccountTypeVIRTUAL, false)
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic, but did not panic")
		}
	}()
	fn()
}

// --- Account CRUD Tests ---

func TestCreateAccount(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)

	t.Run("success", func(t *testing.T) {
		store := newFakeAccountStore()
		tbClient := &fakeTBClient{
			createAccountsRes: []tb.CreateAccountResult{
				{Status: tb.AccountCreated},
			},
		}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		err := svc.CreateAccount(ctx, id, "Main Wallet", "USER", constants.ACCOUNT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(store.createdParams) != 1 {
			t.Fatalf("expected 1 postgres insert, got %d", len(store.createdParams))
		}
		if got := store.createdParams[0].AccountName; got != "Main Wallet" {
			t.Errorf("expected AccountName 'Main Wallet', got %q", got)
		}
		if len(tbClient.createdAccounts) != 1 {
			t.Fatalf("expected 1 tb account, got %d", len(tbClient.createdAccounts))
		}
		acc := tbClient.createdAccounts[0]
		if acc.ID != tb.BytesToUint128(id) {
			t.Errorf("unexpected tigerbeetle account ID")
		}
		if acc.Ledger != constants.RealAccountLedger {
			t.Errorf(
				"expected ledger %d, got %d",
				constants.RealAccountLedger,
				acc.Ledger,
			)
		}
		wantFlags := tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16()
		if acc.Flags != wantFlags {
			t.Errorf("expected flags %d, got %d", wantFlags, acc.Flags)
		}
	})

	t.Run("postgres error skips tigerbeetle", func(t *testing.T) {
		store := newFakeAccountStore()
		store.createErr = errors.New("db down")
		tbClient := &fakeTBClient{}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		err := svc.CreateAccount(ctx, id, "Main", "USER", constants.ACCOUNT)
		if err == nil {
			t.Fatalf("expected error, got nil")
		}
		if len(tbClient.createdAccounts) != 0 {
			t.Fatalf("expected tigerbeetle not to be called on postgres error")
		}
	})

	t.Run("tigerbeetle error propagated", func(t *testing.T) {
		store := newFakeAccountStore()
		tbClient := &fakeTBClient{createAccountsErr: errors.New("tb down")}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		err := svc.CreateAccount(ctx, id, "Main", "USER", constants.ACCOUNT)
		if err == nil {
			t.Fatalf("expected error, got nil")
		}
	})
}

func TestCreateAccountForSocietyUsesSocietyLedgerAndMetadata(t *testing.T) {
	ctx := context.Background()
	societyID := testUUID(41)
	store := newFakeAccountStore()
	store.societies[societyID] = db.Society{
		ID:              pgtype.UUID{Bytes: societyID, Valid: true},
		Name:            "North",
		RealLedgerID:    120,
		VirtualLedgerID: 121,
	}
	tbClient := &fakeTBClient{
		createAccountsRes: []tb.CreateAccountResult{{Status: tb.AccountCreated}},
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	walletID := testUUID(42)
	if err := svc.CreateAccountForSociety(
		ctx, walletID, "Main", "USER", constants.ACCOUNT, societyID,
	); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if store.createdParams[0].SocietyID.Bytes != societyID {
		t.Fatalf("expected Postgres society_id %x, got %x", societyID, store.createdParams[0].SocietyID.Bytes)
	}
	if got := tbClient.createdAccounts[0].Ledger; got != 120 {
		t.Fatalf("expected society real ledger 120, got %d", got)
	}
}

func TestCreateAccountForSocietyRequiresActiveSociety(t *testing.T) {
	ctx := context.Background()
	archivedID, missingID := testUUID(43), testUUID(44)
	store := newFakeAccountStore()
	store.societies[archivedID] = db.Society{
		ID:         pgtype.UUID{Bytes: archivedID, Valid: true},
		IsArchived: true,
	}
	tbClient := &fakeTBClient{}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	for _, test := range []struct {
		name      string
		societyID [16]byte
		wantErr   error
	}{
		{name: "missing", societyID: missingID, wantErr: ErrSocietyNotFound},
		{name: "archived", societyID: archivedID, wantErr: ErrSocietyArchived},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := svc.CreateAccountForSociety(
				ctx, testUUID(45), "Main", "USER", constants.ACCOUNT, test.societyID,
			)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("expected %v, got %v", test.wantErr, err)
			}
		})
	}
	if len(store.createdParams) != 0 || len(tbClient.createdAccounts) != 0 {
		t.Fatal("account creation must stop before Postgres/TigerBeetle writes")
	}
}

func TestCreateSocietyInitializesIsolatedTigerBeetleAccounts(t *testing.T) {
	ctx := context.Background()
	store := newFakeAccountStore()
	tbClient := &fakeTBClient{
		createAccountsRes: []tb.CreateAccountResult{
			{Status: tb.AccountCreated},
			{Status: tb.AccountCreated},
			{Status: tb.AccountCreated},
		},
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	society, err := svc.CreateSociety(ctx, "North")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(tbClient.createdAccounts) != 3 {
		t.Fatalf("expected three society system accounts, got %d", len(tbClient.createdAccounts))
	}
	if tbClient.createdAccounts[0].Ledger != uint32(society.RealLedgerID) ||
		tbClient.createdAccounts[2].Ledger != uint32(society.VirtualLedgerID) {
		t.Fatalf("society system accounts use incorrect ledgers: %+v", tbClient.createdAccounts)
	}
	if tbClient.createdAccounts[0].ID == tbClient.createdAccounts[1].ID ||
		tbClient.createdAccounts[0].ID == tbClient.createdAccounts[2].ID ||
		tbClient.createdAccounts[1].ID == tbClient.createdAccounts[2].ID {
		t.Fatal("society system account IDs must be unique")
	}
}

func TestReadAccount(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)

	t.Run("success active user account", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Queries: store}

		ownerType, ownerID, _, name, isArchived, err :=
			svc.ReadAccount(ctx, id, constants.ACCOUNT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ownerType != pb.OwnerType_USER {
			t.Errorf("expected USER, got %v", ownerType)
		}
		if name != "test-account" {
			t.Errorf("expected 'test-account', got %q", name)
		}
		if isArchived {
			t.Errorf("expected isArchived=false")
		}
		if len(ownerID.GetValue()) != 16 {
			t.Errorf("expected 16-byte ownerID, got %d", len(ownerID.GetValue()))
		}
	})

	t.Run("success archived org account", func(t *testing.T) {
		store := newFakeAccountStore()
		acc := makeAccount(id, db.AccountTypeREAL, true)
		acc.OwnerType = db.OwnerTypeORGANISATION
		store.accounts[id] = acc
		svc := MoneyModuleService{Queries: store}

		ownerType, _, _, _, isArchived, err :=
			svc.ReadAccount(ctx, id, constants.ACCOUNT)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ownerType != pb.OwnerType_ORG {
			t.Errorf("expected ORG, got %v", ownerType)
		}
		if !isArchived {
			t.Errorf("expected isArchived=true")
		}
	})

	t.Run("not found returns error", func(t *testing.T) {
		store := newFakeAccountStore()
		svc := MoneyModuleService{Queries: store}

		_, _, _, _, _, err := svc.ReadAccount(ctx, id, constants.ACCOUNT)
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("expected pgx.ErrNoRows, got %v", err)
		}
	})

	t.Run("system account owner type reads as not found", func(t *testing.T) {
		store := newFakeAccountStore()
		acc := makeAccount(id, db.AccountTypeREAL, false)
		acc.OwnerType = db.OwnerTypePLATFORM
		store.accounts[id] = acc
		svc := MoneyModuleService{Queries: store}

		_, _, _, _, _, err := svc.ReadAccount(ctx, id, constants.ACCOUNT)
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("expected not-found error for system account, got %v", err)
		}
	})
}

func TestArchiveAccount(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)

	t.Run("success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Queries: store}

		if err := svc.ArchiveAccount(ctx, id); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !store.accounts[id].ArchivedAt.Valid {
			t.Errorf("expected account to be marked archived")
		}
	})

	t.Run("error propagated", func(t *testing.T) {
		store := newFakeAccountStore()
		store.archiveErr = errors.New("archive failed")
		svc := MoneyModuleService{Queries: store}

		if err := svc.ArchiveAccount(ctx, id); err == nil {
			t.Fatalf("expected error, got nil")
		}
	})
}

// --- AccountToAccount Tests ---

func TestAccountToAccount_Success(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(1), testUUID(2)

	store := newFakeAccountStore()
	store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
	store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)

	tbClient := &fakeTBClient{
		createTransfersRes: tbResults(tb.TransferCreated),
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	txID, status, err := svc.AccountToAccount(ctx, payer, payee, 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != constants.TransactionSuccess {
		t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
	}
	if len(tbClient.createdTransfers) != 1 {
		t.Fatalf("expected 1 transfer, got %d", len(tbClient.createdTransfers))
	}
	tr := tbClient.createdTransfers[0]
	if txID == ([16]byte{}) || txID != tr.ID.Bytes() || txID != tr.UserData128.Bytes() {
		t.Errorf("expected txID to match transfer ID and UserData128")
	}
	if tr.DebitAccountID != tb.BytesToUint128(payer) ||
		tr.CreditAccountID != tb.BytesToUint128(payee) {
		t.Errorf("unexpected debit/credit account IDs")
	}
	if tr.Amount != tb.ToUint128(500) {
		t.Errorf("expected amount 500, got %v", tr.Amount)
	}
	if tr.Ledger != constants.RealAccountLedger ||
		tr.Code != constants.RealAccountCode {
		t.Errorf("expected RealAccountLedger/Code, got %d/%d", tr.Ledger, tr.Code)
	}
	if tr.Flags != 0 {
		t.Errorf("expected Flags=0, got %d", tr.Flags)
	}
}

type accountToAccountErrorCase struct {
	name       string
	payer      [16]byte
	payee      [16]byte
	amount     uint64
	setup      func(store *fakeAccountStore, tbClient *fakeTBClient)
	wantStatus constants.TransactionStatus
}

func runAccountToAccountErrorCases(t *testing.T, tests []accountToAccountErrorCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			txID, status, err :=
				svc.AccountToAccount(ctx, tc.payer, tc.payee, tc.amount)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if txID != ([16]byte{}) {
				t.Fatalf("expected zero txID on error, got %x", txID)
			}
			if status != tc.wantStatus {
				t.Fatalf("expected status %s, got %s", tc.wantStatus, status)
			}
		})
	}
}

func TestAccountToAccount_ValidationErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:       "zero amount",
			payer:      payer,
			payee:      payee,
			amount:     0,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionInvalidAmount,
		},
		{
			name:       "same account",
			payer:      payer,
			payee:      payer,
			amount:     100,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionSameAccount,
		},
		{
			name:   "payer not found",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayerNotFound,
		},
		{
			name:   "payer db error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.readErrors[payer] = errors.New("connection reset")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "payer archived",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, true)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayerArchived,
		},
		{
			name:   "payer is virtual budget",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToAccountRejectsCrossSocietyTransfer(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(51), testUUID(52)
	societyA, societyB := testUUID(61), testUUID(62)
	store := newFakeAccountStore()
	store.societies[societyA] = db.Society{
		ID: pgtype.UUID{Bytes: societyA, Valid: true}, RealLedgerID: 120, VirtualLedgerID: 121,
	}
	store.societies[societyB] = db.Society{
		ID: pgtype.UUID{Bytes: societyB, Valid: true}, RealLedgerID: 122, VirtualLedgerID: 123,
	}
	payerAccount := makeAccount(payer, db.AccountTypeREAL, false)
	payerAccount.SocietyID = pgtype.UUID{Bytes: societyA, Valid: true}
	payeeAccount := makeAccount(payee, db.AccountTypeREAL, false)
	payeeAccount.SocietyID = pgtype.UUID{Bytes: societyB, Valid: true}
	store.accounts[payer] = payerAccount
	store.accounts[payee] = payeeAccount
	tbClient := &fakeTBClient{}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	_, status, err := svc.AccountToAccount(ctx, payer, payee, 25)
	if err == nil || status != constants.TransactionSocietyMismatch {
		t.Fatalf("expected society mismatch, got status %s and error %v", status, err)
	}
	if len(tbClient.createdTransfers) != 0 {
		t.Fatal("cross-society transfer must not reach TigerBeetle")
	}
}

func TestAccountToAccountRejectsArchivedSociety(t *testing.T) {
	ctx := context.Background()
	payer, payee, societyID := testUUID(71), testUUID(72), testUUID(73)
	store := newFakeAccountStore()
	store.societies[societyID] = db.Society{
		ID:              pgtype.UUID{Bytes: societyID, Valid: true},
		IsArchived:      true,
		RealLedgerID:    130,
		VirtualLedgerID: 131,
	}
	payerAccount := makeAccount(payer, db.AccountTypeREAL, false)
	payerAccount.SocietyID = pgtype.UUID{Bytes: societyID, Valid: true}
	payeeAccount := makeAccount(payee, db.AccountTypeREAL, false)
	payeeAccount.SocietyID = pgtype.UUID{Bytes: societyID, Valid: true}
	store.accounts[payer] = payerAccount
	store.accounts[payee] = payeeAccount
	tbClient := &fakeTBClient{}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	_, status, err := svc.AccountToAccount(ctx, payer, payee, 25)
	if err == nil || status != constants.TransactionSocietyArchived {
		t.Fatalf("expected archived society rejection, got status %s and error %v", status, err)
	}
	if len(tbClient.createdTransfers) != 0 {
		t.Fatal("archived-society transfer must not reach TigerBeetle")
	}
}

func TestGetAllSocietyTransfersDoesNotLeakOtherSocieties(t *testing.T) {
	ctx := context.Background()
	targetID, otherID := testUUID(81), testUUID(82)
	targetWallet, otherWallet := testUUID(83), testUUID(84)
	store := newFakeAccountStore()
	store.societies[targetID] = db.Society{ID: pgtype.UUID{Bytes: targetID, Valid: true}}
	store.societies[otherID] = db.Society{ID: pgtype.UUID{Bytes: otherID, Valid: true}}
	targetAccount := makeAccount(targetWallet, db.AccountTypeREAL, false)
	targetAccount.SocietyID = pgtype.UUID{Bytes: targetID, Valid: true}
	otherAccount := makeAccount(otherWallet, db.AccountTypeREAL, false)
	otherAccount.SocietyID = pgtype.UUID{Bytes: otherID, Valid: true}
	store.accounts[targetWallet] = targetAccount
	store.accounts[otherWallet] = otherAccount
	targetTransfer := tb.Transfer{ID: tb.ID(), UserData128: tb.BytesToUint128(testUUID(85))}
	otherTransfer := tb.Transfer{ID: tb.ID(), UserData128: tb.BytesToUint128(testUUID(86))}
	tbClient := &fakeTBClient{
		accountTransfersByID: map[[16]byte][]tb.Transfer{
			targetWallet: {targetTransfer},
			otherWallet:  {otherTransfer},
		},
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	transfers, status, err := svc.GetAllSocietyTransfers(ctx, targetID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != constants.TransactionSuccess {
		t.Fatalf("expected success, got %s", status)
	}
	if len(transfers) != 1 || transfers[0].UserData128 != targetTransfer.UserData128 {
		t.Fatalf("expected only target society transfer, got %+v", transfers)
	}
}

func TestAccountToAccount_PayeeErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:   "payee not found",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayeeNotFound,
		},
		{
			name:   "payee db error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.readErrors[payee] = errors.New("connection reset")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "payee archived",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, true)
			},
			wantStatus: constants.TransactionPayeeArchived,
		},
		{
			name:   "payee is virtual budget",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToAccount_TigerBeetleErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	seedBoth := func(store *fakeAccountStore) {
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
	}
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:   "tigerbeetle transport error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersErr = errors.New("tb timeout")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "insufficient funds exceeds credits",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExceedsCredits)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:   "insufficient funds exceeds debits",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExceedsDebits)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:   "unmapped tigerbeetle failure",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferOverflowsDebits)
			},
			wantStatus: constants.TransactionTransferFailed,
		},
	})
}

func TestAccountToAccount_Panics(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(1), testUUID(2)
	seedBoth := func(store *fakeAccountStore) {
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
	}

	tests := []struct {
		name  string
		setup func(store *fakeAccountStore, tbClient *fakeTBClient)
	}{
		{
			name: "payer NULL account_type",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				acc := makeAccount(payer, db.AccountTypeREAL, false)
				acc.AccountType.Valid = false
				store.accounts[payer] = acc
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
		},
		{
			name: "payee NULL account_type",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				acc := makeAccount(payee, db.AccountTypeREAL, false)
				acc.AccountType.Valid = false
				store.accounts[payee] = acc
			},
		},
		{
			name: "unexpected result count",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults()
			},
		},
		{
			name: "desync debit account not found",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferDebitAccountNotFound)
			},
		},
		{
			name: "desync credit account closed",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferCreditAccountAlreadyClosed,
				)
			},
		},
		{
			name: "desync ledger mismatch",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferAccountsMustHaveTheSameLedger,
				)
			},
		},
		{
			name: "invariant duplicate transfer ID",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExists)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			assertPanics(t, func() {
				_, _, _ = svc.AccountToAccount(ctx, payer, payee, 100)
			})
		})
	}
}

// --- BudgetToBudget Tests ---

func TestBudgetToBudget(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(10), testUUID(11)

	t.Run("success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)

		tbClient := &fakeTBClient{
			createTransfersRes: tbResults(tb.TransferCreated),
		}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		txID, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if status != constants.TransactionSuccess {
			t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
		}
		tr := tbClient.createdTransfers[0]
		if txID == ([16]byte{}) || txID != tr.ID.Bytes() {
			t.Errorf("expected txID to match transfer ID")
		}
		if tr.Ledger != constants.VirtualAccountLedger ||
			tr.Code != constants.VirtualAccountCode {
			t.Errorf("expected virtual ledger/code, got %d/%d", tr.Ledger, tr.Code)
		}
	})

	t.Run("rejects real account as payer", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}

		_, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})

	t.Run("rejects real account as payee", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}

		_, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})
}

// --- AccountToBudget Tests ---

func TestAccountToBudget_Success(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(20), testUUID(21)

	store := newFakeAccountStore()
	seedLiquidityPools(store)
	store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
	store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)

	tbClient := &fakeTBClient{
		createTransfersRes: tbResults(tb.TransferCreated, tb.TransferCreated),
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	txID, status, err := svc.AccountToBudget(ctx, accID, budgetID, 1000)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != constants.TransactionSuccess {
		t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
	}
	if len(tbClient.createdTransfers) != 2 {
		t.Fatalf("expected 2 linked transfers, got %d", len(tbClient.createdTransfers))
	}

	leg1, leg2 := tbClient.createdTransfers[0], tbClient.createdTransfers[1]
	if txID == ([16]byte{}) ||
		leg1.UserData128.Bytes() != txID ||
		leg2.UserData128.Bytes() != txID {
		t.Errorf("expected both linked legs to share txID in UserData128")
	}
	if leg1.DebitAccountID != tb.BytesToUint128(accID) ||
		leg1.CreditAccountID != constants.GetRealLedgerLiquidityBookId() {
		t.Errorf("leg 1 debit/credit mismatch")
	}
	expectedLinkedFlag := tb.TransferFlags{Linked: true}.ToUint16()
	if leg1.Ledger != constants.RealAccountLedger || leg1.Flags != expectedLinkedFlag {
		t.Errorf("leg 1 mismatch: ledger=%d flags=%d", leg1.Ledger, leg1.Flags)
	}
	if leg2.DebitAccountID != constants.GetVirtualLedgerLiquidityBookId() ||
		leg2.CreditAccountID != tb.BytesToUint128(budgetID) {
		t.Errorf("leg 2 debit/credit mismatch")
	}
	if leg2.Ledger != constants.VirtualAccountLedger || leg2.Flags != 0 {
		t.Errorf("leg 2 mismatch: ledger=%d flags=%d", leg2.Ledger, leg2.Flags)
	}
}

type accountToBudgetErrorCase struct {
	name       string
	accID      [16]byte
	budgetID   [16]byte
	amount     uint64
	setup      func(store *fakeAccountStore, tbClient *fakeTBClient)
	wantStatus constants.TransactionStatus
}

func runAccountToBudgetErrorCases(t *testing.T, tests []accountToBudgetErrorCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			txID, status, err :=
				svc.AccountToBudget(ctx, tc.accID, tc.budgetID, tc.amount)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if txID != ([16]byte{}) {
				t.Fatalf("expected zero txID on error, got %x", txID)
			}
			if status != tc.wantStatus {
				t.Fatalf("expected status %s, got %s", tc.wantStatus, status)
			}
		})
	}
}

func TestAccountToBudget_ValidationErrors(t *testing.T) {
	accID, budgetID := testUUID(20), testUUID(21)
	runAccountToBudgetErrorCases(t, []accountToBudgetErrorCase{
		{
			name:       "zero amount",
			accID:      accID,
			budgetID:   budgetID,
			amount:     0,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionInvalidAmount,
		},
		{
			name:       "same UUID",
			accID:      accID,
			budgetID:   accID,
			amount:     100,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionSameAccount,
		},
		{
			name:     "account is virtual instead of real",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeVIRTUAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
		{
			name:     "budget not found",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayeeNotFound,
		},
		{
			name:     "budget archived",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, true)
			},
			wantStatus: constants.TransactionPayeeArchived,
		},
		{
			name:     "budget is real instead of virtual",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToBudget_TigerBeetleErrors(t *testing.T) {
	accID, budgetID := testUUID(20), testUUID(21)
	seedValid := func(store *fakeAccountStore) {
		seedLiquidityPools(store)
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
	}
	runAccountToBudgetErrorCases(t, []accountToBudgetErrorCase{
		{
			name:     "leg 0 insufficient funds fails linked chain",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferExceedsCredits,
					tb.TransferLinkedEventFailed,
				)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:     "leg 1 insufficient funds fails linked chain",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferExceedsDebits,
				)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:     "tigerbeetle transport error",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersErr = errors.New("network error")
			},
			wantStatus: constants.TransactionInternalError,
		},
	})
}

func TestAccountToBudget_Panics(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(20), testUUID(21)
	seedValid := func(store *fakeAccountStore) {
		seedLiquidityPools(store)
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
	}

	tests := []struct {
		name  string
		setup func(store *fakeAccountStore, tbClient *fakeTBClient)
	}{
		{
			name: "missing real liquidity pool in postgres",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
		},
		{
			name: "missing virtual liquidity pool in postgres",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
				store.accounts[realLP] = makeAccount(realLP, db.AccountTypeREAL, false)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
		},
		{
			name: "wrong result count",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(tb.TransferCreated)
			},
		},
		{
			name: "linked failure with no root cause",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferLinkedEventFailed,
				)
			},
		},
		{
			name: "desync on leg 2",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferCreditAccountNotFound,
				)
			},
		},
		{
			name: "linked event chain open",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferLinkedEventChainOpen,
				)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			assertPanics(t, func() {
				_, _, _ = svc.AccountToBudget(ctx, accID, budgetID, 100)
			})
		})
	}
}

// --- GetAllAccountTransfers / GetAllBudgetTransfers Tests ---

func TestGetAllTransfers(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(30), testUUID(31)

	t.Run("account transfers success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		wantTransfers := []tb.Transfer{{ID: tb.ID(), Amount: tb.ToUint128(50)}}
		tbClient := &fakeTBClient{accountTransfersRes: wantTransfers}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		got, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if status != constants.TransactionSuccess {
			t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
		}
		if len(got) != 1 || got[0].ID != wantTransfers[0].ID {
			t.Errorf("unexpected transfers returned: %+v", got)
		}
		if tbClient.lastAccountFilter.AccountID != tb.BytesToUint128(accID) {
			t.Errorf("unexpected AccountFilter.AccountID")
		}
		flags := tbClient.lastAccountFilter.AccountFilterFlags()
		limit := tbClient.lastAccountFilter.Limit
		if !flags.Debits || !flags.Credits || limit == 0 {
			t.Errorf("unexpected filter flags=%+v limit=%d", flags, limit)
		}
	})

	t.Run("budget transfers success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
		tbClient := &fakeTBClient{accountTransfersRes: []tb.Transfer{{ID: tb.ID()}}}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		got, status, err := svc.GetAllBudgetTransfers(ctx, budgetID)
		if err != nil || status != constants.TransactionSuccess || len(got) != 1 {
			t.Fatalf("unexpected: got=%d status=%s err=%v", len(got), status, err)
		}
	})

	t.Run("account not found", func(t *testing.T) {
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: newFakeAccountStore()}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionAccountNotFound {
			t.Fatalf("expected TransactionAccountNotFound, got (%s, %v)", status, err)
		}
	})

	t.Run("account archived", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, true)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionAccountArchived {
			t.Fatalf("expected TransactionAccountArchived, got (%s, %v)", status, err)
		}
	})

	t.Run("wrong account type rejected", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}
		_, status, err := svc.GetAllBudgetTransfers(ctx, accID)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})

	t.Run("tigerbeetle error", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		tbClient := &fakeTBClient{accountTransfersErr: errors.New("tb down")}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionInternalError {
			t.Fatalf("expected TransactionInternalError, got (%s, %v)", status, err)
		}
	})
}
