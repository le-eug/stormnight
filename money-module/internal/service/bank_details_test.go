package service

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestBankDetailsLifecycleEncryptsMasksAuditsAndDestroys(t *testing.T) {
	ctx := context.Background()
	accountID := testUUID(91)
	store := newFakeAccountStore()
	store.accounts[accountID] = makeAccount(accountID, db.AccountTypeREAL, false)
	svc := MoneyModuleService{
		Queries:           store,
		BankEncryptionKey: testBankEncryptionKey(t),
	}

	created, err := svc.CreateBankDetails(ctx, accountID, "062-000", "12345678", "  Alex Example ")
	if err != nil {
		t.Fatalf("create bank details: %v", err)
	}
	if created.GetMaskedAccountNumber() != "****5678" ||
		created.GetBsb() != "062-000" ||
		created.GetAccountHolderName() != "Alex Example" {
		t.Fatalf("unexpected create response: %+v", created)
	}
	record := store.bankDetails[accountID]
	if strings.Contains(string(record.EncryptedDetails), "12345678") ||
		strings.Contains(string(record.EncryptedDetails), "062-000") ||
		strings.Contains(string(record.EncryptedDetails), "Alex Example") {
		t.Fatal("bank details were stored without encryption")
	}

	read, err := svc.ReadBankDetails(ctx, accountID)
	if err != nil {
		t.Fatalf("read bank details: %v", err)
	}
	if read.GetMaskedAccountNumber() != "****5678" ||
		read.GetBsb() != "062-000" ||
		read.GetAccountHolderName() != "Alex Example" {
		t.Fatalf("unexpected read response: %+v", read)
	}

	updated, err := svc.UpdateBankDetails(ctx, accountID, "062000", "987654", "Corrected Name")
	if err != nil {
		t.Fatalf("update bank details: %v", err)
	}
	if updated.GetMaskedAccountNumber() != "****7654" ||
		updated.GetBsb() != "062-000" ||
		updated.GetAccountHolderName() != "Corrected Name" {
		t.Fatalf("unexpected update response: %+v", updated)
	}

	if err := svc.ArchiveBankDetails(ctx, accountID); err != nil {
		t.Fatalf("archive bank details: %v", err)
	}
	if _, ok := store.bankDetails[accountID]; ok {
		t.Fatal("archived bank details were not destroyed")
	}
	if _, err := svc.ReadBankDetails(ctx, accountID); !errors.Is(err, ErrBankDetailsNotFound) {
		t.Fatalf("expected bank details not found after archive, got %v", err)
	}
	wantAudits := []string{"CREATE", "READ", "UPDATE", "ARCHIVE"}
	if len(store.bankAudits) != len(wantAudits) {
		t.Fatalf("unexpected audit actions: %v", store.bankAudits)
	}
	for i := range wantAudits {
		if store.bankAudits[i] != wantAudits[i] {
			t.Fatalf("unexpected audit actions: %v", store.bankAudits)
		}
	}
}

func TestCreateBankDetailsValidatesInputAndRealActiveAccount(t *testing.T) {
	ctx := context.Background()
	accountID, missingID, budgetID, archivedID, archivedSocietyID :=
		testUUID(92), testUUID(93), testUUID(94), testUUID(95), testUUID(96)
	store := newFakeAccountStore()
	store.accounts[accountID] = makeAccount(accountID, db.AccountTypeREAL, false)
	store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
	store.accounts[archivedID] = makeAccount(archivedID, db.AccountTypeREAL, true)
	archivedSocietyAccount := makeAccount(archivedSocietyID, db.AccountTypeREAL, false)
	archivedSocietyAccount.SocietyID = pgtype.UUID{Bytes: testUUID(97), Valid: true}
	store.accounts[archivedSocietyID] = archivedSocietyAccount
	store.societies[testUUID(97)] = db.Society{
		ID:         pgtype.UUID{Bytes: testUUID(97), Valid: true},
		IsArchived: true,
	}
	svc := MoneyModuleService{
		Queries:           store,
		BankEncryptionKey: testBankEncryptionKey(t),
	}

	for _, test := range []struct {
		name      string
		accountID [16]byte
		bsb       string
		number    string
		holder    string
		wantErr   error
	}{
		{name: "short BSB", accountID: accountID, bsb: "06200", number: "123456", holder: "Name", wantErr: ErrInvalidBankDetails},
		{name: "invalid BSB character", accountID: accountID, bsb: "062-00x", number: "123456", holder: "Name", wantErr: ErrInvalidBankDetails},
		{name: "short account number", accountID: accountID, bsb: "062000", number: "12345", holder: "Name", wantErr: ErrInvalidBankDetails},
		{name: "long account number", accountID: accountID, bsb: "062000", number: "1234567890", holder: "Name", wantErr: ErrInvalidBankDetails},
		{name: "empty holder", accountID: accountID, bsb: "062000", number: "123456", holder: "  ", wantErr: ErrInvalidBankDetails},
		{name: "missing account", accountID: missingID, bsb: "062000", number: "123456", holder: "Name", wantErr: ErrBankAccountNotFound},
		{name: "budget account", accountID: budgetID, bsb: "062000", number: "123456", holder: "Name", wantErr: ErrBankDetailsAccountIsBudget},
		{name: "archived account", accountID: archivedID, bsb: "062000", number: "123456", holder: "Name", wantErr: ErrBankAccountArchived},
		{name: "archived society", accountID: archivedSocietyID, bsb: "062000", number: "123456", holder: "Name", wantErr: ErrBankSocietyArchived},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := svc.CreateBankDetails(
				ctx, test.accountID, test.bsb, test.number, test.holder,
			)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("expected %v, got %v", test.wantErr, err)
			}
		})
	}
}

func TestReadAndArchiveBankDetailsReturnNotFound(t *testing.T) {
	svc := MoneyModuleService{
		Queries:           newFakeAccountStore(),
		BankEncryptionKey: testBankEncryptionKey(t),
	}
	accountID := testUUID(98)
	if _, err := svc.ReadBankDetails(context.Background(), accountID); !errors.Is(err, ErrBankDetailsNotFound) {
		t.Fatalf("expected read to return not found, got %v", err)
	}
	if err := svc.ArchiveBankDetails(context.Background(), accountID); !errors.Is(err, ErrBankDetailsNotFound) {
		t.Fatalf("expected archive to return not found, got %v", err)
	}
}

func TestValidateBankDetailsDoesNotEchoSensitiveInput(t *testing.T) {
	const secretAccountNumber = "12345"
	_, err := validateBankDetails("062000", secretAccountNumber, "Name")
	if !errors.Is(err, ErrInvalidBankDetails) {
		t.Fatalf("expected invalid bank details, got %v", err)
	}
	if strings.Contains(err.Error(), secretAccountNumber) {
		t.Fatal("validation error exposed the supplied account number")
	}
}

func TestBankEncryptionKeyFromEnv(t *testing.T) {
	testKey := testBankEncryptionKey(t)
	t.Setenv("MM_BANK_ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(testKey))
	key, err := constants.BankEncryptionKeyFromEnv()
	if err != nil {
		t.Fatalf("expected valid key, got %v", err)
	}
	if len(key) != 32 {
		t.Fatalf("expected 32-byte key, got %d bytes", len(key))
	}
}

func testBankEncryptionKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate test encryption key: %v", err)
	}
	return key
}
