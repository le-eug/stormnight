package service

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	db "money-module/db/postgres/generated"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	ErrInvalidBankDetails         = errors.New("invalid bank details")
	ErrBankAccountNotFound        = errors.New("account not found")
	ErrBankDetailsNotFound        = errors.New("bank details not found")
	ErrBankDetailsAccountIsBudget = errors.New("bank details require a real account")
	ErrBankAccountArchived        = errors.New("account is archived")
	ErrBankSocietyArchived        = errors.New("society is archived")
	ErrBankDetailsExist           = errors.New("bank details already exist")
)

// maxAccountHolderNameBytes keeps the encrypted record well inside the store's
// per-record limit even after JSON escaping, which can expand input up to 6x.
const maxAccountHolderNameBytes = 1024

type bankDetailsPayload struct {
	BSB               string `json:"bsb"`
	AccountNumber     string `json:"account_number"`
	AccountHolderName string `json:"account_holder_name"`
}

func (MMS MoneyModuleService) CreateBankDetails(
	ctx context.Context,
	accountID [16]byte,
	bsb, accountNumber, accountHolderName string,
) (*pb.BankDetailsResponse, error) {
	payload, err := validateBankDetails(bsb, accountNumber, accountHolderName)
	if err != nil {
		return nil, err
	}
	if err := MMS.validateBankDetailsAccount(ctx, accountID); err != nil {
		return nil, err
	}

	encrypted, err := MMS.encryptBankDetails(accountID, payload)
	if err != nil {
		return nil, err
	}
	if err := MMS.queries().CreateBankDetails(ctx, db.CreateBankDetailsParams{
		AccountID:        pgtype.UUID{Bytes: accountID, Valid: true},
		EncryptedDetails: encrypted,
	}); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			return nil, ErrBankDetailsExist
		}
		return nil, fmt.Errorf("create bank details: %w", err)
	}
	return bankDetailsResponse(accountID, payload), nil
}

func (MMS MoneyModuleService) ReadBankDetails(
	ctx context.Context,
	accountID [16]byte,
) (*pb.BankDetailsResponse, error) {
	record, err := MMS.queries().ReadBankDetails(ctx, pgtype.UUID{Bytes: accountID, Valid: true})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrBankDetailsNotFound
		}
		return nil, fmt.Errorf("read bank details: %w", err)
	}
	payload, err := MMS.decryptBankDetails(accountID, record.EncryptedDetails)
	if err != nil {
		return nil, err
	}
	return bankDetailsResponse(accountID, payload), nil
}

func (MMS MoneyModuleService) UpdateBankDetails(
	ctx context.Context,
	accountID [16]byte,
	bsb, accountNumber, accountHolderName string,
) (*pb.BankDetailsResponse, error) {
	payload, err := validateBankDetails(bsb, accountNumber, accountHolderName)
	if err != nil {
		return nil, err
	}
	if err := MMS.validateBankDetailsAccount(ctx, accountID); err != nil {
		return nil, err
	}

	encrypted, err := MMS.encryptBankDetails(accountID, payload)
	if err != nil {
		return nil, err
	}
	err = MMS.queries().UpdateBankDetails(ctx, db.UpdateBankDetailsParams{
		AccountID:        pgtype.UUID{Bytes: accountID, Valid: true},
		EncryptedDetails: encrypted,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrBankDetailsNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("update bank details: %w", err)
	}
	return bankDetailsResponse(accountID, payload), nil
}

func (MMS MoneyModuleService) ArchiveBankDetails(
	ctx context.Context,
	accountID [16]byte,
) error {
	err := MMS.queries().ArchiveBankDetails(ctx, pgtype.UUID{Bytes: accountID, Valid: true})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrBankDetailsNotFound
	}
	if err != nil {
		return fmt.Errorf("archive bank details: %w", err)
	}
	return nil
}

func (MMS MoneyModuleService) validateBankDetailsAccount(
	ctx context.Context,
	accountID [16]byte,
) error {
	account, err := MMS.queries().ReadAccount(ctx, pgtype.UUID{Bytes: accountID, Valid: true})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrBankAccountNotFound
		}
		return fmt.Errorf("read bank details account: %w", err)
	}
	if !account.AccountType.Valid {
		return errors.New("account has no wallet type")
	}
	if account.AccountType.AccountType != db.AccountTypeREAL {
		return ErrBankDetailsAccountIsBudget
	}
	if account.ArchivedAt.Valid {
		return ErrBankAccountArchived
	}
	if _, err := MMS.readActiveSociety(ctx, account.SocietyID.Bytes); err != nil {
		if errors.Is(err, ErrSocietyArchived) {
			return ErrBankSocietyArchived
		}
		return err
	}
	return nil
}

func validateBankDetails(
	bsb, accountNumber, accountHolderName string,
) (bankDetailsPayload, error) {
	normalizedBSB, ok := normalizeBSB(bsb)
	if !ok || !validAccountNumber(accountNumber) ||
		strings.TrimSpace(accountHolderName) == "" ||
		len(accountHolderName) > maxAccountHolderNameBytes {
		return bankDetailsPayload{}, ErrInvalidBankDetails
	}
	return bankDetailsPayload{
		BSB:               normalizedBSB,
		AccountNumber:     accountNumber,
		AccountHolderName: strings.TrimSpace(accountHolderName),
	}, nil
}

func normalizeBSB(value string) (string, bool) {
	if len(value) == 7 && value[3] == '-' {
		value = value[:3] + value[4:]
	}
	if len(value) != 6 {
		return "", false
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return "", false
		}
	}
	return value[:3] + "-" + value[3:], true
}

func validBSB(value string) bool {
	_, ok := normalizeBSB(value)
	return ok
}

func validAccountNumber(value string) bool {
	if len(value) < 6 || len(value) > 9 {
		return false
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

func (MMS MoneyModuleService) encryptBankDetails(
	accountID [16]byte,
	payload bankDetailsPayload,
) ([]byte, error) {
	plaintext, err := json.Marshal(payload)
	if err != nil {
		return nil, errors.New("encode bank details")
	}
	aead, err := bankDetailsAEAD(MMS.BankEncryptionKey)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, errors.New("encrypt bank details")
	}
	return aead.Seal(nonce, nonce, plaintext, accountID[:]), nil
}

func (MMS MoneyModuleService) decryptBankDetails(
	accountID [16]byte,
	encrypted []byte,
) (bankDetailsPayload, error) {
	aead, err := bankDetailsAEAD(MMS.BankEncryptionKey)
	if err != nil {
		return bankDetailsPayload{}, err
	}
	if len(encrypted) < aead.NonceSize() {
		return bankDetailsPayload{}, errors.New("stored bank details cannot be decrypted")
	}
	nonce, ciphertext := encrypted[:aead.NonceSize()], encrypted[aead.NonceSize():]
	plaintext, err := aead.Open(nil, nonce, ciphertext, accountID[:])
	if err != nil {
		return bankDetailsPayload{}, errors.New("stored bank details cannot be decrypted")
	}
	var payload bankDetailsPayload
	if err := json.Unmarshal(plaintext, &payload); err != nil {
		return bankDetailsPayload{}, errors.New("stored bank details cannot be decoded")
	}
	if !validBSB(payload.BSB) || !validAccountNumber(payload.AccountNumber) ||
		strings.TrimSpace(payload.AccountHolderName) == "" {
		return bankDetailsPayload{}, errors.New("stored bank details are invalid")
	}
	return payload, nil
}

func bankDetailsAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("bank encryption key must contain 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.New("bank encryption key must contain 32 bytes")
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.New("initialize bank details encryption")
	}
	return aead, nil
}

func bankDetailsResponse(
	accountID [16]byte,
	payload bankDetailsPayload,
) *pb.BankDetailsResponse {
	return &pb.BankDetailsResponse{
		AccountId:           &pb.UUID{Value: accountID[:]},
		Bsb:                 payload.BSB,
		MaskedAccountNumber: "****" + payload.AccountNumber[len(payload.AccountNumber)-4:],
		AccountHolderName:   payload.AccountHolderName,
	}
}
