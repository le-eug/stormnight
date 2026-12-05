package constants

import (
	"encoding/base64"
	"errors"
	"os"
)

func BankEncryptionKeyFromEnv() ([]byte, error) {
	value := os.Getenv("MM_BANK_ENCRYPTION_KEY")
	if value == "" {
		return nil, errors.New("MM_BANK_ENCRYPTION_KEY is required")
	}

	key, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(key) != 32 {
		return nil, errors.New("MM_BANK_ENCRYPTION_KEY must be base64-encoded 32-byte key material")
	}
	return key, nil
}
