package constants

import (
	"crypto/sha256"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

const RealAccountLedger uint32 = 67
const RealAccountCode uint16 = 67

type AccountType int32

const (
	ROOT    AccountType = 0
	BUDGET  AccountType = 1
	ACCOUNT AccountType = 2
)

type TransactionStatus int32

const (
	TransactionSuccess TransactionStatus = iota
	TransactionInvalidAmount
	TransactionSameAccount
	TransactionAccountNotFound
	TransactionAccountArchived
	TransactionPayerNotFound
	TransactionPayeeNotFound
	TransactionPayerArchived
	TransactionPayeeArchived
	TransactionInvalidAccountType
	TransactionInsufficientFunds
	TransactionDuplicateTransfer
	TransactionTransferFailed
	TransactionInternalError
	TransactionSocietyArchived
	TransactionSocietyMismatch
)

func (s TransactionStatus) String() string {
	switch s {
	case TransactionSuccess:
		return "SUCCESS"
	case TransactionInvalidAmount:
		return "INVALID_AMOUNT"
	case TransactionSameAccount:
		return "SAME_ACCOUNT"
	case TransactionAccountNotFound:
		return "ACCOUNT_NOT_FOUND"
	case TransactionAccountArchived:
		return "ACCOUNT_ARCHIVED"
	case TransactionPayerNotFound:
		return "PAYER_NOT_FOUND"
	case TransactionPayeeNotFound:
		return "PAYEE_NOT_FOUND"
	case TransactionPayerArchived:
		return "PAYER_ARCHIVED"
	case TransactionPayeeArchived:
		return "PAYEE_ARCHIVED"
	case TransactionInvalidAccountType:
		return "INVALID_ACCOUNT_TYPE"
	case TransactionInsufficientFunds:
		return "INSUFFICIENT_FUNDS"
	case TransactionDuplicateTransfer:
		return "DUPLICATE_TRANSFER"
	case TransactionTransferFailed:
		return "TRANSFER_FAILED"
	case TransactionInternalError:
		return "INTERNAL_ERROR"
	case TransactionSocietyArchived:
		return "SOCIETY_ARCHIVED"
	case TransactionSocietyMismatch:
		return "SOCIETY_MISMATCH"
	default:
		return "UNKNOWN"
	}
}

const VirtualAccountLedger uint32 = 69
const VirtualAccountCode uint16 = 69

var DefaultSocietyID = [16]byte{
	0x00, 0x00, 0x00, 0x00,
	0x00, 0x00,
	0x00, 0x00,
	0x00, 0x00,
	0x00, 0x00, 0x00, 0x00, 0x00, 0x01,
}

var (
	realLedgerWorldAccBookUUID = [16]byte{
		0x00, 0x00, 0x00, 0x00,
		0x00, 0x00,
		0x00, 0x00,
		0x80, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	realLedgerLiquidityBookUUID = [16]byte{
		0x00, 0x00, 0x00, 0x00,
		0x00, 0x00,
		0x00, 0x00,
		0x80, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x01,
	}
	virtualLedgerLiquidityBookUUID = [16]byte{
		0x00, 0x00, 0x00, 0x00,
		0x00, 0x00,
		0x00, 0x00,
		0x80, 0x00,
		0x00, 0x00, 0x00, 0x00, 0x00, 0x02,
	}
	realLedgerWorldBookId        = tb.BytesToUint128(realLedgerWorldAccBookUUID)
	realLedgerLiquidityBookId    = tb.BytesToUint128(realLedgerLiquidityBookUUID)
	virtualLedgerLiquidityBookId = tb.BytesToUint128(virtualLedgerLiquidityBookUUID)
)

// Go's 'const' keyword only works on primitives, so we keep data private
// and expose getters so these IDs cannot be modified.
func GetRealLedgerWorldBookId() tb.Uint128     { return realLedgerWorldBookId }
func GetRealLedgerLiquidityBookId() tb.Uint128 { return realLedgerLiquidityBookId }
func GetVirtualLedgerLiquidityBookId() tb.Uint128 {
	return virtualLedgerLiquidityBookId
}

func GetSocietySystemAccountID(societyID [16]byte, role string) tb.Uint128 {
	if societyID == DefaultSocietyID {
		switch role {
		case "real-liquidity":
			return realLedgerLiquidityBookId
		case "virtual-liquidity":
			return virtualLedgerLiquidityBookId
		case "world":
			return realLedgerWorldBookId
		}
	}

	sum := sha256.Sum256(append(append([]byte("money-module:"), societyID[:]...), []byte(role)...))
	var id [16]byte
	copy(id[:], sum[:16])
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return tb.BytesToUint128(id)
}
