package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	fileMagic      = "MMWAL001"
	fileHeaderSize = 8

	recordMagic      byte = 0xA5
	recordHeaderSize      = 12 // magic(1) | op(1) | flags(2) | payloadLen(4) | crc32(4)

	maxRecordPayload = 4 << 20 // 4 MiB sanity cap per record
)

// WAL record opcodes (1 byte).
const (
	OpCreateSociety  uint8 = 0x01
	OpArchiveSociety uint8 = 0x02

	OpCreateAccount  uint8 = 0x10
	OpUpdateAccount  uint8 = 0x11
	OpArchiveAccount uint8 = 0x12

	OpPutBankDetails uint8 = 0x20
	OpDelBankDetails uint8 = 0x21
	OpBankAudit      uint8 = 0x22

	OpRecordTransfer uint8 = 0x30

	// OpShredded replaces an erased record in-place with zeroed payload bytes
	// while keeping the exact byte length so sequential replay stays aligned.
	OpShredded uint8 = 0xFF
)

// Compact 1-byte enum encodings stored in binary WAL records.
const (
	AccountTypeReal    uint8 = 1
	AccountTypeVirtual uint8 = 2

	OwnerTypeUser         uint8 = 1
	OwnerTypeOrganisation uint8 = 2
	OwnerTypePlatform     uint8 = 3
	OwnerTypeWorld        uint8 = 4

	BankAuditCreate  uint8 = 1
	BankAuditRead    uint8 = 2
	BankAuditUpdate  uint8 = 3
	BankAuditArchive uint8 = 4
)

var (
	ErrCorruptHeader = errors.New("wal: corrupt file header")
	ErrCorruptRecord = errors.New("wal: corrupt or truncated record")

	errTornRewrite = errors.New("wal: interrupted in-place shred")
)

// encodeRecord appends a framed binary WAL record to dst and returns the
// extended slice.
func encodeRecord(dst []byte, op uint8, payload []byte) []byte {
	start := len(dst)
	total := recordHeaderSize + len(payload)
	if cap(dst)-start < total {
		grown := make([]byte, start, max(start+total, cap(dst)*2))
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+total]
	rec := dst[start:]

	rec[0] = recordMagic
	rec[1] = op
	binary.LittleEndian.PutUint16(rec[2:4], 0)
	binary.LittleEndian.PutUint32(rec[4:8], uint32(len(payload)))
	copy(rec[recordHeaderSize:], payload)

	// CRC32 covers op, flags, payloadLen, and payload.
	h := crc32.NewIEEE()
	_, _ = h.Write(rec[1:8])
	_, _ = h.Write(rec[recordHeaderSize:])
	binary.LittleEndian.PutUint32(rec[8:12], h.Sum32())
	return dst
}

// encodeShreddedRecord creates an in-place replacement record of identical
// length with all payload bytes physically zeroed.
func encodeShreddedRecord(payloadLen int) []byte {
	rec := make([]byte, recordHeaderSize+payloadLen)
	rec[0] = recordMagic
	rec[1] = OpShredded
	binary.LittleEndian.PutUint16(rec[2:4], 0)
	binary.LittleEndian.PutUint32(rec[4:8], uint32(payloadLen))
	h := crc32.NewIEEE()
	_, _ = h.Write(rec[1:8])
	_, _ = h.Write(rec[recordHeaderSize:])
	binary.LittleEndian.PutUint32(rec[8:12], h.Sum32())
	return rec
}

type decodedRecord struct {
	op         uint8
	payload    []byte
	offset     int64
	payloadLen int
	totalLen   int
}

func decodeRecordAt(data []byte, fileOffset int64) (decodedRecord, error) {
	if len(data) < recordHeaderSize {
		return decodedRecord{}, ErrCorruptRecord
	}
	if data[0] != recordMagic {
		return decodedRecord{}, fmt.Errorf("%w: bad magic 0x%02x at offset %d", ErrCorruptRecord, data[0], fileOffset)
	}
	op := data[1]
	payloadLen := int(binary.LittleEndian.Uint32(data[4:8]))
	if payloadLen < 0 || payloadLen > maxRecordPayload {
		return decodedRecord{}, fmt.Errorf("%w: invalid payload len %d at offset %d", ErrCorruptRecord, payloadLen, fileOffset)
	}
	totalLen := recordHeaderSize + payloadLen
	if len(data) < totalLen {
		return decodedRecord{}, ErrCorruptRecord
	}
	wantCRC := binary.LittleEndian.Uint32(data[8:12])
	h := crc32.NewIEEE()
	_, _ = h.Write(data[1:8])
	_, _ = h.Write(data[recordHeaderSize:totalLen])
	if h.Sum32() != wantCRC {
		if op == OpShredded || op == OpPutBankDetails {
			// Bank ciphertext records are the only ones rewritten in place
			// (shredding keeps magic, flags and length identical), so a CRC
			// mismatch here is an interrupted shred, not a torn tail. Report the
			// length so replay can step over it instead of truncating the file.
			return decodedRecord{op: op, offset: fileOffset, payloadLen: payloadLen, totalLen: totalLen},
				fmt.Errorf("%w at offset %d", errTornRewrite, fileOffset)
		}
		return decodedRecord{}, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptRecord, fileOffset)
	}
	return decodedRecord{
		op:         op,
		payload:    data[recordHeaderSize:totalLen],
		offset:     fileOffset,
		payloadLen: payloadLen,
		totalLen:   totalLen,
	}, nil
}

// --- Payload Encoders & Decoders ---

func encodeCreateSociety(id [16]byte, realLedgerID, virtualLedgerID int32, name string) []byte {
	b := make([]byte, 16+4+4+2+len(name))
	copy(b[0:16], id[:])
	binary.LittleEndian.PutUint32(b[16:20], uint32(realLedgerID))
	binary.LittleEndian.PutUint32(b[20:24], uint32(virtualLedgerID))
	binary.LittleEndian.PutUint16(b[24:26], uint16(len(name)))
	copy(b[26:], name)
	return b
}

func decodeCreateSociety(p []byte) (id [16]byte, realLedgerID, virtualLedgerID int32, name string, err error) {
	if len(p) < 26 {
		return id, 0, 0, "", ErrCorruptRecord
	}
	copy(id[:], p[0:16])
	realLedgerID = int32(binary.LittleEndian.Uint32(p[16:20]))
	virtualLedgerID = int32(binary.LittleEndian.Uint32(p[20:24]))
	n := int(binary.LittleEndian.Uint16(p[24:26]))
	if len(p) != 26+n {
		return id, 0, 0, "", ErrCorruptRecord
	}
	return id, realLedgerID, virtualLedgerID, string(p[26:]), nil
}

func encodeIDTimestamp(id [16]byte, unixNano int64) []byte {
	b := make([]byte, 24)
	copy(b[0:16], id[:])
	binary.LittleEndian.PutUint64(b[16:24], uint64(unixNano))
	return b
}

func decodeIDTimestamp(p []byte) (id [16]byte, unixNano int64, err error) {
	if len(p) != 24 {
		return id, 0, ErrCorruptRecord
	}
	copy(id[:], p[0:16])
	return id, int64(binary.LittleEndian.Uint64(p[16:24])), nil
}

func encodeCreateAccount(
	id, societyID, ownerID [16]byte,
	accountType, ownerType uint8,
	name string,
) []byte {
	b := make([]byte, 48+1+1+2+len(name))
	copy(b[0:16], id[:])
	copy(b[16:32], societyID[:])
	copy(b[32:48], ownerID[:])
	b[48] = accountType
	b[49] = ownerType
	binary.LittleEndian.PutUint16(b[50:52], uint16(len(name)))
	copy(b[52:], name)
	return b
}

func decodeCreateAccount(p []byte) (id, societyID, ownerID [16]byte, accountType, ownerType uint8, name string, err error) {
	if len(p) < 52 {
		return id, societyID, ownerID, 0, 0, "", ErrCorruptRecord
	}
	copy(id[:], p[0:16])
	copy(societyID[:], p[16:32])
	copy(ownerID[:], p[32:48])
	accountType = p[48]
	ownerType = p[49]
	n := int(binary.LittleEndian.Uint16(p[50:52]))
	if len(p) != 52+n {
		return id, societyID, ownerID, 0, 0, "", ErrCorruptRecord
	}
	return id, societyID, ownerID, accountType, ownerType, string(p[52:]), nil
}

func encodeUpdateAccount(id, ownerID [16]byte, ownerType uint8, name string) []byte {
	b := make([]byte, 32+1+2+len(name))
	copy(b[0:16], id[:])
	copy(b[16:32], ownerID[:])
	b[32] = ownerType
	binary.LittleEndian.PutUint16(b[33:35], uint16(len(name)))
	copy(b[35:], name)
	return b
}

func decodeUpdateAccount(p []byte) (id, ownerID [16]byte, ownerType uint8, name string, err error) {
	if len(p) < 35 {
		return id, ownerID, 0, "", ErrCorruptRecord
	}
	copy(id[:], p[0:16])
	copy(ownerID[:], p[16:32])
	ownerType = p[32]
	n := int(binary.LittleEndian.Uint16(p[33:35]))
	if len(p) != 35+n {
		return id, ownerID, 0, "", ErrCorruptRecord
	}
	return id, ownerID, ownerType, string(p[35:]), nil
}

func encodePutBankDetails(accountID [16]byte, ciphertext []byte) []byte {
	b := make([]byte, 16+4+len(ciphertext))
	copy(b[0:16], accountID[:])
	binary.LittleEndian.PutUint32(b[16:20], uint32(len(ciphertext)))
	copy(b[20:], ciphertext)
	return b
}

func decodePutBankDetails(p []byte) (accountID [16]byte, ciphertext []byte, err error) {
	if len(p) < 20 {
		return accountID, nil, ErrCorruptRecord
	}
	copy(accountID[:], p[0:16])
	n := int(binary.LittleEndian.Uint32(p[16:20]))
	if len(p) != 20+n {
		return accountID, nil, ErrCorruptRecord
	}
	cp := make([]byte, n)
	copy(cp, p[20:])
	return accountID, cp, nil
}

func encodeBankAudit(id, accountID [16]byte, action uint8, createdAtUnixNano int64) []byte {
	b := make([]byte, 41)
	copy(b[0:16], id[:])
	copy(b[16:32], accountID[:])
	b[32] = action
	binary.LittleEndian.PutUint64(b[33:41], uint64(createdAtUnixNano))
	return b
}

func decodeBankAudit(p []byte) (id, accountID [16]byte, action uint8, createdAtUnixNano int64, err error) {
	if len(p) != 41 {
		return id, accountID, 0, 0, ErrCorruptRecord
	}
	copy(id[:], p[0:16])
	copy(accountID[:], p[16:32])
	action = p[32]
	createdAtUnixNano = int64(binary.LittleEndian.Uint64(p[33:41]))
	return id, accountID, action, createdAtUnixNano, nil
}

func encodeRecordTransfer(
	transferID, societyID, sender, receiver [16]byte,
	transferType uint8,
	description string,
) []byte {
	b := make([]byte, 64+1+2+len(description))
	copy(b[0:16], transferID[:])
	copy(b[16:32], societyID[:])
	copy(b[32:48], sender[:])
	copy(b[48:64], receiver[:])
	b[64] = transferType
	binary.LittleEndian.PutUint16(b[65:67], uint16(len(description)))
	copy(b[67:], description)
	return b
}

func decodeRecordTransfer(p []byte) (transferID, societyID, sender, receiver [16]byte, transferType uint8, description string, err error) {
	if len(p) < 67 {
		return transferID, societyID, sender, receiver, 0, "", ErrCorruptRecord
	}
	copy(transferID[:], p[0:16])
	copy(societyID[:], p[16:32])
	copy(sender[:], p[32:48])
	copy(receiver[:], p[48:64])
	transferType = p[64]
	n := int(binary.LittleEndian.Uint16(p[65:67]))
	if len(p) != 67+n {
		return transferID, societyID, sender, receiver, 0, "", ErrCorruptRecord
	}
	return transferID, societyID, sender, receiver, transferType, string(p[67:]), nil
}
