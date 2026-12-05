package wal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

var (
	ErrNotFound       = errors.New("wal: record not found")
	ErrAlreadyExists  = errors.New("wal: record already exists")
	ErrClosed         = errors.New("wal: store is closed")
	ErrRecordTooLarge = errors.New("wal: record exceeds size limit")
)

// MaxStringBytes is the largest name/description the binary record format can
// encode (16-bit length prefix). Longer strings must be rejected before they
// are written, otherwise the record cannot be replayed on restart.
const MaxStringBytes = 1<<16 - 1

func checkStrings(values ...string) error {
	for _, v := range values {
		if len(v) > MaxStringBytes {
			return fmt.Errorf("%w: string of %d bytes (max %d)", ErrRecordTooLarge, len(v), MaxStringBytes)
		}
	}
	return nil
}

const (
	maxGroupCommitBatch     = 1024
	writeQueueCap           = 16384
	initialSocietyLedgerSeq = int32(100) // matches 00004_create_societies.sql
)

// SocietyRecord is the persisted metadata for a society.
type SocietyRecord struct {
	ID              [16]byte
	Name            string
	RealLedgerID    int32
	VirtualLedgerID int32
	ArchivedAt      time.Time
	IsArchived      bool
}

// AccountRecord is the persisted metadata for a real account or virtual budget.
type AccountRecord struct {
	ID          [16]byte
	SocietyID   [16]byte
	OwnerID     [16]byte
	AccountType uint8 // AccountTypeReal or AccountTypeVirtual
	OwnerType   uint8 // OwnerTypeUser, OwnerTypeOrganisation, OwnerTypePlatform, OwnerTypeWorld
	AccountName string
	ArchivedAt  time.Time
	IsArchived  bool
}

// BankDetailsRecord stores only encrypted banking ciphertext (never plaintext PII).
type BankDetailsRecord struct {
	AccountID  [16]byte
	Ciphertext []byte
}

// BankAuditRecord is an immutable audit trail entry for banking info operations.
type BankAuditRecord struct {
	ID        [16]byte
	AccountID [16]byte
	Action    uint8 // BankAuditCreate, BankAuditRead, BankAuditUpdate, BankAuditArchive
	CreatedAt time.Time
}

// TransferRecord indexes a transfer by society for fast isolated GetSocietyTransfers lookups.
type TransferRecord struct {
	TransferID   [16]byte
	SocietyID    [16]byte
	Sender       [16]byte
	Receiver     [16]byte
	TransferType uint8
	Description  string
}

type recordSpan struct {
	offset     int64
	payloadLen int
}

type entityKey struct {
	kind uint8
	id   [16]byte
}

const (
	entitySociety uint8 = 1
	entityAccount uint8 = 2
	entityBank    uint8 = 3
	entityAudit   uint8 = 4
	entityTx      uint8 = 5
)

type writeRequest struct {
	key entityKey
	// prepare runs on the single writer goroutine before disk write.
	// It returns the WAL records to append, any existing spans to physically shred
	// in-place, and an apply closure executed under s.mu.Lock() after fsync succeeds.
	prepare func() (ops []pendingOp, shreds []recordSpan, apply func(spans []recordSpan), err error)
	done    chan error
}

type pendingOp struct {
	op      uint8
	payload []byte
}

// Store is a durable, Bitcask-style binary WAL + in-memory index backed by
// Linux io_uring (with automatic POSIX fallback on non-Linux or restricted seccomp).
type Store struct {
	path       string
	engineName string

	mu               sync.RWMutex
	societies        map[[16]byte]*SocietyRecord
	nextLedgerID     int32
	accounts         map[[16]byte]*AccountRecord
	societyAccounts  map[[16]byte][][16]byte
	bankDetails      map[[16]byte][]byte
	bankSpans        map[[16]byte][]recordSpan // disk offsets of live bank ciphertext records for APP 11.2 shredding
	bankAudits       []BankAuditRecord
	societyTransfers map[[16]byte][]TransferRecord

	writeCh    chan writeRequest
	stopCh     chan struct{}
	doneCh     chan struct{}
	closeOnce  sync.Once
	fileOffset int64
}

type writerInitResult struct {
	engine string
	err    error
}

// Open opens (or creates) the WAL file at path, replays all valid records into
// memory, truncates any torn crash tail, and starts the dedicated io_uring
// group-commit writer goroutine.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("wal mkdir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal open %q: %w", path, err)
	}

	s := &Store{
		path:             path,
		societies:        make(map[[16]byte]*SocietyRecord),
		nextLedgerID:     initialSocietyLedgerSeq,
		accounts:         make(map[[16]byte]*AccountRecord),
		societyAccounts:  make(map[[16]byte][][16]byte),
		bankDetails:      make(map[[16]byte][]byte),
		bankSpans:        make(map[[16]byte][]recordSpan),
		societyTransfers: make(map[[16]byte][]TransferRecord),
		writeCh:          make(chan writeRequest, writeQueueCap),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}

	ready := make(chan writerInitResult, 1)

	go s.writerLoop(f, walIOMode(), ready)

	res := <-ready
	if res.err != nil {
		<-s.doneCh
		return nil, res.err
	}
	s.engineName = res.engine
	return s, nil
}

// EngineName returns "io_uring" or "posix-fallback".
func (s *Store) EngineName() string { return s.engineName }

// Path returns the backing WAL file path.
func (s *Store) Path() string { return s.path }

// Close flushes pending writes, shuts down the writer goroutine, and closes the file.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		close(s.stopCh)
	})
	<-s.doneCh
	return nil
}

func (s *Store) writerLoop(f *os.File, mode string, ready chan<- writerInitResult) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(s.doneCh)

	fw, err := newPlatformFileWriter(f, mode)
	if err != nil {
		_ = f.Close()
		ready <- writerInitResult{err: err}
		return
	}
	defer fw.Close()

	if err := s.initAndReplay(f, fw); err != nil {
		ready <- writerInitResult{err: err}
		return
	}

	ready <- writerInitResult{engine: fw.EngineName()}

	batch := make([]writeRequest, 0, maxGroupCommitBatch)
	var batchBuf []byte

	for {
		select {
		case <-s.stopCh:
			s.drainRemaining(fw, batch[:0], batchBuf[:0])
			return
		case req := <-s.writeCh:
			batch = append(batch[:0], req)
		drainLoop:
			for len(batch) < maxGroupCommitBatch {
				select {
				case next := <-s.writeCh:
					batch = append(batch, next)
				default:
					break drainLoop
				}
			}
			batchBuf = s.commitBatch(fw, batch, batchBuf[:0])
		}
	}
}

func (s *Store) drainRemaining(fw fileWriter, batch []writeRequest, batchBuf []byte) {
	for {
		batch = batch[:0]
	pull:
		for len(batch) < maxGroupCommitBatch {
			select {
			case req := <-s.writeCh:
				batch = append(batch, req)
			default:
				break pull
			}
		}
		if len(batch) == 0 {
			return
		}
		batchBuf = s.commitBatch(fw, batch, batchBuf[:0])
	}
}

func (s *Store) commitBatch(fw fileWriter, batch []writeRequest, batchBuf []byte) []byte {
	// Split batch if two requests touch the same entity key so validation sees
	// prior mutations within the batch without losing group-commit throughput.
	start := 0
	for start < len(batch) {
		seen := make(map[entityKey]struct{}, len(batch)-start)
		end := start
		for end < len(batch) {
			k := batch[end].key
			if _, dup := seen[k]; dup && end > start {
				break
			}
			seen[k] = struct{}{}
			end++
		}
		batchBuf = s.commitSlice(fw, batch[start:end], batchBuf[:0])
		start = end
	}
	return batchBuf
}

type preparedEntry struct {
	req   writeRequest
	spans []recordSpan
	apply func([]recordSpan)
}

func (s *Store) commitSlice(fw fileWriter, sub []writeRequest, batchBuf []byte) []byte {
	prepared := make([]preparedEntry, 0, len(sub))
	var shreds []recordSpan
	curOffset := s.fileOffset

	for _, req := range sub {
		ops, reqShreds, apply, err := req.prepare()
		if err == nil {
			err = checkPayloadSizes(ops)
		}
		if err != nil {
			req.done <- err
			continue
		}
		shreds = append(shreds, reqShreds...)
		spans := make([]recordSpan, 0, len(ops))
		for _, op := range ops {
			recStart := curOffset + int64(len(batchBuf))
			batchBuf = encodeRecord(batchBuf, op.op, op.payload)
			spans = append(spans, recordSpan{
				offset:     recStart,
				payloadLen: len(op.payload),
			})
		}
		prepared = append(prepared, preparedEntry{
			req:   req,
			spans: spans,
			apply: apply,
		})
	}

	if len(prepared) == 0 {
		return batchBuf
	}

	fail := func(err error) []byte {
		for _, p := range prepared {
			p.req.done <- err
		}
		return batchBuf
	}

	// 1. Append all new records + fdatasync via io_uring linked OP_WRITE + OP_FSYNC.
	// This must be durable before any shredding: if we zeroed the previous bank
	// ciphertext first, a failed append or a crash in between would lose the
	// bank details entirely.
	if len(batchBuf) > 0 {
		if err := fw.WriteSyncAt(s.fileOffset, batchBuf); err != nil {
			return fail(err)
		}
		s.fileOffset += int64(len(batchBuf))
	}

	// 2. Physically zero superseded/deleted records at their original offsets.
	// The new records are already durable, so a shred failure must not fail the
	// request: memory has to match disk. Any span left intact is shredded again
	// by replay on the next startup (see initAndReplay).
	if len(shreds) > 0 {
		if err := shredSpans(fw, shreds); err != nil {
			log.Printf("wal: deferred shredding of %d superseded record(s) to next startup: %v", len(shreds), err)
		}
	}

	// 3. Apply all durable mutations to in-memory maps atomically under write lock.
	s.mu.Lock()
	for _, p := range prepared {
		if p.apply != nil {
			p.apply(p.spans)
		}
	}
	s.mu.Unlock()

	for _, p := range prepared {
		p.req.done <- nil
	}
	return batchBuf
}

func (s *Store) initAndReplay(f *os.File, fw fileWriter) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("wal stat: %w", err)
	}
	size := info.Size()
	if size == 0 {
		if err := fw.WriteSyncAt(0, []byte(fileMagic)); err != nil {
			return fmt.Errorf("wal write header: %w", err)
		}
		s.fileOffset = fileHeaderSize
		return nil
	}
	if size < fileHeaderSize {
		return fmt.Errorf("%w: file too short (%d bytes)", ErrCorruptHeader, size)
	}

	raw, err := io.ReadAll(io.NewSectionReader(f, 0, size))
	if err != nil {
		return fmt.Errorf("wal read: %w", err)
	}
	if string(raw[:fileHeaderSize]) != fileMagic {
		return fmt.Errorf("%w: invalid magic %q", ErrCorruptHeader, raw[:fileHeaderSize])
	}

	off := int64(fileHeaderSize)
	var reshred []recordSpan
	for off < int64(len(raw)) {
		rec, decErr := decodeRecordAt(raw[off:], off)
		if errors.Is(decErr, errTornRewrite) {
			// A crash interrupted an in-place shred. The record was superseded or
			// deleted by a later durable record, so skip it and finish zeroing it.
			reshred = append(reshred, recordSpan{offset: off, payloadLen: rec.payloadLen})
			off += int64(rec.totalLen)
			continue
		}
		if decErr != nil {
			// Torn/incomplete tail left by an abrupt crash. Keep a copy of the
			// discarded bytes so nothing is lost silently, then truncate.
			if err := s.preserveDiscardedTail(raw[off:], off); err != nil {
				return err
			}
			if err := fw.Truncate(off); err != nil {
				return fmt.Errorf("wal truncate torn tail at %d: %w", off, err)
			}
			if err := fw.Sync(); err != nil {
				return fmt.Errorf("wal sync after truncate: %w", err)
			}
			break
		}
		superseded, err := s.applyReplayedRecord(rec)
		if err != nil {
			return fmt.Errorf("wal replay offset %d: %w", off, err)
		}
		reshred = append(reshred, superseded...)
		off += int64(rec.totalLen)
	}

	s.fileOffset = off
	if len(reshred) > 0 {
		if err := shredSpans(fw, reshred); err != nil {
			return fmt.Errorf("wal re-shred %d record(s): %w", len(reshred), err)
		}
	}
	return nil
}

func (s *Store) preserveDiscardedTail(tail []byte, off int64) error {
	backup := fmt.Sprintf("%s.discarded-%d", s.path, time.Now().UnixNano())
	if err := os.WriteFile(backup, tail, 0o600); err != nil {
		return fmt.Errorf("wal preserve %d unreadable bytes at offset %d: %w", len(tail), off, err)
	}
	log.Printf("wal: discarded %d unreadable bytes at offset %d (copy kept at %s)", len(tail), off, backup)
	return nil
}

func shredSpans(fw fileWriter, spans []recordSpan) error {
	for _, sp := range spans {
		if err := fw.WriteAt(sp.offset, encodeShreddedRecord(sp.payloadLen)); err != nil {
			return err
		}
	}
	return fw.Sync()
}

func checkPayloadSizes(ops []pendingOp) error {
	for _, op := range ops {
		if len(op.payload) > maxRecordPayload {
			return fmt.Errorf("%w: payload of %d bytes (max %d)", ErrRecordTooLarge, len(op.payload), maxRecordPayload)
		}
	}
	return nil
}

// applyReplayedRecord rebuilds in-memory state from one record. It returns the
// spans of bank ciphertext records that this record supersedes; those should
// already be shredded on disk, and any that are not get shredded after replay.
func (s *Store) applyReplayedRecord(rec decodedRecord) ([]recordSpan, error) {
	var superseded []recordSpan
	switch rec.op {
	case OpShredded:
		return nil, nil

	case OpCreateSociety:
		id, realLedger, virtualLedger, name, err := decodeCreateSociety(rec.payload)
		if err != nil {
			return nil, err
		}
		s.societies[id] = &SocietyRecord{
			ID:              id,
			Name:            name,
			RealLedgerID:    realLedger,
			VirtualLedgerID: virtualLedger,
		}
		if realLedger >= s.nextLedgerID {
			s.nextLedgerID = realLedger + 1
		}
		if virtualLedger >= s.nextLedgerID {
			s.nextLedgerID = virtualLedger + 1
		}

	case OpArchiveSociety:
		id, ts, err := decodeIDTimestamp(rec.payload)
		if err != nil {
			return nil, err
		}
		if soc, ok := s.societies[id]; ok {
			soc.IsArchived = true
			soc.ArchivedAt = time.Unix(0, ts).UTC()
		}

	case OpCreateAccount:
		id, socID, ownerID, accType, ownerType, name, err := decodeCreateAccount(rec.payload)
		if err != nil {
			return nil, err
		}
		if _, exists := s.accounts[id]; !exists && socID != ([16]byte{}) {
			s.societyAccounts[socID] = append(s.societyAccounts[socID], id)
		}
		s.accounts[id] = &AccountRecord{
			ID:          id,
			SocietyID:   socID,
			OwnerID:     ownerID,
			AccountType: accType,
			OwnerType:   ownerType,
			AccountName: name,
		}

	case OpUpdateAccount:
		id, ownerID, ownerType, name, err := decodeUpdateAccount(rec.payload)
		if err != nil {
			return nil, err
		}
		if acc, ok := s.accounts[id]; ok {
			acc.OwnerID = ownerID
			acc.OwnerType = ownerType
			acc.AccountName = name
		}

	case OpArchiveAccount:
		id, ts, err := decodeIDTimestamp(rec.payload)
		if err != nil {
			return nil, err
		}
		if acc, ok := s.accounts[id]; ok {
			acc.IsArchived = true
			acc.ArchivedAt = time.Unix(0, ts).UTC()
		}

	case OpPutBankDetails:
		accountID, ct, err := decodePutBankDetails(rec.payload)
		if err != nil {
			return nil, err
		}
		superseded = s.bankSpans[accountID]
		s.bankDetails[accountID] = ct
		s.bankSpans[accountID] = []recordSpan{{
			offset:     rec.offset,
			payloadLen: rec.payloadLen,
		}}

	case OpDelBankDetails:
		accountID, _, err := decodeIDTimestamp(rec.payload)
		if err != nil {
			return nil, err
		}
		superseded = s.bankSpans[accountID]
		delete(s.bankDetails, accountID)
		delete(s.bankSpans, accountID)

	case OpBankAudit:
		id, accountID, action, ts, err := decodeBankAudit(rec.payload)
		if err != nil {
			return nil, err
		}
		s.bankAudits = append(s.bankAudits, BankAuditRecord{
			ID:        id,
			AccountID: accountID,
			Action:    action,
			CreatedAt: time.Unix(0, ts).UTC(),
		})

	case OpRecordTransfer:
		txID, socID, sender, receiver, txType, desc, err := decodeRecordTransfer(rec.payload)
		if err != nil {
			return nil, err
		}
		s.societyTransfers[socID] = append(s.societyTransfers[socID], TransferRecord{
			TransferID:   txID,
			SocietyID:    socID,
			Sender:       sender,
			Receiver:     receiver,
			TransferType: txType,
			Description:  desc,
		})
	}
	return superseded, nil
}

func (s *Store) submitWrite(ctx context.Context, req writeRequest) error {
	req.done = make(chan error, 1)
	select {
	case <-s.stopCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case s.writeCh <- req:
	}

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// --- Society Operations ---

// SeedSociety inserts a society with explicit ledger IDs idempotently.
func (s *Store) SeedSociety(ctx context.Context, rec SocietyRecord) error {
	if err := checkStrings(rec.Name); err != nil {
		return err
	}
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entitySociety, id: rec.ID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.societies[rec.ID]; exists {
				return nil, nil, nil, nil
			}
			op := pendingOp{
				op:      OpCreateSociety,
				payload: encodeCreateSociety(rec.ID, rec.RealLedgerID, rec.VirtualLedgerID, rec.Name),
			}
			apply := func(_ []recordSpan) {
				cp := rec
				s.societies[rec.ID] = &cp
				if rec.RealLedgerID >= s.nextLedgerID {
					s.nextLedgerID = rec.RealLedgerID + 1
				}
				if rec.VirtualLedgerID >= s.nextLedgerID {
					s.nextLedgerID = rec.VirtualLedgerID + 1
				}
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) CreateSociety(ctx context.Context, id [16]byte, name string) (SocietyRecord, error) {
	if err := checkStrings(name); err != nil {
		return SocietyRecord{}, err
	}
	var out SocietyRecord
	err := s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entitySociety, id: id},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.societies[id]; exists {
				return nil, nil, nil, ErrAlreadyExists
			}
			realLedger := s.nextLedgerID
			virtualLedger := s.nextLedgerID + 1
			s.nextLedgerID += 2
			op := pendingOp{
				op:      OpCreateSociety,
				payload: encodeCreateSociety(id, realLedger, virtualLedger, name),
			}
			apply := func(_ []recordSpan) {
				rec := SocietyRecord{
					ID:              id,
					Name:            name,
					RealLedgerID:    realLedger,
					VirtualLedgerID: virtualLedger,
				}
				s.societies[id] = &rec
				out = rec
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
	return out, err
}

func (s *Store) ReadSociety(id [16]byte) (SocietyRecord, error) {
	s.mu.RLock()
	soc, ok := s.societies[id]
	if !ok {
		s.mu.RUnlock()
		return SocietyRecord{}, ErrNotFound
	}
	cp := *soc
	s.mu.RUnlock()
	return cp, nil
}

func (s *Store) ArchiveSociety(ctx context.Context, id [16]byte) (SocietyRecord, error) {
	var out SocietyRecord
	err := s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entitySociety, id: id},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			soc, ok := s.societies[id]
			if !ok {
				return nil, nil, nil, ErrNotFound
			}
			now := time.Now().UTC()
			op := pendingOp{op: OpArchiveSociety, payload: encodeIDTimestamp(id, now.UnixNano())}
			apply := func(_ []recordSpan) {
				soc.IsArchived = true
				soc.ArchivedAt = now
				out = *soc
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
	return out, err
}

// --- Account & Budget Operations ---

// SeedAccount inserts an account idempotently (no-op if id already exists).
// Used at startup to seed the permanent TigerBeetle system accounts.
func (s *Store) SeedAccount(ctx context.Context, rec AccountRecord) error {
	if err := checkStrings(rec.AccountName); err != nil {
		return err
	}
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityAccount, id: rec.ID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.accounts[rec.ID]; exists {
				return nil, nil, nil, nil
			}
			op := pendingOp{
				op: OpCreateAccount,
				payload: encodeCreateAccount(
					rec.ID, rec.SocietyID, rec.OwnerID,
					rec.AccountType, rec.OwnerType, rec.AccountName,
				),
			}
			apply := func(_ []recordSpan) {
				cp := rec
				s.accounts[rec.ID] = &cp
				if rec.SocietyID != ([16]byte{}) {
					s.societyAccounts[rec.SocietyID] = append(s.societyAccounts[rec.SocietyID], rec.ID)
				}
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) CreateAccount(ctx context.Context, rec AccountRecord) error {
	if err := checkStrings(rec.AccountName); err != nil {
		return err
	}
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityAccount, id: rec.ID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.accounts[rec.ID]; exists {
				return nil, nil, nil, ErrAlreadyExists
			}
			op := pendingOp{
				op: OpCreateAccount,
				payload: encodeCreateAccount(
					rec.ID, rec.SocietyID, rec.OwnerID,
					rec.AccountType, rec.OwnerType, rec.AccountName,
				),
			}
			apply := func(_ []recordSpan) {
				cp := rec
				s.accounts[rec.ID] = &cp
				if rec.SocietyID != ([16]byte{}) {
					s.societyAccounts[rec.SocietyID] = append(s.societyAccounts[rec.SocietyID], rec.ID)
				}
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) ReadAccount(id [16]byte) (AccountRecord, error) {
	s.mu.RLock()
	acc, ok := s.accounts[id]
	if !ok {
		s.mu.RUnlock()
		return AccountRecord{}, ErrNotFound
	}
	cp := *acc
	s.mu.RUnlock()
	return cp, nil
}

func (s *Store) UpdateAccount(ctx context.Context, id, ownerID [16]byte, ownerType uint8, name string) error {
	if err := checkStrings(name); err != nil {
		return err
	}
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityAccount, id: id},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			acc, ok := s.accounts[id]
			if !ok {
				return nil, nil, nil, ErrNotFound
			}
			op := pendingOp{
				op:      OpUpdateAccount,
				payload: encodeUpdateAccount(id, ownerID, ownerType, name),
			}
			apply := func(_ []recordSpan) {
				acc.OwnerID = ownerID
				acc.OwnerType = ownerType
				acc.AccountName = name
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) ArchiveAccount(ctx context.Context, id [16]byte) error {
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityAccount, id: id},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			acc, ok := s.accounts[id]
			if !ok {
				// Matches SQL `UPDATE account SET archived_at = NOW() WHERE id = $1`
				// which succeeds with 0 rows affected if id is absent.
				return nil, nil, nil, nil
			}
			now := time.Now().UTC()
			op := pendingOp{op: OpArchiveAccount, payload: encodeIDTimestamp(id, now.UnixNano())}
			apply := func(_ []recordSpan) {
				acc.IsArchived = true
				acc.ArchivedAt = now
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) ListSocietyAccounts(societyID [16]byte) []AccountRecord {
	s.mu.RLock()
	ids := s.societyAccounts[societyID]
	out := make([]AccountRecord, 0, len(ids))
	for _, id := range ids {
		if acc, ok := s.accounts[id]; ok {
			out = append(out, *acc)
		}
	}
	s.mu.RUnlock()
	return out
}

// --- Encrypted Bank Details & APP 11.2 Physical Shredding ---

// CreateBankDetails inserts encrypted bank details for accountID (failing with
// ErrAlreadyExists if already present) and appends an immutable CREATE audit record.
func (s *Store) CreateBankDetails(
	ctx context.Context,
	accountID [16]byte,
	ciphertext []byte,
	auditID [16]byte,
) error {
	ctCopy := make([]byte, len(ciphertext))
	copy(ctCopy, ciphertext)

	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityBank, id: accountID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.bankDetails[accountID]; exists {
				return nil, nil, nil, ErrAlreadyExists
			}
			now := time.Now().UTC()
			ops := []pendingOp{
				{op: OpPutBankDetails, payload: encodePutBankDetails(accountID, ctCopy)},
				{op: OpBankAudit, payload: encodeBankAudit(auditID, accountID, BankAuditCreate, now.UnixNano())},
			}
			apply := func(spans []recordSpan) {
				s.bankDetails[accountID] = ctCopy
				s.bankSpans[accountID] = []recordSpan{spans[0]}
				s.bankAudits = append(s.bankAudits, BankAuditRecord{
					ID:        auditID,
					AccountID: accountID,
					Action:    BankAuditCreate,
					CreatedAt: now,
				})
			}
			return ops, nil, apply, nil
		},
	})
}

// UpdateBankDetails replaces existing encrypted bank details for accountID
// (returning ErrNotFound if absent), physically shredding the previous
// ciphertext on disk, and appends an immutable UPDATE audit record.
func (s *Store) UpdateBankDetails(
	ctx context.Context,
	accountID [16]byte,
	ciphertext []byte,
	auditID [16]byte,
) error {
	ctCopy := make([]byte, len(ciphertext))
	copy(ctCopy, ciphertext)

	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityBank, id: accountID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, exists := s.bankDetails[accountID]; !exists {
				return nil, nil, nil, ErrNotFound
			}
			oldSpans := append([]recordSpan(nil), s.bankSpans[accountID]...)
			now := time.Now().UTC()
			ops := []pendingOp{
				{op: OpPutBankDetails, payload: encodePutBankDetails(accountID, ctCopy)},
				{op: OpBankAudit, payload: encodeBankAudit(auditID, accountID, BankAuditUpdate, now.UnixNano())},
			}
			apply := func(spans []recordSpan) {
				s.bankDetails[accountID] = ctCopy
				s.bankSpans[accountID] = []recordSpan{spans[0]}
				s.bankAudits = append(s.bankAudits, BankAuditRecord{
					ID:        auditID,
					AccountID: accountID,
					Action:    BankAuditUpdate,
					CreatedAt: now,
				})
			}
			return ops, oldSpans, apply, nil
		},
	})
}

// ReadBankDetailsAudited reads encrypted bank details for accountID and
// durably writes an immutable READ audit entry (APP 11.1).
func (s *Store) ReadBankDetailsAudited(ctx context.Context, accountID, auditID [16]byte) ([]byte, error) {
	ct, err := s.ReadBankDetails(accountID)
	if err != nil {
		return nil, err
	}
	if err := s.AppendBankAudit(ctx, auditID, accountID, BankAuditRead); err != nil {
		return nil, err
	}
	return ct, nil
}

// PutBankDetails durably stores encrypted bank details for accountID, shredding
// any previous ciphertext record for accountID in-place on disk, and appends an
// immutable audit record in the same fsync.
func (s *Store) PutBankDetails(
	ctx context.Context,
	accountID [16]byte,
	ciphertext []byte,
	auditID [16]byte,
	auditAction uint8,
) error {
	ctCopy := make([]byte, len(ciphertext))
	copy(ctCopy, ciphertext)

	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityBank, id: accountID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			oldSpans := append([]recordSpan(nil), s.bankSpans[accountID]...)
			now := time.Now().UTC()
			ops := []pendingOp{
				{op: OpPutBankDetails, payload: encodePutBankDetails(accountID, ctCopy)},
				{op: OpBankAudit, payload: encodeBankAudit(auditID, accountID, auditAction, now.UnixNano())},
			}
			apply := func(spans []recordSpan) {
				s.bankDetails[accountID] = ctCopy
				s.bankSpans[accountID] = []recordSpan{spans[0]}
				s.bankAudits = append(s.bankAudits, BankAuditRecord{
					ID:        auditID,
					AccountID: accountID,
					Action:    auditAction,
					CreatedAt: now,
				})
			}
			return ops, oldSpans, apply, nil
		},
	})
}

func (s *Store) ReadBankDetails(accountID [16]byte) ([]byte, error) {
	s.mu.RLock()
	ct, ok := s.bankDetails[accountID]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	cp := make([]byte, len(ct))
	copy(cp, ct)
	s.mu.RUnlock()
	return cp, nil
}

// DeleteBankDetails permanently destroys bank details for accountID by
// physically overwriting all on-disk ciphertext records with zeros (APP 11.2),
// appending a deletion marker + immutable audit entry, and deleting from memory.
func (s *Store) DeleteBankDetails(ctx context.Context, accountID, auditID [16]byte) error {
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityBank, id: accountID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			if _, ok := s.bankDetails[accountID]; !ok {
				return nil, nil, nil, ErrNotFound
			}
			shreds := append([]recordSpan(nil), s.bankSpans[accountID]...)
			now := time.Now().UTC()
			ops := []pendingOp{
				{op: OpDelBankDetails, payload: encodeIDTimestamp(accountID, now.UnixNano())},
				{op: OpBankAudit, payload: encodeBankAudit(auditID, accountID, BankAuditArchive, now.UnixNano())},
			}
			apply := func(_ []recordSpan) {
				delete(s.bankDetails, accountID)
				delete(s.bankSpans, accountID)
				s.bankAudits = append(s.bankAudits, BankAuditRecord{
					ID:        auditID,
					AccountID: accountID,
					Action:    BankAuditArchive,
					CreatedAt: now,
				})
			}
			return ops, shreds, apply, nil
		},
	})
}

func (s *Store) AppendBankAudit(ctx context.Context, id, accountID [16]byte, action uint8) error {
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityAudit, id: id},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			now := time.Now().UTC()
			op := pendingOp{op: OpBankAudit, payload: encodeBankAudit(id, accountID, action, now.UnixNano())}
			apply := func(_ []recordSpan) {
				s.bankAudits = append(s.bankAudits, BankAuditRecord{
					ID:        id,
					AccountID: accountID,
					Action:    action,
					CreatedAt: now,
				})
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) ListBankAudits(accountID [16]byte) []BankAuditRecord {
	s.mu.RLock()
	var out []BankAuditRecord
	for _, a := range s.bankAudits {
		if a.AccountID == accountID {
			out = append(out, a)
		}
	}
	s.mu.RUnlock()
	return out
}

// --- Society Transfer Index ---

func (s *Store) RecordTransfer(ctx context.Context, rec TransferRecord) error {
	if err := checkStrings(rec.Description); err != nil {
		return err
	}
	return s.submitWrite(ctx, writeRequest{
		key: entityKey{kind: entityTx, id: rec.TransferID},
		prepare: func() ([]pendingOp, []recordSpan, func([]recordSpan), error) {
			op := pendingOp{
				op: OpRecordTransfer,
				payload: encodeRecordTransfer(
					rec.TransferID, rec.SocietyID, rec.Sender, rec.Receiver,
					rec.TransferType, rec.Description,
				),
			}
			apply := func(_ []recordSpan) {
				s.societyTransfers[rec.SocietyID] = append(s.societyTransfers[rec.SocietyID], rec)
			}
			return []pendingOp{op}, nil, apply, nil
		},
	})
}

func (s *Store) ListSocietyTransfers(societyID [16]byte) []TransferRecord {
	s.mu.RLock()
	list := s.societyTransfers[societyID]
	out := make([]TransferRecord, len(list))
	copy(out, list)
	s.mu.RUnlock()
	return out
}
