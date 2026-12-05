package wal

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	return s
}

func TestRejectsStringsTheRecordFormatCannotReplay(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.wal")
	s := openTestStore(t, path)

	tooLong := strings.Repeat("a", MaxStringBytes+1)
	if _, err := s.CreateSociety(ctx, [16]byte{1}, tooLong); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("CreateSociety with %d-byte name: got %v, want ErrRecordTooLarge", len(tooLong), err)
	}
	err := s.CreateAccount(ctx, AccountRecord{ID: [16]byte{2}, SocietyID: [16]byte{1}, AccountName: tooLong})
	if !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("CreateAccount with %d-byte name: got %v, want ErrRecordTooLarge", len(tooLong), err)
	}
	s.Close()

	// The store must still reopen cleanly: nothing unreplayable was written.
	openTestStore(t, path).Close()
}

func TestRejectsPayloadsOverReplayLimitWithoutLosingLaterWrites(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.wal")
	s := openTestStore(t, path)

	err := s.CreateBankDetails(ctx, [16]byte{1}, make([]byte, maxRecordPayload+1), [16]byte{2})
	if !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("oversize ciphertext: got %v, want ErrRecordTooLarge", err)
	}
	later := [16]byte{3}
	if _, err := s.CreateSociety(ctx, later, "written-after"); err != nil {
		t.Fatalf("create society: %v", err)
	}
	s.Close()

	s = openTestStore(t, path)
	defer s.Close()
	if _, err := s.ReadSociety(later); err != nil {
		t.Fatalf("society written after the rejected record was lost on restart: %v", err)
	}
}

// A crash midway through shredding a superseded bank record leaves a record
// whose CRC no longer matches. Replay must skip it, finish zeroing it, and keep
// every record after it, instead of truncating the file at that point.
func TestReplayRecoversFromInterruptedShred(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.wal")
	account := [16]byte{7}
	oldCiphertext := bytes.Repeat([]byte{0xAB}, 64)
	newCiphertext := bytes.Repeat([]byte{0xCD}, 64)

	s := openTestStore(t, path)
	if err := s.CreateBankDetails(ctx, account, oldCiphertext, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	oldSpan := s.bankSpans[account][0]
	if err := s.UpdateBankDetails(ctx, account, newCiphertext, [16]byte{2}); err != nil {
		t.Fatal(err)
	}
	later := [16]byte{9}
	if _, err := s.CreateSociety(ctx, later, "after-update"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// Simulate a torn shred: restore the old ciphertext bytes under the new
	// OpShredded header, so neither the header nor the payload is consistent.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	payloadStart := oldSpan.offset + recordHeaderSize
	if _, err := f.WriteAt(encodePutBankDetails(account, oldCiphertext)[:32], payloadStart); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s = openTestStore(t, path)
	if _, err := s.ReadSociety(later); err != nil {
		t.Fatalf("records after the interrupted shred were lost: %v", err)
	}
	got, err := s.ReadBankDetails(account)
	if err != nil || !bytes.Equal(got, newCiphertext) {
		t.Fatalf("bank details after recovery: got %x, %v; want the updated ciphertext", got, err)
	}
	s.Close()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, oldCiphertext[:16]) {
		t.Fatalf("superseded ciphertext is still present on disk after recovery")
	}
	matches, _ := filepath.Glob(path + ".discarded-*")
	if len(matches) != 0 {
		t.Fatalf("recovery discarded data it should have kept: %v", matches)
	}
}

func TestTornTailIsPreservedBeforeTruncation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "meta.wal")
	s := openTestStore(t, path)
	if _, err := s.CreateSociety(ctx, [16]byte{1}, "kept"); err != nil {
		t.Fatal(err)
	}
	s.Close()

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{recordMagic, OpCreateSociety, 0, 0, 0xff}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s = openTestStore(t, path)
	defer s.Close()
	if _, err := s.ReadSociety([16]byte{1}); err != nil {
		t.Fatalf("complete record before the torn tail was lost: %v", err)
	}
	matches, _ := filepath.Glob(path + ".discarded-*")
	if len(matches) != 1 {
		t.Fatalf("expected one preserved copy of the torn tail, got %v", matches)
	}
}
