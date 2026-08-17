package wal_test

import (
	"errors"
	"os"
	"testing"

	"example.com/wal/record"
	"example.com/wal/recovery"
	"example.com/wal/segment"
	"example.com/wal/wal"
)

func writeRecoverySegment(t *testing.T, dir string, number int, start uint64, records ...record.Record) {
	t.Helper()
	seg, err := segment.NewSegment(dir, number, start, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range records {
		if _, err := seg.Append(rec.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	if err := seg.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOpenRejectsIncompleteNonFinalSegmentWithoutMutation(t *testing.T) {
	dir := t.TempDir()
	first := record.NewRecord(record.RecordData, 1, []byte("first"))
	incomplete := record.NewRecord(record.RecordData, 1, []byte("incomplete"))
	later := record.NewRecord(record.RecordData, 2, []byte("later"))

	writeRecoverySegment(t, dir, 1, 0, first, incomplete)
	writeRecoverySegment(t, dir, 2, 2, later)

	path := segment.SegmentPath(dir, 1)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-1); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	opened, openErr := wal.Open(dir, wal.Options{SegmentSize: 4096, SyncMode: wal.SyncAlways})
	if opened != nil {
		_ = opened.Close()
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	var corrupt *recovery.CorruptError
	if !errors.As(openErr, &corrupt) || corrupt.Kind != recovery.ErrIncomplete || corrupt.Segment != 1 {
		t.Fatalf("Open error = %v, want ErrIncomplete for segment 1", openErr)
	}
	if after.Size() != before.Size() {
		t.Fatalf("non-final segment mutated: before=%d after=%d", before.Size(), after.Size())
	}
}
