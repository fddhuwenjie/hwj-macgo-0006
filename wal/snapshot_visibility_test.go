package wal_test

import (
	"io"
	"testing"

	"example.com/wal/record"
	"example.com/wal/wal"
)

func appendPayload(t *testing.T, log *wal.WAL, payload string) {
	t.Helper()
	if _, err := log.AppendBatch([]record.Record{record.NewRecord(record.RecordData, 1, []byte(payload))}); err != nil {
		t.Fatal(err)
	}
}

func readPayloads(t *testing.T, reader *wal.Reader) []string {
	t.Helper()
	var payloads []string
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			return payloads
		}
		if err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, string(rec.Payload))
	}
}

func TestManualSyncReadersKeepCreationVisibility(t *testing.T) {
	t.Run("unsynced append stays invisible", func(t *testing.T) {
		log, err := wal.Open(t.TempDir(), wal.Options{SegmentSize: 4096, SyncMode: wal.SyncManual})
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()

		appendPayload(t, log, "visible")
		if err := log.Sync(); err != nil {
			t.Fatal(err)
		}
		appendPayload(t, log, "pending")

		reader, err := log.NewReader(0)
		if err != nil {
			t.Fatal(err)
		}
		if got := readPayloads(t, reader); len(got) != 1 || got[0] != "visible" {
			t.Fatalf("reader exposed records beyond visible boundary: %v", got)
		}
	})

	t.Run("existing snapshot does not expand", func(t *testing.T) {
		log, err := wal.Open(t.TempDir(), wal.Options{SegmentSize: 4096, SyncMode: wal.SyncManual})
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()

		appendPayload(t, log, "first")
		if err := log.Sync(); err != nil {
			t.Fatal(err)
		}
		snapshot, err := log.NewReader(0)
		if err != nil {
			t.Fatal(err)
		}
		appendPayload(t, log, "later")
		if err := log.Sync(); err != nil {
			t.Fatal(err)
		}

		if got := readPayloads(t, snapshot); len(got) != 1 || got[0] != "first" {
			t.Fatalf("existing snapshot expanded after sync: %v", got)
		}
		fresh, err := log.NewReader(0)
		if err != nil {
			t.Fatal(err)
		}
		if got := readPayloads(t, fresh); len(got) != 2 || got[0] != "first" || got[1] != "later" {
			t.Fatalf("fresh reader did not see synced records: %v", got)
		}
	})
}
