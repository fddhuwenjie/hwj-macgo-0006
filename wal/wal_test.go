package wal

import (
	"io"
	"io/ioutil"
	"os"
	"testing"

	"example.com/wal/record"
)

func TestAppendBatchAndRead(t *testing.T) {
	dir, err := ioutil.TempDir("", "wal-test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	w, err := Open(dir, Options{SegmentSize: 1024, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	records := []record.Record{
		record.NewRecord(record.RecordData, 1, []byte("first")),
		record.NewRecord(record.RecordData, 1, []byte("second")),
		record.NewRecord(record.RecordData, 2, []byte("third")),
	}
	lastLSN, err := w.AppendBatch(records)
	if err != nil {
		t.Fatal(err)
	}
	if lastLSN != 2 {
		t.Fatalf("lastLSN = %d, want 2", lastLSN)
	}
	if w.CurrentLSN() != 2 {
		t.Fatalf("CurrentLSN = %d, want 2", w.CurrentLSN())
	}
	if w.VisibleLSN() != 2 {
		t.Fatalf("VisibleLSN = %d, want 2", w.VisibleLSN())
	}

	r, err := w.NewReader(0)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := 0; i < 3; i++ {
		rec, err := r.Next()
		if err != nil {
			t.Fatalf("Next() error at %d: %v", i, err)
		}
		if rec.Type != records[i].Type || rec.TxnID != records[i].TxnID || string(rec.Payload) != string(records[i].Payload) {
			t.Fatalf("record %d mismatch", i)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestAppendBatchCrossSegment(t *testing.T) {
	dir, err := ioutil.TempDir("", "wal-cross")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	w, err := Open(dir, Options{SegmentSize: 100, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	// 第一条记录较小，可以放入第一个段；第二条较大导致轮转
	rec1 := record.NewRecord(record.RecordData, 1, []byte("small"))
	rec2 := record.NewRecord(record.RecordData, 1, make([]byte, 70))

	_, err = w.AppendBatch([]record.Record{rec1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = w.AppendBatch([]record.Record{rec2})
	if err != nil {
		t.Fatal(err)
	}
	if len(w.segments) != 2 {
		t.Fatalf("segments = %d, want 2", len(w.segments))
	}
	// LSN 应连续
	if w.CurrentLSN() != 1 {
		t.Fatalf("CurrentLSN = %d, want 1", w.CurrentLSN())
	}
}

func TestFailedAppendStateUnchanged(t *testing.T) {
	dir, err := ioutil.TempDir("", "wal-fail")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	w, err := Open(dir, Options{SegmentSize: 50, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	// 尝试写入一个超过段大小的批次，应该失败且状态不变
	bigRec := record.NewRecord(record.RecordData, 1, make([]byte, 200))
	_, err = w.AppendBatch([]record.Record{bigRec})
	if err == nil {
		t.Fatal("expected error")
	}
	if w.CurrentLSN() != 0 {
		t.Fatalf("CurrentLSN = %d, want 0", w.CurrentLSN())
	}
	if w.VisibleLSN() != 0 {
		t.Fatalf("VisibleLSN = %d, want 0", w.VisibleLSN())
	}
}

func TestReopenNoDuplicateReplay(t *testing.T) {
	dir, err := ioutil.TempDir("", "wal-reopen")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	w, err := Open(dir, Options{SegmentSize: 1024, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	rec := record.NewRecord(record.RecordData, 1, []byte("data"))
	_, err = w.AppendBatch([]record.Record{rec})
	if err != nil {
		t.Fatal(err)
	}
	w.Close()

	w, err = Open(dir, Options{SegmentSize: 1024, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.CurrentLSN() != 0 {
		t.Fatalf("CurrentLSN = %d, want 0", w.CurrentLSN())
	}
	// 重放从0开始，应该只有一条记录
	count := 0
	err = w.Replay(0, func(rec record.Record) error {
		count++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("replayed %d records, want 1", count)
	}
}

func TestSyncManualMode(t *testing.T) {
	dir, err := ioutil.TempDir("", "wal-manual-sync")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	w, err := Open(dir, Options{SegmentSize: 1024, SyncMode: SyncManual})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	rec := record.NewRecord(record.RecordData, 1, []byte("data"))
	_, err = w.AppendBatch([]record.Record{rec})
	if err != nil {
		t.Fatal(err)
	}
	// 未同步，不可见
	if w.VisibleLSN() != 0 {
		t.Fatalf("VisibleLSN = %d, want 0", w.VisibleLSN())
	}
	// 手动同步
	err = w.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if w.VisibleLSN() != 0 { // 单条记录 LSN 0
		t.Fatalf("VisibleLSN = %d, want 0", w.VisibleLSN())
	}
	if w.CurrentLSN() != 0 {
		t.Fatalf("CurrentLSN = %d, want 0", w.CurrentLSN())
	}
}

func TestRotationKeepsLSNContinuousAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, Options{SegmentSize: 40, SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}

	first, err := w.AppendBatch([]record.Record{record.NewRecord(record.RecordData, 1, []byte("first"))})
	if err != nil {
		t.Fatal(err)
	}
	second, err := w.AppendBatch([]record.Record{record.NewRecord(record.RecordData, 1, []byte("second"))})
	if err != nil {
		t.Fatal(err)
	}
	stats := w.Stats()
	if err := w.active.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := w.active.Close(); err != nil {
		t.Fatal(err)
	}
	w.closed = true

	reopened, openErr := Open(dir, Options{SegmentSize: 40, SyncMode: SyncAlways})
	if reopened != nil {
		defer reopened.Close()
	}
	if first != 0 || second != 1 || stats.LastLSN != 1 || stats.Segments != 2 {
		t.Fatalf("rotation state: first=%d second=%d stats=%+v, want consecutive LSNs 0 and 1 across two segments", first, second, stats)
	}
	if openErr != nil {
		t.Fatalf("reopen after valid rotation: %v", openErr)
	}

	var payloads []string
	if err := reopened.Replay(0, func(rec record.Record) error {
		payloads = append(payloads, string(rec.Payload))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(payloads) != 2 || payloads[0] != "first" || payloads[1] != "second" {
		t.Fatalf("replayed payloads = %v", payloads)
	}
}
