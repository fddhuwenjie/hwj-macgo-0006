package recovery

import (
	"io/ioutil"
	"os"
	"testing"

	"example.com/wal/record"
	"example.com/wal/segment"
)

func createValidSegment(t *testing.T, dir string, number int, startLSN uint64, records []record.Record) {
	t.Helper()
	seg, err := segment.NewSegment(dir, number, startLSN, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()
	for _, rec := range records {
		data := rec.Encode()
		_, err := seg.Append(data)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestScanValid(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-valid")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	rec1 := record.NewRecord(record.RecordData, 1, []byte("a"))
	rec2 := record.NewRecord(record.RecordData, 1, []byte("b"))
	createValidSegment(t, dir, 1, 0, []record.Record{rec1, rec2})
	createValidSegment(t, dir, 2, 2, []record.Record{rec2})

	scanner := NewScanner(dir, 1024*1024)
	result, err := scanner.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Records) != 3 {
		t.Fatalf("record count = %d, want 3", len(result.Records))
	}
	if result.LastLSN != 2 {
		t.Fatalf("last LSN = %d, want 2", result.LastLSN)
	}
	if result.TailTruncate != nil {
		t.Fatalf("unexpected tail truncate: %+v", result.TailTruncate)
	}
}

func TestScanTailTruncate(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-tail")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	rec := record.NewRecord(record.RecordData, 1, []byte("data"))
	createValidSegment(t, dir, 1, 0, []record.Record{rec})

	// 模拟不完整尾部：在段文件末尾追加残缺字节
	segPath := segment.SegmentPath(dir, 1)
	f, err := os.OpenFile(segPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{0, 0}) // 残缺头部
	f.Close()

	scanner := NewScanner(dir, 1024*1024)
	result, err := scanner.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if result.TailTruncate == nil {
		t.Fatal("expected tail truncate")
	}
	if result.TailTruncate.Segment != 1 || result.TailTruncate.Offset != int64(rec.EncodedSize()) {
		t.Fatalf("unexpected truncate info: %+v", result.TailTruncate)
	}
}

func TestScanSegmentGap(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-gap")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	rec := record.NewRecord(record.RecordData, 1, []byte("x"))
	createValidSegment(t, dir, 1, 0, []record.Record{rec})
	createValidSegment(t, dir, 3, 1, []record.Record{rec}) // 缺段2

	scanner := NewScanner(dir, 1024*1024)
	_, err = scanner.Scan()
	if err == nil {
		t.Fatal("expected error")
	}
	corrupt, ok := err.(*CorruptError)
	if !ok {
		t.Fatalf("expected CorruptError, got %T", err)
	}
	if corrupt.Kind != ErrSegmentGap {
		t.Fatalf("kind = %v, want ErrSegmentGap", corrupt.Kind)
	}
}

func TestScanDuplicateLSN(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-dup")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	rec := record.NewRecord(record.RecordData, 1, []byte("y"))
	// 段1起始0，包含1条，lastLSN=0；段2起始错误设为0，导致重复LSN 0
	createValidSegment(t, dir, 1, 0, []record.Record{rec})
	createValidSegment(t, dir, 2, 0, []record.Record{rec})

	scanner := NewScanner(dir, 1024*1024)
	_, err = scanner.Scan()
	if err == nil {
		t.Fatal("expected error")
	}
	corrupt, ok := err.(*CorruptError)
	if !ok {
		t.Fatalf("expected CorruptError, got %T", err)
	}
	if corrupt.Kind != ErrDuplicateLSN {
		t.Fatalf("kind = %v, want ErrDuplicateLSN", corrupt.Kind)
	}
}
