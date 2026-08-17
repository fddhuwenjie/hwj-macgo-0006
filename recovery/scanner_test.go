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

// truncateSegmentBy appends nothing; it shrinks an existing segment file by n
// bytes, simulating a crash that left the last record's body incomplete.
func truncateSegmentBy(t *testing.T, dir string, number int, n int64) {
	t.Helper()
	path := segment.SegmentPath(dir, number)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-n); err != nil {
		t.Fatal(err)
	}
}

// TestScanIncompleteBodyNonFinalSegment asserts that a historical (non-final)
// segment whose last record has a truncated body is reported as corruption,
// not silently truncated. Only the physically-last segment may be truncated.
func TestScanIncompleteBodyNonFinalSegment(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-incomplete-body")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	first := record.NewRecord(record.RecordData, 1, []byte("first"))
	tail := record.NewRecord(record.RecordData, 1, []byte("incomplete-tail"))
	later := record.NewRecord(record.RecordData, 2, []byte("later"))

	createValidSegment(t, dir, 1, 0, []record.Record{first, tail})
	createValidSegment(t, dir, 2, 2, []record.Record{later})

	path := segment.SegmentPath(dir, 1)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	// Drop one byte from segment 1's last record body.
	truncateSegmentBy(t, dir, 1, 1)

	scanner := NewScanner(dir, 1024*1024)
	result, err := scanner.Scan()
	if err == nil {
		t.Fatalf("expected error, got nil result=%+v", result)
	}
	corrupt, ok := err.(*CorruptError)
	if !ok {
		t.Fatalf("expected CorruptError, got %T", err)
	}
	if corrupt.Kind != ErrIncomplete {
		t.Fatalf("kind = %v, want ErrIncomplete", corrupt.Kind)
	}
	if corrupt.Segment != 1 {
		t.Fatalf("segment = %d, want 1", corrupt.Segment)
	}
	if result != nil && result.TailTruncate != nil {
		t.Fatalf("must not schedule truncation for non-final segment: %+v", result.TailTruncate)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size()-1 {
		t.Fatalf("scanner mutated the file: before=%d after=%d", before.Size(), after.Size())
	}
}

// TestScanIncompleteBodyFinalSegment asserts that an incomplete body in the
// physically-last segment is treated as a crash-truncated tail and is allowed
// to be truncated (records before it remain intact).
func TestScanIncompleteBodyFinalSegment(t *testing.T) {
	dir, err := ioutil.TempDir("", "recovery-incomplete-body-final")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	first := record.NewRecord(record.RecordData, 1, []byte("first"))
	tail := record.NewRecord(record.RecordData, 1, []byte("incomplete-tail"))

	createValidSegment(t, dir, 1, 0, []record.Record{first, tail})
	truncateSegmentBy(t, dir, 1, 1)

	scanner := NewScanner(dir, 1024*1024)
	result, err := scanner.Scan()
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if result.TailTruncate == nil {
		t.Fatal("expected tail truncate for final segment")
	}
	if result.TailTruncate.Segment != 1 {
		t.Fatalf("segment = %d, want 1", result.TailTruncate.Segment)
	}
	if result.TailTruncate.Offset != int64(first.EncodedSize()) {
		t.Fatalf("offset = %d, want %d", result.TailTruncate.Offset, first.EncodedSize())
	}
	if len(result.Records) != 1 || result.Records[0].LSN != 0 {
		t.Fatalf("records = %+v, want single record at LSN 0", result.Records)
	}
	if result.LastLSN != 0 {
		t.Fatalf("last LSN = %d, want 0", result.LastLSN)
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
