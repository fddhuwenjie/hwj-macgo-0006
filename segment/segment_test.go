package segment

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"
)

func TestSegmentAppendRead(t *testing.T) {
	dir, err := ioutil.TempDir("", "segtest")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	seg, err := NewSegment(dir, 1, 100, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	data := []byte{0, 0, 0, 20, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 4, 't', 'e', 's', 't'}
	lsn, err := seg.Append(data)
	if err != nil {
		t.Fatal(err)
	}
	if lsn != 100 {
		t.Fatalf("lsn = %d, want 100", lsn)
	}
	if seg.NextLSN() != 101 {
		t.Fatalf("nextLSN = %d, want 101", seg.NextLSN())
	}
	if seg.Offset() != int64(len(data)) {
		t.Fatalf("offset = %d, want %d", seg.Offset(), len(data))
	}

	readData, err := seg.ReadAt(0, len(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(readData) != len(data) {
		t.Fatalf("read length = %d, want %d", len(readData), len(data))
	}
}

func TestSegmentTruncate(t *testing.T) {
	dir, err := ioutil.TempDir("", "segtrunc")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	seg, err := NewSegment(dir, 1, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	data := []byte("hello world")
	seg.Append(data)
	if seg.Size() != int64(len(data)) {
		t.Fatalf("size = %d", seg.Size())
	}
	err = seg.Truncate(5)
	if err != nil {
		t.Fatal(err)
	}
	if seg.Size() != 5 {
		t.Fatalf("size after truncate = %d, want 5", seg.Size())
	}
}

func TestSegmentPath(t *testing.T) {
	p := SegmentPath("/tmp/wal", 3)
	expected := filepath.Join("/tmp/wal", "wal-00000003.seg")
	if p != expected {
		t.Fatalf("path = %s, want %s", p, expected)
	}
}
