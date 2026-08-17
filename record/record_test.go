package record

import (
	"bytes"
	"testing"
)

func TestEncodeDecode(t *testing.T) {
	rec := NewRecord(RecordData, 42, []byte("hello world"))
	data := rec.Encode()
	if len(data) != rec.EncodedSize() {
		t.Fatalf("encoded size mismatch: got %d want %d", len(data), rec.EncodedSize())
	}
	dec, n, err := Decode(data, 0)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if n != len(data) {
		t.Fatalf("consumed %d bytes, want %d", n, len(data))
	}
	if dec.Type != rec.Type || dec.TxnID != rec.TxnID || !bytes.Equal(dec.Payload, rec.Payload) || dec.CRC != rec.CRC {
		t.Fatalf("decode mismatch: %+v vs %+v", dec, rec)
	}
}

func TestDecodeCorruptCRC(t *testing.T) {
	rec := NewRecord(RecordData, 1, []byte("data"))
	data := rec.Encode()
	data[len(data)-1] ^= 0xff // 修改 CRC
	_, _, err := Decode(data, 10)
	if err == nil {
		t.Fatal("expected error")
	}
	corrupt, ok := err.(*CorruptRecordError)
	if !ok {
		t.Fatalf("expected CorruptRecordError, got %T", err)
	}
	if corrupt.Offset != 10 {
		t.Fatalf("offset = %d, want 10", corrupt.Offset)
	}
	if corrupt.Reason != "CRC mismatch" {
		t.Fatalf("reason = %s, want CRC mismatch", corrupt.Reason)
	}
}

func TestDecodeTruncated(t *testing.T) {
	rec := NewRecord(RecordData, 1, []byte("data"))
	data := rec.Encode()
	_, _, err := Decode(data[:HeaderSize-1], 0)
	if err == nil {
		t.Fatal("expected error")
	}
}

func FuzzDecode(f *testing.F) {
	rec := NewRecord(RecordData, 123, []byte("fuzz seed"))
	f.Add(rec.Encode())
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 17, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 5})
	f.Fuzz(func(t *testing.T, data []byte) {
		// 确保不会 panic，返回错误或成功均可
		Decode(data, 0)
	})
}
