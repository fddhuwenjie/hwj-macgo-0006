// Package record 定义预写日志的记录格式、编解码和 CRC32C 校验。
package record

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// RecordType 表示记录类型。
type RecordType uint8

const (
	RecordData     RecordType = 1
	RecordCommit   RecordType = 2
	RecordTxnBegin RecordType = 3
	RecordTxnEnd   RecordType = 4
)

// 头部字段大小（字节）
const (
	headerLenSize      = 4
	headerTypeSize     = 1
	headerTxnIDSize    = 8
	headerPayloadSize  = 4
	headerCRCSize      = 4
	HeaderSize         = headerLenSize + headerTypeSize + headerTxnIDSize + headerPayloadSize
	MinRecordSize      = HeaderSize + headerCRCSize
	MaxPayloadSize     = 1 << 20 // 1MB
)

// Record 表示一条日志记录。
type Record struct {
	Type    RecordType
	TxnID   uint64
	Payload []byte
	CRC     uint32
}

// CorruptRecordError 描述记录损坏。
type CorruptRecordError struct {
	Reason string
	Offset int64 // 段内偏移
}

func (e *CorruptRecordError) Error() string {
	return fmt.Sprintf("corrupt record at offset %d: %s", e.Offset, e.Reason)
}

// NewRecord 创建一条记录并计算 CRC32C。
func NewRecord(typ RecordType, txnID uint64, payload []byte) Record {
	rec := Record{Type: typ, TxnID: txnID, Payload: payload}
	rec.CRC = rec.calcCRC()
	return rec
}

// calcCRC 计算记录头部和载荷的 CRC32C。
func (r Record) calcCRC() uint32 {
	var buf [HeaderSize]byte
	r.encodeHeader(buf[:])
	crc := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	crc.Write(buf[:])
	crc.Write(r.Payload)
	return crc.Sum32()
}

// encodeHeader 将头部字段写入 buf，buf 长度必须为 HeaderSize。
func (r Record) encodeHeader(buf []byte) {
	totalLen := HeaderSize + len(r.Payload) + headerCRCSize
	binary.BigEndian.PutUint32(buf[0:4], uint32(totalLen))
	buf[4] = byte(r.Type)
	binary.BigEndian.PutUint64(buf[5:13], r.TxnID)
	binary.BigEndian.PutUint32(buf[13:17], uint32(len(r.Payload)))
}

// Encode 将记录编码为字节切片，包含 CRC。
func (r Record) Encode() []byte {
	buf := make([]byte, HeaderSize+len(r.Payload)+headerCRCSize)
	r.encodeHeader(buf[:HeaderSize])
	copy(buf[HeaderSize:HeaderSize+len(r.Payload)], r.Payload)
	binary.BigEndian.PutUint32(buf[HeaderSize+len(r.Payload):], r.CRC)
	return buf
}

// Decode 从字节切片解码记录，校验长度和 CRC。
// 如果数据不足，返回 io.ErrUnexpectedEOF 或 CorruptRecordError。
func Decode(data []byte, offset int64) (Record, int, error) {
	if len(data) < HeaderSize {
		return Record{}, 0, &CorruptRecordError{Reason: "too short for header", Offset: offset}
	}
	totalLen := int(binary.BigEndian.Uint32(data[0:4]))
	if totalLen < MinRecordSize || totalLen > len(data) {
		return Record{}, 0, &CorruptRecordError{Reason: fmt.Sprintf("invalid total length %d", totalLen), Offset: offset}
	}
	if totalLen < HeaderSize+headerCRCSize {
		return Record{}, 0, &CorruptRecordError{Reason: "total length too small", Offset: offset}
	}
	payloadLen := int(binary.BigEndian.Uint32(data[13:17]))
	if payloadLen > MaxPayloadSize || HeaderSize+payloadLen+headerCRCSize != totalLen {
		return Record{}, 0, &CorruptRecordError{Reason: "payload length mismatch", Offset: offset}
	}
	payload := make([]byte, payloadLen)
	copy(payload, data[HeaderSize:HeaderSize+payloadLen])
	crc := binary.BigEndian.Uint32(data[HeaderSize+payloadLen : HeaderSize+payloadLen+headerCRCSize])
	rec := Record{
		Type:    RecordType(data[4]),
		TxnID:   binary.BigEndian.Uint64(data[5:13]),
		Payload: payload,
		CRC:     crc,
	}
	if rec.calcCRC() != crc {
		return Record{}, 0, &CorruptRecordError{Reason: "CRC mismatch", Offset: offset}
	}
	return rec, totalLen, nil
}

// EncodedSize 返回记录编码后的总长度。
func (r Record) EncodedSize() int {
	return HeaderSize + len(r.Payload) + headerCRCSize
}

// 错误变量
var (
	ErrUnexpectedEOF = errors.New("unexpected EOF")
)
