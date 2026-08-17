// Package segment 管理单个预写日志段文件。
package segment

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Segment 表示一个日志段文件。
type Segment struct {
	mu       sync.Mutex
	file     *os.File
	number   int
	startLSN uint64
	nextLSN  uint64 // 下一条分配的 LSN
	offset   int64  // 当前文件写入偏移
	size     int64  // 文件大小
	maxSize  int64
	closed   bool
}

// NewSegment 创建或打开一个段文件。
// 如果文件已存在则打开，否则创建。
func NewSegment(dir string, number int, startLSN uint64, maxSize int64) (*Segment, error) {
	path := SegmentPath(dir, number)
	_, statErr := os.Stat(path)
	existed := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	size := info.Size()
	metaPath := SegmentMetadataPath(dir, number)
	if existed {
		meta, err := os.ReadFile(metaPath)
		if err != nil {
			file.Close()
			return nil, fmt.Errorf("read segment %d metadata: %w", number, err)
		}
		if len(meta) != 8 {
			file.Close()
			return nil, fmt.Errorf("segment %d metadata has invalid length %d", number, len(meta))
		}
		startLSN = binary.BigEndian.Uint64(meta)
	} else {
		meta := make([]byte, 8)
		binary.BigEndian.PutUint64(meta, startLSN)
		if err := os.WriteFile(metaPath, meta, 0644); err != nil {
			file.Close()
			return nil, fmt.Errorf("write segment %d metadata: %w", number, err)
		}
	}
	seg := &Segment{
		file:     file,
		number:   number,
		startLSN: startLSN,
		nextLSN:  startLSN,
		offset:   size,
		size:     size,
		maxSize:  maxSize,
	}
	// 如果段文件已有数据，需要扫描恢复 nextLSN 和 offset。
	// 但恢复扫描由 recovery 包负责，这里只做简单检查，调用者应在扫描后设置。
	return seg, nil
}

// SegmentPath 返回段文件的完整路径。
func SegmentPath(dir string, number int) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%08d.seg", number))
}

// SegmentMetadataPath 返回保存段起始 LSN 的元数据文件路径。
func SegmentMetadataPath(dir string, number int) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%08d.lsn", number))
}

// Number 返回段号。
func (s *Segment) Number() int {
	return s.number
}

// StartLSN 返回段起始 LSN。
func (s *Segment) StartLSN() uint64 {
	return s.startLSN
}

// NextLSN 返回下一条分配的 LSN。
func (s *Segment) NextLSN() uint64 {
	return s.nextLSN
}

// Offset 返回当前写入偏移。
func (s *Segment) Offset() int64 {
	return s.offset
}

// Size 返回文件当前大小。
func (s *Segment) Size() int64 {
	return s.size
}

// SizeLimit 返回段的最大容量。
func (s *Segment) SizeLimit() int64 {
	return s.maxSize
}

// SetNextLSN 设置下一条 LSN（用于恢复后调整）。
func (s *Segment) SetNextLSN(lsn uint64) {
	s.nextLSN = lsn
}

// SetOffset 设置文件偏移（用于恢复后调整）。
func (s *Segment) SetOffset(offset int64) {
	s.offset = offset
	s.size = offset
}

// Append 写入编码后的记录，返回分配的 LSN。
// 调用者必须保证数据是完整且已通过 CRC 校验。
func (s *Segment) Append(encoded []byte) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, fmt.Errorf("segment %d is closed", s.number)
	}
	if int64(len(encoded))+s.offset > s.maxSize {
		return 0, fmt.Errorf("segment %d exceeds max size", s.number)
	}

	n, err := s.file.WriteAt(encoded, s.offset)
	if err != nil {
		return 0, err
	}
	if n != len(encoded) {
		return 0, io.ErrShortWrite
	}

	lsn := s.nextLSN
	s.nextLSN++
	s.offset += int64(n)
	s.size = s.offset
	return lsn, nil
}

// Sync 将段文件刷盘。
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("segment %d is closed", s.number)
	}
	return s.file.Sync()
}

// ReadAt 从指定偏移读取完整记录（由 recovery 扫描使用）。
// 返回记录原始字节和读取长度，不进行解码。
func (s *Segment) ReadAt(offset int64, maxLen int) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, fmt.Errorf("segment %d is closed", s.number)
	}
	if offset >= s.size {
		return nil, io.EOF
	}
	// 先读取头部获取总长度
	buf := make([]byte, maxLen)
	n, err := s.file.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return nil, err
	}
	return buf[:n], nil
}

// Truncate 截断文件到指定偏移，用于安全删除不完整尾部。
func (s *Segment) Truncate(offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("segment %d is closed", s.number)
	}
	if offset > s.size {
		return fmt.Errorf("truncate offset %d beyond size %d", offset, s.size)
	}
	err := s.file.Truncate(offset)
	if err != nil {
		return err
	}
	s.offset = offset
	s.size = offset
	return nil
}

// Close 关闭段文件。
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.file.Close()
}
