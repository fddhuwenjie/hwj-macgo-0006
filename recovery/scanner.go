// Package recovery 负责打开 WAL 时扫描段文件，检查一致性并报告分类错误。
package recovery

import (
	"fmt"
	"io"
	"path/filepath"
	"sort"
	"strings"

	"example.com/wal/record"
	"example.com/wal/segment"
)

// ErrorKind 表示损坏类型。
type ErrorKind int

const (
	ErrIncomplete    ErrorKind = iota // 不完整记录
	ErrCRC                            // 校验错误
	ErrSegmentGap                     // 段号缺口
	ErrDuplicateLSN                   // 重复 LSN
	ErrInvalidRecord                  // 其他无效记录
)

// CorruptError 包含损坏的段号、偏移和分类。
type CorruptError struct {
	Kind    ErrorKind
	Segment int
	Offset  int64
	Reason  string
}

func (e *CorruptError) Error() string {
	return fmt.Sprintf("segment %d offset %d: %s", e.Segment, e.Offset, e.Reason)
}

// RecordMeta 记录有效记录的元数据。
type RecordMeta struct {
	LSN     uint64
	Type    record.RecordType
	TxnID   uint64
	Segment int
	Offset  int64
	Length  int
}

// Result 是扫描结果。
type Result struct {
	Records      []RecordMeta
	LastLSN      uint64
	TailTruncate *TailTruncateInfo // 如果存在不完整尾部
}

// TailTruncateInfo 描述需要截断的不完整尾部。
type TailTruncateInfo struct {
	Segment int
	Offset  int64 // 截断到的偏移（即最后一个有效记录之后）
}

// Scanner 扫描目录中的段文件。
type Scanner struct {
	dir         string
	segmentSize int64
}

// NewScanner 创建扫描器。
func NewScanner(dir string, segmentSize int64) *Scanner {
	return &Scanner{dir: dir, segmentSize: segmentSize}
}

// Scan 执行扫描。
func (s *Scanner) Scan() (*Result, error) {
	files, err := filepath.Glob(filepath.Join(s.dir, "wal-*.seg"))
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return &Result{}, nil
	}

	// 解析段号并排序
	type segFile struct {
		path   string
		number int
	}
	var segFiles []segFile
	for _, f := range files {
		base := filepath.Base(f)
		if !strings.HasPrefix(base, "wal-") || !strings.HasSuffix(base, ".seg") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(base, "wal-"), ".seg")
		var num int
		if _, err := fmt.Sscanf(numStr, "%08d", &num); err != nil {
			continue
		}
		segFiles = append(segFiles, segFile{path: f, number: num})
	}
	sort.Slice(segFiles, func(i, j int) bool { return segFiles[i].number < segFiles[j].number })

	var result Result
	var expectedSegment = 1
	var expectedLSN uint64 = 0
	seenLSNs := make(map[uint64]bool)

	for idx, sf := range segFiles {
		if sf.number != expectedSegment {
			return nil, &CorruptError{Kind: ErrSegmentGap, Segment: expectedSegment, Offset: 0, Reason: fmt.Sprintf("missing segment %d", expectedSegment)}
		}
		expectedSegment++

		seg, err := segment.NewSegment(s.dir, sf.number, expectedLSN, s.segmentSize)
		if err != nil {
			return nil, err
		}
		defer seg.Close()
		if seg.StartLSN() != expectedLSN {
			actual := seg.StartLSN()
			seg.Close()
			if actual < expectedLSN {
				return nil, &CorruptError{Kind: ErrDuplicateLSN, Segment: sf.number, Offset: 0, Reason: fmt.Sprintf("segment starts at duplicate LSN %d, expected %d", actual, expectedLSN)}
			}
			return nil, &CorruptError{Kind: ErrInvalidRecord, Segment: sf.number, Offset: 0, Reason: fmt.Sprintf("segment starts at LSN %d, expected %d", actual, expectedLSN)}
		}

		// 扫描该段内的记录
		var offset int64 = 0
		var recCount uint64 = 0
		for {
			// 读取头部
			headBuf, err := seg.ReadAt(offset, record.HeaderSize)
			if err == io.EOF || len(headBuf) == 0 {
				if offset < seg.Size() {
					// 文件末尾有残缺数据
					if idx == len(segFiles)-1 {
						// 最后一段允许截断尾部
						result.TailTruncate = &TailTruncateInfo{Segment: sf.number, Offset: offset}
						break
					} else {
						return nil, &CorruptError{Kind: ErrIncomplete, Segment: sf.number, Offset: offset, Reason: "incomplete header in non-final segment"}
					}
				}
				break
			}
			if err != nil {
				return nil, err
			}
			if len(headBuf) != record.HeaderSize {
				if idx == len(segFiles)-1 {
					result.TailTruncate = &TailTruncateInfo{Segment: sf.number, Offset: offset}
					break
				}
				return nil, &CorruptError{Kind: ErrIncomplete, Segment: sf.number, Offset: offset, Reason: "short header"}
			}

			// 解析总长度
			totalLen := int(headBuf[0])<<24 | int(headBuf[1])<<16 | int(headBuf[2])<<8 | int(headBuf[3])
			if totalLen < record.MinRecordSize || totalLen > record.HeaderSize+record.MaxPayloadSize+4 {
				if idx == len(segFiles)-1 {
					result.TailTruncate = &TailTruncateInfo{Segment: sf.number, Offset: offset}
					break
				}
				return nil, &CorruptError{Kind: ErrInvalidRecord, Segment: sf.number, Offset: offset, Reason: fmt.Sprintf("invalid total length %d", totalLen)}
			}

			// 读取完整记录
			recordBuf := make([]byte, totalLen)
			copy(recordBuf, headBuf)
			// 已经读了头部，继续读剩余部分
			if totalLen > record.HeaderSize {
				restLen := totalLen - record.HeaderSize
				restBuf, err := seg.ReadAt(offset+record.HeaderSize, restLen)
				if err == io.EOF || len(restBuf) != restLen {
					// 头部完整但记录体不完整：写入中途崩溃或文件被截断。
					// 只有物理最后一段才允许截断未确认的残缺尾部；
					// 历史段（已关闭、其后还有更晚的段）出现不完整记录说明已落盘数据被损坏，
					// 必须明确失败，且不得修改任何文件——既不能截断也不能继续恢复，
					// 否则中间 LSN 会被悄悄丢弃。
					if idx != len(segFiles)-1 {
						return nil, &CorruptError{Kind: ErrIncomplete, Segment: sf.number, Offset: offset, Reason: "incomplete record body in non-final segment"}
					}
					result.TailTruncate = &TailTruncateInfo{Segment: sf.number, Offset: offset}
					break
				}
				if err != nil {
					return nil, err
				}
				copy(recordBuf[record.HeaderSize:], restBuf)
			}

			// 解码记录
			rec, consumed, err := record.Decode(recordBuf, offset)
			if err != nil {
				if idx == len(segFiles)-1 {
					result.TailTruncate = &TailTruncateInfo{Segment: sf.number, Offset: offset}
					break
				}
				return nil, &CorruptError{Kind: ErrCRC, Segment: sf.number, Offset: offset, Reason: err.Error()}
			}
			if consumed != totalLen {
				return nil, &CorruptError{Kind: ErrInvalidRecord, Segment: sf.number, Offset: offset, Reason: "consumed length mismatch"}
			}

			lsn := expectedLSN + recCount
			if seenLSNs[lsn] {
				return nil, &CorruptError{Kind: ErrDuplicateLSN, Segment: sf.number, Offset: offset, Reason: fmt.Sprintf("duplicate LSN %d", lsn)}
			}
			seenLSNs[lsn] = true

			result.Records = append(result.Records, RecordMeta{
				LSN:     lsn,
				Type:    rec.Type,
				TxnID:   rec.TxnID,
				Segment: sf.number,
				Offset:  offset,
				Length:  totalLen,
			})

			offset += int64(totalLen)
			recCount++
			if offset >= seg.Size() {
				break
			}
		}

		// 更新 expectedLSN
		expectedLSN += recCount
		result.LastLSN = expectedLSN - 1
		seg.Close()
	}

	return &result, nil
}
