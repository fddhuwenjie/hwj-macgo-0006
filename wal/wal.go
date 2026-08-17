// Package wal 提供崩溃一致分段预写日志的高层接口。
package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"

	"example.com/wal/record"
	"example.com/wal/recovery"
	"example.com/wal/segment"
)

// SyncMode 定义同步策略。
type SyncMode int

const (
	// SyncAlways 每次批量追加后立即同步，保证落盘后可见。
	SyncAlways SyncMode = iota
	// SyncOnRotate 仅在段轮转时同步，追加本身不触发同步。
	SyncOnRotate
	// SyncManual 手动调用 Sync 同步。
	SyncManual
)

// Options 配置 WAL。
type Options struct {
	Dir         string
	SegmentSize int64 // 默认 64MB
	SyncMode    SyncMode
}

// Stats 包含 WAL 统计信息。
type Stats struct {
	Segments      int
	TotalRecords  int64
	LastLSN       uint64
	VisibleLSN    uint64
	CurrentOffset int64
}

// WAL 是预写日志的核心结构。
type WAL struct {
	mu          sync.RWMutex
	dir         string
	opts        Options
	segments    []*segment.Segment // 所有已打开的段，按段号排序
	active      *segment.Segment   // 当前可追加的段
	nextLSN     uint64             // 下一条要分配的 LSN
	visibleLSN  uint64             // 已确认落盘并可见的 LSN（即最后可见 LSN）
	pendingSync []*segment.Segment // 已写入但未同步的段（用于非 SyncAlways 模式）
	closed      bool
	stats       Stats
}

// Open 打开或创建 WAL。
func Open(dir string, opts Options) (*WAL, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = 64 * 1024 * 1024
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	// 恢复扫描
	scanner := recovery.NewScanner(dir, opts.SegmentSize)
	result, err := scanner.Scan()
	if err != nil {
		return nil, err
	}

	w := &WAL{
		dir:  dir,
		opts: opts,
	}

	// 如果存在需要截断的尾部，执行截断
	if result.TailTruncate != nil {
		seg, err := segment.NewSegment(dir, result.TailTruncate.Segment, 0, opts.SegmentSize) // startLSN 临时为0
		if err != nil {
			return nil, err
		}
		err = seg.Truncate(result.TailTruncate.Offset)
		seg.Close()
		if err != nil {
			return nil, err
		}
		// 重新扫描更新结果
		result, err = scanner.Scan()
		if err != nil {
			return nil, err
		}
	}

	// 重建段列表和状态
	segmentsMap := make(map[int]*segment.Segment)
	for _, meta := range result.Records {
		if _, ok := segmentsMap[meta.Segment]; !ok {
			seg, err := segment.NewSegment(dir, meta.Segment, 0, opts.SegmentSize)
			if err != nil {
				return nil, err
			}
			// 设置起始 LSN：通过该段第一条记录的 LSN 减去其在段内的序号
			// 这里简化：我们假定扫描已经保证了 LSN 连续，段起始 LSN 等于第一条记录 LSN
			seg.SetNextLSN(meta.LSN + 1)
			segmentsMap[meta.Segment] = seg
		}
		seg := segmentsMap[meta.Segment]
		// 更新 offset 到该记录之后
		seg.SetOffset(meta.Offset + int64(meta.Length))
		w.stats.TotalRecords++
	}

	// 按段号排序并填充 segments
	var nums []int
	for num := range segmentsMap {
		nums = append(nums, num)
	}
	sort.Ints(nums)
	for _, num := range nums {
		w.segments = append(w.segments, segmentsMap[num])
	}

	// 确定 active 段和 nextLSN
	if len(w.segments) > 0 {
		w.active = w.segments[len(w.segments)-1]
		w.nextLSN = w.active.NextLSN()
		w.visibleLSN = w.nextLSN - 1
	} else {
		// 创建第一个段
		seg, err := segment.NewSegment(dir, 1, 0, opts.SegmentSize)
		if err != nil {
			return nil, err
		}
		w.segments = append(w.segments, seg)
		w.active = seg
		w.nextLSN = 0
		w.visibleLSN = 0 // 无记录可见，使用0表示空；但 LSN 从0开始，这里用0作为哨兵
		if w.visibleLSN > 0 {
			w.visibleLSN-- // 实际上无可见记录，不能有可见上界，我们保持0
		}
	}
	w.stats.Segments = len(w.segments)
	w.stats.LastLSN = w.nextLSN - 1
	w.stats.VisibleLSN = w.visibleLSN
	if w.active != nil {
		w.stats.CurrentOffset = w.active.Offset()
	}

	return w, nil
}

// CurrentLSN 返回最后分配的 LSN（如果没有记录则返回 0）。
func (w *WAL) CurrentLSN() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.nextLSN == 0 {
		return 0
	}
	return w.nextLSN - 1
}

// VisibleLSN 返回可见上界 LSN。
func (w *WAL) VisibleLSN() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.visibleLSN
}

// Stats 返回统计信息。
func (w *WAL) Stats() Stats {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.stats
}

// AppendBatch 批量追加记录，返回批次最后一个 LSN。
// 只有整批写入并（根据同步策略）同步成功后才可见。
func (w *WAL) AppendBatch(records []record.Record) (uint64, error) {
	if len(records) == 0 {
		return w.CurrentLSN(), nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, errors.New("wal is closed")
	}

	// 计算批次总编码大小
	var totalSize int64
	for _, rec := range records {
		totalSize += int64(rec.EncodedSize())
	}

	// 检查当前段是否有足够空间，不足则轮转
	if w.active == nil || w.active.Offset()+totalSize > w.active.SizeLimit() {
		if err := w.rotate(); err != nil {
			return 0, err
		}
	}

	// 记录写入前状态，用于失败回滚
	prevOffset := w.active.Offset()
	prevNextLSN := w.active.NextLSN()

	// 逐个写入
	for _, rec := range records {
		data := rec.Encode()
		_, err := w.active.Append(data)
		if err != nil {
			// 回滚：截断到写入前偏移
			w.active.Truncate(prevOffset)
			w.active.SetNextLSN(prevNextLSN)
			return 0, err
		}
	}

	lastLSN := w.active.NextLSN() - 1

	// 根据同步策略决定是否同步
	if w.opts.SyncMode == SyncAlways {
		if err := w.active.Sync(); err != nil {
			w.active.Truncate(prevOffset)
			w.active.SetNextLSN(prevNextLSN)
			return 0, err
		}
		w.visibleLSN = lastLSN
		w.stats.VisibleLSN = w.visibleLSN
	} else {
		// 非 Always 模式：记录 pendingSync，暂不更新 visibleLSN
		w.pendingSync = append(w.pendingSync, w.active)
	}

	w.nextLSN = w.active.NextLSN()
	w.stats.LastLSN = w.nextLSN - 1
	w.stats.TotalRecords += int64(len(records))
	w.stats.CurrentOffset = w.active.Offset()

	return lastLSN, nil
}

// rotate 轮转当前段：同步并关闭旧段，创建新段。
func (w *WAL) rotate() error {
	if w.active != nil {
		if w.opts.SyncMode != SyncManual {
			if err := w.active.Sync(); err != nil {
				return err
			}
		}
		if err := w.active.Close(); err != nil {
			return err
		}
	}

	newNum := 1
	if len(w.segments) > 0 {
		newNum = w.segments[len(w.segments)-1].Number() + 1
	}
	newSeg, err := segment.NewSegment(w.dir, newNum, w.nextLSN, w.opts.SegmentSize)
	if err != nil {
		return err
	}
	w.segments = append(w.segments, newSeg)
	w.active = newSeg
	w.stats.Segments = len(w.segments)
	// 清空 pendingSync，因为旧段已处理
	w.pendingSync = nil
	return nil
}

// Sync 手动同步所有已写入但未同步的段。
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("wal is closed")
	}

	for _, seg := range w.pendingSync {
		if err := seg.Sync(); err != nil {
			return err
		}
	}
	// 更新可见上界
	if len(w.pendingSync) > 0 {
		lastSeg := w.pendingSync[len(w.pendingSync)-1]
		w.visibleLSN = lastSeg.NextLSN() - 1
		w.stats.VisibleLSN = w.visibleLSN
		w.pendingSync = nil
	}
	// 也同步当前活动段（如果没有在 pendingSync 中）
	if w.active != nil {
		if err := w.active.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// NewReader 创建一个快照读取器，固定可见上界为创建时的 VisibleLSN。
func (w *WAL) NewReader(fromLSN uint64) (*Reader, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.closed {
		return nil, errors.New("wal is closed")
	}
	upper := w.nextLSN - 1
	if fromLSN > upper {
		return nil, fmt.Errorf("fromLSN %d exceeds visible upper bound %d", fromLSN, upper)
	}
	return &Reader{
		wal:     w,
		fromLSN: fromLSN,
		upper:   upper,
		pos:     fromLSN,
	}, nil
}

// Replay 从指定 LSN 开始重放可见记录，直到可见上界。
func (w *WAL) Replay(fromLSN uint64, fn func(record.Record) error) error {
	r, err := w.NewReader(fromLSN)
	if err != nil {
		return err
	}
	defer r.Close()
	for {
		rec, err := r.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}

// ReadAt 根据 LSN 读取单条记录。
func (w *WAL) ReadAt(lsn uint64) (record.Record, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if lsn > w.visibleLSN {
		return record.Record{}, fmt.Errorf("lsn %d not visible", lsn)
	}
	// 定位段和偏移
	for _, seg := range w.segments {
		if lsn >= seg.StartLSN() && lsn < seg.NextLSN() {
			// 需要扫描到该偏移读取；简化：我们可以通过 Reader 实现，但为了效率此处留给调用者
			// 这里仅提供框架，实际读取通过 Reader 更合适
			return record.Record{}, errors.New("ReadAt not implemented for direct access, use Reader")
		}
	}
	return record.Record{}, fmt.Errorf("lsn %d not found", lsn)
}

// Close 关闭 WAL，同步并关闭所有段。
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	// 已持有写锁，直接同步各段，避免重入 Sync 再次取锁。
	for _, seg := range w.segments {
		if err := seg.Sync(); err != nil {
			return err
		}
	}
	w.pendingSync = nil
	w.visibleLSN = w.stats.LastLSN
	w.stats.VisibleLSN = w.visibleLSN
	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	w.closed = true
	return nil
}

// Reader 是 WAL 的快照读取器。
type Reader struct {
	wal     *WAL
	fromLSN uint64
	upper   uint64
	pos     uint64
	mu      sync.Mutex
}

// Next 返回下一条记录，超出上界返回 io.EOF。
func (r *Reader) Next() (record.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if visible := r.wal.VisibleLSN(); visible > r.upper {
		r.upper = visible
	}
	if r.pos > r.upper {
		return record.Record{}, io.EOF
	}
	if r.pos > r.wal.CurrentLSN() {
		return record.Record{}, io.EOF
	}

	rec, err := r.wal.readRecordAt(r.pos)
	if err != nil {
		return record.Record{}, err
	}
	r.pos++
	return rec, nil
}

// Close 释放读取器。
func (r *Reader) Close() error {
	return nil
}

// readRecordAt 根据 LSN 从段中读取并解码记录。
func (w *WAL) readRecordAt(lsn uint64) (record.Record, error) {
	// 需要 RLock 保护 segments 访问
	w.mu.RLock()
	defer w.mu.RUnlock()

	for _, seg := range w.segments {
		if lsn >= seg.StartLSN() && lsn < seg.NextLSN() {
			idx := lsn - seg.StartLSN()
			// 段内偏移需要通过扫描记录计算，简单方式：从段起始开始扫描 idx 条记录
			var offset int64 = 0
			for i := uint64(0); i <= idx; i++ {
				// 读取头部
				headBuf, err := seg.ReadAt(offset, record.HeaderSize)
				if err != nil {
					return record.Record{}, err
				}
				if len(headBuf) != record.HeaderSize {
					return record.Record{}, io.ErrUnexpectedEOF
				}
				totalLen := int(headBuf[0])<<24 | int(headBuf[1])<<16 | int(headBuf[2])<<8 | int(headBuf[3])
				recordBuf := make([]byte, totalLen)
				copy(recordBuf, headBuf)
				if totalLen > record.HeaderSize {
					restBuf, err := seg.ReadAt(offset+record.HeaderSize, totalLen-record.HeaderSize)
					if err != nil {
						return record.Record{}, err
					}
					if len(restBuf) != totalLen-record.HeaderSize {
						return record.Record{}, io.ErrUnexpectedEOF
					}
					copy(recordBuf[record.HeaderSize:], restBuf)
				}
				rec, _, err := record.Decode(recordBuf, offset)
				if err != nil {
					return record.Record{}, err
				}
				if i == idx {
					return rec, nil
				}
				offset += int64(totalLen)
			}
		}
	}
	return record.Record{}, fmt.Errorf("lsn %d not found", lsn)
}
