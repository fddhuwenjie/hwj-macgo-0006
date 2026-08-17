# 本质评测环境说明

## 项目

- 项目编号：`hwj-macgo-0006`
- 项目名称：崩溃一致分段预写日志核心
- 项目说明：提供批量追加、同步策略、连续 LSN、崩溃恢复、固定快照读取与幂等重放的线程安全 Go WAL 核心

## 固定环境

- Go toolchain：`go1.26.5`
- go.mod language version：`go 1.21`
- GOTOOLCHAIN：`local`
- 支持平台：`linux/amd64`、`linux/arm64`
- Docker 基础镜像：`golang:1.26.5-bookworm`
- Docker manifest：`golang@sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd`

## 构建

```bash
./build_benzhi_docker.sh hwj-macgo-0006:benzhi-amd64 linux/amd64
./build_benzhi_docker.sh hwj-macgo-0006:benzhi-arm64 linux/arm64
```

## 运行

```bash
docker run --rm -it --network none hwj-macgo-0006:benzhi-amd64 bash
```

## 容器内验证

```bash
go version
go env GOTOOLCHAIN GOPROXY GOMODCACHE GOCACHE
go test ./...
go vet ./...
go build ./...
```

---

# 项目 README 同步内容

# 崩溃一致分段预写日志 (WAL)

这是一个用 Go 实现的崩溃一致分段预写日志核心库。它提供了批量追加、同步策略、按 LSN 读取和重放接口，确保在进程崩溃或异常关闭后，日志能够被安全地恢复和扫描。

## 特性

- **记录格式**：每条记录包含长度、类型、事务号、载荷和 CRC32C 校验。
- **分段管理**：日志按大小轮转为多个段文件，LSN 全局单调连续。
- **原子批量追加**：`AppendBatch` 保证整批记录要么全部落盘并可见，要么完全不可见。
- **同步策略**：支持每次同步（`SyncAlways`）、轮转时同步（`SyncOnRotate`）和手动同步（`SyncManual`）。默认 `SyncAlways`，保证已确认批次落盘后可见。
- **并发安全**：单写者多读者模型，读取快照在创建时固定可见上界，不受后续写入影响。
- **恢复扫描**：打开时自动识别不完整尾记录、校验错误、段号缺口和重复 LSN，只允许安全截断未确认尾部，中间损坏返回带段号和偏移的分类错误。
- **重放接口**：支持从指定 LSN 开始重放记录，避免重复交付已应用记录。

## 安装

```bash
go get example.com/wal
```

## 快速开始

```go
package main

import (
    "fmt"
    "log"

    "example.com/wal/record"
    "example.com/wal/wal"
)

func main() {
    // 打开（或创建）WAL
    w, err := wal.Open("./waldata", wal.Options{
        SegmentSize: 64 * 1024 * 1024, // 64MB
        SyncMode:    wal.SyncAlways,
    })
    if err != nil {
        log.Fatal(err)
    }
    defer w.Close()

    // 批量追加记录
    records := []record.Record{
        {Type: record.RecordData, TxnID: 1, Payload: []byte("hello")},
        {Type: record.RecordData, TxnID: 1, Payload: []byte("world")},
    }
    lastLSN, err := w.AppendBatch(records)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("appended batch, last LSN: %d\n", lastLSN)

    // 创建快照读取
    r, err := w.NewReader(0)
    if err != nil {
        log.Fatal(err)
    }
    defer r.Close()
    for {
        rec, err := r.Next()
        if err != nil {
            break // io.EOF
        }
        fmt.Printf("record: type=%d txn=%d payload=%s\n", rec.Type, rec.TxnID, rec.Payload)
    }

    // 重放（例如从应用位置之后）
    err = w.Replay(0, func(rec record.Record) error {
        fmt.Printf("replay record: %v\n", rec)
        return nil
    })
    if err != nil {
        log.Fatal(err)
    }
}
```

## 目录结构

```
.
├── go.mod
├── README.md
├── docs/
│   └── design.md
├── record/          # 记录格式与编解码
├── segment/         # 段文件管理
├── recovery/        # 恢复扫描
└── wal/             # 顶层 WAL 接口与并发控制
```

## 设计与实现

详细设计见 [docs/design.md](docs/design.md)。

## 测试

运行单元测试：

```bash
go test ./...
```

运行竞态检测：

```bash
go test -race ./...
```

运行模糊测试（部分）：

```bash
go test -fuzz=FuzzDecode ./record
```

## 许可证

MIT
