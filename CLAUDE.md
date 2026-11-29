# go-kafka AI 开发上下文

> 单一事实源（中文）。`AGENTS.md` 是指向本文件的符号链接。
> monorepo 规则见 [../AGENTS.md](../AGENTS.md)；建库/发布规范见 [../docs/GO_LIBS.md](../docs/GO_LIBS.md)；职责索引见 [../GO_MODULES.md](../GO_MODULES.md)。

## 定位

- 独立 module `github.com/andywang2011/go-kafka`：IBM Sarama 薄封装（Producer / Consumer）。
- 不依赖其他 go-*（叶子级）；消费方：demo-script（`kafka:consumer`）、各 demo API 可选 producer。
- 已发布 v0.2.0。

## Commands

```bash
go build ./... && go test ./...
go doc .
```

## API 概览（详见 doc.go / README）

| 入口 | 说明 |
|---|---|
| `NewSyncProducer(ctx, cfg, pc)` / `NewAsyncProducer(ctx, cfg, pc)` / `NewProducer(ctx, cfg)` | 返回 `Producer` 接口（可 mock）；`Close()` |
| `NewConsumer(ctx, cfg, cc, handler)` | `GroupConsumer`；worker 池 + 重试 |
| `NewConsumerWithDLQ(ctx, cfg, cc, handler, dlqProducer)` | 可选死信队列 |
| `Start(ctx) error` | 生命周期由调用方进程拉起（demo-script cmd） |

约定：**禁在 `init`/`New` 里自动 Start**；handler 返回错误 → 按配置重试/进 DLQ；并发语义写在 doc.go。

## 设计约束（doc.go 为事实源）

- 调用方注入 `Config`；无 viper / 不读环境变量 / 无 `log.Fatal` / 无包级单例。
- `New*` 返回接口；`mock_test.go` 提供 fake。
- 每请求 I/O 带 `context.Context`；错误返回 `error`。
- Secure defaults：TLS 优先，明文需显式 Insecure 开关。

## 改库规则

- 公共 API 破坏性变更 → CHANGELOG + major；行为变更 → CHANGELOG + 提醒人打 tag；不碰应用侧 go.mod、不加 replace。
- 测试：构造成功/失败、happy path、重试/DLQ、幂等 `Close`；集成测试可用 testcontainers，禁依赖 monorepo 业务应用。
- 仓库内 `cover.out` 不应提交（.gitignore 已含，勿新增）。
- README 仅四段；Quick start 与 `example_test.go` 逐字一致；导出标识符英文 godoc。

## 文档索引

[doc.go](doc.go) · [README.md](README.md) · [CHANGELOG.md](CHANGELOG.md) · [examples/](examples/) · [../docs/GO_LIBS.md](../docs/GO_LIBS.md)
