---
name: go-kafka-dev
description: >-
  Modify, extend, or fix the go-kafka library (Sarama wrapper: producer, group
  consumer, DLQ, retry). Use when the user asks to change go-kafka itself —
  add config knobs, fix consumer/retry/DLQ behavior — or when a defect is found
  while using it. Not for writing demo-script consumer commands.
---

# go-kafka 库开发

事实以 [CLAUDE.md](../../../CLAUDE.md) 为单一事实源；通用规范见 [docs/GO_LIBS.md](../../../../docs/GO_LIBS.md)。

## Hard rules

- `New*` 返回接口（Producer/GroupConsumer）；禁在 init/New 自动 Start；生命周期归调用方进程。
- 无 viper / 不读 env / 无 Fatal / 无单例；Config 由调用方注入；TLS 优先。
- 重试/DLQ/handler 错误语义是行为契约，改动 = 破坏性 → CHANGELOG + major。
- 提醒人打 tag；不碰应用侧 go.mod。

## 流程

1. 读 [doc.go](../../../doc.go)（并发/重试语义）+ `go doc .`。
2. 实现 + 测试：构造成败、happy path、重试、DLQ、幂等 Close（mock_test.go 模式；集成用 testcontainers）。
3. 同步 doc.go / example_test.go / CHANGELOG.md。
4. `go build ./... && go test ./...`。
5. 提醒打 tag；列出 demo-script 消费端需跟进点。

## Done checklist

- [ ] 接口与生命周期契约未破坏
- [ ] 重试/DLQ 行为有测试覆盖
- [ ] CHANGELOG / example 已同步；已提醒打 tag
