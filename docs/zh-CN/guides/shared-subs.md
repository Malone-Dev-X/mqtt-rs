---
title: "共享订阅"
lang: zh-CN
description: "使用 $share/{group}/{filter} 与 round-robin 成员选择实现 MQTT 共享订阅负载均衡。"
tags:
  - docs
status: new
---

## 共享订阅

`$share/{group}/{filter}` 把同一组订阅者构成负载均衡组：每条消息组内**恰一个**成员收到。
用于任务队列 / 水平扩展，避免广播风暴。broker 订阅路径与 router 组内择一均已实现。

### 用法（CLI）

```bash
# 三个 worker 同组 workers（各自终端）
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1

# 发布任务：每条恰一个 worker 收到（round-robin）
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-N --qos 1
```

- 组内择一策略默认 **round-robin**（公平轮询）；可配 `sticky`（按主题哈希固定到同一成员，保序）
  ——`Router::new(SharedStrategy::Sticky)`。
- 普通订阅与共享订阅可**共存**：`$share/...` 组内择一 + 普通过滤器全量扇出互不影响。
- 客户端侧等价：`subscribe('$share/workers/jobs', {'qos': 1})`（Python），过滤器原样携带。

### 语义要点

- 组内择一**非「恰好一次」**保证：broker 重启后共享状态可丢（ADR-0003）。
- 持久会话中共享订阅随会话恢复（`restore_subscriptions` 已接线 `shared_group`）。

### 相关

- [协议合规](../explanation/conformance.md)：共享订阅路径与 `share_group_round_robin_picks_one` 测试。
- [Python 示例](../api/rust.md)：`examples/python/pub_sub_shared.py`。
