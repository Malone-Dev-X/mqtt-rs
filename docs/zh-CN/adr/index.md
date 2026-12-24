---
title: "架构决策"
lang: zh-CN
description: "架构决策记录 ADR-0001 至 ADR-0019 索引及中文历史证据链接。"
tags:
  - docs
status: new
---

## 架构决策

原始 ADR 为**中文历史记录**，保留原始事实、状态、计数与引用。本页为现行中文索引，
英文对应页翻译主题，不替代原始证据，也不表示重新运行历史验收。

| ADR | 主题 | 状态 |
| --- | --- | --- |
| ADR-0001 | QoS2 在 PUBREL 时投递 | accepted |
| ADR-0002 | 同客户端 ID 会话接管 | accepted |
| ADR-0003 | 共享订阅成员选择 | accepted |
| ADR-0004 | 遗嘱时机、Will Delay 与 Session Expiry | accepted |
| ADR-0005 | CONNECT 内嵌版本探测 | accepted |
| ADR-0006 | 半包／超大帧／非法变长整数 | accepted |
| ADR-0007 | 慢消费者队列溢出 | accepted |
| ADR-0008 | 可插拔存储、默认内存、可选 redb | accepted |
| ADR-0009 | mqtt-py 纳入 workspace | accepted |
| ADR-0010 | TLS／WS 监听 | accepted |
| ADR-0011 | 全量 v5、遗嘱／离线／溢出／崩溃重放 | accepted |
| ADR-0012 | redb 持久化与后台 Message Expiry | accepted |
| ADR-0013 | cargo-deny 依赖审计 | accepted |
| ADR-0014 | 纯 crate 覆盖率补测 | accepted |
| ADR-0015 | 同类产品安全对照 | accepted |
| ADR-0016 | no_std+alloc 边界与热路径性能门禁 | accepted |
| ADR-0017 | broker Topic Alias 与 Retain Handling 0／1 | accepted |
| ADR-0018 | 延迟遗嘱联合事务与持久通知 outbox | accepted |
| ADR-0019 | 可执行文件使用 mimalloc 并归还空闲页 | accepted |

阅读<a href="../records/adr/README.md.txt">中文原始 ADR 汇编</a>、
<a href="../records/adr/ADR-0017.md.txt">独立中文 ADR-0017 记录</a>或
<a href="../records/adr/index.md.txt">中文原始索引</a>。
汇编中每个 `# ADR-XXXX` 节为权威记录；独立 ADR-0017 为保留的拆分副本。
