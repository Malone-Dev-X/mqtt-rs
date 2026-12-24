# 架构决策记录 (ADR)

| ADR | 标题 | 状态 |
|-----|------|------|
| ADR-0001 | QoS2 投递时机选 PUBREL 释放 | accepted |
| ADR-0002 | 会话接管（同 client_id） | accepted |
| ADR-0003 | 共享订阅组内择一策略 | accepted |
| ADR-0004 | 遗嘱触发时机 + Will Delay / Session Expiry 交互 | accepted |
| ADR-0005 | MQTT 版本协商（CONNECT 内嵌级别探测） | accepted |
| ADR-0006 | codec 半包 / 超大帧 / 非法变长整数处理 | accepted |
| ADR-0007 | 慢消费者队列溢出策略 | accepted |
| ADR-0008 | 持久化可插拔（默认内存，redb feature） | accepted |
| ADR-0009 | mqtt-py 纳入 workspace | accepted |
| ADR-0010 | TLS/WS 监听 | accepted |
| ADR-0011 | 全量 v5 + 遗嘱/离线/溢出/崩溃重放 | accepted |
| ADR-0012 | redb 持久化后端 + Message Expiry 后台 purge | accepted |
| ADR-0013 | 依赖审计（cargo-deny 门禁落地） | accepted |
| ADR-0014 | 纯 crate 覆盖率补测 | accepted |
| ADR-0015 | 同类产品安全对照 | accepted |
| ADR-0016 | no_std+alloc 适配边界 + 热路径性能回归门禁 | accepted |
| ADR-0017 | Topic Alias 服务端接入 + Retain Handling 0/1 区分 | accepted |
| ADR-0018 | 延迟遗嘱联合事务与持久通知 outbox | accepted |
| ADR-0019 | 可执行文件使用 mimalloc 并归还空闲页 | accepted |

完整记录（ADR-0001 … ADR-0019 全文）汇编于本目录 `README.md`（单一权威源，每则 `# ADR-XXXX` 一节；
`ADR-0017.md` 为拆分时的独立存档，内容与汇编一致）。站点页面（本站）以本表为索引，全文经站点搜索可达。
