# mqtt-rs

单机 MQTT 引擎（Rust），包含 Broker、Client、CLI 与 Python 绑定。
支持 MQTT 3.1（legacy）、3.1.1 和 5.0，含 Properties、Reason Codes、流控、共享订阅、遗嘱与保留消息。

> 阅读顺序：**先跑起来（Tutorial）→ 解决具体需求（How-To）→
> 理解设计（Explanation）→ 查 API（Reference）**。每页自足，可直达。

## 快速开始（Tutorial）

[快速开始 · Getting Started](tutorial/getting-started.md)——逐步跑通：构建 → broker → 发布/订阅 →
保留消息 → 共享订阅 → Python 绑定。每步命令可直接复制运行。

## 操作指南

解决具体需求的分步配方：

- [认证与 TLS / mTLS](guides/auth-tls.md)——`--auth-file`、`mqtts://`、双向证书。
- [共享订阅](guides/shared-subs.md)——`$share/{group}/{filter}` 负载均衡。
- [持久化（redb）](guides/persistence.md)——跨崩溃保留已提交数据。
- [`$SYS` 系统主题](guides/sys-topic.md)——连接数/消息/字节计数。
- [压测与性能门禁](guides/bench.md)——`bench`、`--generate`、多进程、CodSpeed/Divan 微基准与 `pytest-codspeed`。
- [发布准备与验证](guides/releasing.md)——版本、打包、隔离安装、校验和与上传前检查。

## 设计说明与合规

理解引擎如何工作、为何如此取舍：

- [架构](explanation/architecture.md)——依赖图、纯度边界、Actor 模型、背压、可观测性、接缝。
- [协议合规性清单](explanation/conformance.md)——MQTT 3.1/3.1.1/5.0 特性 ↔ 测试映射、覆盖率、CLI/客户端契约。
- [安全态势](explanation/security-posture.md)——历史同类问题对照、已检查的防护与生产配置边界。
- [互操作](explanation/interop.md)——跨 Broker/Client 回归基线 + 外部工具矩阵。
- [MQTT 实现能力对比](explanation/implementation-comparison.md)——协议库、编解码器、客户端、CLI 与 Paho 的职责及 API 差异。
- [HCI 评估](explanation/hci.md)——CLI 人体工学、错误、退出码、管道纪律、视觉增强。
- [性能与基准](explanation/bench-report.md)——历史本机实测、SLO 目标与未验证项。
- [架构决策记录 (ADR)](adr/index.md)——ADR-0001 … ADR-0019。

## 参考文档

- [CLI 参考](reference/cli.md)——`broker/pub/sub/bench/config/auth-hash/completions` 全部选项。
- [配置文件](reference/configuration.md)——broker TOML 字段与 CLI 连接档案。
- [Rust API 参考](reference/api.md)——包／target 矩阵、源码驱动的公开声明及示例。
- [Python API 参考](reference/api-python.md)——构建时读取唯一存根签名，配套完整中文说明。
- [术语表](reference/glossary.md)——文档中统一使用的术语。
- [本地化](reference/localization.md)——语言优先级、稳定机器输出与翻译维护。
- 示例清单：仓库根 `examples/README.md`（各入口的可运行示例与门禁脚本）。

## 历史记录

- [发布证据](history/releases.md)——带日期的验证记录、产物限制与未验证项。
