---
title: "本地化"
lang: zh-CN
description: "mqtt-rs 的语言选择、本地化诊断、稳定机器接口与翻译维护。"
tags:
  - docs
status: new
---

## 本地化

英文（`en`）为规范来源，简体中文（`zh-CN`）为完整支持的译文。单独的 `zh` 表示简体中文。
繁体中文（`zh-TW`、`zh-HK`、`zh-Hant`）不列为已支持的翻译。

### CLI 语言选择

优先级为显式 `--lang` → `MQTT_LANG` → 标准区域环境 → 平台界面语言 → 英文。
`--lang auto` 委托自动发现；空值视为未设置。区域环境依次读取 `LC_ALL`、`LC_MESSAGES`、
`LANG`，在所选非 C 消息区域内采用 `LANGUAGE` 偏好列表。C／POSIX／C.UTF-8 选择英文。
自动候选不受支持时回退英文；显式 `--lang`／`MQTT_LANG` 不受支持时为参数错误。

```bash
mqtt --lang en --help
mqtt --lang zh-CN broker --help
mqtt sub --lang en 'sensors/#'
MQTT_LANG=zh-CN mqtt --help
```

别名包括 `en-US`、`en_GB.UTF-8`、`zh_CN.UTF-8`、`zh-Hans`、`zh-Hans-CN`。
进程在输出帮助／解析错误前只解析一次语言。形似 `--lang` 的参数值和载荷仍是数据；
`--` 终止选项解释。

### Python 语言选择

`Client`、`AsyncClient`、`publish.single`、`publish.multiple` 接受仅关键字参数
`language="en"`，默认不受宿主环境影响。`language="auto"` 显式采用标准环境／平台发现，
不读取 CLI 专用 `MQTT_LANG`。只读 `client.language` 为解析后的语言标签。
原有位置参数继续有效，不新增全局区域设置器。

```python
import pyrs_mqtt

english = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", language="en")
chinese = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", language="zh-CN")
assert english.language == "en"
assert chinese.language == "zh-CN"
```

每个客户端为后台命令、回调、日志保存语言快照。异常类别、原因链、回调签名及 MQTT 值保持稳定。
Python／PyO3 转换错误、用户异常、系统／依赖错误详情和历史证据不翻译；Rust 领域 `Display` 保持英文。

### 诊断展示边界

CLI 和 Python 适配层按类型化错误变体选择消息，包括嵌套编解码／会话／传输及 TLS 配置原因。
不透明措辞不会决定翻译。原始 Rust 来源仍可检查，动态诊断值与显示的原因单独脱敏。
共享脱敏器隐藏 URI 用户信息、authorization 值及 password/token/secret/API-key 标签关联值，
同时保留无敏感内容的上下文。这只影响诊断文本，实际 MQTT 主题、载荷、属性和凭据不变。
认证／ACL 详情和增强认证回调内部信息仍为通用说明，不重写用户任意异常。

### 稳定的机器接口

命令／选项／配置名、枚举值、主题、载荷字节、ID、属性、JSON 键、TOML、压测标签／数值、
stdout 业务数据及退出码 0/1/2/3/4 均不随语言改变。语言资源嵌入二进制／wheel，
无需散装文件、在线下载或系统 gettext。

### 文档维护

`docs/i18n/pages.toml` 是共用导航／页面对清单，含内容哈希。
页面指纹在哈希前将 CRLF 规范为 LF，避免 Git 检出换行约定使已审阅翻译失效；历史记录仍校验原始字节。
英文位于 `docs/en`，
中文位于 `docs/zh-CN`。更新指纹前须审阅英文变更与完整中文对应内容；仅更新哈希不构成翻译审阅。
`docs/i18n/api.json` 保存限定符号、来源签名指纹及成对说明。Python 签名始终读取存根，
Rust 声明读取所属定义。独立扫描要求项目自有的 crate 根级公开声明和重导出均有成对说明。
术语约定见[词汇表](glossary.md)。

```bash
uv run --no-project python -m unittest discover -s scripts/docs/tests -v
uv run scripts/docs/api_check.py
uv run scripts/docs/build.py --check
uv run scripts/docs/build.py --strict
uv run scripts/docs/build.py --strict --site-url https://example.org/mqtt/ --output site-subpath
```

输出为 `site/en` 与 `site/zh-CN`，根目录默认英文；每页提供精确对应语言链接、canonical／hreflang
元数据及独立搜索。旧的无前缀中文地址／已知锚点重定向到中文页。原始 ADR、归档、发布证据
原样复制至 `records/`，由双语说明页链接。搜索需 HTTP 服务；静态语言切换链接无需 JavaScript
或持久化偏好。原站数学排版的 CDN 资源在未缓存时仍需网络。
