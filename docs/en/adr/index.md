---
title: "Architecture Decisions"
description: "Index of architecture decision records ADR-0001 through ADR-0019 and links to the original Chinese evidence."
tags:
  - docs
status: new
---

## Architecture Decisions

The original ADRs are **Chinese historical records**. They retain their original
facts, status, counts, and references. This English index translates their subjects;
it does not replace or claim to rerun their evidence.

| ADR | Subject | Status |
| --- | --- | --- |
| ADR-0001 | Deliver QoS 2 on PUBREL | accepted |
| ADR-0002 | Same-client-ID session takeover | accepted |
| ADR-0003 | Shared subscription member selection | accepted |
| ADR-0004 | Will timing, Will Delay, and Session Expiry | accepted |
| ADR-0005 | Embedded CONNECT version probing | accepted |
| ADR-0006 | Partial/oversized packets and illegal variable integers | accepted |
| ADR-0007 | Slow-consumer queue overflow | accepted |
| ADR-0008 | Pluggable storage, memory default, optional redb | accepted |
| ADR-0009 | mqtt-py workspace integration | accepted |
| ADR-0010 | TLS/WS listeners | accepted |
| ADR-0011 | Full v5, Will/offline/overflow/crash replay | accepted |
| ADR-0012 | redb persistence and background Message Expiry | accepted |
| ADR-0013 | Dependency audit with cargo-deny | accepted |
| ADR-0014 | Pure-crate coverage improvements | accepted |
| ADR-0015 | Similar-product security comparison | accepted |
| ADR-0016 | no_std+alloc boundaries and hot-path performance gate | accepted |
| ADR-0017 | Broker Topic Alias and Retain Handling 0/1 | accepted |
| ADR-0018 | Delayed-Will joint transaction and durable notification outbox | accepted |
| ADR-0019 | mimalloc for the executable and returning idle pages | accepted |

Read <a href="../records/adr/README.md.txt">the original Chinese ADR compilation</a>,
<a href="../records/adr/ADR-0017.md.txt">the separate Chinese ADR-0017 record</a>,
or <a href="../records/adr/index.md.txt">the original Chinese index</a>.
Each `# ADR-XXXX` section in the compilation is authoritative. The separate
ADR-0017 is its retained split copy. The archive remains an original-language record.
