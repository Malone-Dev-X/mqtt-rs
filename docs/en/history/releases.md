---
title: "Release Evidence"
description: "Dated validation records, artifact limits, historical checks, and unverified release conditions."
tags:
  - docs
status: new
---

## Release Evidence

The <a href="../records/releases/0.1.0-validation.md.txt">original Chinese
0.1.0 validation record</a> is retained byte-for-byte. It identifies the candidate's
source commit, artifacts, checksums, counts, commands, environments, and skips.
It is historical evidence, not validation of later changes.

The public repository begins with a single initial commit; historical commit hashes
are not included. Old candidate artifacts were built from pre-public local commits;
do not reuse them as proof that newer runtime behavior works. Build and identify
fresh artifacts for the current tree. The [release guide](../guides/releasing.md)
describes current procedures.

Platform claims are limited to the platforms actually recorded; Windows success
is not Linux/macOS verification.
