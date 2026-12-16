# Security Policy

[简体中文](#中文)

## Supported Versions

The 1.0.x release line (from v1.0.0) and the current `main` branch receive security
fixes. API compatibility follows Semantic Versioning as recorded in
[CHANGELOG.md](CHANGELOG.md).

## Reporting a Vulnerability

Do not open a public issue. Email **security@openan.com** with a description,
reproduction steps, affected versions, and potential impact. Do not include
real production credentials or customer data.

We aim to acknowledge reports within 48 hours and provide a fix or mitigation
within 90 days. Coordinated disclosure timing will be agreed with the reporter.

## Security Defaults

- TLS certificate verification is enabled by default.
- Encrypted credentials fail closed when the key is absent or invalid.
- Full protocol payload logging is not intended for normal production use.
- `.env`, credentials, private keys, and generated distributions are excluded
  from source control.

## 中文

安全修复覆盖 1.0.x 发布线（自 v1.0.0 起）与当前 `main`。API 兼容性遵循
[CHANGELOG.md](CHANGELOG.md) 记录的语义化版本约定。

请通过 **security@openan.com** 私下提供问题描述、复现步骤、受影响版本及可能影响。材料请使用脱敏样例，将真实凭据和客户数据留在本地。项目争取在 48 小时内确认收到报告，并在 90 天内提供修复或缓解措施。公开时间与报告人协商。

TLS 验证默认开启。密钥缺失或无效时，SDK 拒绝使用加密凭据。协议正文日志用于按需诊断。环境配置、凭据、私钥和生成的发布包应排除在版本控制之外。
