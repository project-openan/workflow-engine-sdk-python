# Contributing to workflow-engine-sdk-python

[简体中文](#中文)

Thank you for contributing. Development requires Python 3.12 or newer.

## Setup

```bash
python -m venv .venv
python -m pip install -e ".[dev,samples]"
python -m pytest tests samples -q
python -m build
python scripts/check_distribution.py dist
```

Run `python -m pytest tests -q` for the SDK suite alone. CI and release also run
the SPN scenario tests under `samples/` with the sample dependencies installed.

Dependency Review is paused until the repository can use GitHub's [Dependency Graph](https://docs.github.com/en/code-security/concepts/supply-chain-security/dependency-graph).
After an administrator enables the graph, move [the saved workflow](.github/dependency-review.yml.disabled)
back to `.github/workflows/dependency-review.yml` to resume checking for high or critical findings.

Keep Java and Python protocol behavior aligned when changing workflow models,
events, routing, Task-T, or Negotiation-T. Add regression tests for both SDKs
when a change affects shared semantics.

Do not commit `.env` files, credentials, tokens, certificates, private
AgentCards, or production protocol payloads. INFO logs must contain lifecycle
metadata only; payload diagnostics are opt-in and must be redacted before they
are attached to an issue or pull request.

Use conventional commit messages and add a DCO sign-off:

```bash
git commit -s -m "fix: describe the change"
```

Pull requests should explain motivation, compatibility impact, tests, and any
required migration. Security reports must follow [SECURITY.md](SECURITY.md).

Update the affected English and Chinese guides together when changing a public API,
protocol behavior, install command, or sample. Record changes pending release under
`Unreleased` in [CHANGELOG.md](CHANGELOG.md).

## Release verification

The [Release workflow](.github/workflows/release.yml) runs tests and verifies both
distributions. For a `v*` tag, it also checks that the tag matches the SDK version,
publishes the distributions, and uses the matching changelog entry for GitHub release notes.

## 中文

使用 Python 3.12 或更新版本。在仓库根目录执行上方命令安装开发及样例依赖，运行 SDK 与 SPN 场景测试，并验证 sdist 和 wheel。

- 改动对外 API、协议、安装或示例时，同步刷新受影响的中英文文档。在 [CHANGELOG.md](CHANGELOG.md) 的 `Unreleased` 下记录待发布变更。
- 共享协议行为变更应与 Java SDK 对齐，并为受影响的 SDK 添加回归用例。
- 提交采用 Conventional Commits，并通过 `git commit -s` 添加 DCO 签名。PR 应说明动机、兼容影响、迁移方式和验证结果。
- 源码、日志和样例仅使用脱敏数据。真实凭据、私钥及客户数据保留在本地管理。安全问题按[安全策略](SECURITY.md#中文)私下报告。
- Dependency Review 暂停运行。仓库管理员启用 Dependency Graph 后，将[保留的配置](.github/dependency-review.yml.disabled)移回 `.github/workflows/dependency-review.yml`，即可恢复高危及严重依赖检查。
- `Release` 工作流执行测试和产物验证。带 `v*` tag 的运行另外检查 SDK 版本，发布包并从 changelog 提取发布说明。
