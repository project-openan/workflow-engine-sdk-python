# 接入示例 / Integration examples

[中文](#中文) · [English](#english) · [文档索引 / Documentation](../docs/README.md)

## 中文

在仓库根目录运行。以下三个入口对应不同的集成条件。

| 入口 | 用途与运行条件 |
| --- | --- |
| `python scripts/verify_sdk.py` | 本地两节点冒烟，使用 stub 客户端。安装 SDK 后即可运行。 |
| `python -m examples.quickstart` | 低层 `WorkflowExecutor` 直调示例；运行条件与 `execute_psop_demo.py` 相同。 |
| `python -m examples.execute_psop_demo` | 高层 `execute_psop` 接入。先填写代码中的注册中心、编排中心、PSOP 和凭据示例值，再创建宿主的 `a2at.env`。 |
| `python -m examples.psop_reporting_demo` | 真实 A2A-T HTTP 与 REST 上报演示。先安装 `.[samples]`，按 [SPN 场景文档](../samples/README.md#中文)配置编排中心。 |

`agent_credentials.example.json` 是 AgentCard 凭据文件模板。

## English

| Entry point | Purpose and prerequisites |
|---|---|
| `python scripts/verify_sdk.py` | Local two-node smoke test with a stub client. Install the SDK first. |
| `python -m examples.quickstart` | Low-level `WorkflowExecutor` example; same prerequisites as `execute_psop_demo.py`. |
| `python -m examples.execute_psop_demo` | High-level runner example. Set the registry, center, workflow ID, and credential placeholders in the example, then prepare `a2at.env` for host content generation. |
| `python -m examples.psop_reporting_demo` | A2A-T HTTP execution and REST reporting. Install `.[samples]` and configure the center as described in the [SPN scenario guide](../samples/README.md#english). |

Run the commands from the repository root. `agent_credentials.example.json` shows the credential
format. The repository hosts the executable examples and test fixtures.
