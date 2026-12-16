# SPN 跨城投诉场景 / SPN cross-city complaint

[中文](#中文) · [English](#english) · [文档索引 / Documentation](../docs/README.md)

## 中文

场景覆盖按意图搜索、宿主选择、加载 PSOP、两地诊断并行调度、结果汇总和执行上报。诊断结果为模拟数据，请求方、宿主和工作节点使用真实 A2A-T HTTP 交互。

### 本地自动化验证

从仓库根目录运行。测试启动模拟编排中心和回环 A2A Agent，验证事件批收到确认，无需预先启动服务。

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest samples -v
```

| 文件 | 说明 |
|---|---|
| `test_psop_reporting_scenario.py` | 覆盖检索→派发→上报流程的测试 |
| `stub_center.py` | 标准库实现的模拟编排中心：登录、检索、PSOP 加载、事件采集 |
| `conftest.py` | fixture：目录、模拟中心、账号会话、隔离端口 |
| `data/*.json` | 场景中模拟中心提供的两个 SPN PSOP |
| `../examples/psop_reporting_demo.py` | 测试所驱动的可运行演示 |

用例按能力分组：

| 测试 | 覆盖能力 |
|---|---|
| `test_search_ranks_candidates_and_names_their_declared_hosts` | 保留中心排序并列出每个候选声明的宿主 |
| `test_loaded_workflow_carries_what_reporting_needs` | PSOP 只有具备发布修订与上报身份时才会上报 |
| `test_selection_skips_other_hosts_and_prefers_a_declaration` | 声明了宿主的候选优先于未声明的候选 |
| `test_scenario_run_dispatches_in_parallel_and_reports` | 两地诊断并行、汇合等待，所有事件送达中心 |
| `test_task_t_request_to_host_executes_and_reports_one_psop` | 宿主收到真实 Task-T HTTP 请求并执行、上报一个 PSOP |
| `test_live_center_serves_the_scenario_workflow` | 在真实部署上执行相同检索（默认跳过） |

### 接入实际编排中心

先发布宿主可执行的 SPN 场景 PSOP，为宿主提供 PSOP 查询和执行上报权限。将 `ORCH_URL`、`ORCH_USERNAME` 和 `ORCH_PASSWORD` 配置在环境或仓库根目录 `.env`，静态 token 可通过 `ORCH_API_TOKEN` 提供。TLS 默认验证服务端证书，受控自签名开发环境可设置 `ORCH_VERIFY_SERVER=false`。

```bash
python -m pip install -e ".[samples]"
python -m examples.psop_reporting_demo
```

演示输出 `execution_id`，可在编排中心的执行记录中查找步骤、节点和结果。退出码 `0` 表示已收到本次运行的完整确认。单独验证真实中心的 PSOP 检索时，使用下方 Live retrieval test 所示的 `OPENAN_TEST_DEMO_*` 变量和测试命令。

### Live 检索验证

真实部署验证只覆盖 PSOP 检索；先配置可访问的编排中心与具备 PSOP 读取权限的账号。以下命令适用于 PowerShell：

```powershell
$env:OPENAN_TEST_DEMO_CENTER_URL = "https://127.0.0.1:5001"
$env:OPENAN_TEST_DEMO_USERNAME   = "<account>"
$env:OPENAN_TEST_DEMO_PASSWORD   = "<password>"
$env:OPENAN_TEST_DEMO_VERIFY_SERVER = "false"   # 自签名证书
python -m pytest samples -v -k live
```

### 运行演示

`examples/psop_reporting_demo.py` 在回环地址启动一个宿主智能体和两个模拟诊断工作节点。调用方向宿主提交 Task-T 投诉；宿主通过 SDK 检索并加载 PSOP、向工作节点派发 Task-T、汇总输出，并以 REST 向中心上报执行。演示读取 `ORCH_URL`、`ORCH_USERNAME`、`ORCH_PASSWORD`、`ORCH_API_TOKEN` 与 `ORCH_VERIFY_SERVER`（环境或 `./.env`）；用户名密码与静态 Token 二选一。TLS 默认验证服务端证书。退出码 `0` 表示中心确认了整次运行。

演示使用 A2A-T SDK 内置的专线投诉模板，并由结构化演示槽位渲染；每个接收方校验 Task-T 头、消息扩展、模板 URI 与 Prompt。诊断值为模拟数据，内容生成与校验在本地确定性执行。宿主在 Task-T 结果中返回 SDK 的执行 ID，可用该 ID 打开中心中的对应记录。

## English

The Python counterpart of the Java `samples` module's `SpringSpnDemo` and `SpringSpnDemoE2ETest`:
the same business scenario driven through this SDK, plus the tests that pin its behaviour down.

| File | What it is |
|---|---|
| `test_psop_reporting_scenario.py` | Retrieval → dispatch → reporting, as tests |
| `stub_center.py` | A standard-library stub center: login, search, PSOP load, event collector |
| `conftest.py` | Fixtures: the catalog, the stub center, an account session, isolated ports |
| `data/*.json` | The two SPN PSOPs the center serves in the scenario |
| `../examples/psop_reporting_demo.py` | The runnable demo these tests exercise |

### Run the scenario tests

Run these commands from the repository root.

```bash
python -m pip install -e ".[dev,samples]"
python -m pytest samples -v
```

No deployed service is needed: the stub center answers the four endpoints the SDK uses, and the
tests start two stub agents on loopback ports. The event collector acknowledges batches the way the
real center does, so a test can assert exactly what a run reported.

The suite is grouped by capability:

| Test | Capability |
|---|---|
| `test_search_ranks_candidates_and_names_their_declared_hosts` | Retrieval keeps the center's ranking and every candidate's declared host |
| `test_loaded_workflow_carries_what_reporting_needs` | A PSOP only reports when it has a published revision and a reporting identity |
| `test_selection_skips_other_hosts_and_prefers_a_declaration` | A host declaration beats a workflow that declares nothing |
| `test_scenario_run_dispatches_in_parallel_and_reports` | Both diagnostics run in parallel, the merge waits, every event reaches the center |
| `test_task_t_request_to_host_executes_and_reports_one_psop` | The host receives a real Task-T HTTP request and runs one workflow with reporting |
| `test_live_center_serves_the_scenario_workflow` | The same retrieval against a real deployment (skipped by default) |

### Live retrieval test

The live test verifies PSOP retrieval. Configure a deployed center and an account that can read
PSOPs before running it. The following commands are for PowerShell.

```powershell
$env:OPENAN_TEST_DEMO_CENTER_URL = "https://127.0.0.1:5001"
$env:OPENAN_TEST_DEMO_USERNAME   = "<account>"
$env:OPENAN_TEST_DEMO_PASSWORD   = "<password>"
$env:OPENAN_TEST_DEMO_VERIFY_SERVER = "false"   # self-signed certificate
python -m pytest samples -v -k live
```

### Run the demo itself

`examples/psop_reporting_demo.py` starts one host agent and two mock diagnostic workers on
loopback HTTP. The caller submits a Task-T complaint to the host. The host uses the workflow
engine SDK to search and load a PSOP, dispatch Task-T requests to the workers, merge their
outputs, and report the execution to the center by REST.

Publish an SPN PSOP that this host can execute and provide credentials authorized to read PSOPs
and report executions. From the repository root, run:

```bash
python -m pip install -e ".[samples]"
python -m examples.psop_reporting_demo
```

The demo reads `ORCH_URL`, `ORCH_USERNAME`, `ORCH_PASSWORD`, `ORCH_API_TOKEN`, and `ORCH_VERIFY_SERVER`
from the environment or `./.env`. Set the username and password or supply a static token. TLS server
verification is enabled by default. Exit code 0 means the center acknowledged the whole run.

The demo uses the A2A-T SDK's bundled private-line complaint template and renders it from structured
demo slots. Each receiver checks the Task-T header, message extension, template URI, and prompt
against the structured part. Worker diagnosis values are simulated. The demo's content generation
and validation are deterministic and run locally. The host returns the SDK's execution ID in its
Task-T result, and the printed ID opens the corresponding record in the center.
