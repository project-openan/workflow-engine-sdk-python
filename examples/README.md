# Examples

| File | Purpose |
|---|---|
| `quickstart.py` | Minimal flow: fetch AgentCards, build a workflow, run it |
| `execute_psop_demo.py` | `execute_psop` with `ControlPoint` callbacks and event draining |
| `psop_reporting_demo.py` | End-to-end run with execution reporting to the center |
| `psop_task_t.py` | Task-T wire content shared by the requester, host and workers |
| `agent_credentials.example.json` | Credential file shape for agent authentication |

Examples are not part of the SDK distribution; run them from the repository root with
the extras installed (`python -m pip install -e ".[samples]"`).
