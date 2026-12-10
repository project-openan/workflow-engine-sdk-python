# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Syntax and claims of the center-account/long-lived notification examples."""
import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_center_login_example_uses_actual_top_level_response_and_separate_tokens():
    text = (ROOT / "docs" / "DEVELOPER_GUIDE.md").read_text(encoding="utf-8")
    begin = text.index("import os\nimport httpx")
    end = text.index("\n```", begin)
    snippet = text[begin:end]
    ast.parse(snippet)
    assert 'session = response.json()' in snippet
    assert 'response.json()["data"]' not in snippet
    assert 'access_token=os.environ["REGISTRY_API_TOKEN"]' in snippet
    assert "**tls_options" in snippet
    # The guide must describe the SDK-provided provider, not claim Python lacks one.
    assert "OrchestrationAccountAuth" in text
    assert "do not yet do so" not in text
    provider = text[text.index("from workflow_engine import OrchestrationAccountAuth") :]
    provider_snippet = provider[: provider.index("\n```")]
    ast.parse(provider_snippet)
    assert "auth_provider=auth" in provider_snippet


def test_notification_changelog_does_not_invent_received_activity():
    text = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    assert "freshly opened subscription counts as healthy" not in text
    assert "SSE idleness after the acknowledgement is deliberately not bounded" not in text
    assert "notification result states do not close" in text


def test_both_readmes_show_center_reporting_and_link_to_developer_guides():
    for readme, guide_name in [
        (ROOT / "README.md", "DEVELOPER_GUIDE_zh.md"),
        (ROOT / "docs" / "README_en.md", "DEVELOPER_GUIDE.md"),
    ]:
        text = readme.read_text(encoding="utf-8")
        assert guide_name in text
        snippets = re.findall(r"```python\n(.*?)\n```", text, re.DOTALL)
        (reporting,) = [snippet for snippet in snippets if "CenterExecutionReporting(" in snippet]
        ast.parse(reporting)
        assert "await load_psop(" in reporting
        assert "reporter=reporting.for_psop(workflow)" in reporting
        assert "await asyncio.to_thread(reporting.close)" in reporting


def test_sample_and_pull_request_instructions_use_the_ci_dependencies_and_checks():
    samples = (ROOT / "samples" / "README.md").read_text(encoding="utf-8")
    assert 'python -m pip install -e ".[dev,samples]"' in samples
    template = (ROOT / ".github" / "pull_request_template.md").read_text(encoding="utf-8")
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    for check in ("pytest tests samples -q", "python scripts/check_distribution.py dist"):
        assert check in template
        assert check in ci
