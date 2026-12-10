# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
#
# SPDX-License-Identifier: Apache-2.0

"""Map workflow and host failures to stable task diagnostics."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

from loguru import logger

from workflow_engine._sensitive_data import redact
from workflow_engine.core.models import BusinessFailure, TaskResult


def _failure_cause(error: BaseException) -> BaseException:
    current = error
    seen = set()
    while current.__cause__ is not None and id(current) not in seen:
        if isinstance(current, BusinessFailure):
            break
        seen.add(id(current))
        current = current.__cause__

    return current


def failure_to_task_result(
    error: BaseException,
    *,
    map_protocol_failure: Callable[[BaseException], TaskResult | None] | None = None,
) -> TaskResult:
    current = _failure_cause(error)
    if isinstance(current, BusinessFailure):
        return TaskResult(
            success=False, error_code=current.code, error=str(current),
            error_details=current.details,
        )

    if map_protocol_failure is not None:
        try:
            mapped = map_protocol_failure(error)
        except Exception as mapping_error:
            logger.warning("Task failure mapper failed ({})", type(mapping_error).__name__)
        else:
            if isinstance(mapped, TaskResult) and not mapped.success:
                return mapped
            if mapped is not None:
                logger.warning("Task failure mapper must return a failed TaskResult or None")

    if isinstance(current, (TimeoutError, asyncio.TimeoutError)):
        code = "workflow.timeout"
    elif isinstance(current, asyncio.CancelledError):
        code = "workflow.cancelled"
    else:
        code = "workflow.execution_failed"
    return TaskResult.failed(code, redact(str(current)) or type(current).__name__)
