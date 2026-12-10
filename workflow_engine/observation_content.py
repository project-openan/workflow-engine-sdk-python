# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Compatibility imports for execution-report content policies."""

from .observation.content import ContentCapture, response_text, text_of, truncate

__all__ = ["ContentCapture", "response_text", "text_of", "truncate"]
