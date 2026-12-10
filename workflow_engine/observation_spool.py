# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# SPDX-License-Identifier: Apache-2.0

"""Compatibility imports for execution spool ownership."""

from .observation.spool import SpoolInUseError, SpoolLease, persist_event

__all__ = ["SpoolInUseError", "SpoolLease", "persist_event"]
