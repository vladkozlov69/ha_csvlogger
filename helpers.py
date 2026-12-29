# Copyright (c) 2026 Vladimir Kozlov <vkozloff@gmail.com>
# SPDX-License-Identifier: MIT

"""Shared helpers for CSV Logger configuration."""

import json
import os


def normalize_file_path(file_path: str) -> str:
    """Normalize a configured directory, preserving an empty value."""
    raw_path = file_path.strip()
    return os.path.normpath(raw_path) if raw_path else ""


def entry_unique_id(file_path: str, file_pattern: str) -> str:
    """Identify a logger by the directory and filename pattern it writes."""
    return json.dumps([normalize_file_path(file_path), file_pattern.strip()])
