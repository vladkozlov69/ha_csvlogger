# Copyright (c) 2026 Vladimir Kozlov <vkozloff@gmail.com>
# SPDX-License-Identifier: MIT

"""Convert CSV column definitions to and from the config-flow text format."""

from typing import Any


class InvalidColumns(Exception):
    """Raised when column text is empty or a line is not `name | template`."""


def _flatten_template(template: str) -> str:
    """Collapse a multi-line template onto one line so round-tripping works."""
    return " ".join(part.strip() for part in template.splitlines() if part.strip())


def columns_to_text(columns: list[dict[str, Any]]) -> str:
    """Serialize stored columns as one `name | template` line each."""
    return "\n".join(
        f"{column['name']} | {_flatten_template(str(column['template']))}"
        for column in columns
    )


def parse_columns(text: str) -> list[dict[str, str]]:
    """Parse column text into `{name, template}` mappings.

    The first `|` on a line separates the column name from the template, so
    Jinja filters in the template are preserved. Blank lines are ignored.
    """
    columns: list[dict[str, str]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        name, separator, template = line.partition("|")
        if not separator or not name.strip() or not template.strip():
            raise InvalidColumns
        columns.append({"name": name.strip(), "template": template.strip()})

    if not columns:
        raise InvalidColumns
    return columns


def validate_columns(columns: Any) -> list[dict[str, str]]:
    """Validate stored/YAML column definitions, preserving template text."""
    if not isinstance(columns, list) or not columns:
        raise InvalidColumns

    validated: list[dict[str, str]] = []
    for column in columns:
        if not isinstance(column, dict):
            raise InvalidColumns
        name = column.get("name")
        template = column.get("template")
        if (
            not isinstance(name, str)
            or not isinstance(template, str)
            or not name.strip()
            or not template.strip()
        ):
            raise InvalidColumns
        validated.append({"name": name, "template": template})
    return validated


def preserve_multiline_templates(
    parsed: list[dict[str, str]], original: list[dict[str, Any]]
) -> list[dict[str, str]]:
    """Restore stored multiline templates when their flattened form is unchanged."""
    original_templates: dict[str, str] = {}
    for column in original:
        if isinstance(column, dict) and "name" in column and "template" in column:
            original_templates.setdefault(
                str(column["name"]), str(column["template"])
            )

    preserved: list[dict[str, str]] = []
    for column in parsed:
        stored_template = original_templates.get(column["name"])
        if (
            stored_template is not None
            and _flatten_template(stored_template).strip()
            == column["template"].strip()
        ):
            preserved.append(
                {"name": column["name"], "template": stored_template}
            )
        else:
            preserved.append(column)
    return preserved
